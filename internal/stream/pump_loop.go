package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"strata/internal/cache"
	"strata/internal/policy"
	"strata/internal/swarm"
	"strata/pkg/logging"
)

const (
	pieceLenProbeInterval = 50 * time.Millisecond
	scanThrottleGrace     = int64(64 * 1024 * 1024)
	scanThrottleInterval  = 150 * time.Millisecond
	maxPumpReadFailures   = 3

	pumpFillFirstStep = int64(512 << 10) // 512 KiB
	pumpFillMaxStep   = int64(1 << 20)   // 1 MiB
)

func formatByteOffset(b int64) string {
	switch {
	case b >= 1<<20:
		return fmt.Sprintf("%.1fMB", float64(b)/(1<<20))
	case b >= 1<<10:
		return fmt.Sprintf("%.1fKB", float64(b)/(1<<10))
	default:
		return fmt.Sprintf("%dB", b)
	}
}

func nextPumpSubstepEnd(offset, end, stepSize, pieceLen, fileOffset int64) int64 {
	stepEnd := min(offset+stepSize, end)
	gridEnd := ((offset / FlightChunkSize) + 1) * FlightChunkSize
	if gridEnd < stepEnd {
		stepEnd = gridEnd
	}
	if pieceLen > 0 {
		torPos := fileOffset + offset
		pieceRem := pieceLen - (torPos % pieceLen)
		pieceEnd := offset + pieceRem
		if pieceEnd < stepEnd {
			stepEnd = pieceEnd
		}
	}
	if stepEnd > end {
		stepEnd = end
	}
	return stepEnd
}

// warmupBridge handles the pump's cooperation with the SSD head warm-up.
type warmupBridge struct {
	cache *cache.Store
	mgr   *Manager
}

func newWarmupBridge(c *cache.Store, m *Manager) *warmupBridge {
	return &warmupBridge{cache: c, mgr: m}
}

func (b *warmupBridge) enabled() bool {
	return b != nil && b.cache != nil && b.cache.Warm() != nil
}

func (b *warmupBridge) coverage(hash string, fileID int) int64 {
	if !b.enabled() || hash == "" {
		return 0
	}
	cov := b.cache.Warm().GetAvailableRange(hash, fileID)
	if cov < 0 {
		return 0
	}
	return cov
}

func (b *warmupBridge) covers(hash string, fileID int, off, end int64) bool {
	if !b.enabled() || end <= off {
		return false
	}
	return b.coverage(hash, fileID) >= end
}

func (b *warmupBridge) handoffOffset(resume, coverage, chunkSize int64) int64 {
	if coverage <= 0 {
		return resume
	}
	head := snapToChunk(coverage, chunkSize)
	if head > resume {
		return head
	}
	return resume
}

func (b *warmupBridge) completeHead(path, hash string, fileID int) int64 {
	if !b.enabled() || b.cache == nil {
		return 0
	}
	ram := b.cache.RAM()
	warm := b.cache.Warm()
	if ram == nil || warm == nil {
		return 0
	}
	limit := warm.HeadSize()
	if limit <= 0 {
		return 0
	}
	cov := b.coverage(hash, fileID)
	if cov >= limit {
		return cov
	}

	chunkSize := ram.ChunkSize(path)
	if chunkSize <= 0 {
		chunkSize = policy.DefaultChunkSize
	}

	var buf []byte
	var bufPtr *[]byte
	if b.mgr != nil {
		bufPtr = b.mgr.bufPool.Get().(*[]byte)
		defer b.mgr.bufPool.Put(bufPtr)
		if int64(len(*bufPtr)) >= chunkSize {
			buf = (*bufPtr)[:chunkSize]
		} else {
			buf = make([]byte, chunkSize)
		}
	} else {
		buf = make([]byte, chunkSize)
	}

	for cov < limit {
		n := ram.CopyContiguous(path, cov, buf)
		if n <= 0 {
			break
		}
		if cov+int64(n) > limit {
			n = int(limit - cov)
		}
		warm.WriteChunk(hash, fileID, buf[:n], cov)
		cov += int64(n)
		if b.mgr != nil && b.mgr.metrics != nil {
			b.mgr.metrics.CountWarmupMirrored(int64(n))
		}
	}
	return cov
}

func snapToChunk(off, chunkSize int64) int64 {
	if chunkSize <= 0 {
		chunkSize = policy.DefaultChunkSize
	}
	snapped := (off / chunkSize) * chunkSize
	if snapped < 0 {
		snapped = 0
	}
	return snapped
}

func scanThrottlePause(pumpedBytes int64, playerActive bool) time.Duration {
	if playerActive || pumpedBytes <= scanThrottleGrace {
		return 0
	}
	return scanThrottleInterval
}

func isSeekInterrupt(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, swarm.ErrInterrupted) ||
		errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, os.ErrClosed) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "closed pipe") || strings.Contains(msg, "file already closed")
}

func readFailureBackoff(failures int) time.Duration {
	switch failures {
	case 1:
		return 100 * time.Millisecond
	case 2:
		return 175 * time.Millisecond
	default:
		return 250 * time.Millisecond
	}
}

const (
	l2FastReadThreshold = 25 * time.Millisecond
	l2PaceMinLead       = int64(64 << 20)
	l2PaceUnconstrained = 100 * time.Millisecond
	l2PaceMax           = 250 * time.Millisecond
)

func l2BurstPace(n int, readDur time.Duration, decision policy.ThrottleDecision, newDiff, releaseLimit int64, isStarving bool) time.Duration {
	if n <= 0 || isStarving || readDur >= l2FastReadThreshold {
		return 0
	}
	minLead := l2PaceMinLead
	if releaseLimit > 0 && releaseLimit < minLead {
		minLead = releaseLimit
	}
	if newDiff < minLead {
		return 0
	}
	if decision.Engaged && decision.RateLimitKB > 0 {
		targetDur := time.Duration(float64(n) / (float64(decision.RateLimitKB) * 1024.0) * float64(time.Second))
		if targetDur <= readDur {
			return 0
		}
		return min(targetDur-readDur, l2PaceMax)
	}
	return l2PaceUnconstrained - readDur
}

func shouldApplyRateLimit(lastKB, nextKB int) bool {
	if lastKB < 0 {
		return true
	}
	if (lastKB == 0) != (nextKB == 0) {
		return true
	}
	if lastKB == nextKB {
		return false
	}
	delta := nextKB - lastKB
	if delta < 0 {
		delta = -delta
	}
	tol := max(16, lastKB/20)
	return delta >= tol
}

func (p *Pump) resolvePieceLen() int64 {
	if p.cfg.PieceLen > 0 {
		return p.cfg.PieceLen
	}
	if p.cfg.PieceLengthSource == nil || p.cfg.Hash == "" {
		return 0
	}
	return p.cfg.PieceLengthSource.PieceLength(p.cfg.Hash)
}

func (p *Pump) syncPieceLen(now time.Time) (chunkSize int64, moved bool) {
	if p.cfg.Cache == nil || p.cfg.Cache.RAM() == nil {
		return 0, false
	}
	ram := p.cfg.Cache.RAM()

	pl := p.pieceLen.Load()
	if pl == 0 {
		if p.cfg.PieceLengthSource == nil || p.cfg.Hash == "" {
			return 0, false
		}
		last := p.pieceProbeAt.Load()
		if now.UnixNano()-last < int64(pieceLenProbeInterval) {
			return 0, false
		}
		p.pieceProbeAt.Store(now.UnixNano())
		pl = p.resolvePieceLen()
		if pl <= 0 {
			return 0, false
		}
		p.pieceLen.Store(pl)
		if p.cfg.Manager != nil && p.cfg.Manager.logger != nil {
			p.cfg.Manager.logger.Printf("[Pump] Piece length %dKB resolved for %s", pl>>10, filepath.Base(p.cfg.Path))
		}
	}

	if rd := p.getReader(); rd != nil && rd.PieceLen() != pl {
		rd.SetPieceLen(pl)
	}

	chunkSize = policy.PieceAlignedChunkSize(ram.BaseChunkSize(), pl)
	if ram.ChunkSize(p.cfg.Path) == chunkSize {
		return chunkSize, false
	}
	ram.SetPieceLen(p.cfg.Path, pl)
	return chunkSize, true
}

func (p *Pump) purgePieceLen() {
	if p.cfg.Cache == nil || p.cfg.Cache.RAM() == nil {
		return
	}
	p.cfg.Cache.RAM().DeletePieceLen(p.cfg.Path)
	p.cfg.Cache.RAM().DeletePlayhead(p.cfg.Path)
}

func (p *Pump) run(ctx context.Context, doneChan chan struct{}) {
	defer close(doneChan)
	base := filepath.Base(p.cfg.Path)
	reachedEOF := false
	readFailures := 0

	var logger *logging.Logger
	var metrics *Metrics
	if p.cfg.Manager != nil {
		logger = p.cfg.Manager.logger
		metrics = p.cfg.Manager.metrics
	}

	rd := p.getReader()
	if rd == nil {
		if logger != nil {
			logger.Printf("[Pump] reader is nil at startup for %s", base)
		}
		return
	}

	defer func() {
		p.clearSwarmControl()
		if !reachedEOF || p.IsRetiring() {
			p.closeReader()
			p.purgePieceLen()
		}

		if reachedEOF && logger != nil {
			logger.Printf("Native Pump completed whole file (EOF reached) for %s", base)
		}
		if logger != nil {
			logger.Printf("Native Pump Goroutine Ended: %s", base)
		}

		if p.cfg.OnExit != nil {
			p.cfg.OnExit(reachedEOF)
		} else if reachedEOF {
			p.mu.Lock()
			p.teardown.reachedEOF = true
			p.mu.Unlock()
		}
	}()

	syncStop := make(chan struct{})
	syncDone := make(chan struct{})
	go func() {
		defer close(syncDone)
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-syncStop:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				if p.inReadAt.Load() {
					p.reconcileSwarm(time.Now(), 0, false)
				}
			}
		}
	}()
	defer func() {
		close(syncStop)
		<-syncDone
	}()

	chunkSize := int64(policy.DefaultChunkSize)
	if p.cfg.Cache != nil && p.cfg.Cache.RAM() != nil {
		chunkSize = p.cfg.Cache.RAM().ChunkSize(p.cfg.Path)
	}

	var offset int64
	if p.cfg.Cache != nil && p.cfg.Cache.RAM() != nil {
		offset = p.cfg.Cache.RAM().MaxCachedOffset(p.cfg.Path)
	}

	if offset > 0 {
		curPlayer, hasPlayer := p.currentPlayer()
		if !hasPlayer || curPlayer < 0 {
			if logger != nil {
				logger.Printf("New handle for %s: reset stale MaxCachedOffset %s → 0", base, formatByteOffset(offset))
			}
			offset = 0
		}
	}

	offset = (offset / chunkSize) * chunkSize
	p.warmupSkipOff.Store(0)

	if p.bridge.enabled() && p.cfg.Hash != "" {
		if cov := p.bridge.coverage(p.cfg.Hash, p.cfg.FileID); cov > 0 {
			if skip := p.bridge.handoffOffset(offset, cov, chunkSize); skip > offset {
				offset = skip
				p.warmupSkipOff.Store(skip)
				if metrics != nil {
					metrics.CountWarmupHandover()
				}
				if logger != nil {
					logger.Printf("[DiskWarmup] PUMP SKIP: starting at %.1fMB — the head already holds %.1fMB",
						float64(offset)/(1<<20), float64(cov)/(1<<20))
				}
			}
		}
	}
	p.downloadOff.Store(offset)

	if p.bridge.enabled() && p.cfg.Hash != "" {
		if cov := p.bridge.completeHead(p.cfg.Path, p.cfg.Hash, p.cfg.FileID); cov > 0 {
			if logger != nil && p.cfg.Cache != nil && p.cfg.Cache.Warm() != nil {
				logger.Printf("[DiskWarmup] head coverage: %.1fMB of %.1fMB",
					float64(cov)/(1<<20), float64(p.cfg.Cache.Warm().HeadSize())/(1<<20))
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		p.interruptPending.Store(false)
		now := time.Now()
		lastAct := time.Unix(0, p.lastActTime.Load())

		idleTimeout := p.idleTimeout()
		if now.Sub(lastAct) > idleTimeout {
			if logger != nil {
				logger.Printf("Idle timeout (%v) for %s - yielding slot", idleTimeout, base)
			}
			return
		}

		if p.cfg.IsStopped != nil && p.cfg.IsStopped() {
			if step := p.reconcileSwarm(now, chunkSize, false); step.stoppedParked {
				p.sleep(ctx, 200*time.Millisecond)
				continue
			}
		}

		if newChunk, moved := p.syncPieceLen(now); moved {
			chunkSize = newChunk
			if logger != nil {
				logger.Printf("[Pump] L1 chunk grid moved to %dKB for %s", newChunk>>10, base)
			}
		}

		if p.cfg.Cache != nil && p.cfg.Cache.RAM() != nil {
			chunkSize = p.cfg.Cache.RAM().ChunkSize(p.cfg.Path)
		}

		seekApplied := false
		if seekOff := p.seekTarget.Swap(-1); seekOff >= 0 {
			jump := seekOff
			if p.cfg.Size > 0 && jump > p.cfg.Size {
				jump = p.cfg.Size
			}
			if jump != offset {
				seekApplied = true
				reason := ReanchorBackward
				if jump > offset {
					reason = ReanchorForward
				}
				if logger != nil {
					logger.Printf("Pump seek re-anchor (%s) for %s: %dMB → %dMB (target %dMB)",
						reason, base, offset>>20, jump>>20, seekOff>>20)
				}
				offset = jump
				p.warmupSkipOff.Store(0)
				p.downloadOff.Store(offset)
				p.invalidateAppliedControl()
				p.pumpedBytes.Store(0)
				if p.throttleEngaged.Swap(false) && logger != nil {
					logger.Printf("[Pump] Background-scan throttle released for %s", base)
				}
				p.resetWatchdog()
				if metrics != nil {
					metrics.CountReanchor(reason)
				}
			}
		}

		curPlayer, hasPlayer := p.currentPlayer()
		if hasPlayer && !seekApplied {
			jumpTo, kind := policy.DecidePumpReanchor(offset, curPlayer, p.warmupSkipOff.Load(), p.ReadAheadBudget(), chunkSize, false)
			if kind != policy.SeekNone {
				if p.cfg.Size > 0 && jumpTo > p.cfg.Size {
					jumpTo = p.cfg.Size
				}
				if jumpTo != offset {
					reason := kind.String()
					if kind == policy.SeekForward {
						if logger != nil {
							logger.Printf("Pump jump: %dMB → %dMB (player at %dMB, gap %dMB)",
								offset>>20, jumpTo>>20, curPlayer>>20, (curPlayer-offset)>>20)
						}
					} else {
						lead := (offset - curPlayer) >> 20
						if lead < 0 {
							lead = 0
						}
						if logger != nil {
							logger.Printf("Pump re-anchor (stranded ahead): %dMB → %dMB (player at %dMB, lead %dMB)",
								offset>>20, jumpTo>>20, curPlayer>>20, lead)
						}
					}
					offset = jumpTo
					p.warmupSkipOff.Store(0)
					p.downloadOff.Store(offset)
					p.invalidateAppliedControl()
					p.pumpedBytes.Store(0)
					if p.throttleEngaged.Swap(false) && logger != nil {
						logger.Printf("[Pump] Background-scan throttle released for %s", base)
					}
					p.resetWatchdog()
					if metrics != nil {
						metrics.CountReanchor(reason)
					}
				}
			}
		}

		if rewindOff := p.corruptRewind.Swap(-1); rewindOff >= 0 {
			target := snapToChunk(rewindOff, chunkSize)
			if hasPlayer && curPlayer >= 0 {
				playerSnap := snapToChunk(curPlayer, chunkSize)
				if target < playerSnap {
					target = playerSnap
				}
			}
			if target < offset {
				if logger != nil {
					logger.Printf("[Pump] Rewind on corruption: %dMB → %dMB (player at %dMB)",
						offset>>20, target>>20, max(int64(0), curPlayer)>>20)
				}
				offset = target
				p.warmupSkipOff.Store(0)
				p.downloadOff.Store(offset)
				p.invalidateAppliedControl()
			}
		}

		for {
			if p.cfg.Size > 0 && offset >= p.cfg.Size {
				reachedEOF = true
				return
			}
			nextBoundary := ((offset / chunkSize) + 1) * chunkSize
			end := nextBoundary
			if p.cfg.Size > 0 && end > p.cfg.Size {
				end = p.cfg.Size
			}
			if p.cfg.UsesWarmup && p.cfg.Hash != "" && p.bridge.covers(p.cfg.Hash, p.cfg.FileID, offset, end) {
				if metrics != nil {
					metrics.CountWarmupSkipped()
				}
				offset = end
				p.downloadOff.Store(offset)
				continue
			}
			if p.cfg.Cache != nil && p.cfg.Cache.RAM() != nil && p.cfg.Cache.RAM().Covered(p.cfg.Path, offset, end-1) {
				if p.cfg.UsesWarmup && p.cfg.Hash != "" {
					p.bridge.completeHead(p.cfg.Path, p.cfg.Hash, p.cfg.FileID)
				}
				offset = end
				p.downloadOff.Store(offset)
				continue
			}
			break
		}

		step := p.reconcileSwarm(now, chunkSize, true)
		if step.stoppedParked {
			p.sleep(ctx, 200*time.Millisecond)
			continue
		}
		if step.hardStop {
			p.sleep(ctx, 100*time.Millisecond)
			continue
		}

		if (step.isPaused || p.playerWatching()) && !step.isStarving && step.diff+chunkSize > step.leadLimit {
			waitDur := 25 * time.Millisecond
			if step.demandRate > 0 {
				excess := step.diff + chunkSize - step.leadLimit
				waitDur = time.Duration(float64(excess) / step.demandRate * float64(time.Second))
				if waitDur < 10*time.Millisecond {
					waitDur = 10 * time.Millisecond
				} else if waitDur > 100*time.Millisecond {
					waitDur = 100 * time.Millisecond
				}
			}
			p.resetWatchdog()
			p.sleep(ctx, waitDur)
			continue
		}

		if step.diff > step.releaseLimit {
			sleepMs := (step.diff - step.releaseLimit) / (1024 * 1024)
			if sleepMs > 50 {
				sleepMs = 50
			}
			if sleepMs > 0 {
				p.sleep(ctx, time.Duration(sleepMs)*time.Millisecond)
			}
		}

		nextBoundary := ((offset / chunkSize) + 1) * chunkSize
		end := nextBoundary
		if p.cfg.Size > 0 && end > p.cfg.Size {
			end = p.cfg.Size
		}
		if p.cfg.Size > 0 && offset >= p.cfg.Size {
			reachedEOF = true
			return
		}

		if p.cfg.Manager != nil && p.cfg.Manager.flights != nil {
			if waited, _ := p.cfg.Manager.flights.wait(ctx, p.cfg.Path, offset, end); waited {
				if ctx.Err() != nil {
					return
				}
				if p.cfg.Cache != nil && p.cfg.Cache.RAM() != nil && p.cfg.Cache.RAM().Covered(p.cfg.Path, offset, end-1) {
					if metrics != nil {
						metrics.CountFlightDedup()
					}
					if p.cfg.UsesWarmup && p.cfg.Hash != "" {
						p.bridge.completeHead(p.cfg.Path, p.cfg.Hash, p.cfg.FileID)
					}
					offset = end
					p.downloadOff.Store(offset)
					continue
				}
			}
		}
		if ctx.Err() != nil {
			return
		}

		if p.cfg.Cache != nil && p.cfg.Cache.RAM() != nil {
			for offset < end {
				skipEnd := min(offset+FlightChunkSize, end)
				if !p.cfg.Cache.RAM().Covered(p.cfg.Path, offset, skipEnd-1) {
					break
				}
				if p.cfg.UsesWarmup && p.cfg.Hash != "" {
					p.bridge.completeHead(p.cfg.Path, p.cfg.Hash, p.cfg.FileID)
				}
				offset = skipEnd
				p.downloadOff.Store(offset)
			}
			if offset >= end {
				continue
			}
		}

		if step.scanPause > 0 {
			if metrics != nil {
				metrics.CountThrottle()
			}
			p.sleep(ctx, step.scanPause)
		}

		p.downloadOff.Store(offset)

		flightNotify := func() {}
		flightDone := func() {}
		if p.cfg.Manager != nil && p.cfg.Manager.flights != nil {
			flightNotify, flightDone = p.cfg.Manager.flights.registerRange(p.cfg.Path, offset, end)
		}

		var bufPtr *[]byte
		bufNeed := int(pumpFillMaxStep)
		if p.cfg.Manager != nil {
			bp := p.cfg.Manager.bufPool.Get().(*[]byte)
			if len(*bp) < bufNeed {
				p.cfg.Manager.bufPool.Put(bp)
				newBuf := make([]byte, bufNeed)
				bufPtr = &newBuf
			} else {
				bufPtr = bp
			}
		} else {
			newBuf := make([]byte, bufNeed)
			bufPtr = &newBuf
		}
		putBuf := func() {
			if p.cfg.Manager != nil && bufPtr != nil && len(*bufPtr) >= policy.DefaultChunkSize {
				p.cfg.Manager.bufPool.Put(bufPtr)
			}
			bufPtr = nil
		}

		stepSize := pumpFillFirstStep
		chunkReadBytes := 0
		var chunkReadDur time.Duration
		substep := 0
		aborted := false

		for offset < end {
			if substep > 0 {
				if ctx.Err() != nil {
					flightDone()
					putBuf()
					return
				}
				if p.seekTarget.Load() >= 0 || p.corruptRewind.Load() >= 0 || (p.cfg.IsStopped != nil && p.cfg.IsStopped()) {
					aborted = true
					break
				}
				stepEndPre := nextPumpSubstepEnd(offset, end, stepSize, p.pieceLen.Load(), p.fileOffset.Load())
				if p.cfg.Cache != nil && p.cfg.Cache.RAM() != nil && p.cfg.Cache.RAM().Covered(p.cfg.Path, offset, stepEndPre-1) {
					offset = stepEndPre
					p.downloadOff.Store(offset)
					if stepSize < pumpFillMaxStep {
						stepSize = pumpFillMaxStep
					}
					substep++
					continue
				}
			}

			stepEnd := nextPumpSubstepEnd(offset, end, stepSize, p.pieceLen.Load(), p.fileOffset.Load())
			reqLen := int(stepEnd - offset)
			if reqLen <= 0 {
				break
			}

			var corruptGenBefore uint64
			var warmGenBefore uint64
			if p.cfg.Cache != nil {
				corruptGenBefore = p.cfg.Cache.CorruptionGen()
				warmGenBefore = p.cfg.Cache.WarmGen(p.cfg.Hash)
			}

			verifiedBefore := p.isVerifiedStream()
			readStart := time.Now()
			p.inReadAt.Store(true)
			n, err := rd.ReadAt((*bufPtr)[:reqLen], offset)
			p.inReadAt.Store(false)
			stepDur := time.Since(readStart)
			p.interruptPending.Store(false)
			chunkReadBytes += n
			chunkReadDur += stepDur

			if ctx.Err() != nil {
				flightDone()
				putBuf()
				return
			}

			if err != nil {
				if policy.ClassifyPumpEOF(offset, int64(n), p.cfg.Size, err) {
					verified := verifiedBefore && p.isVerifiedStream()
					if !verified && p.cfg.Cache != nil && p.cfg.Cache.CorruptionGen() != corruptGenBefore {
						flightDone()
						putBuf()
						aborted = true
						break
					}
					if n > 0 {
						if p.cfg.Cache != nil {
							p.cfg.Cache.WriteThroughChecked(p.cfg.Path, p.cfg.Hash, p.cfg.FileID, offset, (*bufPtr)[:n], p.cfg.Size, p.cfg.UsesWarmup, verified, corruptGenBefore, warmGenBefore)
						}
						p.pumpedBytes.Add(int64(n))
						offset += int64(n)
						p.downloadOff.Store(offset)
						flightNotify()
					}
					flightDone()
					putBuf()
					reachedEOF = true
					return
				}

				flightDone()
				putBuf()
				if isSeekInterrupt(err) {
					if ctx.Err() != nil {
						return
					}
					p.invalidateAppliedControl()
					readFailures = 0
					p.sleep(ctx, 10*time.Millisecond)
					aborted = true
					break
				}
				if errors.Is(err, swarm.ErrTorrentGone) {
					p.invalidateAppliedControl()
					p.reacquireTorrent()
					p.sleep(ctx, 100*time.Millisecond)
					aborted = true
					break
				}

				readFailures++
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
					if metrics != nil {
						metrics.CountPumpPrematureEOF()
					}
				}
				if logger != nil {
					logger.Printf("[Pump] Read failed before the end of %s (off=%dMB): %v — the chunk is re-read from the same offset",
						base, offset>>20, err)
				}
				if p.refCount.Load() > 0 {
					p.lastActTime.Store(time.Now().UnixNano())
				}
				p.sleep(ctx, readFailureBackoff(readFailures))
				if readFailures >= maxPumpReadFailures {
					if metrics != nil {
						metrics.CountPumpFailed()
					}
					if logger != nil {
						logger.Printf("[Pump] Pump stopped for %s: %d consecutive read failures before the end of the file (off=%dMB): %v",
							base, readFailures, offset>>20, err)
					}
					return
				}
				aborted = true
				break
			}

			verified := verifiedBefore && p.isVerifiedStream()
			if n > 0 && !verified && p.cfg.Cache != nil && p.cfg.Cache.CorruptionGen() != corruptGenBefore {
				p.sleep(ctx, 10*time.Millisecond)
				aborted = true
				break
			}

			if n > 0 {
				if p.pieceLen.Load() == 0 {
					p.pieceProbeAt.Store(0)
				}
				if p.cfg.Cache != nil {
					p.cfg.Cache.WriteThroughChecked(p.cfg.Path, p.cfg.Hash, p.cfg.FileID, offset, (*bufPtr)[:n], p.cfg.Size, p.cfg.UsesWarmup, verified, corruptGenBefore, warmGenBefore)
				}
				p.pumpedBytes.Add(int64(n))
				readFailures = 0
				p.torrentGoneLogged.Store(false)
				offset += int64(n)
				p.downloadOff.Store(offset)
				p.lastActTime.Store(time.Now().UnixNano())
				flightNotify()
			}

			if n == 0 {
				p.torrentGoneLogged.Store(false)
				p.sleep(ctx, 100*time.Millisecond)
				aborted = true
				break
			}

			if stepSize < pumpFillMaxStep {
				stepSize = pumpFillMaxStep
			}
			substep++
		}

		flightDone()
		putBuf()
		if aborted {
			continue
		}

		if chunkReadBytes > 0 {
			newDiff := offset - step.leadBase
			if newDiff < 0 {
				newDiff = 0
			}
			if pace := l2BurstPace(chunkReadBytes, chunkReadDur, step.decision, newDiff, step.releaseLimit, step.isStarving); pace > 0 {
				p.sleep(ctx, pace)
			}
		}
	}
}
