package fuse

import (
	"path/filepath"
	"sync/atomic"
	"time"

	"strata/internal/policy"
	"strata/internal/stream"
)

type promoSnapshot struct {
	isConfirmed      bool
	pathTier         policy.SessionTier
	hasPlayer        bool
	playerOff        int64
	hasPlayerOff     bool
	cachedBehindPump bool
	tolerance        int64
	budget           int64
	tailCfg          policy.TailProbeConfig
}

// SessionTier returns the current session tier of this handle.
func (h *FileHandle) SessionTier() policy.SessionTier {
	return policy.SessionTier(h.tier.Load())
}

// PromoteToTier elevates the handle's SessionTier up to target monotonically.
func (h *FileHandle) PromoteToTier(target policy.SessionTier) {
	now := time.Now()
	nowNano := now.UnixNano()

	h.promoMu.Lock()
	promoted, targetTier, becamePlayer, logOff := h.promoteToTierLocked(target, nowNano)
	h.promoMu.Unlock()

	if promoted {
		h.applyPromotion(targetTier, becamePlayer, logOff, now)
	}
}

// PromoteToPlayer marks the handle as the player of its path.
func (h *FileHandle) PromoteToPlayer() {
	if h.isConfirmedPlayback() {
		h.PromoteToTier(policy.TierConfirmed)
		return
	}
	h.PromoteToTier(policy.TierInferredSteady)
}

func (h *FileHandle) isConfirmedPlayback() bool {
	if h.fsys == nil || h.fsys.cfg.Playback == nil {
		return false
	}
	ps, ok := h.fsys.cfg.Playback.Get(h.Path)
	return ok && ps.IsConfirmedPlayback()
}

func (h *FileHandle) hasOtherPlayer() bool {
	if h.fsys == nil {
		return false
	}
	if h.fsys.cfg.SessionManager != nil {
		return h.fsys.cfg.SessionManager.HasWatchingPlayer(h.Path)
	}
	hasPlayer := false
	h.fsys.RangeHandles(func(other *FileHandle) bool {
		if other != h && other.Path == h.Path && other.IsPlayer() {
			hasPlayer = true
			return false
		}
		return true
	})
	return hasPlayer
}

func (h *FileHandle) isRangeCached(off, readLen int64) bool {
	if h.fsys == nil || h.fsys.cfg.StreamCache == nil || off < 0 || readLen <= 0 {
		return false
	}
	end := off + readLen
	if h.Size > 0 && end > h.Size {
		end = h.Size
	}
	if end <= off {
		return false
	}
	if ram := h.fsys.cfg.StreamCache.RAM(); ram != nil && ram.Covered(h.Path, off, end-1) {
		return true
	}
	if h.UsesWarmup {
		if warm := h.fsys.cfg.StreamCache.Warm(); warm != nil {
			hash, fileID := h.hashSnapshot()
			if hash != "" && warm.GetAvailableRange(hash, fileID) >= end {
				return true
			}
		}
	}
	return false
}

func (h *FileHandle) recordReadAndPromote(off, readLen int64, isPathTail, isSteadyTail bool) {
	tpCfg := policy.DefaultTailProbeConfig
	var (
		isConfirmed      bool
		pathTier         = policy.TierProbe
		hasPlayer        bool
		playerOff        int64
		hasPlayerOff     bool
		cachedBehindPump bool
		tolerance        int64
		budget           int64
	)

	if h.fsys != nil {
		tolerance = h.fsys.cfg.SequentialTolerance
		budget = h.fsys.ReadAheadBudget()
		if h.fsys.cfg.SessionManager != nil {
			tpCfg = h.fsys.cfg.SessionManager.TailProbeConfig()
		}
		if !isPathTail && h.SessionTier() < policy.TierConfirmed {
			isConfirmed = h.isConfirmedPlayback()
			if h.fsys.cfg.SessionManager != nil {
				pathTier = h.fsys.cfg.SessionManager.SessionTier(h.Path)
				playerOff, hasPlayerOff = h.fsys.cfg.SessionManager.PlayerOffset(h.Path)
				if h.SessionTier() == policy.TierProbe {
					if p := h.fsys.cfg.SessionManager.Get(h.Path); p != nil {
						pumpOff := p.EffectiveOffset()
						effBudget := budget
						if b := h.fsys.cfg.SessionManager.ReadAheadBudget(); b > 0 {
							effBudget = b
						}
						if effBudget <= 0 {
							effBudget = policy.DefaultReadAheadBudget
						}
						if pumpOff >= 0 && pumpOff > off+effBudget {
							cachedBehindPump = h.isRangeCached(off, readLen)
						}
					}
				}
			}
			hasPlayer = h.hasOtherPlayer()
		}
	}
	tailZone := tpCfg.Zone(h.Size)

	now := time.Now()
	nowNano := now.UnixNano()

	h.promoMu.Lock()
	prevOff := atomic.LoadInt64(&h.LastOff)
	effectiveTail := isSteadyTail
	if !isPathTail {
		h.tailSeqStart = 0
		h.tailSeqEnd = 0
		h.tailPlaying.Store(false)
		atomic.StoreInt64(&h.LastOff, off)
	} else if !h.isPlayer.Load() {
		if isSteadyTail {
			h.tailPlaying.Store(false)
			effectiveTail = true
		} else {
			if h.tailSeqEnd > 0 && off >= h.tailSeqEnd-64<<10 && off <= h.tailSeqEnd+512<<10 {
				if off+readLen > h.tailSeqEnd {
					h.tailSeqEnd = off + readLen
				}
			} else {
				h.tailSeqStart = off
				h.tailSeqEnd = off + readLen
			}
			if h.tailSeqEnd-h.tailSeqStart >= policy.TailPlaybackConfirmBytes {
				h.tailPlaying.Store(true)
				atomic.StoreInt64(&h.LastOff, off)
				effectiveTail = false
			} else {
				h.tailPlaying.Store(false)
				effectiveTail = true
			}
		}
	} else {
		zoneForAdvance := tailZone
		if !isSteadyTail {
			zoneForAdvance = tpCfg.StartupZone(h.Size)
		}
		if isPlayerTailAdvance(prevOff, off, h.Size, zoneForAdvance) ||
			(h.tailPlaying.Load() && prevOff > 0 && off >= prevOff-64<<10 && off <= prevOff+4<<20) {
			h.tailPlaying.Store(true)
			h.tailSeqStart = off
			h.tailSeqEnd = off + readLen
			atomic.StoreInt64(&h.LastOff, off)
		} else if h.tailSeqEnd > 0 && off >= h.tailSeqEnd-64<<10 && off <= h.tailSeqEnd+512<<10 {
			if off+readLen > h.tailSeqEnd {
				h.tailSeqEnd = off + readLen
			}
			if h.tailSeqEnd-h.tailSeqStart >= policy.TailPlaybackConfirmBytes {
				h.tailPlaying.Store(true)
				atomic.StoreInt64(&h.LastOff, off)
			}
		} else {
			h.tailSeqStart = off
			h.tailSeqEnd = off + readLen
			h.tailPlaying.Store(false)
		}
		effectiveTail = !h.tailPlaying.Load()
	}
	h.lastActivityNano.Store(nowNano)

	promoted, targetTier, becamePlayer, logOff := h.updatePlayerRoleLocked(prevOff, off, readLen, effectiveTail, nowNano, promoSnapshot{
		isConfirmed:      isConfirmed,
		pathTier:         pathTier,
		hasPlayer:        hasPlayer,
		playerOff:        playerOff,
		hasPlayerOff:     hasPlayerOff,
		cachedBehindPump: cachedBehindPump,
		tolerance:        tolerance,
		budget:           budget,
		tailCfg:          tpCfg,
	})
	h.promoMu.Unlock()

	if promoted {
		h.applyPromotion(targetTier, becamePlayer, logOff, now)
	}
}

func (h *FileHandle) promoteToTierLocked(target policy.SessionTier, nowNano int64) (promoted bool, targetTier policy.SessionTier, becamePlayer bool, logOff int64) {
	cur := policy.SessionTier(h.tier.Load())
	if cur >= target {
		return false, cur, false, 0
	}
	if target == policy.TierInferredWarm {
		if h.warmAtNano == 0 {
			h.warmAtNano = nowNano
		}
		if h.lastBucketNano == 0 {
			h.lastBucketNano = nowNano
		}
	}
	h.tier.Store(int32(target))
	if target >= policy.TierInferredWarm {
		becamePlayer = h.isPlayer.CompareAndSwap(false, true)
	}
	return true, target, becamePlayer, atomic.LoadInt64(&h.LastOff)
}

func (h *FileHandle) applyPromotion(target policy.SessionTier, becamePlayer bool, logOff int64, now time.Time) {
	if target < policy.TierInferredWarm {
		return
	}
	if h.fsys != nil && h.fsys.stdLogger != nil {
		if becamePlayer {
			h.fsys.stdLogger.Printf("[Player] %s promoted to %s at %dMB",
				filepath.Base(h.Path), target.String(), logOff>>20)
		} else {
			h.fsys.stdLogger.Printf("[Player] %s tier upgraded to %s at %dMB",
				filepath.Base(h.Path), target.String(), logOff>>20)
		}
	}

	hash, fileID := h.hashSnapshot()
	if h.fsys != nil && h.fsys.cfg.SessionManager != nil {
		h.fsys.cfg.SessionManager.OnHandlePromoted(stream.PromotionEvent{
			Path:         h.Path,
			Hash:         hash,
			ImdbID:       h.ImdbID,
			FileID:       fileID,
			Size:         h.Size,
			OpenedAt:     now,
			Tier:         target,
			BecamePlayer: becamePlayer,
		})
	} else if becamePlayer && h.fsys != nil {
		if h.fsys.cfg.StreamCache != nil && h.fsys.cfg.StreamCache.RAM() != nil {
			h.fsys.cfg.StreamCache.RAM().RegisterPlayer(h.Path)
		}
		if h.fsys.cfg.Playback != nil {
			h.fsys.cfg.Playback.GetOrCreate(h.Path).ActivatePlayer(hash, fileID, h.Size, h.ImdbID, now)
		}
	}

	h.activateStream()
}

func (h *FileHandle) tryPromoteWarmToSteadyLocked(readLen, nowNano int64) (bool, policy.SessionTier, bool, int64) {
	h.postWarmBytes += readLen
	pwBytes := h.postWarmBytes
	if h.lastBucketNano == 0 {
		h.lastBucketNano = nowNano
	} else if nowNano > h.lastBucketNano && time.Duration(nowNano-h.lastBucketNano) >= policy.SteadyBucketWindow {
		h.lastBucketNano = nowNano
		h.postWarmBuckets++
	}
	if h.warmAtNano == 0 {
		h.warmAtNano = nowNano
	} else if nowNano > h.warmAtNano {
		warmElapsed := time.Duration(nowNano - h.warmAtNano)
		if warmElapsed >= policy.SteadyMinWarmDuration && pwBytes >= policy.SteadyMinBytes && h.postWarmBuckets >= policy.SteadyMinBuckets {
			sustainedRate := float64(pwBytes) / warmElapsed.Seconds()
			bulkLimit := policy.BulkRateThreshold(h.Size)
			if bulkLimit <= 0 || sustainedRate <= bulkLimit {
				return h.promoteToTierLocked(policy.TierInferredSteady, nowNano)
			}
		}
	}
	return false, 0, false, 0
}

func (h *FileHandle) resetSeqCountersLocked(curTier policy.SessionTier, nowNano int64) {
	h.seqBytes = 0
	h.seqAdvances = 0
	h.seqStartNano = 0
	if curTier == policy.TierInferredWarm {
		h.postWarmBytes = 0
		h.postWarmBuckets = 0
		h.warmAtNano = nowNano
		h.lastBucketNano = nowNano
	}
}

func (h *FileHandle) updatePlayerRoleLocked(prevOff, off, readLen int64, isTail bool, nowNano int64, snap promoSnapshot) (bool, policy.SessionTier, bool, int64) {
	if isTail {
		return false, 0, false, 0
	}
	curTier := policy.SessionTier(h.tier.Load())
	if curTier >= policy.TierConfirmed {
		return false, 0, false, 0
	}

	if curTier >= policy.TierInferredWarm && snap.isConfirmed {
		return h.promoteToTierLocked(policy.TierConfirmed, nowNano)
	}

	if curTier == policy.TierProbe && snap.hasPlayer {
		return false, 0, false, 0
	}

	// Rule 2: a new handle behind the current player position.
	// Rule 3: a real seek on the same handle during active playback.
	if curTier == policy.TierProbe && !snap.cachedBehindPump && (snap.isConfirmed || snap.pathTier >= policy.TierInferredWarm) {
		targetTier := snap.pathTier
		if snap.isConfirmed {
			targetTier = policy.TierConfirmed
		}

		// Rule 2: a new handle behind the current player position.
		if prevOff <= 0 && off > policy.PlayerMinOffset && snap.hasPlayerOff {
			if off < snap.playerOff && snap.playerOff-off > snap.budget {
				return h.promoteToTierLocked(targetTier, nowNano)
			}
		}

		// Rule 3: a real seek on the same handle during active playback.
		if prevOff > 0 && policy.ClassifySeek(prevOff, off, snap.budget) != policy.SeekNone {
			return h.promoteToTierLocked(targetTier, nowNano)
		}
	}

	// Rule 1: the streaming proof.
	if policy.AdvanceProvesStreaming(prevOff, off, readLen, h.Size, snap.tolerance, snap.tailCfg) {
		if h.seqStartNano == 0 {
			h.seqStartNano = nowNano
		}
		h.seqAdvances++
		h.seqBytes += readLen
		advances := h.seqAdvances
		bytes := h.seqBytes

		if curTier == policy.TierProbe {
			if snap.cachedBehindPump {
				return false, 0, false, 0
			}
			if snap.isConfirmed && !snap.hasPlayer {
				if advances >= stream.PrimaryProofReads || bytes >= policy.PlayerMinOffset {
					return h.promoteToTierLocked(policy.TierConfirmed, nowNano)
				}
			} else if !snap.hasPlayer && snap.pathTier >= policy.TierInferredWarm {
				if advances >= stream.PrimaryProofReads && (off >= policy.PlayerMinOffset || bytes >= policy.PlayerMinOffset) {
					return h.promoteToTierLocked(snap.pathTier, nowNano)
				}
			} else {
				elapsed := time.Duration(0)
				if h.seqStartNano > 0 && nowNano > h.seqStartNano {
					elapsed = time.Duration(nowNano - h.seqStartNano)
				}
				if bytes >= policy.WarmMinBytes && advances >= stream.PrimaryProofReads && elapsed >= policy.WarmMinDuration {
					return h.promoteToTierLocked(policy.TierInferredWarm, nowNano)
				}
			}
		} else if curTier == policy.TierInferredWarm {
			return h.tryPromoteWarmToSteadyLocked(readLen, nowNano)
		}
		return false, 0, false, 0
	}

	if prevOff < 0 {
		return false, 0, false, 0
	}

	tolerance := snap.tolerance
	if tolerance <= 0 {
		tolerance = 512 * 1024
	}
	window := readLen + tolerance
	diff := off - prevOff
	if diff > window || diff < -window {
		h.resetSeqCountersLocked(curTier, nowNano)
	}
	return false, 0, false, 0
}
