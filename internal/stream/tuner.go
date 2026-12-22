package stream

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"strata/internal/policy"
	"strata/internal/swarm"
	"strata/pkg/logging"
)

const (
	tunerSampleInterval           = 5 * time.Second
	discoveryPostSuppressCooldown = 30 * time.Second
	maxFailureShown               = 5
	maxFailureChars               = 120
)

// Tuner manages discovery boost and announce tracking without mutable globals.
type Tuner struct {
	eng                *swarm.Engine
	mgr                *Manager
	lastAnnounceAt     time.Time
	lastAnnounceHash   string
	lastSuppressedAt   time.Time
	lastSuppressedHash string
	logger             *logging.Logger
	wg                 sync.WaitGroup
	cancel             context.CancelFunc
	mu                 sync.Mutex
}

// NewTuner constructs a new Tuner instance.
func NewTuner(eng *swarm.Engine, mgr *Manager, logger *logging.Logger) *Tuner {
	if logger == nil {
		logger = logging.New("Tuner")
	}
	return &Tuner{
		eng:    eng,
		mgr:    mgr,
		logger: logger,
	}
}

// Start launches the discovery boost loop with a child context.
func (t *Tuner) Start(ctx context.Context) {
	t.mu.Lock()
	if t.cancel != nil {
		t.cancel()
	}
	runCtx, cancel := context.WithCancel(ctx)
	t.cancel = cancel
	t.wg.Add(1)
	t.mu.Unlock()

	go func() {
		defer t.wg.Done()
		if t.logger != nil {
			t.logger.Printf("Discovery boost starting... (Stats: 5s)")
		}
		ticker := time.NewTicker(tunerSampleInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				t.runCycle()
			case <-runCtx.Done():
				return
			}
		}
	}()
}

// Stop terminates the discovery boost loop and waits for completion.
func (t *Tuner) Stop() {
	t.mu.Lock()
	if t.cancel != nil {
		t.cancel()
		t.cancel = nil
	}
	t.mu.Unlock()
	t.wg.Wait()
}

func (t *Tuner) runCycle() {
	if t.eng == nil {
		return
	}
	active := pickActiveTorrent(t.eng.ListActiveTorrents())
	if active == nil || active.Underlying() == nil {
		return
	}

	st := active.StatHighFreq()
	size := active.SizeBytes()
	fileSizeGB := float64(size) / (1024 * 1024 * 1024)
	speedMBs := st.DownloadSpeed / (1024 * 1024)

	private := false
	if info := active.Info(); info != nil && info.Private != nil {
		private = *info.Private
	}

	hash := active.Hash().HexString()
	var isPaused bool
	var eofReached bool
	var swarmBraking bool

	if t.eng.IsSwarmBraking(hash) {
		swarmBraking = true
	}

	if active.Underlying() != nil {
		missing := active.BytesMissing()
		if missing == 0 || (size > 0 && missing <= policy.MinRemainingForBoost) {
			eofReached = true
		}
	}

	if t.mgr != nil && t.mgr.Playback() != nil {
		reg := t.mgr.Playback()
		if ps := reg.FindActiveByHash(hash); ps != nil && !ps.GetStopped() {
			isPaused = ps.IsPausedState()
			if ps.ReachedEOF() {
				eofReached = true
			}
			fileID := ps.GetFileID()

			fileSize := ps.GetSize()
			if fileSize <= 0 {
				fileSize = size
			}

			if fComp, fLen, ok := active.FileCompletion(fileID); ok && fLen > 0 {
				fileSize = fLen
				if fComp >= fLen || fLen-fComp <= policy.MinRemainingForBoost || float64(fComp)/float64(fLen) >= policy.MaxProgressRatioBoost {
					eofReached = true
				}
			}

			if ps.Path != "" {
				p := t.mgr.Get(ps.Path)
				if p == nil || p.ReachedEOF() {
					eofReached = true
				} else {
					if p.IsSwarmBraking() {
						swarmBraking = true
					}
					pumpOff := p.CurrentOffset()
					if fileSize > 0 && pumpOff > 0 && (fileSize-pumpOff <= policy.MinRemainingForBoost || float64(pumpOff)/float64(fileSize) >= policy.MaxProgressRatioBoost) {
						eofReached = true
					}
				}
			} else {
				eofReached = true
			}
		} else {
			eofReached = true
		}
	} else {
		eofReached = true
	}

	suppressed := active.IsBackpressure() || swarmBraking || isPaused
	t.mu.Lock()
	if hash != t.lastSuppressedHash {
		t.lastSuppressedHash = hash
		t.lastSuppressedAt = time.Time{}
	}
	if suppressed {
		t.lastSuppressedAt = time.Now()
		t.mu.Unlock()
		return
	}
	if !t.lastSuppressedAt.IsZero() && time.Since(t.lastSuppressedAt) < discoveryPostSuppressCooldown {
		t.mu.Unlock()
		return
	}
	t.mu.Unlock()

	if !policy.ShouldBoostDiscovery(st.ConnectedSeeders, speedMBs, st.LoadedSize, size, private, active.IsPriority(), active.IsBackpressure() || swarmBraking, isPaused, eofReached) {
		return
	}

	t.mu.Lock()
	if hash != t.lastAnnounceHash {
		t.lastAnnounceHash = hash
		t.lastAnnounceAt = time.Time{}
	}

	now := time.Now()
	if !policy.AnnounceDue(now, t.lastAnnounceAt) {
		t.mu.Unlock()
		return
	}
	t.lastAnnounceAt = now
	t.mu.Unlock()

	active.AnnounceTracked(func(peers, errs, total int, failures []string) {
		if t.logger != nil {
			t.logger.Printf("[DiscoveryBoost] announce completed unique_peers=%d errs=%d total=%d failures=%s",
				peers, errs, total, summarizeFailures(failures))
		}
	})
	if t.logger != nil {
		t.logger.Printf("[DiscoveryBoost] weak swarm (active=%d seeds=%d utp=%d speed=%.1fMB/s threshold=%.1fMB/s) -> tracker re-announce triggered",
			st.ActivePeers, st.ConnectedSeeders, st.UTPPeers, speedMBs, fileSizeGB*policy.WeakSwarmRatio)
	}
}

func pickActiveTorrent(active []*swarm.Torrent) *swarm.Torrent {
	if len(active) == 0 {
		return nil
	}
	if len(active) > 1 {
		var priority []*swarm.Torrent
		for _, t := range active {
			if t.IsPriority() {
				priority = append(priority, t)
			}
		}
		if len(priority) != 1 {
			return nil
		}
		active = priority
	}
	for _, t := range active {
		if t.Underlying() != nil {
			return t
		}
	}
	return nil
}

func summarizeFailures(failures []string) string {
	if len(failures) == 0 {
		return ""
	}
	shown := failures
	suffix := ""
	if len(shown) > maxFailureShown {
		suffix = fmt.Sprintf("; (+%d more)", len(shown)-maxFailureShown)
		shown = shown[:maxFailureShown]
	}
	parts := make([]string, 0, len(shown))
	for _, f := range shown {
		if len(f) > maxFailureChars {
			f = f[:maxFailureChars-3] + "..."
		}
		parts = append(parts, f)
	}
	return strings.Join(parts, "; ") + suffix
}
