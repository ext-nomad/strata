package stream

import (
	"math"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"strata/internal/metadb"
	"strata/internal/policy"
	"strata/pkg/logging"
)

const (
	inferredPauseThreshold = 40 * time.Second
	rateUpdateInterval     = 3 * time.Second
	rateTau                = 15 * time.Second
	rateTauUp              = 5 * time.Second
	baseDrainRateLimit     = 3.0 * 1024 * 1024  // 3 MB/s cap for cold start and single-window bursts
	minCycleDrainRate      = 256 * 1024         // 256 KB/s floor for sustained cycleCap
	maxDrainRateLimit      = 25.0 * 1024 * 1024 // 25 MB/s (200 Mbps) sanity ceiling
	seekJumpThreshold      = int64(8 << 20)     // 8 MiB discontinuity resets the rate window
	cycleRateMinWindow     = 30 * time.Second   // minimum window before cycleRate is considered valid
	cycleRateRollWindow    = 240 * time.Second  // sliding window fold (4 min -> 2 min) to adapt to bitrate changes
	cycleRateHeadroomMult  = 1.5                // 1.5x headroom so the buffer fills ahead of the next player burst
)

// PlaybackState tracks playback status, metadata, and EWMA drain rate for an active file.
type PlaybackState struct {
	Path           string    `json:"path"`
	Hash           string    `json:"hash"`
	FileID         int       `json:"file_id"`
	Size           int64     `json:"size"`
	ReadCount      int64     `json:"read_count"`
	LastSeekOff    int64     `json:"last_seek_off"`
	LastReadAt     time.Time `json:"last_read_at"`
	OpenedAt       time.Time `json:"opened_at"`
	ConfirmedAt    time.Time `json:"confirmed_at"`
	IsPaused       bool      `json:"is_paused"`
	InferredPaused bool      `json:"inferred_paused"`
	IsStopped      bool      `json:"is_stopped"`
	IsHealthy      bool      `json:"is_healthy"`
	IsPlayer       bool      `json:"is_player"`
	ImdbID         string    `json:"imdb_id"`
	DrainRateEWMA  float64   `json:"drain_rate_ewma"`

	accumBytes      int64
	lastRateUpdate  time.Time
	prevInstantRate float64
	cycleStart      time.Time
	cycleBytes      int64
	lastResumedAt   time.Time

	mu  sync.RWMutex
	reg *Registry
}

// SetHealthy updates the healthy status of this playback stream.
func (ps *PlaybackState) SetHealthy(healthy bool) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.IsHealthy = healthy
}

// SetPlayer sets whether this playback session is the player.
func (ps *PlaybackState) SetPlayer(player bool) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.IsPlayer = player
}

func (ps *PlaybackState) resetRateWindowLocked() {
	ps.accumBytes = 0
	ps.lastRateUpdate = time.Time{}
	ps.prevInstantRate = 0
}

func (ps *PlaybackState) resetCycleWindowLocked() {
	ps.cycleStart = time.Time{}
	ps.cycleBytes = 0
}

// SetPaused sets the pause state explicitly.
func (ps *PlaybackState) SetPaused(paused bool) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.IsPaused && !paused {
		ps.resetRateWindowLocked()
		ps.resetCycleWindowLocked()
		ps.lastResumedAt = time.Now()
	}
	ps.IsPaused = paused
}

// LastResumedAt returns the timestamp of the most recent pause-to-resume transition.
func (ps *PlaybackState) LastResumedAt() time.Time {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return ps.lastResumedAt
}

// GetPaused reports whether playback is explicitly paused.
func (ps *PlaybackState) GetPaused() bool {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return ps.IsPaused
}

// IsConfirmedPaused reports whether playback is explicitly paused via confirmed webhook.
func (ps *PlaybackState) IsConfirmedPaused() bool {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return ps.IsPaused && !ps.ConfirmedAt.IsZero()
}

// IsPausedState reports whether the stream is either confirmed paused or inferred paused.
func (ps *PlaybackState) IsPausedState() bool {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return ps.IsPaused || ps.InferredPaused
}

// ReachedEOF reports whether playback read offset has reached or exceeded file size.
func (ps *PlaybackState) ReachedEOF() bool {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return ps.Size > 0 && ps.LastSeekOff >= ps.Size
}

// GetHash returns the torrent infohash for this stream under read lock.
func (ps *PlaybackState) GetHash() string {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return ps.Hash
}

// GetFileID returns the file ID within the torrent for this stream.
func (ps *PlaybackState) GetFileID() int {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return ps.FileID
}

// GetSize returns the file size in bytes for this stream under read lock.
func (ps *PlaybackState) GetSize() int64 {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return ps.Size
}

// GetStopped reports whether playback has been stopped.
func (ps *PlaybackState) GetStopped() bool {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return ps.IsStopped
}

// SetStopped sets the stopped state explicitly.
func (ps *PlaybackState) SetStopped(stopped bool) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.IsStopped = stopped
}

func (ps *PlaybackState) resetSessionLocked() {
	ps.IsStopped = false
	ps.ConfirmedAt = time.Time{}
	ps.IsPaused = false
	ps.InferredPaused = false
	ps.DrainRateEWMA = 0
	ps.resetRateWindowLocked()
	ps.resetCycleWindowLocked()
	ps.lastResumedAt = time.Time{}
	ps.IsPlayer = false
}

// ResetSession resets the session flags when a new playback starts for this file.
func (ps *PlaybackState) ResetSession() {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.resetSessionLocked()
}

// ActivatePlayer updates the playback metadata and promotes this stream to player atomically.
func (ps *PlaybackState) ActivatePlayer(hash string, fileID int, size int64, imdbID string, openedAt time.Time) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.Hash = hash
	ps.FileID = fileID
	ps.Size = size
	ps.ImdbID = imdbID
	ps.OpenedAt = openedAt
	if ps.IsStopped {
		ps.resetSessionLocked()
	}
	ps.IsPlayer = true
	ps.IsHealthy = true
}

// IsInferredPause reports whether playback appears paused based on read inactivity.
// If a webhook has confirmed the session (!ConfirmedAt.IsZero()), heuristic inference is disabled.
func (ps *PlaybackState) IsInferredPause(hasBufferedLead bool) bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()

	if ps.IsStopped {
		ps.InferredPaused = false
		return false
	}
	if ps.IsPaused {
		ps.InferredPaused = false
		return true
	}
	if !ps.ConfirmedAt.IsZero() {
		ps.InferredPaused = false
		return false
	}
	if !ps.IsHealthy && ps.ReadCount < 3 {
		return false
	}
	if ps.LastReadAt.IsZero() {
		return false
	}
	if !hasBufferedLead {
		if ps.InferredPaused {
			ps.InferredPaused = false
			ps.lastResumedAt = time.Now()
			if ps.reg != nil && ps.reg.logger != nil {
				ps.reg.logger.Printf("[Playback] RESUME for %s (inferred, buffer low)", ps.Path)
			}
		}
		return false
	}
	if time.Since(ps.LastReadAt) > inferredPauseThreshold {
		if !ps.InferredPaused {
			ps.InferredPaused = true
			if ps.reg != nil && ps.reg.onInferredPause != nil {
				ps.reg.onInferredPause()
			}
			if ps.reg != nil && ps.reg.logger != nil {
				ps.reg.logger.Printf("[Playback] PAUSE for %s (inferred)", ps.Path)
			}
		}
		return true
	}
	if ps.InferredPaused {
		ps.InferredPaused = false
		ps.lastResumedAt = time.Now()
		if ps.reg != nil && ps.reg.logger != nil {
			ps.reg.logger.Printf("[Playback] RESUME for %s (inferred)", ps.Path)
		}
	}
	return false
}

// GetOpenedAt returns when this session was first opened.
func (ps *PlaybackState) GetOpenedAt() time.Time {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return ps.OpenedAt
}

// GetImdbID returns the IMDb identifier for this media item.
func (ps *PlaybackState) GetImdbID() string {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return ps.ImdbID
}

// LastSignOfLife returns the most recent timestamp of activity.
func (ps *PlaybackState) LastSignOfLife() time.Time {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	if !ps.LastReadAt.IsZero() {
		return ps.LastReadAt
	}
	if !ps.ConfirmedAt.IsZero() {
		return ps.ConfirmedAt
	}
	return ps.OpenedAt
}

// GetStatus returns true if playback is healthy or active.
func (ps *PlaybackState) GetStatus() bool {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return ps.IsHealthy && !ps.IsStopped
}

// IsConfirmedPlayback reports whether the media server confirmed this playback.
func (ps *PlaybackState) IsConfirmedPlayback() bool {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return !ps.ConfirmedAt.IsZero() && !ps.IsStopped
}

// OnRead updates activity tracking when a read is performed.
func (ps *PlaybackState) OnRead(off int64, n int, isPlayer bool) {
	ps.onReadAt(time.Now(), off, n, isPlayer)
}

func (ps *PlaybackState) onReadAt(now time.Time, off int64, n int, isPlayer bool) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	prevReadAt := ps.LastReadAt
	wasPaused := ps.InferredPaused || ps.IsPaused

	ps.ReadCount++
	ps.LastReadAt = now

	if ps.ConfirmedAt.IsZero() && ps.InferredPaused {
		ps.InferredPaused = false
		ps.lastResumedAt = now
		if ps.reg != nil && ps.reg.logger != nil {
			ps.reg.logger.Printf("[Playback] RESUME for %s (inferred)", ps.Path)
		}
	}

	isTail := false
	if ps.reg != nil && ps.reg.isTailProbe != nil {
		isTail = ps.reg.isTailProbe(off, ps.Size)
	} else {
		isTail = policy.IsTailProbe(off, ps.Size)
	}

	if isPlayer && off >= 0 && !isTail {
		prevOff := ps.LastSeekOff
		ps.LastSeekOff = off
		if n > 0 {
			seekJump := !prevReadAt.IsZero() && (off-prevOff > seekJumpThreshold || prevOff-off > seekJumpThreshold)
			longIdle := !prevReadAt.IsZero() && now.Sub(prevReadAt) > inferredPauseThreshold
			if wasPaused || seekJump {
				ps.lastRateUpdate = now
				ps.accumBytes = 0
				ps.prevInstantRate = 0
				ps.cycleStart = now
				ps.cycleBytes = 0
				return
			}

			if ps.cycleStart.IsZero() {
				ps.cycleStart = now
				ps.cycleBytes = 0
			}
			var cycleCap float64
			if cycleElapsed := now.Sub(ps.cycleStart).Seconds(); cycleElapsed >= cycleRateMinWindow.Seconds() && ps.cycleBytes > 0 {
				cycleRate := float64(ps.cycleBytes) / cycleElapsed
				cycleCap = min(maxDrainRateLimit, max(minCycleDrainRate, cycleRate*cycleRateHeadroomMult))
			}
			ps.cycleBytes += int64(n)
			if now.Sub(ps.cycleStart) >= cycleRateRollWindow {
				halfDur := now.Sub(ps.cycleStart) / 2
				ps.cycleBytes /= 2
				ps.cycleStart = now.Add(-halfDur)
			}

			if ps.lastRateUpdate.IsZero() || longIdle {
				if longIdle && cycleCap > 0 && (ps.DrainRateEWMA <= 0 || ps.DrainRateEWMA > cycleCap) {
					ps.DrainRateEWMA = cycleCap
				}
				ps.lastRateUpdate = now
				ps.accumBytes = 0
				ps.prevInstantRate = 0
				return
			}

			intervalSec := rateUpdateInterval.Seconds()
			ps.accumBytes += int64(n)
			if dt := now.Sub(ps.lastRateUpdate).Seconds(); dt >= intervalSec {
				rawRate := float64(ps.accumBytes) / dt
				if rawRate > maxDrainRateLimit {
					rawRate = maxDrainRateLimit
				}
				sustainedRate := 0.0
				if ps.prevInstantRate > 0 {
					sustainedRate = min(ps.prevInstantRate, rawRate)
				}
				ps.prevInstantRate = rawRate

				instantRate := rawRate
				if ps.DrainRateEWMA <= 0 {
					if instantRate > baseDrainRateLimit {
						instantRate = baseDrainRateLimit
					}
				} else {
					maxAllowed := max(baseDrainRateLimit, ps.DrainRateEWMA*1.5, sustainedRate)
					if maxAllowed > maxDrainRateLimit {
						maxAllowed = maxDrainRateLimit
					}
					if instantRate > maxAllowed {
						instantRate = maxAllowed
					}
				}
				if cycleCap > 0 && instantRate > cycleCap {
					instantRate = cycleCap
				}

				tau := rateTau.Seconds()
				if ps.DrainRateEWMA > 0 && sustainedRate > ps.DrainRateEWMA {
					tau = rateTauUp.Seconds()
				}
				alpha := 1.0 - math.Exp(-dt/tau)
				if ps.DrainRateEWMA <= 0 {
					ps.DrainRateEWMA = instantRate
				} else {
					ps.DrainRateEWMA = alpha*instantRate + (1.0-alpha)*ps.DrainRateEWMA
				}
				ps.accumBytes = 0
				ps.lastRateUpdate = now
			}
		}
	}
}

// DrainRate returns the EWMA-smoothed consumption rate in bytes per second.
func (ps *PlaybackState) DrainRate() float64 {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	if ps.DrainRateEWMA > 0 {
		return ps.DrainRateEWMA
	}
	if !ps.lastRateUpdate.IsZero() && ps.accumBytes > 0 {
		now := ps.LastReadAt
		if time.Since(ps.LastReadAt) > 500*time.Millisecond {
			now = time.Now()
		}
		dt := now.Sub(ps.lastRateUpdate).Seconds()
		if (dt >= 0.050 || ps.accumBytes >= 256*1024) && dt > 0.001 {
			instantRate := float64(ps.accumBytes) / dt
			if instantRate > baseDrainRateLimit {
				instantRate = baseDrainRateLimit
			}
			return instantRate
		}
	}
	return 0
}

// SetResumeOffset persists the resume position of a playback.
func (ps *PlaybackState) SetResumeOffset(off int64) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	isTail := false
	if ps.reg != nil && ps.reg.isTailProbe != nil {
		isTail = ps.reg.isTailProbe(off, ps.Size)
	} else {
		isTail = policy.IsTailProbe(off, ps.Size)
	}
	if off < 0 || isTail {
		return
	}
	ps.LastSeekOff = off
}

// ExactMatchEntry represents an active stream entry used for matching.
type ExactMatchEntry struct {
	Path  string
	State *PlaybackState
}

// RegistryOption configures a Registry.
type RegistryOption func(*Registry)

// WithTailProbeFunc configures the tail probe checker for the Registry.
func WithTailProbeFunc(fn func(off, size int64) bool) RegistryOption {
	return func(r *Registry) {
		r.isTailProbe = fn
	}
}

// WithInferredPauseCallback configures the callback invoked on inferred pause detection.
func WithInferredPauseCallback(fn func()) RegistryOption {
	return func(r *Registry) {
		r.onInferredPause = fn
	}
}

// WithLogger configures the logger for the Registry.
func WithLogger(l *logging.Logger) RegistryOption {
	return func(r *Registry) {
		r.logger = l
	}
}

// Registry manages active playback states.
type Registry struct {
	mu              sync.RWMutex
	states          map[string]*PlaybackState
	isTailProbe     func(off, size int64) bool
	onInferredPause func()
	logger          *logging.Logger
}

// NewRegistry creates a new playback registry.
func NewRegistry(opts ...RegistryOption) *Registry {
	r := &Registry{
		states:      make(map[string]*PlaybackState),
		isTailProbe: policy.IsTailProbe,
		logger:      logging.New("Playback"),
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// Get retrieves the playback state for a given path.
func (r *Registry) Get(path string) (*PlaybackState, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ps, ok := r.states[path]
	return ps, ok
}

// FindByHash returns the playback state matching hash, if any.
func (r *Registry) FindByHash(hash string) *PlaybackState {
	if r == nil || hash == "" {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, ps := range r.states {
		if strings.EqualFold(ps.GetHash(), hash) {
			return ps
		}
	}
	return nil
}

// FindActiveByHash returns the highest-priority non-stopped playback state matching hash.
func (r *Registry) FindActiveByHash(hash string) *PlaybackState {
	if r == nil || hash == "" {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()

	var (
		best          *PlaybackState
		bestConfirmed bool
		bestIsPlayer  bool
		bestLife      time.Time
	)
	for _, ps := range r.states {
		if ps == nil || !strings.EqualFold(ps.GetHash(), hash) || ps.GetStopped() {
			continue
		}
		confirmed := ps.IsConfirmedPlayback()
		ps.mu.RLock()
		isPlayer := ps.IsPlayer
		ps.mu.RUnlock()
		life := ps.LastSignOfLife()

		better := false
		if best == nil {
			better = true
		} else if confirmed != bestConfirmed {
			better = confirmed
		} else if isPlayer != bestIsPlayer {
			better = isPlayer
		} else if !life.Equal(bestLife) {
			better = life.After(bestLife)
		} else {
			better = ps.Path < best.Path
		}
		if better {
			best = ps
			bestConfirmed = confirmed
			bestIsPlayer = isPlayer
			bestLife = life
		}
	}
	return best
}

// GetOrCreate retrieves or creates a new playback state for the given path.
func (r *Registry) GetOrCreate(path string) *PlaybackState {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ps, ok := r.states[path]; ok {
		return ps
	}
	ps := &PlaybackState{
		Path:        path,
		OpenedAt:    time.Now(),
		IsHealthy:   true,
		IsStopped:   false,
		ConfirmedAt: time.Time{},
		IsPlayer:    false,
		reg:         r,
	}
	r.states[path] = ps
	return ps
}

// Store sets the playback state for a given path.
func (r *Registry) Store(path string, ps *PlaybackState) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ps != nil {
		ps.reg = r
	}
	r.states[path] = ps
}

// Delete removes a playback state.
func (r *Registry) Delete(path string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.states, path)
}

// Range iterates over all active playback states.
func (r *Registry) Range(fn func(path string, ps *PlaybackState) bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for p, s := range r.states {
		if !fn(p, s) {
			break
		}
	}
}

// HasActivePlayback reports whether any playback session is currently healthy.
func (r *Registry) HasActivePlayback() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, ps := range r.states {
		ps.mu.RLock()
		active := ps.IsHealthy && !ps.IsStopped
		ps.mu.RUnlock()
		if active {
			return true
		}
	}
	return false
}

// SnapshotEntries returns a snapshot of entries for search and matching.
func (r *Registry) SnapshotEntries() []ExactMatchEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	entries := make([]ExactMatchEntry, 0, len(r.states))
	for p, s := range r.states {
		entries = append(entries, ExactMatchEntry{
			Path:  p,
			State: s,
		})
	}
	return entries
}

// SaveStateToDB persists a PlaybackState to the database.
func (r *Registry) SaveStateToDB(db *metadb.DB, ps *PlaybackState) {
	if db == nil || ps == nil {
		return
	}
	ps.mu.RLock()
	rec := &metadb.PlaybackRecord{
		Path:        ps.Path,
		Hash:        ps.Hash,
		ImdbID:      ps.ImdbID,
		OpenedAt:    ps.OpenedAt,
		ConfirmedAt: ps.ConfirmedAt,
		IsHealthy:   ps.IsHealthy,
		IsStopped:   ps.IsStopped,
		LastReadAt:  ps.LastReadAt,
		ReadCount:   ps.ReadCount,
		LastSeekOff: ps.LastSeekOff,
	}
	ps.mu.RUnlock()

	if err := db.SavePlaybackState(rec); err != nil {
		if r.logger != nil {
			r.logger.Printf("Failed to persist playback state for %s: %v", filepath.Base(rec.Path), err)
		}
	}
}

// SaveAllToDB persists all in-memory playback states to the database.
func (r *Registry) SaveAllToDB(db *metadb.DB) {
	if db == nil {
		return
	}
	for _, e := range r.SnapshotEntries() {
		r.SaveStateToDB(db, e.State)
	}
}

// RestoreFromDB loads persisted playback states into the registry.
func (r *Registry) RestoreFromDB(db *metadb.DB, onRestorePriority func(hash, path string)) int {
	if db == nil {
		return 0
	}
	records, err := db.LoadPlaybackStates(4 * time.Hour)
	if err != nil {
		if r.logger != nil {
			r.logger.Printf("Failed to load playback states: %v", err)
		}
		return 0
	}
	restored := 0
	for _, rec := range records {
		if rec.IsHealthy && !rec.ConfirmedAt.IsZero() {
			ps := &PlaybackState{
				Path:        rec.Path,
				Hash:        rec.Hash,
				ImdbID:      rec.ImdbID,
				OpenedAt:    rec.OpenedAt,
				ConfirmedAt: rec.ConfirmedAt,
				IsHealthy:   rec.IsHealthy,
				IsStopped:   rec.IsStopped,
				LastReadAt:  rec.LastReadAt,
				ReadCount:   rec.ReadCount,
				LastSeekOff: rec.LastSeekOff,
				reg:         r,
			}
			r.Store(rec.Path, ps)
			if onRestorePriority != nil && rec.Hash != "" {
				onRestorePriority(rec.Hash, rec.Path)
			}
			restored++
		}
	}
	if r.logger != nil {
		r.logger.Printf("Restored %d playback states from StateDB", restored)
	}
	return restored
}
