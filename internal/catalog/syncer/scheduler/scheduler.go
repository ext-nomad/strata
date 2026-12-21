package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"strata/internal/metadb"
	"strata/pkg/logging"
)

// ErrAlreadyRunning is returned when TriggerRun is called on a job that is already running.
var ErrAlreadyRunning = errors.New("job already running")

// PostponeInterval is the duration to delay a job run if another sync job is currently running.
const PostponeInterval = 30 * time.Minute

// JobState tracks the runtime state of a scheduled job.
type JobState struct {
	LastRun    time.Time `json:"last_run,omitempty"`
	NextRun    time.Time `json:"next_run,omitempty"`
	Running    bool      `json:"running"`
	LastError  string    `json:"last_error,omitempty"`
	LastStatus string    `json:"last_status,omitempty"`
}

// Syncer is the interface all sync engines must implement.
type Syncer interface {
	Name() string
	Run(ctx context.Context) error
}

// ErrNotRunning is returned when StopJob is called on a job that is not running.
var ErrNotRunning = errors.New("job not running")

// Scheduler manages scheduled and manual sync jobs.
var schedLogger = logging.New("Scheduler")

type Scheduler struct {
	cfg     SchedulerConfig
	jobs    map[string]Syncer
	state   *StateStore
	mu      sync.Mutex
	cancels map[string]context.CancelFunc
}

// SchedulerConfig mirrors the config.go struct to avoid import cycles.
type SchedulerConfig struct {
	Enabled       bool
	MoviesSync    DailyJobConfig
	TVSync        DailyJobConfig
	WatchlistSync WatchlistSyncConfig
}

// DailyJobConfig mirrors config.go.
type DailyJobConfig struct {
	Enabled    bool
	DaysOfWeek []int
	Hour       int
	Minute     int
}

// WatchlistSyncConfig mirrors config.go.
type WatchlistSyncConfig struct {
	Enabled       bool
	IntervalHours int
}

// New creates a Scheduler.
func New(cfg SchedulerConfig, jobs map[string]Syncer, db *metadb.DB) *Scheduler {
	ss, _ := NewStateStore(db)
	if ss == nil {
		ss, _ = NewStateStore(nil)
	}
	ss.Prune(jobs)

	s := &Scheduler{
		cfg:     cfg,
		jobs:    jobs,
		state:   ss,
		cancels: make(map[string]context.CancelFunc),
	}

	// Pre-populate trackers for all jobs and reset stale running state
	for name := range jobs {
		jt := ss.Tracker(name)
		jt.SetRunning(false) // Reset stale running state from previous run
	}

	// Calculate initial NextRun times
	s.updateNextRuns()

	return s
}

// UpdateConfig updates the scheduler configuration at runtime.
func (s *Scheduler) UpdateConfig(cfg SchedulerConfig) {
	s.mu.Lock()
	s.cfg = cfg
	s.mu.Unlock()

	s.updateNextRuns()
	s.saveState()
}

func (s *Scheduler) saveState() {
	if err := s.state.Save(); err != nil {
		schedLogger.Printf("WARNING: failed to save scheduler state: %v", err)
	}
}

// Run starts the scheduler loop. Blocks until stop is closed.
func (s *Scheduler) Run(stop <-chan struct{}) {
	logger := schedLogger
	logger.Printf("started (tick=60s)")

	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			logger.Printf("stopping")
			s.saveState()
			return
		case <-ticker.C:
			s.tick()
		}
	}
}

// ActiveJob returns the name of the currently running job (excluding the given name, if provided),
// and a boolean indicating whether any job is active.
func (s *Scheduler) ActiveJob(exclude ...string) (string, bool) {
	ex := ""
	if len(exclude) > 0 {
		ex = exclude[0]
	}
	for name := range s.jobs {
		if name == ex {
			continue
		}
		if s.state.Tracker(name).Snapshot().Running {
			return name, true
		}
	}
	return "", false
}

// TriggerRun starts a job immediately. Returns ErrAlreadyRunning if the job is already running,
// or an error if another sync job is currently active.
func (s *Scheduler) TriggerRun(name string) error {
	syncer, ok := s.jobs[name]
	if !ok {
		return fmt.Errorf("unknown job: %s", name)
	}

	jt := s.state.Tracker(name)
	if jt.Snapshot().Running {
		return ErrAlreadyRunning
	}

	if active, isRunning := s.ActiveJob(name); isRunning {
		return fmt.Errorf("cannot start %s: %s is currently running", name, active)
	}

	// Set running before spawn to prevent concurrent launches from tick().
	jt.SetRunning(true)
	s.saveState()
	go s.runJob(syncer, jt)
	return nil
}

// StopJob cancels a running job. Returns ErrNotRunning if the job is not running.
func (s *Scheduler) StopJob(name string) error {
	s.mu.Lock()
	cancel, ok := s.cancels[name]
	s.mu.Unlock()

	if !ok {
		return ErrNotRunning
	}

	cancel()
	schedLogger.Printf("%s stop requested", name)
	return nil
}

// Status returns a snapshot of all registered job states.
func (s *Scheduler) Status() map[string]JobState {
	if s.state == nil {
		return map[string]JobState{}
	}
	all := s.state.Status()
	result := make(map[string]JobState, len(s.jobs))
	for name := range s.jobs {
		if st, ok := all[name]; ok {
			result[name] = st
		} else {
			result[name] = s.state.Tracker(name).Snapshot()
		}
	}
	return result
}

func (s *Scheduler) orderedJobNames() []string {
	priority := []string{"movies", "tv", "watchlist"}
	seen := make(map[string]bool)
	var names []string
	for _, name := range priority {
		if _, ok := s.jobs[name]; ok {
			names = append(names, name)
			seen[name] = true
		}
	}
	for name := range s.jobs {
		if !seen[name] {
			names = append(names, name)
		}
	}
	return names
}

// tick checks if any job should run now.
func (s *Scheduler) tick() {
	s.mu.Lock()
	enabled := s.cfg.Enabled
	s.mu.Unlock()

	if !enabled {
		return
	}

	now := time.Now()
	names := s.orderedJobNames()

	for _, name := range names {
		syncer, ok := s.jobs[name]
		if !ok {
			continue
		}

		jt := s.state.Tracker(name)
		state := jt.Snapshot()

		if state.Running {
			continue
		}

		if state.NextRun.IsZero() {
			s.updateJobNextRun(name)
			state = jt.Snapshot()
			if state.NextRun.IsZero() {
				continue
			}
		}

		if !now.Before(state.NextRun) {
			if active, isRunning := s.ActiveJob(name); isRunning {
				postponed := now.Add(PostponeInterval)
				jt.SetNextRun(postponed)
				schedLogger.Printf("%s due for run, but %s is currently running; postponing by 30m to %s", name, active, postponed.Format("15:04:05"))
				s.saveState()
				continue
			}

			schedLogger.Printf("%s due for run", name)
			jt.SetRunning(true)
			s.saveState()
			go s.runJob(syncer, jt)
		}
	}
}

func (s *Scheduler) runJob(syncer Syncer, jt *JobTracker) {
	name := syncer.Name()
	defer func() {
		if r := recover(); r != nil {
			schedLogger.Printf("%s panicked: %v", name, r)
			jt.SetStatus("failed", fmt.Sprintf("panic: %v", r))
		}
		jt.SetRunning(false)
		s.mu.Lock()
		delete(s.cancels, name)
		s.mu.Unlock()
		s.updateJobNextRun(name)
		s.saveState()
	}()

	s.saveState()
	schedLogger.Printf("%s started", name)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.mu.Lock()
	s.cancels[name] = cancel
	s.mu.Unlock()

	err := syncer.Run(ctx)

	if err != nil && ctx.Err() == nil {
		schedLogger.Printf("%s failed: %v", name, err)
		jt.SetStatus("failed", err.Error())
	} else if ctx.Err() != nil {
		schedLogger.Printf("%s stopped by user", name)
		jt.SetStatus("stopped", "")
	} else {
		schedLogger.Printf("%s completed", name)
		jt.SetStatus("ok", "")
	}
}

func (s *Scheduler) updateJobNextRun(name string) {
	s.mu.Lock()
	cfg := s.cfg
	s.mu.Unlock()

	jt := s.state.Tracker(name)
	state := jt.Snapshot()
	now := time.Now()

	var next time.Time
	switch name {
	case "movies":
		next = nextRunTime(cfg.MoviesSync.Enabled, cfg.MoviesSync.DaysOfWeek, cfg.MoviesSync.Hour, cfg.MoviesSync.Minute)
	case "tv":
		next = nextRunTime(cfg.TVSync.Enabled, cfg.TVSync.DaysOfWeek, cfg.TVSync.Hour, cfg.TVSync.Minute)
	case "watchlist":
		if cfg.WatchlistSync.Enabled && cfg.WatchlistSync.IntervalHours > 0 {
			if state.Running {
				next = state.NextRun
			} else if state.LastRun.IsZero() {
				next = now
			} else {
				next = state.LastRun.Add(time.Duration(cfg.WatchlistSync.IntervalHours) * time.Hour)
			}
		}
	}

	jt.SetNextRun(next)
}

func (s *Scheduler) updateNextRuns() {
	for name := range s.jobs {
		s.updateJobNextRun(name)
	}
}

func nextRunTime(enabled bool, daysOfWeek []int, hour, minute int) time.Time {
	if !enabled || len(daysOfWeek) == 0 {
		return time.Time{}
	}

	now := time.Now()
	daySet := make(map[int]bool)
	for _, d := range daysOfWeek {
		daySet[d] = true
	}

	for offset := 0; offset < 8; offset++ {
		candidate := time.Date(now.Year(), now.Month(), now.Day(), hour, minute, 0, 0, now.Location()).AddDate(0, 0, offset)
		if offset == 0 {
			if candidate.After(now) && daySet[int(candidate.Weekday())] {
				return candidate
			}
			continue
		}
		if daySet[int(candidate.Weekday())] {
			return candidate
		}
	}

	return time.Time{}
}

// --- StateStore (persisted in SQLite metadb) ---

// StateStore persists JobState to SQLite.
type StateStore struct {
	db   *metadb.DB
	mu   sync.Mutex
	jobs map[string]*JobTracker
}

// NewStateStore loads or creates the state store from SQLite.
func NewStateStore(db *metadb.DB) (*StateStore, error) {
	ss := &StateStore{
		db:   db,
		jobs: make(map[string]*JobTracker),
	}

	if db != nil {
		recs, err := db.LoadSchedulerStates()
		if err != nil {
			return nil, err
		}
		for name, rec := range recs {
			var lastRun, nextRun time.Time
			if rec.LastRun > 0 {
				lastRun = time.Unix(rec.LastRun, 0)
			}
			if rec.NextRun > 0 {
				nextRun = time.Unix(rec.NextRun, 0)
			}
			ss.jobs[name] = &JobTracker{
				state: JobState{
					LastRun:    lastRun,
					NextRun:    nextRun,
					LastStatus: rec.LastStatus,
					LastError:  rec.LastError,
				},
			}
		}
	}

	return ss, nil
}

// Prune removes any job trackers and persisted rows not present in validJobs.
func (ss *StateStore) Prune(validJobs map[string]Syncer) {
	ss.mu.Lock()
	var orphans []string
	for name := range ss.jobs {
		if _, ok := validJobs[name]; !ok {
			delete(ss.jobs, name)
			orphans = append(orphans, name)
		}
	}
	db := ss.db
	ss.mu.Unlock()

	if db != nil && db.SQL() != nil && len(orphans) > 0 {
		sqlDB := db.SQL()
		for _, name := range orphans {
			if _, err := sqlDB.Exec(`DELETE FROM scheduler_state WHERE job_name = ?`, name); err != nil {
				schedLogger.Printf("WARNING: failed to remove orphaned scheduler state %q: %v", name, err)
			}
		}
	}
}

// Tracker returns the JobTracker for a named job, creating if needed.
func (ss *StateStore) Tracker(name string) *JobTracker {
	ss.mu.Lock()
	defer ss.mu.Unlock()

	if jt, ok := ss.jobs[name]; ok {
		return jt
	}
	jt := &JobTracker{}
	ss.jobs[name] = jt
	return jt
}

// Status returns a snapshot of all job states.
func (ss *StateStore) Status() map[string]JobState {
	ss.mu.Lock()
	defer ss.mu.Unlock()

	result := make(map[string]JobState)
	for name, jt := range ss.jobs {
		result[name] = jt.Snapshot()
	}
	return result
}

// Save persists all job states to SQLite.
func (ss *StateStore) Save() error {
	ss.mu.Lock()
	defer ss.mu.Unlock()

	if ss.db == nil {
		return nil
	}

	for name, jt := range ss.jobs {
		js := jt.Snapshot()
		var lastRun, nextRun int64
		if !js.LastRun.IsZero() {
			lastRun = js.LastRun.Unix()
		}
		if !js.NextRun.IsZero() {
			nextRun = js.NextRun.Unix()
		}
		rec := metadb.SchedulerJobRecord{
			JobName:    name,
			LastRun:    lastRun,
			NextRun:    nextRun,
			LastStatus: js.LastStatus,
			LastError:  js.LastError,
		}
		if err := ss.db.SaveSchedulerState(rec); err != nil {
			return fmt.Errorf("scheduler: save state for %s: %w", name, err)
		}
	}
	return nil
}

// JobTracker is a thread-safe view of a single job's state.
type JobTracker struct {
	mu    sync.Mutex
	state JobState
}

// SetRunning updates the running flag.
func (jt *JobTracker) SetRunning(running bool) {
	jt.mu.Lock()
	defer jt.mu.Unlock()
	jt.state.Running = running
}

// SetStatus updates the last status and error.
func (jt *JobTracker) SetStatus(status, errMsg string) {
	jt.mu.Lock()
	defer jt.mu.Unlock()
	jt.state.LastStatus = status
	jt.state.LastError = errMsg
	jt.state.LastRun = time.Now()
}

// SetNextRun updates the next scheduled run time.
func (jt *JobTracker) SetNextRun(next time.Time) {
	jt.mu.Lock()
	defer jt.mu.Unlock()
	jt.state.NextRun = next
}

// Snapshot returns a copy of the current state.
func (jt *JobTracker) Snapshot() JobState {
	jt.mu.Lock()
	defer jt.mu.Unlock()
	return jt.state
}
