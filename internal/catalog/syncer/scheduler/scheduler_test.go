package scheduler

import (
	"context"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"strata/internal/metadb"
)

type dummySyncer struct {
	name string
}

func (d *dummySyncer) Name() string { return d.name }
func (d *dummySyncer) Run(ctx context.Context) error {
	return nil
}

type trackingSyncer struct {
	name     string
	runCount atomic.Int32
	runCh    chan struct{}
}

func (t *trackingSyncer) Name() string { return t.name }
func (t *trackingSyncer) Run(ctx context.Context) error {
	t.runCount.Add(1)
	if t.runCh != nil {
		select {
		case t.runCh <- struct{}{}:
		default:
		}
	}
	return nil
}

type panickySyncer struct {
	name string
}

func (p *panickySyncer) Name() string { return p.name }
func (p *panickySyncer) Run(ctx context.Context) error {
	panic("crash in syncer")
}

func TestScheduler_DBPersistence(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sched.db")
	db, err := metadb.New(dbPath, nil)
	if err != nil {
		t.Fatalf("failed to create metadb: %v", err)
	}
	defer db.Close()

	cfg := SchedulerConfig{
		Enabled: true,
		MoviesSync: DailyJobConfig{
			Enabled:    true,
			DaysOfWeek: []int{0, 1, 2, 3, 4, 5, 6},
			Hour:       3,
			Minute:     0,
		},
	}
	jobs := map[string]Syncer{
		"movies": &dummySyncer{name: "movies"},
	}

	sched := New(cfg, jobs, db)
	tracker := sched.state.Tracker("movies")
	tracker.SetStatus("ok", "")

	if err := sched.state.Save(); err != nil {
		t.Fatalf("Save failed: %v", err)
	}

	// Verify loaded in new instance
	sched2 := New(cfg, jobs, db)
	st := sched2.Status()
	moviesSt, ok := st["movies"]
	if !ok {
		t.Fatalf("expected movies job state to exist")
	}
	if moviesSt.LastStatus != "ok" {
		t.Errorf("expected LastStatus 'ok', got %q", moviesSt.LastStatus)
	}
	if moviesSt.LastRun.IsZero() {
		t.Errorf("expected non-zero LastRun")
	}
}

func TestScheduler_RunJobPanicRecovery(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sched.db")
	db, err := metadb.New(dbPath, nil)
	if err != nil {
		t.Fatalf("failed to create metadb: %v", err)
	}
	defer db.Close()

	jobs := map[string]Syncer{
		"panicky": &panickySyncer{name: "panicky"},
	}

	sched := New(SchedulerConfig{}, jobs, db)
	if err := sched.TriggerRun("panicky"); err != nil {
		t.Fatalf("TriggerRun failed: %v", err)
	}

	var st JobState
	for i := 0; i < 50; i++ {
		time.Sleep(20 * time.Millisecond)
		st = sched.Status()["panicky"]
		if !st.Running && st.LastStatus != "" {
			break
		}
	}

	if st.Running {
		t.Errorf("expected Running to be false after panic")
	}
	if st.LastStatus != "failed" {
		t.Errorf("expected LastStatus 'failed', got %q", st.LastStatus)
	}
	if !strings.Contains(st.LastError, "panic: crash in syncer") {
		t.Errorf("expected LastError to mention panic, got %q", st.LastError)
	}
}

func TestScheduler_TickDueJobRuns(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sched.db")
	db, err := metadb.New(dbPath, nil)
	if err != nil {
		t.Fatalf("failed to create metadb: %v", err)
	}
	defer db.Close()

	syncer := &trackingSyncer{name: "movies", runCh: make(chan struct{}, 1)}
	jobs := map[string]Syncer{"movies": syncer}

	cfg := SchedulerConfig{
		Enabled: true,
		MoviesSync: DailyJobConfig{
			Enabled:    true,
			DaysOfWeek: []int{0, 1, 2, 3, 4, 5, 6},
			Hour:       3,
			Minute:     0,
		},
	}

	sched := New(cfg, jobs, db)

	// Simulate scheduled time having arrived (NextRun was in the past)
	jt := sched.state.Tracker("movies")
	past := time.Now().Add(-5 * time.Second)
	jt.SetNextRun(past)

	sched.tick()

	select {
	case <-syncer.runCh:
		// Succeeded
	case <-time.After(1 * time.Second):
		t.Fatalf("expected due job to be launched by tick(), but it did not run")
	}

	if count := syncer.runCount.Load(); count != 1 {
		t.Errorf("expected runCount=1, got %d", count)
	}

	// Verify NextRun has been pushed into the future after the run
	time.Sleep(50 * time.Millisecond)
	st := sched.Status()["movies"]
	if st.NextRun.Before(time.Now()) {
		t.Errorf("expected NextRun to be in future, got %v (now=%v)", st.NextRun, time.Now())
	}
}

func TestScheduler_TickNotDueJobDoesNotRun(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sched.db")
	db, err := metadb.New(dbPath, nil)
	if err != nil {
		t.Fatalf("failed to create metadb: %v", err)
	}
	defer db.Close()

	syncer := &trackingSyncer{name: "movies", runCh: make(chan struct{}, 1)}
	jobs := map[string]Syncer{"movies": syncer}

	cfg := SchedulerConfig{
		Enabled: true,
		MoviesSync: DailyJobConfig{
			Enabled:    true,
			DaysOfWeek: []int{0, 1, 2, 3, 4, 5, 6},
			Hour:       3,
			Minute:     0,
		},
	}

	sched := New(cfg, jobs, db)

	// Set NextRun into the future
	future := time.Now().Add(1 * time.Hour)
	jt := sched.state.Tracker("movies")
	jt.SetNextRun(future)

	sched.tick()

	select {
	case <-syncer.runCh:
		t.Fatalf("job ran even though it was not due")
	case <-time.After(100 * time.Millisecond):
		// Expected
	}

	if count := syncer.runCount.Load(); count != 0 {
		t.Errorf("expected runCount=0, got %d", count)
	}
}

func TestScheduler_TickDisabledDoesNotRun(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sched.db")
	db, err := metadb.New(dbPath, nil)
	if err != nil {
		t.Fatalf("failed to create metadb: %v", err)
	}
	defer db.Close()

	syncer := &trackingSyncer{name: "movies", runCh: make(chan struct{}, 1)}
	jobs := map[string]Syncer{"movies": syncer}

	cfg := SchedulerConfig{
		Enabled: false,
		MoviesSync: DailyJobConfig{
			Enabled:    true,
			DaysOfWeek: []int{0, 1, 2, 3, 4, 5, 6},
			Hour:       3,
			Minute:     0,
		},
	}

	sched := New(cfg, jobs, db)

	// Past time, but scheduler is disabled
	jt := sched.state.Tracker("movies")
	jt.SetNextRun(time.Now().Add(-5 * time.Second))

	sched.tick()

	select {
	case <-syncer.runCh:
		t.Fatalf("job ran even though scheduler was disabled")
	case <-time.After(100 * time.Millisecond):
		// Expected
	}
}

func TestScheduler_UpdateConfig(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sched.db")
	db, err := metadb.New(dbPath, nil)
	if err != nil {
		t.Fatalf("failed to create metadb: %v", err)
	}
	defer db.Close()

	syncer := &trackingSyncer{name: "movies"}
	jobs := map[string]Syncer{"movies": syncer}

	sched := New(SchedulerConfig{Enabled: false}, jobs, db)
	if sched.cfg.Enabled {
		t.Fatalf("expected Enabled=false initially")
	}

	sched.UpdateConfig(SchedulerConfig{
		Enabled: true,
		MoviesSync: DailyJobConfig{
			Enabled:    true,
			DaysOfWeek: []int{0, 1, 2, 3, 4, 5, 6},
			Hour:       5,
			Minute:     30,
		},
	})

	if !sched.cfg.Enabled {
		t.Fatalf("expected Enabled=true after UpdateConfig")
	}

	st := sched.Status()["movies"]
	if st.NextRun.IsZero() {
		t.Fatalf("expected NextRun to be calculated after UpdateConfig")
	}
	if st.NextRun.Hour() != 5 || st.NextRun.Minute() != 30 {
		t.Errorf("expected NextRun at 05:30, got %02d:%02d", st.NextRun.Hour(), st.NextRun.Minute())
	}
}

func TestScheduler_WatchlistInterval(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sched.db")
	db, err := metadb.New(dbPath, nil)
	if err != nil {
		t.Fatalf("failed to create metadb: %v", err)
	}
	defer db.Close()

	syncer := &trackingSyncer{name: "watchlist", runCh: make(chan struct{}, 1)}
	jobs := map[string]Syncer{"watchlist": syncer}

	cfg := SchedulerConfig{
		Enabled: true,
		WatchlistSync: WatchlistSyncConfig{
			Enabled:       true,
			IntervalHours: 2,
		},
	}

	sched := New(cfg, jobs, db)

	// First run: NextRun is now
	st := sched.Status()["watchlist"]
	if st.NextRun.IsZero() {
		t.Fatalf("expected non-zero NextRun on initial start")
	}

	sched.tick()

	select {
	case <-syncer.runCh:
		// Done
	case <-time.After(1 * time.Second):
		t.Fatalf("expected watchlist to run on first tick")
	}

	// Wait for runJob to complete and defer to update NextRun
	for i := 0; i < 50; i++ {
		time.Sleep(20 * time.Millisecond)
		st = sched.Status()["watchlist"]
		if !st.Running && !st.LastRun.IsZero() {
			break
		}
	}

	diff := st.NextRun.Sub(st.LastRun)
	if diff < 1*time.Hour+50*time.Minute || diff > 2*time.Hour+10*time.Minute {
		t.Errorf("expected NextRun to be ~2 hours after LastRun, got diff=%v", diff)
	}
}

func TestScheduler_PostponeWhenJobActive(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sched.db")
	db, err := metadb.New(dbPath, nil)
	if err != nil {
		t.Fatalf("failed to create metadb: %v", err)
	}
	defer db.Close()

	moviesSyncer := &trackingSyncer{name: "movies", runCh: make(chan struct{}, 1)}
	watchlistSyncer := &trackingSyncer{name: "watchlist", runCh: make(chan struct{}, 1)}
	jobs := map[string]Syncer{
		"movies":    moviesSyncer,
		"watchlist": watchlistSyncer,
	}

	cfg := SchedulerConfig{
		Enabled: true,
		MoviesSync: DailyJobConfig{
			Enabled:    true,
			DaysOfWeek: []int{0, 1, 2, 3, 4, 5, 6},
			Hour:       3,
			Minute:     0,
		},
		WatchlistSync: WatchlistSyncConfig{
			Enabled:       true,
			IntervalHours: 1,
		},
	}

	sched := New(cfg, jobs, db)

	// 1. Simulate "movies" currently running
	sched.state.Tracker("movies").SetRunning(true)

	// 2. Set "watchlist" as due for run
	wlTracker := sched.state.Tracker("watchlist")
	now := time.Now()
	wlTracker.SetNextRun(now.Add(-10 * time.Second))

	// 3. Tick: watchlist should see movies is running and postpone by 30 minutes
	sched.tick()

	// Verify watchlist did NOT run
	select {
	case <-watchlistSyncer.runCh:
		t.Fatalf("expected watchlist to be postponed, but it ran")
	case <-time.After(100 * time.Millisecond):
		// Expected: did not run
	}

	st := sched.Status()["watchlist"]
	if st.Running {
		t.Errorf("expected watchlist Running=false")
	}

	diff := st.NextRun.Sub(now)
	if diff < 28*time.Minute || diff > 32*time.Minute {
		t.Errorf("expected NextRun postponed by ~30m, got diff=%v", diff)
	}

	// 4. Complete movies run, then advance watchlist NextRun to past
	sched.state.Tracker("movies").SetRunning(false)
	wlTracker.SetNextRun(time.Now().Add(-5 * time.Second))

	// 5. Next tick: no job is running, watchlist should now execute
	sched.tick()

	select {
	case <-watchlistSyncer.runCh:
		// Succeeded
	case <-time.After(1 * time.Second):
		t.Fatalf("expected watchlist to run once movies is no longer running")
	}
}

func TestScheduler_MultipleJobsDueSimultaneously(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sched.db")
	db, err := metadb.New(dbPath, nil)
	if err != nil {
		t.Fatalf("failed to create metadb: %v", err)
	}
	defer db.Close()

	moviesSyncer := &trackingSyncer{name: "movies", runCh: make(chan struct{}, 1)}
	watchlistSyncer := &trackingSyncer{name: "watchlist", runCh: make(chan struct{}, 1)}
	jobs := map[string]Syncer{
		"movies":    moviesSyncer,
		"watchlist": watchlistSyncer,
	}

	cfg := SchedulerConfig{
		Enabled: true,
		MoviesSync: DailyJobConfig{
			Enabled:    true,
			DaysOfWeek: []int{0, 1, 2, 3, 4, 5, 6},
			Hour:       3,
			Minute:     0,
		},
		WatchlistSync: WatchlistSyncConfig{
			Enabled:       true,
			IntervalHours: 1,
		},
	}

	sched := New(cfg, jobs, db)

	// Both are due at the same time
	now := time.Now()
	sched.state.Tracker("movies").SetNextRun(now.Add(-5 * time.Second))
	sched.state.Tracker("watchlist").SetNextRun(now.Add(-5 * time.Second))

	sched.tick()

	// Movies has priority: it should run
	select {
	case <-moviesSyncer.runCh:
		// Movies launched
	case <-time.After(1 * time.Second):
		t.Fatalf("expected movies to run")
	}

	// Watchlist should be postponed by 30m because movies is running
	select {
	case <-watchlistSyncer.runCh:
		t.Fatalf("expected watchlist to be postponed, but it ran concurrently with movies")
	case <-time.After(100 * time.Millisecond):
		// Expected
	}

	wlSt := sched.Status()["watchlist"]
	diff := wlSt.NextRun.Sub(now)
	if diff < 28*time.Minute || diff > 32*time.Minute {
		t.Errorf("expected watchlist NextRun postponed by ~30m, got diff=%v", diff)
	}
}

func TestScheduler_TriggerRunConflict(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sched.db")
	db, err := metadb.New(dbPath, nil)
	if err != nil {
		t.Fatalf("failed to create metadb: %v", err)
	}
	defer db.Close()

	jobs := map[string]Syncer{
		"movies":    &dummySyncer{name: "movies"},
		"watchlist": &dummySyncer{name: "watchlist"},
	}

	sched := New(SchedulerConfig{}, jobs, db)

	// Set movies running
	sched.state.Tracker("movies").SetRunning(true)

	// Attempting TriggerRun("movies") returns ErrAlreadyRunning
	errSame := sched.TriggerRun("movies")
	if errSame != ErrAlreadyRunning {
		t.Errorf("expected ErrAlreadyRunning, got %v", errSame)
	}

	// Attempting TriggerRun("watchlist") returns conflict error mentioning movies
	errDiff := sched.TriggerRun("watchlist")
	if errDiff == nil {
		t.Fatalf("expected conflict error when another job is running, got nil")
	}
	if !strings.Contains(errDiff.Error(), "movies is currently running") {
		t.Errorf("expected error to mention movies running, got %v", errDiff)
	}
}
