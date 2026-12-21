package collector

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"strata/internal/catalog/library"
	"strata/internal/catalog/mediaserver"
	"strata/internal/catalog/providers/swarmclient"
)

type fakeRuntimeProvider struct {
	mu     sync.Mutex
	events []ShieldEvent
}

func (f *fakeRuntimeProvider) setEvents(evts []ShieldEvent) {
	f.mu.Lock()
	f.events = append([]ShieldEvent(nil), evts...)
	f.mu.Unlock()
}

func (f *fakeRuntimeProvider) RuntimeSnapshot(_ bool) RuntimeSnapshot {
	f.mu.Lock()
	evts := append([]ShieldEvent(nil), f.events...)
	f.mu.Unlock()
	return RuntimeSnapshot{ShieldEvents: evts}
}

func newSyncTestCollector(cfg Config, slowReady bool) *Collector {
	if cfg.Runtime == nil {
		cfg.Runtime = &fakeRuntimeProvider{}
	}
	c := New(cfg)
	c.msFoundAt = time.Now() // skip LAN UDP broadcast in unit tests
	if slowReady {
		c.slowReady = true
		c.slowAt = time.Now()
	}
	return c
}

func startCollectorRun(t *testing.T, c *Collector) (stop func(), done <-chan struct{}) {
	t.Helper()
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	go func() {
		defer close(doneCh)
		c.Run(stopCh)
	}()
	var once sync.Once
	stop = func() { once.Do(func() { close(stopCh) }) }
	t.Cleanup(func() {
		stop()
		<-doneCh
	})
	return stop, doneCh
}

func waitSignal(t *testing.T, ch <-chan struct{}, timeout time.Duration, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatal(msg)
	}
}

func TestCollector_RunWaitsForActiveCollectSlowOnStop(t *testing.T) {
	var listCalls atomic.Int32
	var listCtxCanceled, slowFinished atomic.Bool
	inSlow := make(chan struct{})
	allowFinish := make(chan struct{})
	defer func() {
		select {
		case <-allowFinish:
		default:
			close(allowFinish)
		}
	}()

	sc := swarmclient.NewClientWithBackend(&fakeCollectorBackend{
		listStatsFn: func(ctx context.Context) ([]library.TorrentStats, error) {
			if listCalls.Add(1) == 2 {
				close(inSlow)
				<-ctx.Done()
				listCtxCanceled.Store(true)
				<-allowFinish
				slowFinished.Store(true)
				return nil, ctx.Err()
			}
			return nil, nil
		},
	})

	c := newSyncTestCollector(Config{
		SwarmClient: sc,
		MediaServer: &mockMediaServer{status: mediaserver.Status{Product: "Jellyfin", OK: true}},
	}, false)
	c.slowInterval = 15 * time.Millisecond

	_, unsub := c.Subscribe()
	defer unsub()

	stop, runDone := startCollectorRun(t, c)
	waitSignal(t, inSlow, 2*time.Second, "timed out waiting for slowTicker to enter collectSlowLocked")

	stop()

	// Verify Run does not return while collectSlowLocked is still active.
	select {
	case <-runDone:
		t.Fatal("Collector.Run returned before active collectSlow finished")
	case <-time.After(40 * time.Millisecond):
	}

	if !listCtxCanceled.Load() {
		t.Fatal("expected runCtx passed to ListTorrents to be canceled on stop")
	}

	close(allowFinish)
	waitSignal(t, runDone, 2*time.Second, "timed out waiting for Collector.Run to return")

	if !slowFinished.Load() {
		t.Fatal("expected active collectSlow to have completed before Collector.Run returned")
	}
}

func TestCollector_TriggerNoViewersSkipsIdleAndWithViewersCoalesces(t *testing.T) {
	var activeCalls atomic.Int32
	sc := swarmclient.NewClientWithBackend(&fakeCollectorBackend{
		listActiveStatsFn: func(ctx context.Context) ([]swarmclient.ActiveTorrentStat, error) {
			activeCalls.Add(1)
			return nil, nil
		},
	})

	c := newSyncTestCollector(Config{SwarmClient: sc}, true)
	c.slowInterval = 10 * time.Second
	c.triggerMinInterval = 180 * time.Millisecond

	startCollectorRun(t, c)

	// Wait for initial idle sample to complete.
	deadline := time.Now().Add(time.Second)
	for activeCalls.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if activeCalls.Load() != 1 {
		t.Fatalf("expected 1 initial idle call, got %d", activeCalls.Load())
	}

	// 1. Without viewers, Trigger() must NOT run collectIdleSpeedSample().
	for i := 0; i < 10; i++ {
		c.Trigger()
		time.Sleep(5 * time.Millisecond)
	}
	if got := activeCalls.Load(); got != 1 {
		t.Fatalf("expected Trigger without viewers not to call GetActiveTorrents, got %d calls", got)
	}

	// 2. With viewers, a storm of Trigger() calls must be coalesced (<= 5 Hz trailing-edge).
	subCh, unsub := c.Subscribe()
	defer unsub()

	activeCalls.Store(0)
	c.Trigger()
	waitSignal(t, subCh, time.Second, "timed out waiting for first triggered collection")

	for i := 0; i < 20; i++ {
		c.Trigger()
		time.Sleep(time.Millisecond)
	}
	waitSignal(t, subCh, time.Second, "timed out waiting for trailing-edge coalesced collection")

	if got := activeCalls.Load(); got != 2 {
		t.Fatalf("expected 2 coalesced collections (1 immediate + 1 trailing), got %d", got)
	}
}

func TestCollector_TickShieldCursorDedupAndSameTimestamp(t *testing.T) {
	rt := &fakeRuntimeProvider{}
	c := newSyncTestCollector(Config{Runtime: rt}, true)

	// Initial snapshot with no shield events -> cursor {0, 0}.
	c.collectFast()
	_, _, _, snapEvents, _, cursor := c.Snapshot()
	if len(snapEvents) != 0 || cursor != (ShieldCursor{}) {
		t.Fatalf("expected empty initial shield events and zero cursor, got events=%v cursor=%+v", snapEvents, cursor)
	}

	stepTick := func(evts []ShieldEvent, cur ShieldCursor) (TickData, ShieldCursor) {
		t.Helper()
		rt.setEvents(evts)
		c.collectFast()
		tick, _, next := c.Tick(cur)
		return tick, next
	}

	// Two events with the SAME TimeMs and distinct Seq must both be delivered once.
	const sameMs = int64(1700000000123)
	ev12 := []ShieldEvent{
		{Seq: 1, Hash: "aaaa", Type: "corruption", Time: sameMs, PieceID: 4},
		{Seq: 2, Hash: "aaaa", Type: "strict", Time: sameMs, PieceID: 4},
	}
	tick1, cursor1 := stepTick(ev12, cursor)
	if len(tick1.ShieldEvents) != 2 || tick1.ShieldEvents[0].Type != "corruption" || tick1.ShieldEvents[1].Type != "strict" {
		t.Fatalf("unexpected tick1 shield events: %+v", tick1.ShieldEvents)
	}
	if cursor1 != (ShieldCursor{Seq: 2, TimeMs: sameMs}) {
		t.Fatalf("unexpected cursor1: %+v", cursor1)
	}
	if raw, err := json.Marshal(tick1.ShieldEvents[0]); err != nil || strings.Contains(string(raw), `"Seq"`) {
		t.Fatalf("unexpected wire JSON for shield event: raw=%s err=%v", string(raw), err)
	}

	// Next tick with no new events must return empty shield_events and unchanged cursor.
	tick2, cursor2 := stepTick(ev12, cursor1)
	if len(tick2.ShieldEvents) != 0 || cursor2 != cursor1 {
		t.Fatalf("expected empty steady tick2 and unchanged cursor: evts=%+v cur=%+v->%+v", tick2.ShieldEvents, cursor1, cursor2)
	}

	// A 3rd event with the same timestamp (Seq=3) must still be delivered once.
	ev123 := append(ev12, ShieldEvent{Seq: 3, Hash: "aaaa", Type: "restore", Time: sameMs})
	tick3, cursor3 := stepTick(ev123, cursor2)
	if len(tick3.ShieldEvents) != 1 || tick3.ShieldEvents[0].Type != "restore" {
		t.Fatalf("expected only restore event in tick3, got %+v", tick3.ShieldEvents)
	}
	if tick4, _ := stepTick(ev123, cursor3); len(tick4.ShieldEvents) != 0 {
		t.Fatalf("expected empty shield_events on tick4, got %+v", tick4.ShieldEvents)
	}

	// Fallback log-parsed events (Seq == 0) filter strictly by Time > cursor.TimeMs.
	c.mu.Lock()
	c.shieldEvents = []ShieldEvent{
		{Seq: 0, Type: "corruption", Time: 1000},
		{Seq: 0, Type: "strict", Time: 2000},
	}
	c.mu.Unlock()
	tickFB1, _, fbCursor := c.Tick(ShieldCursor{TimeMs: 1000})
	if len(tickFB1.ShieldEvents) != 1 || tickFB1.ShieldEvents[0].Time != 2000 {
		t.Fatalf("expected only fallback event at 2000, got %+v", tickFB1.ShieldEvents)
	}
	if tickFB2, _, _ := c.Tick(fbCursor); len(tickFB2.ShieldEvents) != 0 {
		t.Fatalf("expected empty fallback shield_events on repeat tick, got %+v", tickFB2.ShieldEvents)
	}
}
