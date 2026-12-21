package telemetry_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"strata/internal/telemetry"
	"strata/pkg/logging"
)

type fakeSwarmObserver struct {
	mu           sync.Mutex
	activePeers  map[string]int
	reachability map[string][]bool
	peerCalls    atomic.Int64
}

func newFakeSwarmObserver() *fakeSwarmObserver {
	return &fakeSwarmObserver{
		activePeers:  make(map[string]int),
		reachability: make(map[string][]bool),
	}
}

func (f *fakeSwarmObserver) ActivePeers(hash string) int {
	f.peerCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.activePeers[hash]
}

func (f *fakeSwarmObserver) NotifyReachability(hash string, reachable bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reachability[hash] = append(f.reachability[hash], reachable)
}

func (f *fakeSwarmObserver) ReachabilityEvents(hash string) []bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	events := f.reachability[hash]
	res := make([]bool, len(events))
	copy(res, events)
	return res
}

func TestTelemetryIsolation(t *testing.T) {
	t1 := telemetry.New(telemetry.Options{})
	t2 := telemetry.New(telemetry.Options{})

	t1.TTFF.Register("/test/path1.mkv", 1024*1024, "hash1", true, false)
	t1.TTFF.RecordWake("/test/path1.mkv", 10*time.Millisecond)
	t1.TTFF.RecordRead("/test/path1.mkv", telemetry.SrcWarmupHead, 5*time.Millisecond, 1024, 0)

	t1.Profiling.RecordRead(&telemetry.ReadTiming{
		CacheHitTime: 2 * time.Millisecond,
		UsedCache:    true,
		BytesRead:    1024,
	})

	if !t1.TTFF.ActiveByHash("hash1") {
		t.Fatalf("expected t1 to have active session for hash1")
	}
	if t2.TTFF.ActiveByHash("hash1") {
		t.Fatalf("expected t2 to NOT have active session for hash1")
	}

	if t1.TTFF.WakeCount() != 1 {
		t.Fatalf("expected t1 wake count to be 1, got %d", t1.TTFF.WakeCount())
	}
	if t2.TTFF.WakeCount() != 0 {
		t.Fatalf("expected t2 wake count to be 0, got %d", t2.TTFF.WakeCount())
	}

	p1Total, p1Hits, _, _, _, _, _ := t1.Profiling.Stats()
	if p1Total != 1 || p1Hits != 1 {
		t.Fatalf("expected t1 profiler to have 1 read / 1 hit, got total=%d, hits=%d", p1Total, p1Hits)
	}

	p2Total, p2Hits, _, _, _, _, _ := t2.Profiling.Stats()
	if p2Total != 0 || p2Hits != 0 {
		t.Fatalf("expected t2 profiler to have 0 reads, got total=%d, hits=%d", p2Total, p2Hits)
	}
}

func TestTTFFMetricsJSONSchema(t *testing.T) {
	tr := telemetry.NewTTFFTracker(telemetry.Options{})
	path := "/movie/sample.mkv"
	size := int64(100 * 1024 * 1024)

	tr.Register(path, size, "abcdef0123456789", true, true)
	tr.RecordWake(path, 40*time.Millisecond)

	tr.RecordRead(path, telemetry.SrcWarmupHead, 5*time.Millisecond, 4096, 0)
	tr.RecordRead(path, telemetry.SrcWarmupTail, 8*time.Millisecond, 4096, size-1024)
	tr.RecordRead(path, telemetry.SrcRACacheHit, 2*time.Millisecond, 4096, 4096)
	tr.RecordRead(path, telemetry.SrcFetchBlock, 25*time.Millisecond, 4096, 8192)

	tr.ReleaseClose(path, nil)

	raw := tr.MetricsJSON()

	var data map[string]interface{}
	if err := json.Unmarshal([]byte(raw), &data); err != nil {
		t.Fatalf("failed to unmarshal MetricsJSON: %v\nJSON was: %s", err, raw)
	}

	topLevelKeys := []string{
		"sessions_completed",
		"sessions_filtered",
		"sessions_stalled_total",
		"open_to_header_ms",
		"open_to_deep_read_ms",
		"seek_latency_ms",
		"read_latency_ms",
		"wake_ms",
		"resume_ms",
		"stalls",
	}
	for _, key := range topLevelKeys {
		if _, ok := data[key]; !ok {
			t.Errorf("missing top-level key %q in MetricsJSON", key)
		}
	}

	histFields := []string{"avg", "p50", "p95", "p99", "max", "count"}
	checkHist := func(name string, v interface{}) {
		m, ok := v.(map[string]interface{})
		if !ok {
			t.Fatalf("expected key %q to be object, got %T", name, v)
		}
		for _, f := range histFields {
			if _, exists := m[f]; !exists {
				t.Errorf("histogram %q missing field %q", name, f)
			}
		}
	}

	checkHist("open_to_header_ms", data["open_to_header_ms"])
	checkHist("open_to_deep_read_ms", data["open_to_deep_read_ms"])
	checkHist("seek_latency_ms", data["seek_latency_ms"])
	checkHist("wake_ms", data["wake_ms"])
	checkHist("resume_ms", data["resume_ms"])

	readLat, ok := data["read_latency_ms"].(map[string]interface{})
	if !ok {
		t.Fatalf("read_latency_ms is not an object: %T", data["read_latency_ms"])
	}
	sources := []string{"warmup_head", "warmup_tail", "racache_hit", "fetch_block"}
	for _, src := range sources {
		if sub, exists := readLat[src]; !exists {
			t.Errorf("read_latency_ms missing source %q", src)
		} else {
			checkHist("read_latency_ms."+src, sub)
		}
	}

	stalls, ok := data["stalls"].(map[string]interface{})
	if !ok {
		t.Fatalf("stalls is not an object: %T", data["stalls"])
	}
	if _, ok := stalls["count"]; !ok {
		t.Errorf("stalls missing count")
	}
	if _, ok := stalls["max_ms"]; !ok {
		t.Errorf("stalls missing max_ms")
	}
}

func TestTTFFSwarmObserverNotifications(t *testing.T) {
	fake := newFakeSwarmObserver()
	hashNet := "hash_net_success"
	fake.activePeers[hashNet] = 3

	tr := telemetry.NewTTFFTracker(telemetry.Options{
		Swarm:        fake,
		VerdictFloor: time.Millisecond,
	})

	// 1. Successful network read -> reachability notified as true upon close
	pathNet := "/stream/success.mkv"
	tr.Register(pathNet, 10*1024*1024, hashNet, false, false)
	tr.RecordRead(pathNet, telemetry.SrcFetchBlock, 10*time.Millisecond, 4096, 0)

	if fake.peerCalls.Load() == 0 {
		t.Fatalf("expected ActivePeers to be called on SrcFetchBlock")
	}

	tr.CloseSession(pathNet)
	eventsNet := fake.ReachabilityEvents(hashNet)
	if len(eventsNet) == 0 || !eventsNet[0] {
		t.Fatalf("expected NotifyReachability(hashNet, true), got: %v", eventsNet)
	}

	// 2. Read failed with 0 bytes read -> reachability notified as false upon close
	hashFail := "hash_net_failure"
	pathFail := "/stream/fail.mkv"
	tr.Register(pathFail, 10*1024*1024, hashFail, false, false)
	tr.RecordReadFailed(pathFail)

	time.Sleep(2 * time.Millisecond) // Ensure time.Since(openedAt) > VerdictFloor (1ms)
	tr.ReleaseClose(pathFail, nil)

	eventsFail := fake.ReachabilityEvents(hashFail)
	if len(eventsFail) == 0 || eventsFail[0] {
		t.Fatalf("expected NotifyReachability(hashFail, false), got: %v", eventsFail)
	}
}

func TestTTFFRunCleanupCancels(t *testing.T) {
	tr := telemetry.NewTTFFTracker(telemetry.Options{})
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		tr.RunCleanup(ctx, nil)
		close(done)
	}()

	cancel()

	select {
	case <-done:
		// Succeeded in exiting upon cancellation
	case <-time.After(2 * time.Second):
		t.Fatalf("RunCleanup failed to cancel within deadline")
	}
}

func TestReadProfilerConcurrentAndJSON(t *testing.T) {
	p := telemetry.NewReadProfiler()
	const workers = 8
	const iters = 100

	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		workerID := i
		go func() {
			defer wg.Done()
			for j := 0; j < iters; j++ {
				usedCache := (workerID+j)%2 == 0
				isStreaming := j%2 == 0
				p.RecordRead(&telemetry.ReadTiming{
					StartTime:     time.Now(),
					HTTPFetchTime: 50 * time.Millisecond,
					CacheHitTime:  5 * time.Millisecond,
					TotalTime:     55 * time.Millisecond,
					BytesRead:     1024,
					IsStreaming:   isStreaming,
					UsedCache:     usedCache,
				})
			}
		}()
	}
	wg.Wait()

	snap := p.Snapshot()
	expectedTotal := int64(workers * iters)
	if snap.TotalReads != expectedTotal {
		t.Fatalf("expected total reads %d, got %d", expectedTotal, snap.TotalReads)
	}
	if snap.CacheHits+snap.HTTPFetches != expectedTotal {
		t.Fatalf("expected CacheHits + HTTPFetches = %d, got %d + %d",
			expectedTotal, snap.CacheHits, snap.HTTPFetches)
	}
	if snap.StreamingReads+snap.NonStreamingReads != expectedTotal {
		t.Fatalf("expected StreamingReads + NonStreamingReads = %d, got %d + %d",
			expectedTotal, snap.StreamingReads, snap.NonStreamingReads)
	}

	totalReads, cacheHits, httpFetches, streamingReads, avgHTTPLatency, avgCacheLatency, hitRate := p.Stats()
	if totalReads != snap.TotalReads || cacheHits != snap.CacheHits || httpFetches != snap.HTTPFetches ||
		streamingReads != snap.StreamingReads || avgHTTPLatency != snap.AvgHTTPLatency ||
		avgCacheLatency != snap.AvgCacheLatency || hitRate != snap.CacheHitRatePct {
		t.Fatalf("Stats() mismatch with Snapshot()")
	}

	rawJSON := p.MetricsJSON("1.2.3", 32)
	var metrics map[string]interface{}
	if err := json.Unmarshal([]byte(rawJSON), &metrics); err != nil {
		t.Fatalf("failed to parse MetricsJSON: %v\nOutput: %s", err, rawJSON)
	}

	expectedKeys := []string{
		"version",
		"total_reads",
		"cache_hits",
		"cache_hit_rate_pct",
		"http_fetches",
		"streaming_reads",
		"non_streaming_reads",
		"avg_http_latency_ms",
		"avg_cache_latency_ms",
		"max_conns_per_host",
	}
	for _, key := range expectedKeys {
		if _, ok := metrics[key]; !ok {
			t.Errorf("missing key %q in ReadProfiler.MetricsJSON", key)
		}
	}

	if metrics["version"] != "1.2.3" {
		t.Errorf("expected version '1.2.3', got %v", metrics["version"])
	}
	if metrics["max_conns_per_host"] != float64(32) {
		t.Errorf("expected max_conns_per_host 32, got %v", metrics["max_conns_per_host"])
	}
}

func TestNilSafety(t *testing.T) {
	var tr *telemetry.TTFFTracker
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// All TTFFTracker methods must be nil-safe
	tr.Register("path", 1024, "hash", true, true)
	tr.RecordWake("path", time.Millisecond)
	tr.RecordRead("path", telemetry.SrcFetchBlock, time.Millisecond, 100, 0)
	tr.RecordReadFailed("path")
	tr.ReleaseClose("path", nil)
	tr.CloseSession("path")
	tr.DiscardSession("path")
	if tr.ActiveByHash("hash") {
		t.Errorf("expected ActiveByHash on nil tracker to return false")
	}
	if tr.WakeCount() != 0 {
		t.Errorf("expected WakeCount on nil tracker to return 0")
	}
	if tr.ResumeCount() != 0 {
		t.Errorf("expected ResumeCount on nil tracker to return 0")
	}
	if tr.StallCount() != 0 {
		t.Errorf("expected StallCount on nil tracker to return 0")
	}
	if tr.StallMaxMS() != 0 {
		t.Errorf("expected StallMaxMS on nil tracker to return 0")
	}
	if tr.SessionsStalled() != 0 {
		t.Errorf("expected SessionsStalled on nil tracker to return 0")
	}
	tr.RunCleanup(ctx, nil)
	_ = tr.MetricsJSON()

	var hist *telemetry.Histogram
	hist.Add(time.Second)
	if hist.Count() != 0 || hist.Avg() != 0 || hist.Max() != 0 || hist.Pct(0.5) != 0 {
		t.Errorf("nil Histogram should return 0 for all stats")
	}

	// All ReadProfiler methods must be nil-safe
	var rp *telemetry.ReadProfiler
	rp.RecordRead(nil)
	rp.RecordRead(&telemetry.ReadTiming{})
	rp.Stats()
	rp.Snapshot()
	_ = rp.MetricsJSON("1.0.0", 10)
}

func TestTTFFRegister_PreservesInitialWarmupFlagsAfterFirstRead(t *testing.T) {
	t.Run("PreservedAfterFirstData", func(t *testing.T) {
		var buf bytes.Buffer
		tr := telemetry.NewTTFFTracker(telemetry.Options{
			Logger: logging.New("TTFF", &buf),
		})
		const path = "/movie/cold_reopen.mkv"
		tr.Register(path, 100<<20, "hash_cold", false, false)
		tr.RecordRead(path, telemetry.SrcFetchBlock, 50*time.Millisecond, 2<<20, 0)
		// Re-opening after warmup started must not flip head/tail flags from 0 to 1.
		tr.Register(path, 100<<20, "hash_cold", true, true)
		tr.CloseSession(path)

		line := buf.String()
		if !strings.Contains(line, "[TTFF") || !strings.Contains(line, "path="+path+" head=0 tail=0") {
			t.Fatalf("expected TTFF line with head=0 tail=0, got: %q", line)
		}
	})

	t.Run("UpdatedBeforeFirstData", func(t *testing.T) {
		var buf bytes.Buffer
		tr := telemetry.NewTTFFTracker(telemetry.Options{
			Logger: logging.New("TTFF", &buf),
		})
		const path = "/movie/warm_before_read.mkv"
		tr.Register(path, 100<<20, "hash_warm", false, false)
		tr.Register(path, 100<<20, "hash_warm", true, false)
		tr.RecordRead(path, telemetry.SrcWarmupHead, 2*time.Millisecond, 2<<20, 0)
		tr.CloseSession(path)

		line := buf.String()
		if !strings.Contains(line, "[TTFF") || !strings.Contains(line, "path="+path+" head=1 tail=0") {
			t.Fatalf("expected TTFF line with head=1 tail=0, got: %q", line)
		}
	})
}
