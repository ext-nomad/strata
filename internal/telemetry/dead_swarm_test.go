package telemetry

import (
	"sync"
	"testing"
	"time"
)

type reachabilityCall struct {
	hash      string
	reachable bool
}

type mockSwarmObserver struct {
	mu          sync.Mutex
	activePeers int
	calls       []reachabilityCall
}

func (m *mockSwarmObserver) ActivePeers(hash string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.activePeers
}

func (m *mockSwarmObserver) NotifyReachability(hash string, reachable bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, reachabilityCall{hash: hash, reachable: reachable})
}

func (m *mockSwarmObserver) snapshotCalls() []reachabilityCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]reachabilityCall, len(m.calls))
	copy(out, m.calls)
	return out
}

func TestTTFF_DeadSwarmVerdictAccuracy(t *testing.T) {
	const (
		path     = "/Movies/Test.mkv"
		hash     = "deadbeef0123456789"
		fileSize = int64(200 << 20)
	)

	assertReachability := func(t *testing.T, swarm *mockSwarmObserver, want bool) {
		t.Helper()
		calls := swarm.snapshotCalls()
		if len(calls) != 1 {
			t.Fatalf("NotifyReachability calls = %d, want 1 (%+v)", len(calls), calls)
		}
		if calls[0].hash != hash || calls[0].reachable != want {
			t.Fatalf("NotifyReachability = %+v, want {hash:%s reachable:%v}", calls[0], hash, want)
		}
	}

	t.Run("ServedPastWarmupViaRACacheNotDeadSwarm", func(t *testing.T) {
		swarm := &mockSwarmObserver{activePeers: 0}
		tracker := NewTTFFTracker(Options{
			Swarm:        swarm,
			VerdictFloor: time.Nanosecond,
		})

		tracker.Register(path, fileSize, hash, true, false)
		tracker.RecordRead(path, SrcRACacheHit, 2*time.Millisecond, 256<<10, 0)
		tracker.RecordRead(path, SrcRACacheHit, 5*time.Millisecond, 256<<10, 70<<20)
		tracker.RecordReadFailed(path)
		time.Sleep(time.Millisecond)
		tracker.CloseSession(path)

		assertReachability(t, swarm, true)
	})

	t.Run("OnlySSDHeadAndTailThenFailedIsDeadSwarm", func(t *testing.T) {
		swarm := &mockSwarmObserver{activePeers: 2}
		tracker := NewTTFFTracker(Options{
			Swarm:        swarm,
			VerdictFloor: time.Nanosecond,
		})

		tracker.Register(path, fileSize, hash, true, true)
		tracker.RecordRead(path, SrcRACacheHit, 2*time.Millisecond, 256<<10, 4<<20)
		tracker.RecordRead(path, SrcWarmupTail, 2*time.Millisecond, 256<<10, 190<<20)
		tracker.RecordReadFailed(path)
		time.Sleep(time.Millisecond)
		tracker.CloseSession(path)

		assertReachability(t, swarm, false)
	})

	t.Run("HeadNotReadyServedViaRACacheWithPeersNotDeadSwarm", func(t *testing.T) {
		swarm := &mockSwarmObserver{activePeers: 2}
		tracker := NewTTFFTracker(Options{
			Swarm:        swarm,
			VerdictFloor: time.Nanosecond,
		})

		tracker.Register(path, fileSize, hash, false, false)
		tracker.RecordRead(path, SrcRACacheHit, 5*time.Millisecond, 256<<10, 0)
		tracker.RecordReadFailed(path)
		time.Sleep(time.Millisecond)
		tracker.CloseSession(path)

		assertReachability(t, swarm, true)
	})

	t.Run("RepeatedProbeTimeoutsEscalateToDeadSwarm", func(t *testing.T) {
		swarm := &mockSwarmObserver{activePeers: 0}
		tracker := NewTTFFTracker(Options{
			Swarm:                 swarm,
			VerdictFloor:          100 * time.Millisecond,
			ProbeVerdictFloor:     10 * time.Millisecond,
			ProbeFailureThreshold: 3,
		})

		for attempt := 1; attempt <= 3; attempt++ {
			tracker.Register(path, fileSize, hash, false, false)
			tracker.RecordReadFailed(path)
			time.Sleep(15 * time.Millisecond)
			tracker.CloseSession(path)

			calls := swarm.snapshotCalls()
			if attempt < 3 && len(calls) != 0 {
				t.Fatalf("attempt %d: unexpected early NotifyReachability calls: %+v", attempt, calls)
			}
			if attempt == 3 {
				assertReachability(t, swarm, false)
			}
		}
	})

	t.Run("SuccessfulNetReadResetsProbeFailureStreak", func(t *testing.T) {
		swarm := &mockSwarmObserver{activePeers: 1}
		tracker := NewTTFFTracker(Options{
			Swarm:                 swarm,
			VerdictFloor:          100 * time.Millisecond,
			ProbeVerdictFloor:     10 * time.Millisecond,
			ProbeFailureThreshold: 3,
		})

		for attempt := 0; attempt < 2; attempt++ {
			tracker.Register(path, fileSize, hash, false, false)
			tracker.RecordReadFailed(path)
			time.Sleep(15 * time.Millisecond)
			tracker.CloseSession(path)
		}

		tracker.Register(path, fileSize, hash, false, false)
		tracker.RecordRead(path, SrcFetchBlock, 2*time.Millisecond, 256<<10, 0)
		tracker.CloseSession(path)

		tracker.Register(path, fileSize, hash, false, false)
		tracker.RecordReadFailed(path)
		time.Sleep(15 * time.Millisecond)
		tracker.CloseSession(path)

		assertReachability(t, swarm, true)
	})

	t.Run("SubFloorCancelDoesNotCountAsProbeTimeout", func(t *testing.T) {
		swarm := &mockSwarmObserver{activePeers: 0}
		tracker := NewTTFFTracker(Options{
			Swarm:                 swarm,
			VerdictFloor:          200 * time.Millisecond,
			ProbeVerdictFloor:     50 * time.Millisecond,
			ProbeFailureThreshold: 2,
		})

		for attempt := 0; attempt < 4; attempt++ {
			tracker.Register(path, fileSize, hash, false, false)
			tracker.RecordReadFailed(path)
			time.Sleep(5 * time.Millisecond)
			tracker.CloseSession(path)
		}

		if calls := swarm.snapshotCalls(); len(calls) != 0 {
			t.Fatalf("expected no NotifyReachability calls for sub-floor cancels, got %+v", calls)
		}
	})
}
