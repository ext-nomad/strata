package swarm

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
)

func TestDroppedTorrentStopsTrackerAnnounces(t *testing.T) {
	var (
		okMu      sync.Mutex
		okStarted int
		okStopped int
		okOther   int

		failMu    sync.Mutex
		failTotal int
	)

	okTracker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		event := r.URL.Query().Get("event")
		okMu.Lock()
		switch event {
		case "started":
			okStarted++
		case "stopped":
			okStopped++
		default:
			okOther++
		}
		okMu.Unlock()
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("d8:intervali60e5:peers0:e"))
	}))
	defer okTracker.Close()

	failTracker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		failMu.Lock()
		failTotal++
		failMu.Unlock()
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer failTracker.Close()

	cfg := torrent.NewDefaultClientConfig()
	cfg.NoDHT = true
	cfg.DisableIPv6 = true
	cfg.ListenPort = 0
	cfg.DisableTCP = true
	cfg.DisableUTP = true
	cfg.ListenHost = func(string) string { return "127.0.0.1" }
	cfg.DataDir = t.TempDir()

	cl, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("torrent.NewClient: %v", err)
	}
	defer cl.Close()

	waitForCondition := func(timeout time.Duration, cond func() bool, errMsg string) {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			if cond() {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timeout after %v waiting for: %s", timeout, errMsg)
	}

	ih := metainfo.Hash{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}
	spec := &torrent.TorrentSpec{
		Trackers: [][]string{{okTracker.URL}, {failTracker.URL}},
	}
	spec.InfoHash = ih

	tor, _, err := cl.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("cl.AddTorrentSpec: %v", err)
	}

	// Wait until both trackers receive at least 1 request (timeout 5s).
	waitForCondition(5*time.Second, func() bool {
		okMu.Lock()
		okCount := okStarted + okStopped + okOther
		okMu.Unlock()

		failMu.Lock()
		failCount := failTotal
		failMu.Unlock()

		return okCount >= 1 && failCount >= 1
	}, "both trackers to receive at least 1 request")

	failMu.Lock()
	failCountAtDrop := failTotal
	failMu.Unlock()

	tor.Drop()

	// Wait for event=stopped on okTracker (timeout 5s).
	waitForCondition(5*time.Second, func() bool {
		okMu.Lock()
		defer okMu.Unlock()
		return okStopped >= 1
	}, "event=stopped on okTracker")

	okMu.Lock()
	snapOkStarted := okStarted
	snapOkStopped := okStopped
	snapOkOther := okOther
	okMu.Unlock()

	failMu.Lock()
	snapFailTotal := failTotal
	failMu.Unlock()

	time.Sleep(300 * time.Millisecond)

	okMu.Lock()
	curOkStarted := okStarted
	curOkStopped := okStopped
	curOkOther := okOther
	okMu.Unlock()

	failMu.Lock()
	curFailTotal := failTotal
	failMu.Unlock()

	if snapOkStopped != 1 {
		t.Fatalf("expected exactly 1 stopped event on okTracker, got %d", snapOkStopped)
	}
	if curOkStarted != snapOkStarted || curOkStopped != snapOkStopped || curOkOther != snapOkOther {
		t.Fatalf("okTracker received new requests after stopped: before=(started=%d, stopped=%d, other=%d), after=(started=%d, stopped=%d, other=%d)",
			snapOkStarted, snapOkStopped, snapOkOther, curOkStarted, curOkStopped, curOkOther)
	}
	if curFailTotal != failCountAtDrop || curFailTotal != snapFailTotal {
		t.Fatalf("failTracker received requests after Drop(): atDrop=%d, snap=%d, cur=%d",
			failCountAtDrop, snapFailTotal, curFailTotal)
	}

	// Re-add the same infohash with okTracker.
	spec2 := &torrent.TorrentSpec{
		Trackers: [][]string{{okTracker.URL}},
	}
	spec2.InfoHash = ih

	tor2, _, err := cl.AddTorrentSpec(spec2)
	if err != nil {
		t.Fatalf("cl.AddTorrentSpec (re-add): %v", err)
	}

	waitForCondition(5*time.Second, func() bool {
		okMu.Lock()
		defer okMu.Unlock()
		return okStarted > snapOkStarted
	}, "started event on okTracker after re-adding torrent")

	tor2.Drop()

	waitForCondition(5*time.Second, func() bool {
		okMu.Lock()
		defer okMu.Unlock()
		return okStopped > snapOkStopped
	}, "stopped event on okTracker after second Drop")

	time.Sleep(300 * time.Millisecond)
}
