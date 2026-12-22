package swarm

import (
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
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

func compactPeersResp(peers ...struct {
	ip   [4]byte
	port uint16
}) []byte {
	buf := make([]byte, 0, len(peers)*6)
	for _, p := range peers {
		buf = append(buf, p.ip[0], p.ip[1], p.ip[2], p.ip[3])
		var portBuf [2]byte
		binary.BigEndian.PutUint16(portBuf[:], p.port)
		buf = append(buf, portBuf[:]...)
	}
	out := make([]byte, 0, 32+len(buf))
	out = append(out, "d8:intervali60e5:peers"...)
	out = append(out, byte('0'+len(buf)/10), byte('0'+len(buf)%10), ':')
	if len(buf) < 10 {
		out = append(out[:len(out)-3], byte('0'+len(buf)), ':')
	}
	out = append(out, buf...)
	out = append(out, 'e')
	return out
}

func TestAnnounceTracked_DedupCooldownsAndPriority(t *testing.T) {
	peerA := struct {
		ip   [4]byte
		port uint16
	}{[4]byte{198, 51, 100, 1}, 6881}
	peerB := struct {
		ip   [4]byte
		port uint16
	}{[4]byte{198, 51, 100, 2}, 6882}
	peerC := struct {
		ip   [4]byte
		port uint16
	}{[4]byte{198, 51, 100, 3}, 6883}
	peerD := struct {
		ip   [4]byte
		port uint16
	}{[4]byte{198, 51, 100, 4}, 6884}

	ih1 := metainfo.Hash{10, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}
	ih2 := metainfo.Hash{20, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}

	var ok1Hits, ok2Hits, unregT1Hits, unregT2Hits, err521Hits atomic.Int32

	ok1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ok1Hits.Add(1)
		_, _ = w.Write(compactPeersResp(peerA, peerB))
	}))
	defer ok1.Close()

	ok2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ok2Hits.Add(1)
		_, _ = w.Write(compactPeersResp(peerB, peerC))
	}))
	defer ok2.Close()

	unreg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawIH := r.URL.Query().Get("info_hash")
		if rawIH == string(ih1[:]) {
			unregT1Hits.Add(1)
			_, _ = w.Write([]byte("d14:failure reason22:Torrent not registerede"))
			return
		}
		if rawIH == string(ih2[:]) {
			unregT2Hits.Add(1)
			_, _ = w.Write(compactPeersResp(peerD))
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer unreg.Close()

	err521 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		err521Hits.Add(1)
		w.WriteHeader(521)
		_, _ = w.Write([]byte("error code: 521\n"))
	}))
	defer err521.Close()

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

	type annResult struct {
		peers    int
		errs     int
		total    int
		failures []string
	}
	runAnnounce := func(tor *torrent.Torrent) annResult {
		t.Helper()
		ch := make(chan annResult, 1)
		tor.AnnounceTracked(func(peers, errs, total int, failures []string) {
			ch <- annResult{peers: peers, errs: errs, total: total, failures: failures}
		})
		select {
		case res := <-ch:
			return res
		case <-time.After(5 * time.Second):
			t.Fatal("AnnounceTracked timed out")
			return annResult{}
		}
	}

	spec1 := &torrent.TorrentSpec{
		Trackers: [][]string{{ok1.URL, ok2.URL, unreg.URL, err521.URL}},
	}
	spec1.InfoHash = ih1
	tor1, _, err := cl.AddTorrentSpec(spec1)
	if err != nil {
		t.Fatalf("AddTorrentSpec(1): %v", err)
	}
	defer tor1.Drop()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ok1Hits.Load() >= 1 && ok2Hits.Load() >= 1 && unregT1Hits.Load() >= 1 && err521Hits.Load() >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if ok1Hits.Load() == 0 || ok2Hits.Load() == 0 || unregT1Hits.Load() == 0 || err521Hits.Load() == 0 {
		t.Fatalf("initial announces did not hit all trackers: ok1=%d ok2=%d unregT1=%d err521=%d",
			ok1Hits.Load(), ok2Hits.Load(), unregT1Hits.Load(), err521Hits.Load())
	}
	// Let singleAnnounce finish recording cooldown state.
	time.Sleep(100 * time.Millisecond)

	// Run AnnounceTracked twice to guarantee err521 crosses the 2-strike global cooldown.
	res1 := runAnnounce(tor1)
	if res1.peers != 3 {
		t.Fatalf("res1 unique peers = %d, want 3 (failures=%v)", res1.peers, res1.failures)
	}
	_ = runAnnounce(tor1)

	unregT1Before := unregT1Hits.Load()
	err521Before := err521Hits.Load()

	// Next AnnounceTracked on T1 must skip both unreg (per-torrent) and err521 (global).
	res3 := runAnnounce(tor1)
	if res3.peers != 3 || res3.errs != 0 || res3.total != 2 {
		t.Fatalf("res3 = %+v, want peers=3 errs=0 total=2", res3)
	}
	if unregT1Hits.Load() != unregT1Before {
		t.Fatalf("unreg was hit again for T1: before=%d after=%d", unregT1Before, unregT1Hits.Load())
	}
	if err521Hits.Load() != err521Before {
		t.Fatalf("err521 was hit again after cooldown: before=%d after=%d", err521Before, err521Hits.Load())
	}

	// Torrent T2 on the SAME client must still hit unreg, while skipping globally cooled err521.
	spec2 := &torrent.TorrentSpec{
		Trackers: [][]string{{unreg.URL, err521.URL}},
	}
	spec2.InfoHash = ih2
	tor2, _, err := cl.AddTorrentSpec(spec2)
	if err != nil {
		t.Fatalf("AddTorrentSpec(2): %v", err)
	}
	defer tor2.Drop()

	resT2 := runAnnounce(tor2)
	if resT2.peers != 1 || resT2.errs != 0 || resT2.total != 1 {
		t.Fatalf("resT2 = %+v, want peers=1 errs=0 total=1", resT2)
	}
	if unregT2Hits.Load() == 0 {
		t.Fatal("expected T2 to announce to unreg despite T1 per-torrent cooldown")
	}
	if err521Hits.Load() != err521Before {
		t.Fatalf("err521 was hit on T2 despite global cooldown: before=%d after=%d", err521Before, err521Hits.Load())
	}
}

func TestClientMappedUDPPort_AnnouncedToTracker(t *testing.T) {
	portCh := make(chan string, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case portCh <- r.URL.Query().Get("port"):
		default:
		}
		_, _ = w.Write([]byte("d8:intervali60e5:peers0:e"))
	}))
	defer srv.Close()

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

	cl.SetMappedUDPPort(41560)
	if got := cl.MappedUDPPort(); got != 41560 {
		t.Fatalf("MappedUDPPort = %d, want 41560", got)
	}

	ih := metainfo.Hash{30, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}
	spec := &torrent.TorrentSpec{
		Trackers: [][]string{{srv.URL}},
	}
	spec.InfoHash = ih
	tor, _, err := cl.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("AddTorrentSpec: %v", err)
	}
	defer tor.Drop()

	select {
	case gotPort := <-portCh:
		if gotPort != "41560" {
			t.Fatalf("tracker received port=%q, want %q", gotPort, "41560")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for tracker announce")
	}

	cl.SetMappedUDPPort(0)
	if got := cl.MappedUDPPort(); got != 0 {
		t.Fatalf("MappedUDPPort after reset = %d, want 0", got)
	}
}
