package swarm

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"golang.org/x/time/rate"
)

func TestTorrent_CloseIdempotentAndDoesNotClobberReplacement(t *testing.T) {
	eng := NewEngine(EngineOptions{})
	h := metainfo.Hash{1, 2, 3, 4, 5}

	t1 := &Torrent{
		engine: eng,
		closed: make(chan struct{}),
		Stat:   TorrentWorking,
		Spec:   &torrent.TorrentSpec{AddTorrentOpts: torrent.AddTorrentOpts{InfoHash: h}},
	}
	t2 := &Torrent{
		engine: eng,
		closed: make(chan struct{}),
		Stat:   TorrentWorking,
		Spec:   &torrent.TorrentSpec{AddTorrentOpts: torrent.AddTorrentOpts{InfoHash: h}},
	}

	_, _ = eng.storage.OpenTorrent(context.Background(), &metainfo.Info{PieceLength: 1024, Pieces: make([]byte, 20)}, h)
	c2 := eng.storage.GetCache(h)
	if c2 == nil {
		t.Fatal("expected non-nil cache")
	}
	t2.cache.Store(c2)

	// t2 replaces t1 in engine.torrents
	eng.torrentsMu.Lock()
	eng.torrents[h] = t2
	eng.torrentsMu.Unlock()

	// First Close on t1 should succeed (closedNow = true), but should detect replacement:
	// - not delete t2 from eng.torrents
	// - not mark h in eng.closedHashes
	closed1 := t1.Close()
	if !closed1 {
		t.Fatal("first t1.Close() should return true")
	}

	eng.torrentsMu.RLock()
	cur := eng.torrents[h]
	eng.torrentsMu.RUnlock()
	if cur != t2 {
		t.Fatal("t2 should not have been removed from eng.torrents")
	}

	if eng.isClosed(h) {
		t.Fatal("hash h should not be marked as closed in engine because t1 was replaced")
	}
	if c2.isClosed.Load() {
		t.Fatal("c2 should not be closed after first t1.Close()")
	}

	// Second Close on t1 is a no-op and returns false (idempotent)
	closed2 := t1.Close()
	if closed2 {
		t.Fatal("second t1.Close() should return false")
	}

	eng.torrentsMu.RLock()
	cur = eng.torrents[h]
	eng.torrentsMu.RUnlock()
	if cur != t2 {
		t.Fatal("t2 was modified on repeated close of t1")
	}
	if c2.isClosed.Load() {
		t.Fatal("c2 should not be closed after second t1.Close()")
	}

	t2.Close()
}

func TestTorrent_StatDoesNotResurrectAfterClose(t *testing.T) {
	torrent := &Torrent{
		closed: make(chan struct{}),
		Stat:   TorrentWorking,
	}

	closed := torrent.Close()
	if !closed {
		t.Fatal("first Close should return true")
	}
	if torrent.Stat != TorrentClosed {
		t.Fatalf("Stat after Close = %v, want TorrentClosed", torrent.Stat)
	}

	gotInfo := torrent.GotInfo()
	if gotInfo {
		t.Fatal("GotInfo() should return false on closed torrent")
	}

	torrent.mu.Lock()
	stat := torrent.Stat
	torrent.mu.Unlock()

	if stat != TorrentClosed {
		t.Fatalf("Stat after GotInfo() = %v, want TorrentClosed", stat)
	}
}

func TestRegistrationGate_ChannelWakeupAndNoSpin(t *testing.T) {
	eng := NewEngine(EngineOptions{})
	hashHex := "1111111111111111111111111111111111111111"
	h, err := ParseInfoHash(hashHex)
	if err != nil {
		t.Fatalf("parse infohash error: %v", err)
	}

	// 1. Success case: beginRegistration -> waitForRegistration waits for release and finds torrent
	release, owner := eng.beginRegistration(hashHex)
	if !owner {
		t.Fatal("expected to be owner of registration")
	}

	expectedTorrent := &Torrent{
		engine: eng,
		closed: make(chan struct{}),
		Stat:   TorrentWorking,
		Spec:   &torrent.TorrentSpec{AddTorrentOpts: torrent.AddTorrentOpts{InfoHash: h}},
	}

	go func() {
		time.Sleep(15 * time.Millisecond)
		eng.torrentsMu.Lock()
		eng.torrents[h] = expectedTorrent
		eng.torrentsMu.Unlock()
		release()
	}()

	start := time.Now()
	res := eng.waitForRegistration(context.Background(), hashHex, 500*time.Millisecond)
	elapsed := time.Since(start)

	if res != expectedTorrent {
		t.Fatalf("waitForRegistration = %v, want %v", res, expectedTorrent)
	}
	if elapsed > 300*time.Millisecond {
		t.Fatalf("waitForRegistration took too long to wake up: %v", elapsed)
	}

	// 2. Failure case: beginRegistration -> recordRegistrationFailure -> release() -> waitForRegistration returns nil
	hashHex2 := "2222222222222222222222222222222222222222"
	release2, owner2 := eng.beginRegistration(hashHex2)
	if !owner2 {
		t.Fatal("expected to be owner of registration 2")
	}

	go func() {
		time.Sleep(15 * time.Millisecond)
		eng.recordRegistrationFailure(hashHex2)
		release2()
	}()

	start2 := time.Now()
	res2 := eng.waitForRegistration(context.Background(), hashHex2, 500*time.Millisecond)
	elapsed2 := time.Since(start2)

	if res2 != nil {
		t.Fatalf("expected nil on failed registration, got %v", res2)
	}
	if elapsed2 > 300*time.Millisecond {
		t.Fatalf("waitForRegistration took too long to wake up on failure: %v", elapsed2)
	}

	// 3. Without active gate/wake: should finish immediately without spinning or waiting
	hashHex3 := "3333333333333333333333333333333333333333"
	start3 := time.Now()
	res3 := eng.waitForRegistration(context.Background(), hashHex3, 100*time.Millisecond)
	elapsed3 := time.Since(start3)

	if res3 != nil {
		t.Fatalf("expected nil for inactive hash, got %v", res3)
	}
	if elapsed3 > 10*time.Millisecond {
		t.Fatalf("waitForRegistration waited unnecessarily without gate/wake: %v", elapsed3)
	}
}

func TestMergeTrackerTiers_DoesNotMutateBase(t *testing.T) {
	// Create base with capacity > length
	base := make([][]string, 1, 10)
	base[0] = []string{"udp://tracker1.org:1337"}

	extra := [][]string{{"udp://tracker2.org:1337"}}

	merged := mergeTrackerTiers(base, extra, false)

	if len(base) != 1 {
		t.Fatalf("base length mutated: got %d, want 1", len(base))
	}
	if len(merged) != 2 {
		t.Fatalf("merged length: got %d, want 2", len(merged))
	}
	if base[0][0] != "udp://tracker1.org:1337" {
		t.Fatalf("base content mutated")
	}
	// Verify base slice spare capacity was not mutated
	sub := base[:2]
	if sub[1] != nil {
		t.Fatalf("base backing array was mutated in place: %v", sub[1])
	}
}

func TestApplyRateLimit(t *testing.T) {
	lim := rate.NewLimiter(rate.Inf, 0)

	// kb <= 0 -> rate.Inf and max burst (64 KB)
	applyRateLimit(lim, 0)
	if lim.Limit() != rate.Inf {
		t.Fatalf("limit for kb=0 is %v, want rate.Inf", lim.Limit())
	}
	if lim.Burst() != 64*1024 {
		t.Fatalf("burst for kb=0 is %d, want %d", lim.Burst(), 64*1024)
	}

	applyRateLimit(lim, -10)
	if lim.Limit() != rate.Inf {
		t.Fatalf("limit for kb=-10 is %v, want rate.Inf", lim.Limit())
	}
	if lim.Burst() != 64*1024 {
		t.Fatalf("burst for kb=-10 is %d, want %d", lim.Burst(), 64*1024)
	}

	// Small kb -> burst clamped to 16 KB
	applyRateLimit(lim, 5) // 5 * 1024 = 5120 < 16 * 1024
	if lim.Limit() != rate.Limit(5*1024) {
		t.Fatalf("limit for kb=5 is %v, want %v", lim.Limit(), rate.Limit(5*1024))
	}
	if lim.Burst() != 16*1024 {
		t.Fatalf("burst for kb=5 is %d, want %d (minRateBurst)", lim.Burst(), 16*1024)
	}

	// Large kb -> burst clamped to 64 KB
	applyRateLimit(lim, 200) // 200 * 1024 = 204800 > 64 * 1024
	if lim.Limit() != rate.Limit(200*1024) {
		t.Fatalf("limit for kb=200 is %v, want %v", lim.Limit(), rate.Limit(200*1024))
	}
	if lim.Burst() != 64*1024 {
		t.Fatalf("burst for kb=200 is %d, want %d (maxRateBurst)", lim.Burst(), 64*1024)
	}
}

func TestTorrent_OneShotFetchDoesNotPinPriorityAndExpires(t *testing.T) {
	eng := NewEngine(EngineOptions{})
	torrent := &Torrent{
		engine:      eng,
		closed:      make(chan struct{}),
		Stat:        TorrentWorking,
		expiredTime: time.Now().Add(-time.Second),
	}

	if torrent.IsPriority() != false {
		t.Fatalf("expected IsPriority() == false, got %v", torrent.IsPriority())
	}
	if torrent.expired() != true {
		t.Fatalf("expected expired() == true, got %v", torrent.expired())
	}

	torrent.addExpiredTime(30 * time.Second)
	if torrent.IsPriority() != false {
		t.Fatalf("expected IsPriority() == false, got %v", torrent.IsPriority())
	}
	if torrent.expired() != false {
		t.Fatalf("expected expired() == false, got %v", torrent.expired())
	}

	torrent.mu.Lock()
	torrent.expiredTime = time.Now().Add(-time.Second)
	torrent.mu.Unlock()
	torrent.setPriority(true)
	if torrent.expired() != false {
		t.Fatalf("expected expired() == false, got %v", torrent.expired())
	}

	torrent.setPriority(false)
	if torrent.IsPriority() != false {
		t.Fatalf("expected IsPriority() == false, got %v", torrent.IsPriority())
	}
	if torrent.expired() != false {
		t.Fatalf("expected expired() == false, got %v", torrent.expired())
	}

	torrent.mu.Lock()
	torrent.expiredTime = time.Now().Add(-time.Second)
	torrent.mu.Unlock()
	if torrent.expired() != true {
		t.Fatalf("expected expired() == true, got %v", torrent.expired())
	}
}

func TestTorrent_SyncInfoBytesCopyOnWrite(t *testing.T) {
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

	info := metainfo.Info{
		PieceLength: 16384,
		Pieces:      make([]byte, 20),
		Name:        "test-file.bin",
		Length:      1024,
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode.Marshal(info): %v", err)
	}
	ih := metainfo.HashBytes(infoBytes)

	tor, _, err := cl.AddTorrentSpec(&torrent.TorrentSpec{
		AddTorrentOpts: torrent.AddTorrentOpts{InfoHash: ih},
	})
	if err != nil {
		t.Fatalf("cl.AddTorrentSpec: %v", err)
	}

	origSpec := &torrent.TorrentSpec{
		AddTorrentOpts: torrent.AddTorrentOpts{InfoHash: ih},
		DisplayName:    "Magnet Test",
	}
	tr := &Torrent{
		Spec:   origSpec,
		tor:    tor,
		closed: make(chan struct{}),
	}

	// Before GotInfo: syncInfoBytes must be a no-op.
	tr.syncInfoBytes(tor)
	if tr.Spec != origSpec {
		t.Fatalf("syncInfoBytes before GotInfo mutated Spec pointer")
	}
	if len(origSpec.InfoBytes) != 0 {
		t.Fatalf("syncInfoBytes before GotInfo mutated origSpec.InfoBytes")
	}

	// Deliver info bytes to underlying torrent.
	if err := tor.SetInfoBytes(infoBytes); err != nil {
		t.Fatalf("tor.SetInfoBytes: %v", err)
	}
	<-tor.GotInfo()

	tr.syncInfoBytes(tor)

	if len(origSpec.InfoBytes) != 0 {
		t.Fatalf("syncInfoBytes mutated origSpec.InfoBytes: len=%d", len(origSpec.InfoBytes))
	}
	if tr.Spec == origSpec {
		t.Fatalf("syncInfoBytes did not copy-on-write tr.Spec")
	}
	if !bytes.Equal(tr.Spec.InfoBytes, infoBytes) {
		t.Fatalf("tr.Spec.InfoBytes mismatch: got %x, want %x", tr.Spec.InfoBytes, infoBytes)
	}
	if tr.Spec.DisplayName != "Magnet Test" || tr.Spec.InfoHash != ih {
		t.Fatalf("tr.Spec fields not preserved on copy: %+v", tr.Spec)
	}

	// Calling syncInfoBytes again when Spec.InfoBytes is already populated must not replace Spec.
	copiedSpec := tr.Spec
	tr.syncInfoBytes(tor)
	if tr.Spec != copiedSpec {
		t.Fatalf("syncInfoBytes reallocated Spec when InfoBytes already present")
	}
}
