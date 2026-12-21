package swarm

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	torrenttypes "github.com/anacrolix/torrent/types"
)

func TestAdaptiveShield_EscalationWatchdogAndReset(t *testing.T) {
	closeCh := make(chan struct{})
	var wg sync.WaitGroup
	shield := newAdaptiveShield(closeCh, &wg, true, true)

	var curMu sync.Mutex
	curTime := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	shield.nowFn = func() time.Time {
		curMu.Lock()
		defer curMu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		curMu.Lock()
		curTime = curTime.Add(d)
		curMu.Unlock()
	}
	shield.tickInterval = 2 * time.Millisecond

	if !shield.IsResponsive() {
		t.Fatal("expected initial mode to be responsive")
	}

	// 1st corruption immediately escalates to STRICT
	shield.OnCorruption(0)
	if shield.IsResponsive() {
		t.Fatal("expected 1st corruption to escalate to STRICT (shieldActive=true)")
	}

	// Reset within <60s should be ignored
	advance(30 * time.Second)
	shield.Reset()
	if shield.IsResponsive() {
		t.Fatal("expected Reset() within <60s to be ignored")
	}

	// Auto-recovery FAST after cleanNeeded (30s * cycle 1 = 30s)
	// Elapsed since last corruption is now 30s; advance another 35s (total 65s > 30s)
	advance(35 * time.Second)
	time.Sleep(20 * time.Millisecond)
	if shield.IsResponsive() {
		t.Fatal("expected shield to stay STRICT without verified pieces")
	}

	for i := 0; i < int(minCleanVerifiedPieces); i++ {
		shield.OnPieceVerified()
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for !shield.IsResponsive() && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if !shield.IsResponsive() {
		t.Fatal("expected watchdog to restore FAST mode after cleanNeeded")
	}

	// Escalation: cycle 2 requires 60s clean
	shield.OnCorruption(10)
	if shield.IsResponsive() {
		t.Fatal("expected cycle 2 corruption to escalate to STRICT")
	}

	advance(35 * time.Second)
	for i := 0; i < int(minCleanVerifiedPieces); i++ {
		shield.OnPieceVerified()
	}
	time.Sleep(20 * time.Millisecond)
	if shield.IsResponsive() {
		t.Fatal("expected shield to stay STRICT in cycle 2 after only 35s")
	}

	advance(30 * time.Second)
	deadline = time.Now().Add(500 * time.Millisecond)
	for !shield.IsResponsive() && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if !shield.IsResponsive() {
		t.Fatal("expected watchdog to restore FAST mode in cycle 2 after 60s clean")
	}

	// Reset after >= 60s should reset corruptionCount and lastCorruption
	shield.OnCorruption(2)
	advance(65 * time.Second)
	shield.Reset()
	if !shield.IsResponsive() {
		t.Fatal("expected Reset() after >=60s to restore FAST mode")
	}
	shield.mu.Lock()
	if !shield.lastCorruption.IsZero() || shield.strictCycle != 0 {
		shield.mu.Unlock()
		t.Fatal("expected Reset() after >=60s to clear lastCorruption and strictCycle")
	}
	shield.mu.Unlock()

	// Concurrent OnCorruption/Reset/IsResponsive + closeCh with wg.Wait()
	var concWG sync.WaitGroup
	for i := 0; i < 8; i++ {
		concWG.Add(1)
		go func(id int) {
			defer concWG.Done()
			for j := 0; j < 50; j++ {
				shield.OnCorruption(id*100 + j)
				shield.IsResponsive()
				if j%10 == 0 {
					shield.Reset()
				}
			}
		}(i)
	}
	concWG.Wait()

	close(closeCh)
	wg.Wait()
}

func TestL2Piece_WriteReadBoundsAndFilledAccounting(t *testing.T) {
	stor := newL2Storage(1024*1024, nil)
	cache := newL2Cache(1024*1024, stor, nil)
	cache.pieceLength = 1024
	p := newL2Piece(0, cache)
	cache.pieces = []*l2Piece{p}

	// Write bounds checks
	if _, err := p.WriteAt([]byte("a"), -1); err != io.ErrShortWrite {
		t.Fatalf("expected ErrShortWrite for off < 0, got %v", err)
	}
	if _, err := p.WriteAt([]byte("a"), 1024); err != io.ErrShortWrite {
		t.Fatalf("expected ErrShortWrite for off >= pieceLength, got %v", err)
	}

	// Read bounds checks
	buf := make([]byte, 16)
	if _, err := p.ReadAt(buf, -1); err != io.EOF {
		t.Fatalf("expected EOF for off < 0, got %v", err)
	}
	if _, err := p.ReadAt(buf, 0); err != io.EOF {
		t.Fatalf("expected EOF when buffer is nil, got %v", err)
	}
	if _, err := p.ReadAt(buf, 1024); err != io.EOF {
		t.Fatalf("expected EOF for off >= len(buffer), got %v", err)
	}

	// Write initial data
	payload := []byte("hello world")
	n, err := p.WriteAt(payload, 0)
	if err != nil || n != len(payload) {
		t.Fatalf("WriteAt failed: n=%d, err=%v", n, err)
	}
	if cache.filled.Load() != 1024 {
		t.Fatalf("expected cache.filled == 1024 after first allocation, got %d", cache.filled.Load())
	}
	if p.Size.Load() != int64(len(payload)) {
		t.Fatalf("expected piece size == %d, got %d", len(payload), p.Size.Load())
	}

	// High-water mark Size on subsequent writes
	_, err = p.WriteAt(make([]byte, 10), 50)
	if err != nil {
		t.Fatalf("WriteAt failed: %v", err)
	}
	if p.Size.Load() != 60 {
		t.Fatalf("expected high-water mark size == 60, got %d", p.Size.Load())
	}

	// Overwrite inside previous boundary should not decrease Size
	_, err = p.WriteAt(make([]byte, 5), 20)
	if err != nil {
		t.Fatalf("WriteAt failed: %v", err)
	}
	if p.Size.Load() != 60 {
		t.Fatalf("expected size to remain 60, got %d", p.Size.Load())
	}

	// Read back payload
	readBuf := make([]byte, len(payload))
	n, err = p.ReadAt(readBuf, 0)
	if err != nil || n != len(payload) || string(readBuf) != string(payload) {
		t.Fatalf("ReadAt failed: n=%d, err=%v, data=%q", n, err, string(readBuf))
	}

	// Release accounting
	p.Release()
	if cache.filled.Load() != 0 {
		t.Fatalf("expected cache.filled == 0 after Release, got %d", cache.filled.Load())
	}
	if p.Size.Load() != 0 {
		t.Fatalf("expected piece size == 0 after Release, got %d", p.Size.Load())
	}
	if p.Complete.Load() {
		t.Fatal("expected Complete == false after Release")
	}

	// MarkComplete forbidden after Release (buffer == nil)
	if err := p.MarkComplete(); err != nil {
		t.Fatalf("unexpected error from MarkComplete: %v", err)
	}
	if p.Complete.Load() {
		t.Fatal("expected MarkComplete after Release to be rejected (Complete must stay false)")
	}
}

func TestL2Piece_ConcurrentReadWriteReleaseRace(t *testing.T) {
	stor := newL2Storage(10*1024*1024, nil)
	cache := newL2Cache(10*1024*1024, stor, nil)
	cache.pieceLength = 1024
	numPieces := 16
	cache.pieces = make([]*l2Piece, numPieces)
	for i := 0; i < numPieces; i++ {
		cache.pieces[i] = newL2Piece(i, cache)
	}

	var wg sync.WaitGroup
	workers := 8
	iterations := 100

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			b := make([]byte, 64)
			for i := 0; i < iterations; i++ {
				pid := (workerID*iterations + i) % numPieces
				p := cache.pieces[pid]
				switch i % 5 {
				case 0:
					_, _ = p.WriteAt(b, int64((i*17)%500))
				case 1:
					_, _ = p.ReadAt(b, int64((i*13)%500))
				case 2:
					_ = p.MarkComplete()
				case 3:
					_ = p.MarkNotComplete()
				case 4:
					p.Release()
				}
			}
		}(w)
	}
	wg.Wait()

	// Final release of all pieces
	for _, p := range cache.pieces {
		p.Release()
	}

	if f := cache.filled.Load(); f != 0 {
		t.Fatalf("expected cache.filled == 0 after releasing all pieces, got %d", f)
	}
}

func TestL2Piece_MarkNotCompleteFiresCorruptionOnce(t *testing.T) {
	var corruptions atomic.Int32
	eng := &Engine{}
	eng.onPieceCorruption = func(hash string, pieceIndex int, pieceLen int64) {
		corruptions.Add(1)
	}

	stor := newL2Storage(1024*1024, eng)
	cache := newL2Cache(1024*1024, stor, eng)
	cache.pieceLength = 1024
	p := newL2Piece(0, cache)
	cache.pieces = []*l2Piece{p}

	// Allocate buffer and write data
	_, err := p.WriteAt([]byte("test data"), 0)
	if err != nil {
		t.Fatalf("WriteAt failed: %v", err)
	}
	_ = p.MarkComplete()

	// Concurrent MarkNotComplete
	const goroutines = 50
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			_ = p.MarkNotComplete()
		}()
	}
	wg.Wait()

	if c := corruptions.Load(); c != 1 {
		t.Fatalf("expected onPieceCorruption to fire exactly 1 time, got %d", c)
	}
}

func TestL2Storage_OpenTorrentReplacesPrevAndCloseRace(t *testing.T) {
	stor := newL2Storage(1024*1024, nil)
	hash1 := metainfo.NewHashFromHex("0123456789abcdef0123456789abcdef01234567")

	info := &metainfo.Info{
		PieceLength: 1024,
		Pieces:      make([]byte, 20),
	}

	t1, err := stor.OpenTorrent(context.Background(), info, hash1)
	if err != nil {
		t.Fatalf("OpenTorrent failed: %v", err)
	}
	c1 := stor.GetCache(hash1)
	if c1 == nil {
		t.Fatal("expected cache for hash1")
	}
	if c1.isClosed.Load() {
		t.Fatal("expected c1 to be open")
	}

	// Re-opening same hash replaces previous cache and closes it
	t2, err := stor.OpenTorrent(context.Background(), info, hash1)
	if err != nil {
		t.Fatalf("second OpenTorrent failed: %v", err)
	}
	c2 := stor.GetCache(hash1)
	if c2 == nil {
		t.Fatal("expected cache for hash1")
	}
	if c1 == c2 {
		t.Fatal("expected a new cache instance on second OpenTorrent")
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for !c1.isClosed.Load() && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if !c1.isClosed.Load() {
		t.Fatal("expected prev cache (c1) to be closed")
	}
	if c2.isClosed.Load() {
		t.Fatal("expected c2 to be open")
	}
	_ = t1
	_ = t2

	// Concurrent SetCapacity/Stats/GetCache/CloseHash/Close
	var wg sync.WaitGroup
	hashes := []metainfo.Hash{
		hash1,
		metainfo.NewHashFromHex("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
		metainfo.NewHashFromHex("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
	}

	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				h := hashes[j%len(hashes)]
				switch (id + j) % 5 {
				case 0:
					_, _ = stor.OpenTorrent(context.Background(), info, h)
				case 1:
					stor.SetCapacity(int64(1024 * (1024 + j)))
				case 2:
					_, _, _ = stor.Stats()
				case 3:
					_ = stor.GetCache(h)
				case 4:
					stor.CloseHash(h)
				}
			}
		}(i)
	}
	wg.Wait()

	_ = stor.Close()
}

func TestL2Cache_PriorityDiffAndNewReaderAfterClose(t *testing.T) {
	cache := newL2Cache(1024*1024, nil, nil)
	cache.pieceLength = 1024

	p0 := newL2Piece(0, cache)
	p1 := newL2Piece(1, cache)
	p2 := newL2Piece(2, cache)
	p3 := newL2Piece(3, cache)

	p0.Complete.Store(false)
	p1.Complete.Store(true)
	p2.Complete.Store(false)
	p3.Complete.Store(true)

	cache.pieces = []*l2Piece{p0, p1, p2, p3}

	cache.localPriority[0] = torrent.PiecePriorityHigh
	cache.localPriority[1] = torrent.PiecePriorityHigh
	cache.localPriority[2] = torrent.PiecePriorityHigh

	desired := map[int]torrenttypes.PiecePriority{
		2: torrent.PiecePriorityNow,
		3: torrent.PiecePriorityNormal,
	}

	batch := cache.syncPrioritiesLocked(desired)

	// Incomplete piece 0 removed from desired -> must be PiecePriorityNone
	if p, ok := batch[0]; !ok || p != torrent.PiecePriorityNone {
		t.Fatalf("expected batch[0] == PiecePriorityNone, got %v (ok=%v)", p, ok)
	}

	// Complete piece 1 removed from desired -> must NOT be in batch as PiecePriorityNone
	if p, ok := batch[1]; ok {
		t.Fatalf("expected complete piece 1 not to receive priority update, got %v", p)
	}

	// Updated piece 2
	if p, ok := batch[2]; !ok || p != torrent.PiecePriorityNow {
		t.Fatalf("expected batch[2] == PiecePriorityNow, got %v (ok=%v)", p, ok)
	}

	// Added piece 3
	if p, ok := batch[3]; !ok || p != torrent.PiecePriorityNormal {
		t.Fatalf("expected batch[3] == PiecePriorityNormal, got %v (ok=%v)", p, ok)
	}

	// Now check newL2Reader on closed cache with nil file
	closedCache := newL2Cache(1024*1024, nil, nil)
	closedCache.isClosed.Store(true)
	closedCache.readers = nil

	r := newL2Reader(nil, closedCache, nil, nil, context.Background())
	if !r.closed.Load() {
		t.Fatal("expected reader to be marked closed")
	}

	readBuf := make([]byte, 10)
	n, err := r.Read(readBuf)
	if err != io.ErrClosedPipe || n != 0 {
		t.Fatalf("expected Read on closed reader to return (0, ErrClosedPipe), got (%d, %v)", n, err)
	}

	if err := r.Close(); err != nil {
		t.Fatalf("expected Close on already-closed reader to return nil, got %v", err)
	}
}

func TestL2Storage_GlobalBudgetAndFreePoolCap(t *testing.T) {
	stor := newL2Storage(64<<20, nil)
	info := &metainfo.Info{
		PieceLength: 4 << 20,
		Pieces:      make([]byte, 20*20),
	}
	hA := metainfo.NewHashFromHex("1111111111111111111111111111111111111111")
	hB := metainfo.NewHashFromHex("2222222222222222222222222222222222222222")
	hC := metainfo.NewHashFromHex("3333333333333333333333333333333333333333")

	tA, err := stor.OpenTorrent(context.Background(), info, hA)
	if err != nil {
		t.Fatalf("OpenTorrent A failed: %v", err)
	}
	tB, err := stor.OpenTorrent(context.Background(), info, hB)
	if err != nil {
		t.Fatalf("OpenTorrent B failed: %v", err)
	}
	tC, err := stor.OpenTorrent(context.Background(), info, hC)
	if err != nil {
		t.Fatalf("OpenTorrent C failed: %v", err)
	}
	_ = tA
	_ = tB
	_ = tC

	cA := stor.GetCache(hA)
	cB := stor.GetCache(hB)
	cC := stor.GetCache(hC)
	if cA == nil || cB == nil || cC == nil {
		t.Fatal("expected all 3 caches to be non-nil")
	}

	buf := make([]byte, 4<<20)

	// Step 2. Verify rebalanceCapacities & global totalFilled:
	// Write 8 pieces (32 MB) to cache A and cache B (totalFilled == 64 MB).
	for i := 0; i < 8; i++ {
		if _, err := cA.pieces[i].WriteAt(buf, 0); err != nil {
			t.Fatalf("write cA piece %d failed: %v", i, err)
		}
		if _, err := cB.pieces[i].WriteAt(buf, 0); err != nil {
			t.Fatalf("write cB piece %d failed: %v", i, err)
		}
	}
	if got := stor.totalFilled.Load(); got != 64<<20 {
		t.Fatalf("expected stor.totalFilled == 64MB, got %d", got)
	}

	// Mark pieces complete, verify evictExcessGlobal() reduces totalFilled <= targetGlobal
	for i := 0; i < 8; i++ {
		_ = cA.pieces[i].MarkComplete()
		_ = cB.pieces[i].MarkComplete()
	}
	stor.evictExcessGlobal()
	targetGlobal := int64((64 << 20 * l2TargetFillPct) / 100)
	if got := stor.totalFilled.Load(); got > targetGlobal {
		t.Fatalf("expected totalFilled <= targetGlobal (%d), got %d", targetGlobal, got)
	}

	// Step 3. Verify eviction priority:
	// Add streamReaders = 1 on cache A, call stor.rebalanceCapacities().
	cA.streamReaders.Store(1)
	stor.rebalanceCapacities()
	if cA.GetCapacity() <= cB.GetCapacity() {
		t.Fatalf("expected streaming cA capacity (%d) > idle cB capacity (%d)", cA.GetCapacity(), cB.GetCapacity())
	}

	// Fill both caches above global budget and call evictExcessGlobal():
	// ensure idle cache B is evicted first.
	for i := 0; i < 8; i++ {
		if _, err := cA.pieces[i].WriteAt(buf, 0); err != nil {
			t.Fatalf("refill cA piece %d failed: %v", i, err)
		}
		_ = cA.pieces[i].MarkComplete()
		if _, err := cB.pieces[i].WriteAt(buf, 0); err != nil {
			t.Fatalf("refill cB piece %d failed: %v", i, err)
		}
		_ = cB.pieces[i].MarkComplete()
	}

	stor.evictExcessGlobal()
	if cB.filled.Load() >= cA.filled.Load() {
		t.Fatalf("expected idle cache B to be evicted before streaming cache A: cB.filled=%d, cA.filled=%d",
			cB.filled.Load(), cA.filled.Load())
	}

	// Reset stream readers on cA for next step
	cA.streamReaders.Store(0)
	stor.rebalanceCapacities()

	// Step 4. Verify global freePoolBytes cap:
	// Allocate and release 12 pieces of 4 MB on each of the 3 caches (total 144 MB of releases).
	for _, ch := range []*l2Cache{cA, cB, cC} {
		for i := 0; i < 12; i++ {
			p := ch.pieces[i]
			_, _ = p.WriteAt(buf, 0)
			p.Release()
		}
	}

	if fp := stor.freePoolBytes.Load(); fp > l2MaxFreePoolBytes {
		t.Fatalf("expected freePoolBytes <= %d, got %d", l2MaxFreePoolBytes, fp)
	}
	if fp := stor.freePoolBytes.Load(); fp <= 0 {
		t.Fatalf("expected freePoolBytes > 0 after release, got %d", fp)
	}

	// Close storage and check totalFilled == 0 and freePoolBytes == 0.
	if err := stor.Close(); err != nil {
		t.Fatalf("stor.Close failed: %v", err)
	}
	if tf := stor.totalFilled.Load(); tf != 0 {
		t.Fatalf("expected stor.totalFilled == 0 after Close, got %d", tf)
	}
	if fp := stor.freePoolBytes.Load(); fp != 0 {
		t.Fatalf("expected stor.freePoolBytes == 0 after Close, got %d", fp)
	}
}

func TestL2Cache_CalcLoadCountAggressiveNotInverted(t *testing.T) {
	stor := newL2Storage(256<<20, nil)
	cache := newL2Cache(256<<20, stor, nil)
	cache.pieceLength = 2 << 20 // 2 MiB
	cache.masterLimit.Store(25)

	cache.isAggressive.Store(false)
	nonAgg := cache.calcLoadCount(1)

	cache.isAggressive.Store(true)
	agg := cache.calcLoadCount(1)

	if agg < nonAgg {
		t.Fatalf("expected aggressive calcLoadCount (%d) >= non-aggressive (%d)", agg, nonAgg)
	}
	if agg != 25 || nonAgg != 20 {
		t.Fatalf("expected agg=25 and nonAgg=20 for 256MB/2MB budget, got agg=%d nonAgg=%d", agg, nonAgg)
	}

	// Ensure boundedDeadlineLead satisfies urgentHorizon (<= 2s).
	if boundedDeadlineLead > 2*time.Second {
		t.Fatalf("expected boundedDeadlineLead (%v) <= 2s urgentHorizon", boundedDeadlineLead)
	}
}

func TestL2Storage_RebalanceCapacitiesMovieSwitchColdStart(t *testing.T) {
	const totalCap = 256 << 20
	stor := newL2Storage(totalCap, nil)
	defer stor.Close()

	infoA := &metainfo.Info{
		PieceLength: 8 << 20,
		Pieces:      make([]byte, 16*20),
	}
	infoB := &metainfo.Info{
		PieceLength: 32 << 20,
		Pieces:      make([]byte, 4*20),
	}
	hA := metainfo.NewHashFromHex("aaaa000000000000000000000000000000000001")
	hB := metainfo.NewHashFromHex("bbbb000000000000000000000000000000000002")

	if _, err := stor.OpenTorrent(context.Background(), infoA, hA); err != nil {
		t.Fatalf("OpenTorrent A failed: %v", err)
	}
	if _, err := stor.OpenTorrent(context.Background(), infoB, hB); err != nil {
		t.Fatalf("OpenTorrent B failed: %v", err)
	}

	cA := stor.GetCache(hA)
	cB := stor.GetCache(hB)
	if cA == nil || cB == nil {
		t.Fatal("expected non-nil caches")
	}

	// Torrent A holds an active StreamReader (e.g., in 2m grace).
	cA.streamReaders.Store(1)
	cA.activeReaders.Store(1)
	stor.rebalanceCapacities()

	// Idle cache B gets min(totalCap/4=64MB, scanCap=128MB) = 64MB (2 pieces of 32MB).
	if idleShareB := cB.GetCapacity(); idleShareB != 64<<20 {
		t.Fatalf("expected idle cache B share == 64MB, got %dMB", idleShareB>>20)
	}

	// Simulate Torrent B starting cold via bounded FetchAhead (activeReaders 0 -> 1).
	rB := newL2ReaderOpts(nil, cB, nil, nil, context.Background(), true, 64<<20)
	defer rB.Close()

	// coldStartCap = max(64MB, 3*32MB=96MB) = 96MB; min(totalCap/2=128MB, 96MB) = 96MB.
	if got := cB.GetCapacity(); got != 96<<20 {
		t.Fatalf("expected cold-start cache B capacity == 96MB for 32MB pieces, got %dMB", got>>20)
	}

	// Closing bounded reader transitions activeReaders 1 -> 0 and rebalances back down.
	_ = rB.Close()
	if got := cB.GetCapacity(); got != 64<<20 {
		t.Fatalf("expected idle cache B capacity == 64MB after bounded reader Close, got %dMB", got>>20)
	}
}

func TestL2Cache_BoundedLingerClearsStaleDeadlines(t *testing.T) {
	const pieceLen = 4096
	const numPieces = 32
	stor := newL2Storage(32<<20, nil)
	defer stor.Close()

	cfg := torrent.NewDefaultClientConfig()
	cfg.DisableTCP = true
	cfg.DisableUTP = true
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisableWebtorrent = true
	cfg.DisableWebseeds = true
	cfg.DisableIPv6 = true
	cfg.AcceptPeerConnections = false
	cfg.DefaultStorage = stor

	cl, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer cl.Close()

	info := metainfo.Info{
		Name:        "linger-deadlines.mkv",
		Length:      numPieces * pieceLen,
		PieceLength: pieceLen,
		Pieces:      make([]byte, numPieces*20),
	}
	infoBytes, err := bencode.Marshal(&info)
	if err != nil {
		t.Fatalf("bencode.Marshal failed: %v", err)
	}
	spec := &torrent.TorrentSpec{
		AddTorrentOpts: torrent.AddTorrentOpts{
			InfoHash:                 metainfo.HashBytes(infoBytes),
			InfoBytes:                infoBytes,
			DisableInitialPieceCheck: true,
		},
	}
	tor, _, err := cl.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("AddTorrentSpec failed: %v", err)
	}

	cache := stor.GetCache(tor.InfoHash())
	if cache == nil {
		t.Fatal("expected non-nil cache")
	}
	cache.SetTorrent(tor)

	files := tor.Files()
	if len(files) != 1 {
		t.Fatalf("expected 1 torrent file, got %d", len(files))
	}
	file := files[0]

	// 1. Open bounded reader on [0..1], push deadlines, and close with linger enabled.
	r1 := newL2ReaderOpts(file, cache, nil, nil, context.Background(), true, 2*pieceLen)
	var tb1, te1 atomic.Int64
	tb1.Store(0)
	te1.Store(2 * pieceLen)
	r1.setTargetRangeSourceNoRefresh(&tb1, &te1)
	r1.setAllowLinger(true)
	r1.pushBoundedDeadlines()
	if got := tor.PieceDeadlineCount(); got != 2 {
		t.Fatalf("expected 2 deadlines for [0..1], got %d", got)
	}
	_ = r1.Close()
	if got := tor.PieceDeadlineCount(); got != 2 {
		t.Fatalf("expected 2 lingered deadlines on [0..1] after Close, got %d", got)
	}

	// 2. Seek / open new bounded reader on [10..11]: old linger deadlines [0..1] must be cleared.
	r2 := newL2ReaderOpts(file, cache, nil, nil, context.Background(), true, 2*pieceLen)
	var tb2, te2 atomic.Int64
	tb2.Store(10 * pieceLen)
	te2.Store(12 * pieceLen)
	r2.setTargetRangeSourceNoRefresh(&tb2, &te2)
	if _, err := r2.Seek(10*pieceLen, io.SeekStart); err != nil {
		t.Fatalf("r2.Seek failed: %v", err)
	}
	r2.setAllowLinger(true)
	r2.pushBoundedDeadlines()
	if got := tor.PieceDeadlineCount(); got != 2 {
		t.Fatalf("expected 2 deadlines (only [10..11], [0..1] cleared), got %d", got)
	}
	_ = r2.Close()

	// 3. Expire linger on [0..1] while another bounded reader is active on [20..20]: [0..1] cleared, [20..20] kept.
	rActive := newL2ReaderOpts(file, cache, nil, nil, context.Background(), true, pieceLen)
	var tbA, teA atomic.Int64
	tbA.Store(20 * pieceLen)
	teA.Store(21 * pieceLen)
	rActive.setTargetRangeSourceNoRefresh(&tbA, &teA)
	if _, err := rActive.Seek(20*pieceLen, io.SeekStart); err != nil {
		t.Fatalf("rActive.Seek failed: %v", err)
	}
	rActive.pushBoundedDeadlines()
	if got := tor.PieceDeadlineCount(); got != 1 {
		t.Fatalf("expected 1 deadline on [20..20] after rActive push, got %d", got)
	}

	rLinger := newL2ReaderOpts(file, cache, nil, nil, context.Background(), true, 2*pieceLen)
	var tbL, teL atomic.Int64
	tbL.Store(0)
	teL.Store(2 * pieceLen)
	rLinger.setTargetRangeSourceNoRefresh(&tbL, &teL)
	rLinger.setAllowLinger(true)
	rLinger.pushBoundedDeadlines()
	if got := tor.PieceDeadlineCount(); got != 3 {
		t.Fatalf("expected 3 deadlines ({0,1,20}), got %d", got)
	}
	_ = rLinger.Close()
	if got := tor.PieceDeadlineCount(); got != 3 {
		t.Fatalf("expected 3 deadlines while [0..1] lingers and [20..20] is active, got %d", got)
	}

	cache.expireBoundedLinger()
	if got := tor.PieceDeadlineCount(); got != 1 {
		t.Fatalf("expected 1 deadline ([20..20] preserved, [0..1] cleared) after expireBoundedLinger with active reader, got %d", got)
	}
	_ = rActive.Close()
	if got := tor.PieceDeadlineCount(); got != 0 {
		t.Fatalf("expected 0 deadlines after closing rActive, got %d", got)
	}

	// 4. Closing a bounded reader with allowLinger=true and disableLinger() clears prior linger deadlines.
	r4 := newL2ReaderOpts(file, cache, nil, nil, context.Background(), true, 2*pieceLen)
	r4.setTargetRangeSourceNoRefresh(&tbL, &teL)
	r4.setAllowLinger(true)
	r4.pushBoundedDeadlines()
	_ = r4.Close()
	if got := tor.PieceDeadlineCount(); got != 2 {
		t.Fatalf("expected 2 lingered deadlines on [0..1], got %d", got)
	}

	r5 := newL2ReaderOpts(file, cache, nil, nil, context.Background(), true, 2*pieceLen)
	r5.setAllowLinger(true)
	r5.disableLinger()
	_ = r5.Close()
	if got := tor.PieceDeadlineCount(); got != 0 {
		t.Fatalf("expected 0 deadlines after non-lingering bounded Close cleared prior linger, got %d", got)
	}
}
