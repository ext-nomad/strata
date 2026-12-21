package swarm

import (
	"context"
	"io"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"

	"strata/internal/policy"
)

type mockControlTorrentReader struct {
	enteredOnce sync.Once
	enteredCh   chan struct{}
	releaseCh   chan struct{}
	raCh        chan int64
	lastRA      atomic.Int64
	closed      atomic.Bool
}

func (m *mockControlTorrentReader) SetContext(context.Context) {}

func (m *mockControlTorrentReader) Read(p []byte) (int, error) {
	return m.ReadContext(context.Background(), p)
}

func (m *mockControlTorrentReader) ReadContext(ctx context.Context, p []byte) (int, error) {
	if m.enteredCh != nil {
		m.enteredOnce.Do(func() { close(m.enteredCh) })
	}
	if m.releaseCh != nil {
		select {
		case <-m.releaseCh:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return len(p), nil
}

func (m *mockControlTorrentReader) Seek(offset int64, whence int) (int64, error) {
	return offset, nil
}

func (m *mockControlTorrentReader) Close() error {
	m.closed.Store(true)
	return nil
}

func (m *mockControlTorrentReader) SetReadahead(n int64) {
	m.lastRA.Store(n)
	if m.raCh != nil {
		select {
		case m.raCh <- n:
		default:
		}
	}
}

func (m *mockControlTorrentReader) SetReadaheadFunc(torrent.ReadaheadFunc) {}
func (m *mockControlTorrentReader) SetResponsive()                         {}
func (m *mockControlTorrentReader) SetNonResponsive()                      {}

var _ torrent.Reader = (*mockControlTorrentReader)(nil)

func TestTorrentControlAggregation_SharedHashIsolation(t *testing.T) {
	eng := &Engine{
		torrents: make(map[metainfo.Hash]*Torrent),
	}
	hash := metainfo.HashBytes([]byte("shared-hash-isolation-test"))
	hashHex := hash.HexString()

	c := newL2Cache(32<<20, nil, eng)
	tor := &Torrent{engine: eng}
	tor.cache.Store(c)
	eng.torrents[hash] = tor

	r1 := eng.NewStreamReader(hashHex, 0, 100<<20)
	r2 := eng.NewStreamReader(hashHex, 1, 100<<20)

	// Reader 1 asserts backpressure + braking, reader 2 streams at 500 KB/s without backpressure.
	r1.ApplyControl(ReaderSwarmControl{
		Braking:      true,
		Backpressure: true,
		Priority:     true,
	})
	r2.ApplyControl(ReaderSwarmControl{
		RateLimitKB:  500,
		Braking:      false,
		Backpressure: false,
		Priority:     true,
	})

	if got := tor.DownloadRateLimit(); got != 500 {
		t.Fatalf("expected DownloadRateLimit() == 500, got %d", got)
	}
	if tor.IsBackpressure() {
		t.Fatal("expected IsBackpressure() == false while r2 is not backpressured")
	}
	if !tor.IsPriority() {
		t.Fatal("expected IsPriority() == true")
	}

	// Reader 2 also enters backpressure + braking -> aggregate backpressure becomes true, rate limit drops to 0.
	r2.ApplyControl(ReaderSwarmControl{
		RateLimitKB:  0,
		Braking:      true,
		Backpressure: true,
		Priority:     true,
	})

	if !tor.IsBackpressure() {
		t.Fatal("expected IsBackpressure() == true when all readers are backpressured")
	}
	if got := tor.DownloadRateLimit(); got != 0 {
		t.Fatalf("expected DownloadRateLimit() == 0, got %d", got)
	}

	// Closing both readers clears all reader-derived priority and backpressure state.
	_ = r1.Close()
	_ = r2.Close()

	if tor.IsPriority() {
		t.Fatal("expected IsPriority() == false after both readers close")
	}
	if tor.IsBackpressure() {
		t.Fatal("expected IsBackpressure() == false after both readers close")
	}
}

func TestTorrentControl_ClosedReaderIgnoredByApplyControl(t *testing.T) {
	eng := &Engine{
		torrents: make(map[metainfo.Hash]*Torrent),
	}
	hash := metainfo.HashBytes([]byte("closed-reader-ignored-test"))
	hashHex := hash.HexString()

	c := newL2Cache(32<<20, nil, eng)
	tor := &Torrent{engine: eng}
	tor.cache.Store(c)
	eng.torrents[hash] = tor

	r := eng.NewStreamReader(hashHex, 0, 100<<20)
	r.ApplyControl(ReaderSwarmControl{Priority: true})
	if !tor.IsPriority() {
		t.Fatal("expected IsPriority() == true before Close")
	}

	if err := r.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	if r.ApplyControl(ReaderSwarmControl{
		Priority:     true,
		Backpressure: true,
		Braking:      true,
		RateLimitKB:  500,
	}) {
		t.Fatal("expected ApplyControl on closed reader to return false")
	}

	if tor.IsPriority() {
		t.Fatal("expected IsPriority() == false after Close and ApplyControl")
	}
	if tor.IsBackpressure() {
		t.Fatal("expected IsBackpressure() == false after Close and ApplyControl")
	}
	if got := tor.DownloadRateLimit(); got != 0 {
		t.Fatalf("expected DownloadRateLimit() == 0 after Close and ApplyControl, got %d", got)
	}
}

func TestTorrentPriorityHolders_KeyedLifecycle(t *testing.T) {
	tor := &Torrent{}

	tor.setPriorityHolder("ep1", true)
	if !tor.IsPriority() {
		t.Fatal("expected IsPriority() == true after adding ep1")
	}

	tor.setPriorityHolder("ep2", true)
	if !tor.IsPriority() {
		t.Fatal("expected IsPriority() == true after adding ep2")
	}

	tor.setPriorityHolder("ep1", false)
	if !tor.IsPriority() {
		t.Fatal("expected IsPriority() == true while ep2 still holds priority")
	}

	tor.setPriorityHolder("ep2", false)
	if tor.IsPriority() {
		t.Fatal("expected IsPriority() == false after all holders released")
	}
}

func TestL2Reader_SetBackpressureWhileInFlightAppliesReadaheadZero(t *testing.T) {
	stor := newL2Storage(32<<20, nil)
	defer stor.Close()

	c := newL2Cache(8<<20, stor, nil)
	c.pieceLength = 4096
	c.pieceCount = 8
	c.pieces = make([]*l2Piece, 8)
	for i := range c.pieces {
		c.pieces[i] = &l2Piece{Id: i}
	}

	mockTR := &mockControlTorrentReader{
		enteredCh: make(chan struct{}),
		releaseCh: make(chan struct{}),
		raCh:      make(chan int64, 8),
	}

	r := &l2Reader{
		tr:              mockTR,
		cache:           c,
		lastPushedPiece: -1,
		lastPrioPiece:   -1,
		lastPrioTBegin:  -1,
		lastPrioTEnd:    -1,
		readahead:       1 << 20,
	}
	r.isUse.Store(true)
	c.muReaders.Lock()
	c.readers[r] = struct{}{}
	c.muReaders.Unlock()
	c.streamReaders.Store(1)
	c.activeReaders.Store(1)

	readDone := make(chan error, 1)
	go func() {
		buf := make([]byte, 512)
		_, err := r.ReadContext(context.Background(), buf)
		readDone <- err
	}()

	select {
	case <-mockTR.enteredCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ReadContext to block in underlying torrent.Reader")
	}

	// While ReadContext is blocked (inFlight > 0), SetBackpressure(true) must synchronously push SetReadahead(0).
	if !r.SetBackpressure(true) {
		t.Fatal("expected SetBackpressure(true) to report state change")
	}

	select {
	case ra := <-mockTR.raCh:
		if ra != 0 {
			t.Fatalf("expected SetReadahead(0), got %d", ra)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SetReadahead(0) while ReadContext was in-flight")
	}

	// Verify ReadContext has not exited yet (it remained blocked until releaseCh closes).
	select {
	case err := <-readDone:
		t.Fatalf("ReadContext exited unexpectedly before release: %v", err)
	default:
	}

	close(mockTR.releaseCh)
	select {
	case err := <-readDone:
		if err != nil {
			t.Fatalf("ReadContext returned unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ReadContext to finish after release")
	}

	_ = r.Close()
}

func TestL2Reader_ReadContextSkipsRedundantPriorityRefreshWithinPiece(t *testing.T) {
	const pieceLen = 4096
	const numPieces = 16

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
		Name:        "prio-skip-test.mkv",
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

	c := stor.GetCache(tor.InfoHash())
	if c == nil {
		t.Fatal("expected non-nil l2Cache")
	}
	c.SetTorrent(tor)

	files := tor.Files()
	if len(files) != 1 {
		t.Fatalf("expected 1 file, got %d", len(files))
	}

	r := newL2Reader(files[0], c, nil, nil, context.Background())
	defer r.Close()

	mockTR := &mockControlTorrentReader{}
	r.mu.Lock()
	origTR := r.tr
	r.tr = mockTR
	r.mu.Unlock()
	if origTR != nil {
		_ = origTR.Close()
	}

	// 1. First small read in piece 0 triggers refreshPriorities().
	buf := make([]byte, 128)
	if _, err := r.ReadContext(context.Background(), buf); err != nil && err != io.EOF {
		t.Fatalf("read 1 failed: %v", err)
	}
	c.muPriority.Lock()
	_, hasPiece0 := c.localPriority[0]
	delete(c.localPriority, 0)
	c.muPriority.Unlock()
	if !hasPiece0 {
		t.Fatal("expected initial ReadContext in piece 0 to populate priority for piece 0")
	}

	// 2. Subsequent small reads within piece 0 must NOT trigger refreshPriorities().
	for i := 0; i < 3; i++ {
		if _, err := r.ReadContext(context.Background(), buf); err != nil && err != io.EOF {
			t.Fatalf("intra-piece read %d failed: %v", i, err)
		}
		c.muPriority.Lock()
		_, repopulated := c.localPriority[0]
		c.muPriority.Unlock()
		if repopulated {
			t.Fatalf("intra-piece read %d unexpectedly triggered refreshPriorities", i)
		}
	}

	// 3. Crossing into piece 1 MUST trigger refreshPriorities() again.
	crossBuf := make([]byte, pieceLen)
	if _, err := r.ReadContext(context.Background(), crossBuf); err != nil && err != io.EOF {
		t.Fatalf("cross-piece read failed: %v", err)
	}
	c.muPriority.Lock()
	_, hasPiece1 := c.localPriority[1]
	c.muPriority.Unlock()
	if !hasPiece1 {
		t.Fatal("expected ReadContext crossing into piece 1 to trigger refreshPriorities")
	}
}

func TestL2Cache_ActiveProtectedDeadlineRanges(t *testing.T) {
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
		Name:        "protected-deadlines.mkv",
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

	c := stor.GetCache(tor.InfoHash())
	if c == nil {
		t.Fatal("expected non-nil l2Cache")
	}
	c.SetTorrent(tor)

	files := tor.Files()
	if len(files) != 1 {
		t.Fatalf("expected 1 file, got %d", len(files))
	}
	file := files[0]

	rStream1 := newL2Reader(file, c, nil, nil, context.Background())
	defer rStream1.Close()
	rStream2 := newL2Reader(file, c, nil, nil, context.Background())
	defer rStream2.Close()
	rBounded := newL2ReaderOpts(file, c, nil, nil, context.Background(), true, 3*pieceLen)
	defer rBounded.Close()

	now := time.Now()
	rStream1.mu.Lock()
	rStream1.lastPushedStart = 2
	rStream1.lastPushedCount = 3
	rStream1.deadlineSetAt = now
	rStream1.mu.Unlock()

	rStream2.mu.Lock()
	rStream2.lastPushedStart = 6
	rStream2.lastPushedCount = 3
	rStream2.deadlineSetAt = now
	rStream2.mu.Unlock()

	rBounded.mu.Lock()
	rBounded.boundedDeadlineStart = 12
	rBounded.boundedDeadlineCount = 3
	rBounded.boundedDeadlineDue = now.Add(time.Second)
	rBounded.mu.Unlock()

	c.muReaders.Lock()
	c.setBoundedLingerLocked(18, 20, 5*time.Second)
	c.muReaders.Unlock()

	gotExcluded := c.activeProtectedDeadlineRanges(rStream1)
	wantExcluded := []policy.PieceRange{
		{Start: 6, End: 8},
		{Start: 12, End: 14},
		{Start: 18, End: 20},
	}
	if !reflect.DeepEqual(gotExcluded, wantExcluded) {
		t.Fatalf("activeProtectedDeadlineRanges(rStream1) = %+v, want %+v", gotExcluded, wantExcluded)
	}

	gotAll := c.activeProtectedDeadlineRanges(nil)
	wantAll := []policy.PieceRange{
		{Start: 2, End: 4},
		{Start: 6, End: 8},
		{Start: 12, End: 14},
		{Start: 18, End: 20},
	}
	if !reflect.DeepEqual(gotAll, wantAll) {
		t.Fatalf("activeProtectedDeadlineRanges(nil) = %+v, want %+v", gotAll, wantAll)
	}

	rStream1.mu.Lock()
	rStream1.lastPushedStart = 2
	rStream1.lastPushedCount = 6
	rStream1.mu.Unlock()

	tor.SetStreamDeadlines(2, 7, now.Add(time.Second), 100*time.Millisecond)
	rStream1.clearDeadlines()
	if got := tor.PieceDeadlineCount(); got != 3 {
		t.Fatalf("expected 3 protected deadlines preserved after rStream1.clearDeadlines(), got %d", got)
	}
}
