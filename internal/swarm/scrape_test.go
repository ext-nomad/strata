package swarm

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/tracker/udp"
)

type mockUDPScrapeTracker struct {
	pc        net.PacketConn
	url       string
	counts    map[metainfo.Hash]ScrapeCounts
	silent    bool
	scrapeHit atomic.Int64
	done      chan struct{}
}

func startMockUDPScrapeTracker(t *testing.T, counts map[metainfo.Hash]ScrapeCounts, silent bool) *mockUDPScrapeTracker {
	t.Helper()
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen udp4: %v", err)
	}
	m := &mockUDPScrapeTracker{
		pc:     pc,
		url:    "udp://" + pc.LocalAddr().String() + "/announce",
		counts: counts,
		silent: silent,
		done:   make(chan struct{}),
	}
	go m.serve()
	t.Cleanup(func() {
		_ = pc.Close()
		<-m.done
	})
	return m
}

func (m *mockUDPScrapeTracker) serve() {
	defer close(m.done)
	buf := make([]byte, 4096)
	const connID uint64 = 0x123456789abcdef0
	for {
		n, addr, err := m.pc.ReadFrom(buf)
		if err != nil {
			return
		}
		if m.silent || n < 16 {
			continue
		}
		action := udp.Action(binary.BigEndian.Uint32(buf[8:12]))
		tid := binary.BigEndian.Uint32(buf[12:16])
		switch action {
		case udp.ActionConnect:
			var resp bytes.Buffer
			_ = binary.Write(&resp, binary.BigEndian, udp.ResponseHeader{
				Action:        udp.ActionConnect,
				TransactionId: int32(tid),
			})
			_ = binary.Write(&resp, binary.BigEndian, udp.ConnectionResponse{ConnectionId: connID})
			_, _ = m.pc.WriteTo(resp.Bytes(), addr)
		case udp.ActionScrape:
			m.scrapeHit.Add(1)
			payload := buf[16:n]
			var resp bytes.Buffer
			_ = binary.Write(&resp, binary.BigEndian, udp.ResponseHeader{
				Action:        udp.ActionScrape,
				TransactionId: int32(tid),
			})
			for off := 0; off+20 <= len(payload); off += 20 {
				var ih metainfo.Hash
				copy(ih[:], payload[off:off+20])
				c := m.counts[ih]
				_ = binary.Write(&resp, binary.BigEndian, udp.ScrapeInfohashResult{
					Seeders:   int32(c.Seeders),
					Completed: int32(c.Completed),
					Leechers:  int32(c.Leechers),
				})
			}
			_, _ = m.pc.WriteTo(resp.Bytes(), addr)
		}
	}
}

func makeTestHash(b byte) metainfo.Hash {
	var h metainfo.Hash
	h[0] = b
	h[19] = b
	return h
}

func saveScrapeVars(t *testing.T) {
	t.Helper()
	origTimeout := udpScrapeTimeout
	origGrace := udpScrapeStragglerGrace
	origBatch := udpScrapeBatchSize
	origTTL := udpScrapeCacheTTL
	t.Cleanup(func() {
		udpScrapeTimeout = origTimeout
		udpScrapeStragglerGrace = origGrace
		udpScrapeBatchSize = origBatch
		udpScrapeCacheTTL = origTTL
	})
}

func TestScrapeUDP_MultiTrackerMaxMerge(t *testing.T) {
	saveScrapeVars(t)
	h1 := makeTestHash(0x11)
	h2 := makeTestHash(0x22)

	t1 := startMockUDPScrapeTracker(t, map[metainfo.Hash]ScrapeCounts{
		h1: {Seeders: 3, Completed: 10, Leechers: 1},
		h2: {Seeders: 29, Completed: 100, Leechers: 5},
	}, false)
	t2 := startMockUDPScrapeTracker(t, map[metainfo.Hash]ScrapeCounts{
		h1: {Seeders: 12, Completed: 20, Leechers: 4},
		h2: {Seeders: 15, Completed: 50, Leechers: 8},
	}, false)

	eng := NewEngine(EngineOptions{})
	eng.scrapeTrackers = []string{t1.url, t2.url}

	got, responded := eng.ScrapeUDP(context.Background(), []string{h1.HexString(), h2.HexString(), h1.HexString()})
	if responded != 2 {
		t.Fatalf("responded = %d, want 2", responded)
	}
	if got[h1.HexString()] != (ScrapeCounts{Seeders: 12, Completed: 20, Leechers: 4}) {
		t.Errorf("h1 = %+v, want {Seeders:12 Completed:20 Leechers:4}", got[h1.HexString()])
	}
	if got[h2.HexString()] != (ScrapeCounts{Seeders: 29, Completed: 100, Leechers: 5}) {
		t.Errorf("h2 = %+v, want {Seeders:29 Completed:100 Leechers:5}", got[h2.HexString()])
	}
}

func TestScrapeUDP_BatchChunking(t *testing.T) {
	saveScrapeVars(t)
	udpScrapeBatchSize = 2

	counts := make(map[metainfo.Hash]ScrapeCounts)
	hashes := make([]string, 5)
	for i := range hashes {
		h := makeTestHash(byte(i + 1))
		hashes[i] = h.HexString()
		counts[h] = ScrapeCounts{Seeders: (i + 1) * 7, Completed: i + 10, Leechers: i}
	}

	tr := startMockUDPScrapeTracker(t, counts, false)
	eng := NewEngine(EngineOptions{})
	eng.scrapeTrackers = []string{tr.url}

	got, responded := eng.ScrapeUDP(context.Background(), hashes)
	if responded != 1 {
		t.Fatalf("responded = %d, want 1", responded)
	}
	if hits := tr.scrapeHit.Load(); hits != 3 {
		t.Fatalf("scrape hits = %d, want 3 (batches of 2, 2, 1)", hits)
	}
	for i, hex := range hashes {
		want := ScrapeCounts{Seeders: (i + 1) * 7, Completed: i + 10, Leechers: i}
		if got[hex] != want {
			t.Errorf("hash %d = %+v, want %+v", i, got[hex], want)
		}
	}
}

func TestScrapeUDP_StragglerEarlyExit(t *testing.T) {
	saveScrapeVars(t)
	udpScrapeTimeout = 3 * time.Second
	udpScrapeStragglerGrace = 100 * time.Millisecond

	h := makeTestHash(0x33)
	t1 := startMockUDPScrapeTracker(t, map[metainfo.Hash]ScrapeCounts{h: {Seeders: 5}}, false)
	t2 := startMockUDPScrapeTracker(t, map[metainfo.Hash]ScrapeCounts{h: {Seeders: 9}}, false)
	blackhole := startMockUDPScrapeTracker(t, nil, true)

	eng := NewEngine(EngineOptions{})
	eng.scrapeTrackers = []string{t1.url, t2.url, blackhole.url}

	start := time.Now()
	got, responded := eng.ScrapeUDP(context.Background(), []string{h.HexString()})
	elapsed := time.Since(start)

	if responded != 2 {
		t.Fatalf("responded = %d, want 2", responded)
	}
	if got[h.HexString()].Seeders != 9 {
		t.Errorf("seeders = %d, want 9", got[h.HexString()].Seeders)
	}
	if elapsed >= 1500*time.Millisecond {
		t.Errorf("straggler early exit took %v, expected well below %v", elapsed, udpScrapeTimeout)
	}
}

func TestScrapeUDP_AllSilentDoesNotCache(t *testing.T) {
	saveScrapeVars(t)
	udpScrapeTimeout = 200 * time.Millisecond

	h := makeTestHash(0x44)
	silent := startMockUDPScrapeTracker(t, nil, true)

	eng := NewEngine(EngineOptions{})
	eng.scrapeTrackers = []string{silent.url}

	got, responded := eng.ScrapeUDP(context.Background(), []string{h.HexString()})
	if responded != 0 || got != nil {
		t.Fatalf("got (%v, %d), want (nil, 0)", got, responded)
	}
	eng.scrapeMu.Lock()
	cacheLen := len(eng.scrapeCache)
	eng.scrapeMu.Unlock()
	if cacheLen != 0 {
		t.Fatalf("expected empty cache when all trackers are silent, got %d entries", cacheLen)
	}
}

func TestScrapeUDP_CacheHitSkipsTracker(t *testing.T) {
	saveScrapeVars(t)
	udpScrapeCacheTTL = time.Minute

	h := makeTestHash(0x55)
	tr := startMockUDPScrapeTracker(t, map[metainfo.Hash]ScrapeCounts{
		h: {Seeders: 21, Completed: 42, Leechers: 3},
	}, false)

	eng := NewEngine(EngineOptions{})
	eng.scrapeTrackers = []string{tr.url}

	got1, resp1 := eng.ScrapeUDP(context.Background(), []string{h.HexString()})
	if resp1 != 1 || got1[h.HexString()].Seeders != 21 {
		t.Fatalf("first scrape = (%v, %d), want seeders=21, responded=1", got1, resp1)
	}
	hitsAfterFirst := tr.scrapeHit.Load()

	got2, resp2 := eng.ScrapeUDP(context.Background(), []string{h.HexString()})
	if resp2 != 1 || got2[h.HexString()].Seeders != 21 {
		t.Fatalf("second scrape = (%v, %d), want cached seeders=21, responded=1", got2, resp2)
	}
	if tr.scrapeHit.Load() != hitsAfterFirst {
		t.Fatalf("expected cache hit without contacting tracker again (hits %d -> %d)", hitsAfterFirst, tr.scrapeHit.Load())
	}
}
