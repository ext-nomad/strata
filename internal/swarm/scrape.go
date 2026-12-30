package swarm

import (
	"context"
	"log/slog"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/tracker/udp"
)

// ScrapeCounts holds BEP 15 UDP tracker scrape counts for one infohash.
type ScrapeCounts struct {
	Seeders   int
	Completed int
	Leechers  int
}

type scrapeCacheEntry struct {
	counts ScrapeCounts
	at     time.Time
}

var defaultUDPScrapeTrackers = []string{
	"udp://open.stealth.si:80/announce",
	"udp://exodus.desync.com:6969/announce",
	"udp://tracker.opentrackr.org:1337/announce",
	"udp://tracker.torrent.eu.org:451/announce",
	"udp://explodie.org:6969/announce",
}

var (
	udpScrapeTimeout        = 3 * time.Second
	udpScrapeStragglerGrace = 400 * time.Millisecond
	udpScrapeBatchSize      = 64
	udpScrapeCacheTTL       = 3 * time.Minute
	udpScrapeCacheMax       = 2048
)

type trackerScrapeResult struct {
	responded bool
	counts    map[string]ScrapeCounts
}

// ScrapeUDP performs a batched BEP 15 UDP scrape against public trackers and returns
// merged maximum counts per lowercase hex infohash along with how many trackers answered.
func (e *Engine) ScrapeUDP(ctx context.Context, hashes []string) (map[string]ScrapeCounts, int) {
	if e == nil || e.isEngineClosed() || e.transport.DisableTrackers || len(hashes) == 0 {
		return nil, 0
	}

	seen := make(map[string]struct{}, len(hashes))
	unique := make([]metainfo.Hash, 0, len(hashes))
	keys := make([]string, 0, len(hashes))
	for _, raw := range hashes {
		ih, err := ParseInfoHash(raw)
		if err != nil {
			continue
		}
		key := strings.ToLower(ih.HexString())
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		unique = append(unique, ih)
		keys = append(keys, key)
	}
	if len(unique) == 0 {
		return nil, 0
	}

	now := time.Now()
	result := make(map[string]ScrapeCounts, len(unique))
	uncached := make([]metainfo.Hash, 0, len(unique))
	cachedHits := 0

	e.scrapeMu.Lock()
	for i, key := range keys {
		if ent, ok := e.scrapeCache[key]; ok && now.Sub(ent.at) < udpScrapeCacheTTL {
			result[key] = ent.counts
			cachedHits++
			continue
		}
		uncached = append(uncached, unique[i])
	}
	trackers := e.scrapeTrackers
	e.scrapeMu.Unlock()

	if len(uncached) == 0 {
		return result, 1
	}
	if len(trackers) == 0 {
		trackers = defaultUDPScrapeTrackers
	}

	network := "udp4"
	if e.Config().EnableIPv6 {
		network = "udp"
	}

	fresh, responded := scrapeUDPTrackers(ctx, trackers, network, uncached)
	if responded == 0 {
		if cachedHits > 0 {
			return result, 1
		}
		return nil, 0
	}

	cacheAt := time.Now()
	e.scrapeMu.Lock()
	if e.scrapeCache == nil {
		e.scrapeCache = make(map[string]scrapeCacheEntry, len(fresh))
	}
	for k, c := range fresh {
		e.scrapeCache[k] = scrapeCacheEntry{counts: c, at: cacheAt}
	}
	pruneScrapeCacheLocked(e.scrapeCache, cacheAt)
	e.scrapeMu.Unlock()

	for k, c := range fresh {
		result[k] = c
	}
	return result, responded
}

func pruneScrapeCacheLocked(cache map[string]scrapeCacheEntry, now time.Time) {
	for k, ent := range cache {
		if now.Sub(ent.at) >= udpScrapeCacheTTL {
			delete(cache, k)
		}
	}
	for len(cache) > udpScrapeCacheMax {
		var oldestKey string
		var oldestAt time.Time
		first := true
		for k, ent := range cache {
			if first || ent.at.Before(oldestAt) {
				oldestKey = k
				oldestAt = ent.at
				first = false
			}
		}
		if first {
			break
		}
		delete(cache, oldestKey)
	}
}

func parseUDPTrackerHosts(trackers []string) []string {
	seen := make(map[string]struct{}, len(trackers))
	hosts := make([]string, 0, len(trackers))
	for _, raw := range trackers {
		u, err := url.Parse(strings.TrimSpace(raw))
		if err != nil || u == nil {
			continue
		}
		scheme := strings.ToLower(u.Scheme)
		if scheme != "udp" && scheme != "udp4" && scheme != "udp6" {
			continue
		}
		host := u.Hostname()
		port := u.Port()
		if host == "" || port == "" {
			continue
		}
		hp := net.JoinHostPort(host, port)
		if _, dup := seen[hp]; dup {
			continue
		}
		seen[hp] = struct{}{}
		hosts = append(hosts, hp)
	}
	return hosts
}

func betterScrapeCounts(cand, cur ScrapeCounts) bool {
	if cand.Seeders != cur.Seeders {
		return cand.Seeders > cur.Seeders
	}
	if cand.Leechers != cur.Leechers {
		return cand.Leechers > cur.Leechers
	}
	return cand.Completed > cur.Completed
}

func scrapeUDPTrackers(ctx context.Context, trackers []string, network string, hashes []metainfo.Hash) (map[string]ScrapeCounts, int) {
	hosts := parseUDPTrackerHosts(trackers)
	if len(hosts) == 0 || len(hashes) == 0 {
		return nil, 0
	}
	if ctx == nil {
		ctx = context.Background()
	}

	batchSize := udpScrapeBatchSize
	if batchSize <= 0 {
		batchSize = 64
	}

	scrapeCtx, cancel := context.WithTimeout(ctx, udpScrapeTimeout)
	sock := &udp.Socket{
		Network: network,
		Logger:  slog.New(slog.DiscardHandler),
	}

	doneCh := make(chan trackerScrapeResult, len(hosts))
	var wg sync.WaitGroup
	for _, host := range hosts {
		host := host
		wg.Add(1)
		go func() {
			defer wg.Done()
			res := trackerScrapeResult{}
			cc, err := udp.NewConnClient(udp.NewConnClientOpts{
				Host:   host,
				Socket: sock,
			})
			if err != nil {
				doneCh <- res
				return
			}
			defer func() { _ = cc.Close() }()

			counts := make(map[string]ScrapeCounts, len(hashes))
			for start := 0; start < len(hashes); start += batchSize {
				if scrapeCtx.Err() != nil {
					break
				}
				end := min(start+batchSize, len(hashes))
				batch := make([]udp.InfoHash, end-start)
				for i, h := range hashes[start:end] {
					batch[i] = udp.InfoHash(h)
				}
				resp, err := cc.Client.Scrape(scrapeCtx, batch)
				if err != nil || len(resp) == 0 {
					continue
				}
				res.responded = true
				for i := 0; i < len(resp) && i < len(batch); i++ {
					key := strings.ToLower(hashes[start+i].HexString())
					item := ScrapeCounts{
						Seeders:   max(0, int(resp[i].Seeders)),
						Completed: max(0, int(resp[i].Completed)),
						Leechers:  max(0, int(resp[i].Leechers)),
					}
					if cur, ok := counts[key]; !ok || betterScrapeCounts(item, cur) {
						counts[key] = item
					}
				}
			}
			if res.responded {
				res.counts = counts
			}
			doneCh <- res
		}()
	}

	minQuorum := min(2, len(hosts))
	finished := 0
	responded := 0
	var collected []trackerScrapeResult
	var stragglerTimer *time.Timer
	var stragglerCh <-chan time.Time

loop:
	for finished < len(hosts) {
		select {
		case res := <-doneCh:
			finished++
			if res.responded {
				responded++
				collected = append(collected, res)
				if responded >= minQuorum && stragglerTimer == nil && finished < len(hosts) {
					stragglerTimer = time.NewTimer(udpScrapeStragglerGrace)
					stragglerCh = stragglerTimer.C
				}
			}
		case <-stragglerCh:
			break loop
		case <-scrapeCtx.Done():
			break loop
		}
	}

	if stragglerTimer != nil {
		stragglerTimer.Stop()
	}
	cancel()
	_ = sock.Close()
	wg.Wait()

	for {
		select {
		case res := <-doneCh:
			if res.responded {
				responded++
				collected = append(collected, res)
			}
		default:
			if responded == 0 {
				return nil, 0
			}
			merged := make(map[string]ScrapeCounts, len(hashes))
			for _, res := range collected {
				for k, c := range res.counts {
					if cur, ok := merged[k]; !ok || betterScrapeCounts(c, cur) {
						merged[k] = c
					}
				}
			}
			return merged, responded
		}
	}
}
