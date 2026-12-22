package prowlarr

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strata/pkg/logging"
	"strings"
	"sync"
	"time"

	"strata/internal/catalog"
	"strata/internal/catalog/library"

	"github.com/anacrolix/torrent/metainfo"
)

const (
	// searchTimeout bounds the whole parallel search. Measured: 3-7s idle, more under sync
	// load, so the previous 25s turned a busy Prowlarr into "no releases found".
	searchTimeout = 45 * time.Second
	// resolveHashTimeout bounds one 301->magnet lookup through Prowlarr's download proxy.
	resolveHashTimeout = 20 * time.Second
)

// Option configures Client.
type Option func(*Client)

// WithHTTPClient overrides the underlying http.Client.
func WithHTTPClient(hc *http.Client) Option {
	return func(c *Client) {
		if hc != nil {
			c.httpClient = hc
		}
	}
}

// WithProxy sets the proxy function for HTTP requests.
func WithProxy(p catalog.ProxyFunc) Option {
	return func(c *Client) {
		c.proxy = p
	}
}

// WithRetry sets the retry policy.
func WithRetry(r *catalog.RetryPolicy) Option {
	return func(c *Client) {
		c.retry = r
	}
}

// WithLogger sets the logger.
func WithLogger(l *logging.Logger) Option {
	return func(c *Client) {
		if l != nil {
			c.logger = l
		}
	}
}

// Client queries the Prowlarr API and returns results in Stremio/Torrentio format.
// Thread-safe: all methods are safe for concurrent use.
type Client struct {
	mu         sync.RWMutex
	cfg        ConfigProwlarr
	httpClient *http.Client
	proxy      catalog.ProxyFunc
	retry      *catalog.RetryPolicy
	logger     *logging.Logger
	searchURL  string
}

func (c *Client) log() *logging.Logger {
	if c.logger != nil {
		return c.logger
	}
	return logging.New("Prowlarr")
}

// UpdateConfig updates Prowlarr configuration dynamically on hot reload.
func (c *Client) UpdateConfig(cfg ConfigProwlarr) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cfg = cfg
	c.searchURL = strings.TrimRight(cfg.URL, "/") + "/api/v1/search"
}

func (c *Client) getParams() (apiKey, indexerIDs, searchURL string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.cfg.APIKey, c.cfg.IndexerIDS, c.searchURL
}

// NewClient creates a Prowlarr client from the given configuration.
// Returns nil if Prowlarr is not enabled.
func NewClient(cfg ConfigProwlarr, opts ...Option) *Client {
	if !cfg.Enabled {
		return nil
	}

	c := &Client{
		cfg:       cfg,
		logger:    logging.New("Prowlarr"),
		searchURL: strings.TrimRight(cfg.URL, "/") + "/api/v1/search",
	}

	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}

	if c.httpClient == nil {
		c.httpClient = catalog.NewClient(searchTimeout+5*time.Second, c.proxy)
	}

	return c
}

// FetchTorrents queries Prowlarr and returns Stremio-format streams.
// contentType is "movie" or "series". title is the show/movie name.
// year is the release year and is only used as a keyword-search qualifier for movies
// (a series' year reflects season 1's air date, not later seasons, so it isn't used there).
// seasons is optional and used for series keyword search (e.g. "title s01").
//
// An error means the search itself did not complete - every query failed or timed out.
// That is not the same as a search that ran and found nothing, and callers must not cache
// it as "no releases exist": a slow Prowlarr would otherwise blacklist the title for a day.
func (c *Client) FetchTorrents(ctx context.Context, imdbID, contentType, title string, year int, seasons ...int) ([]Stream, error) {
	if c == nil {
		return []Stream{}, nil
	}
	return c.FetchTorrentsFiltered(ctx, imdbID, contentType, title, year, nil, seasons...)
}

// FetchTorrentsFiltered is FetchTorrents with a gate applied before the info hashes are
// resolved. Callers that already know which releases they will discard should pass it:
// each resolution is a serialised round trip through Prowlarr, so gating afterwards
// pays for candidates that are thrown away moments later. A nil keep behaves exactly
// like FetchTorrents.
func (c *Client) FetchTorrentsFiltered(ctx context.Context, imdbID, contentType, title string, year int, keep func(Stream) bool, seasons ...int) ([]Stream, error) {
	streams, _, err := c.FetchTorrentsStatus(ctx, imdbID, contentType, title, year, keep, seasons...)
	return streams, err
}

// FetchTorrentsDetailed returns:
// - resolved: streams ready with infoHash (either had it inline or resolved via 301)
// - unresolved: streams passing keep filter whose infoHash resolution failed
// - filteredOut: streams dropped early by keep filter
// - complete: whether search succeeded without partial failures
// - err: query error if any
func (c *Client) FetchTorrentsDetailed(ctx context.Context, imdbID, contentType, title string, year int, keep func(Stream) bool, seasons ...int) (resolved []Stream, unresolved []Stream, filteredOut []Stream, complete bool, err error) {
	if c == nil {
		return []Stream{}, []Stream{}, []Stream{}, true, nil
	}
	results, partial, err := c.fetchFromProwlarrStatus(ctx, imdbID, contentType, title, year, seasons...)
	if err != nil {
		return []Stream{}, []Stream{}, []Stream{}, false, err
	}
	resolved, unresolved, filteredOut = c.mapToStremioDetailed(ctx, results, keep)
	complete = !partial && (len(resolved) > 0 || len(unresolved) == 0)
	return resolved, unresolved, filteredOut, complete, nil
}

// FetchTorrentsStatus is FetchTorrentsFiltered with the search's own health reported
// back: complete is false when some queries failed while others answered. The streams
// are still usable, but "nothing found" cannot be read as "nothing exists".
func (c *Client) FetchTorrentsStatus(ctx context.Context, imdbID, contentType, title string, year int, keep func(Stream) bool, seasons ...int) ([]Stream, bool, error) {
	resolved, unresolved, _, complete, err := c.FetchTorrentsDetailed(ctx, imdbID, contentType, title, year, keep, seasons...)
	_ = unresolved
	return resolved, complete, err
}

// fetchFromProwlarrStatus executes an API query using the IMDb ID and merges results by
// infoHash. For a series with seasons it also runs keyword searches ("Show Name s01") in
// parallel; for a movie it adds a single "Title Year" query, since indexers without
// IMDb-ID search (1337x and friends) otherwise never contribute movie results at all.
// partial=true means at least one query failed while another answered: the merged
// results are usable, but incomplete.
func (c *Client) fetchFromProwlarrStatus(ctx context.Context, imdbID, contentType, title string, year int, seasons ...int) ([]ProwlarrResult, bool, error) {
	prowlarrType := "movie"
	if contentType == "series" {
		prowlarrType = "tvsearch"
	}

	_, indexerIDs, _ := c.getParams()
	baseParams := url.Values{
		"type":  []string{prowlarrType},
		"limit": []string{"100"},
	}

	IndexerIDS := indexerIDs

	if IndexerIDS == "" {
		baseParams.Set("indexerIds", "-2")
	} else {
		for _, id := range strings.Split(IndexerIDS, ",") {
			trimmedID := strings.TrimSpace(id)
			if trimmedID != "" {
				baseParams.Add("indexerIds", trimmedID)
			}
		}
	}

	type result struct {
		items []ProwlarrResult
		idx   int
		err   error
	}

	var queries []url.Values

	// Primary query: IMDb ID (highest precision, accepted by most modern indexers)
	if imdbID != "" {
		queries = append(queries, mergeParams(baseParams, map[string]string{
			"query": fmt.Sprintf("{ImdbId:%s}", imdbID),
		}))
	}

	// Secondary query: Season-specific keyword searches for series
	// Only fires if seasons are provided (from Seerr or sync engine)
	if contentType == "series" && len(seasons) > 0 {
		cleanTitle := strings.ReplaceAll(title, ":", "")
		for _, s := range seasons {
			queries = append(queries, mergeParams(baseParams, map[string]string{
				"query": fmt.Sprintf("%s {Season:%02d}", cleanTitle, s),
			}))
		}
	}

	// Secondary query: Title + Year keyword (Movies only) — narrows matches on indexers
	// that do free-text search, and gives indexers without IMDb-ID search (1337x, etc.)
	// a chance to return anything at all.
	if contentType == "movie" && year > 0 {
		cleanTitle := strings.ReplaceAll(title, ":", "")
		queries = append(queries, mergeParams(baseParams, map[string]string{
			"query": fmt.Sprintf("%s %d", cleanTitle, year),
		}))
	}

	ctx, cancel := context.WithTimeout(ctx, searchTimeout)
	defer cancel()

	ch := make(chan result, len(queries))
	for i, params := range queries {
		i, params := i, params
		go func() {
			items, err := c.queryCtx(ctx, params)
			ch <- result{items: items, idx: i, err: err}
		}()
	}

	// Collect results preserving q1-first order for dedup
	collected := make([][]ProwlarrResult, len(queries))
	failures := 0
	var lastErr error
	for range queries {
		r := <-ch
		collected[r.idx] = r.items
		if r.err != nil {
			failures++
			lastErr = fmt.Errorf("query #%d failed: %w", r.idx, r.err)
		}
	}
	// A total failure is an error; a partial one still returns its results, but the
	// caller is told the search was incomplete so "nothing found" is not mistaken for
	// "nothing exists".
	if failures == len(queries) {
		return nil, false, fmt.Errorf("all %d Prowlarr queries failed: %w", failures, lastErr)
	}

	// Merge deduplicating by infoHash when available, or by guid for no-hash results.
	// No-hash results with a downloadUrl are kept for later hash resolution.
	var all []ProwlarrResult
	for _, items := range collected {
		all = append(all, items...)
	}
	seen := make(map[string]bool, len(all))
	merged := make([]ProwlarrResult, 0, len(all))
	for _, r := range all {
		var key string
		if r.InfoHash != "" {
			key = strings.ToLower(r.InfoHash)
		} else if r.DownloadUrl != "" {
			key = r.Guid
		} else {
			continue
		}
		if !seen[key] {
			seen[key] = true
			merged = append(merged, r)
		}
	}
	return merged, failures > 0, nil
}

// maxTorrentBytes bounds a .torrent download: real ones are a few hundred KB.
const maxTorrentBytes = 8 << 20

// FetchTorrent fetches the release a download link points to: a .torrent (an indexer
// logged in with the user's account serves one, with their passkey tracker and the
// metadata) or a redirect to a magnet (its trackers). Called for the release a sync
// picks, never for every result.
func (c *Client) FetchTorrent(ctx context.Context, downloadURL string) (library.TorrentSource, error) {
	if c == nil || strings.TrimSpace(downloadURL) == "" {
		return library.TorrentSource{}, fmt.Errorf("no download link")
	}
	ctx, cancel := context.WithTimeout(ctx, resolveHashTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", downloadURL, nil)
	if err != nil {
		return library.TorrentSource{}, err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")
	noRedirect := &http.Client{
		Timeout:       resolveHashTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := catalog.DoWithPolicy(ctx, noRedirect, req, c.retry)
	if err != nil {
		return library.TorrentSource{}, fmt.Errorf("fetch release: %s", library.RedactSecrets(err.Error()))
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		return library.ParseMagnetSource(resp.Header.Get("Location"))
	case resp.StatusCode == http.StatusOK:
		data, err := io.ReadAll(io.LimitReader(resp.Body, maxTorrentBytes+1))
		if err != nil {
			return library.TorrentSource{}, err
		}
		if len(data) > maxTorrentBytes {
			return library.TorrentSource{}, fmt.Errorf("release file larger than %d bytes", maxTorrentBytes)
		}
		return library.ParseTorrentFile(data)
	default:
		return library.TorrentSource{}, fmt.Errorf("fetch release: status %d", resp.StatusCode)
	}
}

// queryCtx runs one Prowlarr search and returns the raw results.
func (c *Client) queryCtx(ctx context.Context, params url.Values) ([]ProwlarrResult, error) {
	apiKey, _, searchURL := c.getParams()
	req, err := http.NewRequestWithContext(ctx, "GET", searchURL, nil)
	if err != nil {
		err = catalog.RedactError(err)
		c.log().Printf("Error building request: %v", err)
		return nil, err
	}

	req.URL.RawQuery = params.Encode()

	if apiKey != "" {
		req.Header.Set("X-Api-Key", apiKey)
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
	req.Header.Set("Accept", "application/json")

	// catalog.DoWithPolicy adds retry (network errors/5xx) with exponential backoff, bounded by ctx's deadline.
	resp, err := catalog.DoWithPolicy(ctx, c.httpClient, req, c.retry)
	if err != nil {
		err = catalog.RedactError(err)
		c.log().Printf("Error fetching from API: %v", err)
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		c.log().Printf("API returned status %d", resp.StatusCode)
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}

	var results []ProwlarrResult
	if err := json.NewDecoder(resp.Body).Decode(&results); err != nil {
		err = catalog.RedactError(err)
		c.log().Printf("Error decoding response: %v", err)
		return nil, err
	}

	for i := range results {
		if results[i].InfoHash == "" {
			for _, candidate := range []string{results[i].MagnetUrl, results[i].Guid, results[i].DownloadUrl} {
				if m := reBtih.FindStringSubmatch(candidate); len(m) >= 2 {
					results[i].InfoHash = strings.ToUpper(m[1])
					break
				}
			}
		} else {
			results[i].InfoHash = strings.ToUpper(results[i].InfoHash)
		}

		if results[i].DownloadUrl == "" && strings.HasPrefix(results[i].MagnetUrl, "http") {
			results[i].DownloadUrl = results[i].MagnetUrl
		}
	}

	return results, nil
}

// toStream builds the Stream a result maps to. Everything except InfoHash is known
// before resolution, which is what lets a caller gate on it first.
func (c *Client) toStream(res ProwlarrResult) Stream {
	resTag := resolveResolution(res.Quality.Quality.Resolution, res.Title)
	sizeGB := float64(res.Size) / (1024 * 1024 * 1024)
	return Stream{
		Name: fmt.Sprintf("Torrentio\n%s", resTag),
		Title: fmt.Sprintf("%s\n👤 %d ⬇️ %d\n💾 %.2fGB",
			res.Title, res.Seeders, res.Leechers, sizeGB),
		InfoHash:      res.InfoHash,
		Indexer:       res.Indexer,
		Seeders:       res.Seeders,
		SizeGB:        sizeGB,
		DownloadURL:   res.DownloadUrl,
		BehaviorHints: BehaviorHints{BingeGroup: fmt.Sprintf("prowlarr-%s", resTag)},
	}
}

func (c *Client) mapToStremioDetailed(ctx context.Context, results []ProwlarrResult, keep func(Stream) bool) ([]Stream, []Stream, []Stream) {
	if len(results) == 0 {
		return []Stream{}, []Stream{}, []Stream{}
	}

	// Sort by size descending immediately.
	sort.Slice(results, func(i, j int) bool {
		return results[i].Size > results[j].Size
	})

	// Separate results: those with hash are ready, those without need resolution.
	type indexed struct {
		idx int
		res ProwlarrResult
	}
	ready := make([]ProwlarrResult, 0, len(results))
	needsResolution := make([]indexed, 0)
	var filteredOut []Stream

	for i, res := range results {
		if garbageRe.MatchString(res.Title) {
			filteredOut = append(filteredOut, c.toStream(res))
			continue
		}
		st := c.toStream(res)
		if keep != nil && !keep(st) {
			filteredOut = append(filteredOut, st)
			continue
		}
		if res.InfoHash != "" {
			ready = append(ready, res)
		} else if res.DownloadUrl != "" {
			needsResolution = append(needsResolution, indexed{i, res})
		}
	}

	// Resolve missing hashes concurrently (max 5 workers).
	var unresolved []Stream
	if len(needsResolution) > 0 {
		sem := make(chan struct{}, 5)
		var mu sync.Mutex
		var wg sync.WaitGroup
		for _, item := range needsResolution {
			wg.Add(1)
			item := item
			go func() {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				hash := c.resolveHashFromDownloadURL(ctx, item.res.DownloadUrl)
				mu.Lock()
				if hash != "" {
					item.res.InfoHash = hash
					ready = append(ready, item.res)
				} else {
					unresolved = append(unresolved, c.toStream(item.res))
				}
				mu.Unlock()
			}()
		}
		wg.Wait()
	}

	resolved := make([]Stream, 0, len(ready))
	for _, res := range ready {
		resolved = append(resolved, c.toStream(res))
	}
	if len(unresolved) > 0 {
		c.log().Printf("%d result(s) dropped: hash could not be resolved", len(unresolved))
	}
	return resolved, unresolved, filteredOut
}

// resolveHashFromDownloadURL follows the Prowlarr download proxy URL, which issues a
// 301 redirect to a magnet link containing the infohash in the Location header.
// Returns the uppercase hex infohash, or empty string on failure.
//
// The budget is 20s because Prowlarr proxies this to the indexer: measured 1.8s/13s/>20s
// on three 1337x URLs. Indexers that return an infoHash inline never reach this path, so
// a short budget silently dropped only the results that need it most.
func (c *Client) resolveHashFromDownloadURL(ctx context.Context, downloadURL string) string {
	ctx, cancel := context.WithTimeout(ctx, resolveHashTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", downloadURL, nil)
	if err != nil {
		return ""
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")

	noRedirectClient := &http.Client{
		Timeout:       resolveHashTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}

	resp, err := catalog.DoWithPolicy(ctx, noRedirectClient, req, c.retry)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		location := resp.Header.Get("Location")
		m := reBtih.FindStringSubmatch(location)
		if len(m) >= 2 {
			return strings.ToUpper(m[1])
		}
		return ""
	}

	if resp.StatusCode == http.StatusOK {
		mi, err := metainfo.Load(io.LimitReader(resp.Body, 10<<20))
		if err != nil {
			return ""
		}

		return strings.ToUpper(mi.HashInfoBytes().HexString())
	}

	return ""
}

// resolveResolution determines the resolution tag from the API value or falls back to regex.
func resolveResolution(resVal int, title string) string {
	switch resVal {
	case 2160:
		return "4k"
	case 1080:
		return "1080p"
	case 720:
		return "720p"
	}

	// Fallback: regex on title
	if res4kRe.MatchString(title) {
		return "4k"
	}
	if res1080Re.MatchString(title) {
		return "1080p"
	}
	if res720Re.MatchString(title) {
		return "720p"
	}
	return ""
}

// mergeParams combines two parameter maps. Second map overrides first on conflicts.
func mergeParams(base url.Values, extra map[string]string) url.Values {
	result := make(url.Values)

	for k, v := range base {
		result[k] = append([]string(nil), v...)
	}

	for k, v := range extra {
		result.Set(k, v)
	}

	return result
}
