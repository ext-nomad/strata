package torrentio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	"strata/internal/catalog"
	"strata/internal/catalog/providers/prowlarr"
)

// ErrCloudflareChallenge marks an egress-level block. The fallback URL sits behind the same
// Cloudflare edge, so retrying it would only spend another rate-limit slot before failing.
var ErrCloudflareChallenge = errors.New("torrentio cloudflare challenge")

// ErrCircuitOpen is returned when Torrentio fails repeatedly on timeouts and circuit breaker is open.
var ErrCircuitOpen = errors.New("torrentio circuit breaker is open")

// CircuitTripDuration defines how long the circuit breaker stays open after repeated timeouts.
const CircuitTripDuration = 60 * time.Second

// Config holds configuration parameters for Torrentio.
type Config struct {
	Enabled  bool
	URL      string
	Settings string
	Proxy    catalog.ProxyFunc
	Retry    *catalog.RetryPolicy
}

type circuitBreaker struct {
	failures     atomic.Int32
	trippedUntil atomic.Int64
}

// Client is a Torrentio API client with rate limiting and circuit breaker protection.
type Client struct {
	mu             sync.RWMutex
	http           *http.Client
	limiter        *rate.Limiter
	baseURL        string
	config         string
	fallback       string
	retry          *catalog.RetryPolicy
	circuitBreaker circuitBreaker
}

// NewClient creates a Torrentio client with 1 req/s rate limit and 15s timeout.
func NewClient(baseURL, config string) *Client {
	return NewFromConfig(Config{
		Enabled:  true,
		URL:      baseURL,
		Settings: config,
	})
}

// NewFromConfig creates a Torrentio client from Config.
func NewFromConfig(cfg Config) *Client {
	return &Client{
		http:     catalog.NewClient(15*time.Second, cfg.Proxy),
		limiter:  rate.NewLimiter(rate.Every(1*time.Second), 1),
		baseURL:  strings.TrimRight(cfg.URL, "/"),
		config:   strings.Trim(cfg.Settings, "/"),
		fallback: strings.TrimRight(cfg.URL, "/"),
		retry:    cfg.Retry,
	}
}

// SetRetryPolicy updates the retry policy.
func (c *Client) SetRetryPolicy(r *catalog.RetryPolicy) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.retry = r
}

// SetHTTPClient overrides the HTTP client (primarily for testing).
func (c *Client) SetHTTPClient(httpClient *http.Client) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.http = httpClient
}

// SetLimiter overrides the rate limiter (primarily for testing).
func (c *Client) SetLimiter(limiter *rate.Limiter) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.limiter = limiter
}

// UpdateConfig updates baseURL and settings at runtime on hot-reload.
func (c *Client) UpdateConfig(baseURL, config string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.baseURL = strings.TrimRight(baseURL, "/")
	c.config = strings.Trim(config, "/")
	c.fallback = strings.TrimRight(baseURL, "/")
}

// Stream represents a parsed Torrentio stream entry.
type Stream struct {
	InfoHash   string
	Title      string
	Seeders    int
	Leechers   int
	Size       int64
	Resolution string
	Name       string
}

// FetchMovieStreams fetches streams for a movie by IMDB ID.
func (c *Client) FetchMovieStreams(ctx context.Context, imdbID string) ([]Stream, error) {
	return c.fetchStreams(ctx, "movie", imdbID, "", 0, 0)
}

// FetchEpisodeStreams fetches streams for a TV episode.
func (c *Client) FetchEpisodeStreams(ctx context.Context, imdbID string, season, episode int) ([]Stream, error) {
	return c.fetchStreams(ctx, "series", imdbID, "", season, episode)
}

func (c *Client) fetchStreams(ctx context.Context, contentType, imdbID string, _ string, season, episode int) ([]Stream, error) {
	c.mu.RLock()
	baseURL := c.baseURL
	config := c.config
	fallback := c.fallback
	c.mu.RUnlock()

	var url string
	if config != "" {
		if contentType == "movie" {
			url = fmt.Sprintf("%s/%s/stream/movie/%s.json", baseURL, config, imdbID)
		} else {
			url = fmt.Sprintf("%s/%s/stream/series/%s:%d:%d.json", baseURL, config, imdbID, season, episode)
		}
	} else {
		if contentType == "movie" {
			url = fmt.Sprintf("%s/stream/movie/%s.json", baseURL, imdbID)
		} else {
			url = fmt.Sprintf("%s/stream/series/%s:%d:%d.json", baseURL, imdbID, season, episode)
		}
	}

	streams, err := c.doFetch(ctx, url)
	if err != nil {
		if errors.Is(err, ErrCloudflareChallenge) || errors.Is(err, ErrCircuitOpen) || isTimeoutOrEOF(err) {
			// Same edge, same block: the fallback URL would be challenged too.
			// Same host: if timed out or circuit is open, fallback will fail too.
			return nil, err
		}
		if config == "" {
			return nil, err
		}
		// Fallback: retry without config
		fbURL := fmt.Sprintf("%s/stream/%s/%s.json", fallback, contentType, imdbID)
		if contentType == "series" {
			fbURL = fmt.Sprintf("%s/stream/series/%s:%d:%d.json", fallback, imdbID, season, episode)
		}
		streams, err = c.doFetch(ctx, fbURL)
		if err != nil {
			return nil, err
		}
	}

	return streams, nil
}

func (c *Client) doFetch(ctx context.Context, url string) ([]Stream, error) {
	now := time.Now().Unix()
	if c.circuitBreaker.failures.Load() >= 3 && now < c.circuitBreaker.trippedUntil.Load() {
		return nil, ErrCircuitOpen
	}

	c.mu.RLock()
	limiter := c.limiter
	httpClient := c.http
	retryPolicy := c.retry
	c.mu.RUnlock()

	if err := limiter.Wait(ctx); err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0")

	// External scrapers like Torrentio can be slow or unresponsive on cold cache hits.
	// We cap attempts to 2 to fail fast and let circuit breaker take over.
	resp, err := catalog.DoWithPolicyCap(ctx, httpClient, req, retryPolicy, 2)
	if err != nil {
		c.recordFailure(err)
		return nil, err
	}

	data, err := catalog.ReadAll(resp)
	if err != nil {
		c.recordFailure(err)
		return nil, err
	}

	if resp.StatusCode == 403 || strings.Contains(strings.ToLower(string(data)), "cloudflare") {
		return nil, fmt.Errorf("%w (HTTP %d), egress IP likely blocked; use Prowlarr from a non-datacenter egress", ErrCloudflareChallenge, resp.StatusCode)
	}

	var result struct {
		Streams []json.RawMessage `json:"streams"`
	}
	if err := json.Unmarshal(data, &result); err != nil {
		return nil, fmt.Errorf("parse response: %w", err)
	}

	c.circuitBreaker.failures.Store(0)
	c.circuitBreaker.trippedUntil.Store(0)

	var streams []Stream
	for _, raw := range result.Streams {
		s, err := parseStream(raw)
		if err != nil {
			continue
		}
		streams = append(streams, s)
	}

	return streams, nil
}

func (c *Client) recordFailure(err error) {
	if isTimeoutOrEOF(err) {
		f := c.circuitBreaker.failures.Add(1)
		if f >= 3 {
			c.circuitBreaker.trippedUntil.Store(time.Now().Unix() + int64(CircuitTripDuration.Seconds()))
		}
	}
}

func isTimeoutOrEOF(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "timeout") || strings.Contains(msg, "deadline exceeded") || strings.Contains(strings.ToUpper(err.Error()), "EOF") {
		return true
	}
	return false
}

var (
	reSeeders  = regexp.MustCompile(`👤\s*(\d+)`)
	reLeechers = regexp.MustCompile(`⬇️\s*(\d+)`)
	reSize     = regexp.MustCompile(`💾\s*([\d.]+)\s*(GB|MB)`)
	reRes      = regexp.MustCompile(`(?i)(2160p|1080p|720p|480p|4k|uhd)`)
)

func parseStream(raw json.RawMessage) (Stream, error) {
	var s struct {
		Name     string `json:"name"`
		Title    string `json:"title"`
		InfoHash string `json:"infoHash"`
	}
	if err := json.Unmarshal(raw, &s); err != nil {
		return Stream{}, err
	}

	stream := Stream{
		InfoHash: s.InfoHash,
		Name:     s.Name,
		Title:    s.Title,
	}

	// Parse seeders
	if m := reSeeders.FindStringSubmatch(s.Title); len(m) > 1 {
		stream.Seeders, _ = strconv.Atoi(m[1])
	}

	// Parse leechers
	if m := reLeechers.FindStringSubmatch(s.Title); len(m) > 1 {
		stream.Leechers, _ = strconv.Atoi(m[1])
	}

	// Parse size
	if m := reSize.FindStringSubmatch(s.Title); len(m) > 2 {
		size, _ := strconv.ParseFloat(m[1], 64)
		if strings.EqualFold(m[2], "GB") {
			stream.Size = int64(size * 1024 * 1024 * 1024)
		} else {
			stream.Size = int64(size * 1024 * 1024)
		}
	}

	// Parse resolution
	if m := reRes.FindStringSubmatch(s.Title); len(m) > 1 {
		stream.Resolution = strings.ToLower(m[1])
		if stream.Resolution == "4k" || stream.Resolution == "uhd" {
			stream.Resolution = "2160p"
		}
	}

	return stream, nil
}

// ToProwlarrStream converts a parsed Torrentio Stream to prowlarr.Stream format.
func (s Stream) ToProwlarrStream() prowlarr.Stream {
	return prowlarr.Stream{
		Name:     s.Name,
		Title:    s.Title,
		InfoHash: s.InfoHash,
	}
}
