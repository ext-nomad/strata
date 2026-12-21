package torrentio

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/time/rate"

	"strata/internal/catalog"
)

type customTimeoutErr struct{}

func (e *customTimeoutErr) Error() string   { return "i/o timeout" }
func (e *customTimeoutErr) Timeout() bool   { return true }
func (e *customTimeoutErr) Temporary() bool { return true }

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestTorrentioProvider_CircuitBreakerTripsOnConsecutiveTimeouts(t *testing.T) {

	var requestCount atomic.Int32
	var shouldFail atomic.Bool
	shouldFail.Store(true)

	// Mock transport that returns timeout error when shouldFail is true.
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		requestCount.Add(1)
		if shouldFail.Load() {
			return nil, &customTimeoutErr{}
		}
		// Return valid empty streams JSON
		resp := &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(stringsReader(`{"streams":[]}`)),
			Header:     make(http.Header),
		}
		return resp, nil
	})

	httpClient := &http.Client{Transport: transport}

	client := NewClient("https://torrentio.strem.fun", "")
	client.SetRetryPolicy(catalog.NewRetryPolicy(1, 0))
	client.SetHTTPClient(httpClient)
	client.SetLimiter(rate.NewLimiter(rate.Inf, 100))

	ctx := context.Background()

	// Initial state: failures = 0, trippedUntil = 0
	if f := client.circuitBreaker.failures.Load(); f != 0 {
		t.Fatalf("expected initial failures 0, got %d", f)
	}

	// 1st timeout
	_, err := client.FetchMovieStreams(ctx, "tt1234567")
	if err == nil {
		t.Fatal("expected error on 1st request, got nil")
	}
	if f := client.circuitBreaker.failures.Load(); f != 1 {
		t.Fatalf("expected 1 failure, got %d", f)
	}
	if errors.Is(err, ErrCircuitOpen) {
		t.Fatal("circuit breaker should not be tripped after 1 failure")
	}

	// 2nd timeout
	_, err = client.FetchMovieStreams(ctx, "tt1234567")
	if err == nil {
		t.Fatal("expected error on 2nd request, got nil")
	}
	if f := client.circuitBreaker.failures.Load(); f != 2 {
		t.Fatalf("expected 2 failures, got %d", f)
	}
	if errors.Is(err, ErrCircuitOpen) {
		t.Fatal("circuit breaker should not be tripped after 2 failures")
	}

	// 3rd timeout - should trip circuit breaker for CircuitTripDuration
	now := time.Now().Unix()
	_, err = client.FetchMovieStreams(ctx, "tt1234567")
	if err == nil {
		t.Fatal("expected error on 3rd request, got nil")
	}
	if f := client.circuitBreaker.failures.Load(); f != 3 {
		t.Fatalf("expected 3 failures, got %d", f)
	}
	trippedUntil := client.circuitBreaker.trippedUntil.Load()
	expectedTripped := now + int64(CircuitTripDuration.Seconds())
	if trippedUntil < expectedTripped-2 || trippedUntil > expectedTripped+2 {
		t.Fatalf("expected trippedUntil around %d, got %d", expectedTripped, trippedUntil)
	}

	// 4th request: should fail fast with ErrCircuitOpen immediately without making an HTTP request
	reqCountBefore := requestCount.Load()
	_, err = client.FetchMovieStreams(ctx, "tt1234567")
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen on 4th call, got %v", err)
	}
	if reqCountAfter := requestCount.Load(); reqCountAfter != reqCountBefore {
		t.Fatalf("expected no HTTP requests while circuit is open, got %d -> %d", reqCountBefore, reqCountAfter)
	}

	// FetchEpisodeStreams should also fail fast with ErrCircuitOpen
	_, err = client.FetchEpisodeStreams(ctx, "tt1234567", 1, 1)
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen for episode streams, got %v", err)
	}
	if reqCountAfter := requestCount.Load(); reqCountAfter != reqCountBefore {
		t.Fatalf("expected no HTTP requests while circuit is open, got %d -> %d", reqCountBefore, reqCountAfter)
	}

	// Simulate cooldown elapsed: set trippedUntil in the past
	client.circuitBreaker.trippedUntil.Store(time.Now().Unix() - 1)
	shouldFail.Store(false) // Server recovered

	// Request should now go through and succeed, resetting failures to 0
	streams, err := client.FetchMovieStreams(ctx, "tt1234567")
	if err != nil {
		t.Fatalf("expected success after cooldown, got: %v", err)
	}
	if len(streams) != 0 {
		t.Fatalf("expected 0 streams, got %d", len(streams))
	}
	if f := client.circuitBreaker.failures.Load(); f != 0 {
		t.Fatalf("expected failures reset to 0 after success, got %d", f)
	}
	if u := client.circuitBreaker.trippedUntil.Load(); u != 0 {
		t.Fatalf("expected trippedUntil reset to 0 after success, got %d", u)
	}

	// Verify that intermittent success prevents tripping:
	// 2 timeouts followed by 1 success should reset failures counter
	shouldFail.Store(true)
	_, _ = client.FetchMovieStreams(ctx, "tt1234567")
	_, _ = client.FetchMovieStreams(ctx, "tt1234567")
	if f := client.circuitBreaker.failures.Load(); f != 2 {
		t.Fatalf("expected 2 failures, got %d", f)
	}

	shouldFail.Store(false)
	_, err = client.FetchMovieStreams(ctx, "tt1234567")
	if err != nil {
		t.Fatalf("expected success, got: %v", err)
	}
	if f := client.circuitBreaker.failures.Load(); f != 0 {
		t.Fatalf("expected failures reset to 0, got %d", f)
	}
}

func stringsReader(s string) io.Reader {
	return &stringReader{s: s}
}

type stringReader struct {
	s   string
	pos int
}

func (r *stringReader) Read(p []byte) (n int, err error) {
	if r.pos >= len(r.s) {
		return 0, io.EOF
	}
	n = copy(p, r.s[r.pos:])
	r.pos += n
	return n, nil
}

func TestTorrentioProvider_SettingsURLFormatting(t *testing.T) {

	var lastPath string
	var lastURI string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastPath = r.URL.Path
		lastURI = r.RequestURI
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintln(w, `{"streams":[]}`)
	}))
	defer server.Close()

	ctx := context.Background()

	// Case 1: Config with settings passed from Config
	cfg := Config{
		Enabled:  true,
		URL:      server.URL,
		Settings: "sort=qualitysize|qualityfilter=480p,720p,scr,cam",
		Retry:    catalog.NewRetryPolicy(1, 0),
	}
	client := NewFromConfig(cfg)
	client.SetLimiter(rate.NewLimiter(rate.Inf, 100))

	_, err := client.FetchMovieStreams(ctx, "tt1234567")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expectedMovieURL := "/sort=qualitysize|qualityfilter=480p,720p,scr,cam/stream/movie/tt1234567.json"
	if lastPath != expectedMovieURL {
		t.Fatalf("expected movie URL %q, got %q", expectedMovieURL, lastPath)
	}

	_, err = client.FetchEpisodeStreams(ctx, "tt1234567", 2, 5)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expectedSeriesURL := "/sort=qualitysize|qualityfilter=480p,720p,scr,cam/stream/series/tt1234567:2:5.json"
	if lastPath != expectedSeriesURL {
		t.Fatalf("expected series URL %q, got %q", expectedSeriesURL, lastPath)
	}

	// Case 2: User custom settings with url-encoded %7C
	customSettings := "providers=rutor,rutracker%7Clanguage=russian%7Cqualityfilter=4k,hdrall,480p,720p,scr,cam,threed,dolbyvisionwithhdr,dolbyvision"
	cfgCustom := Config{
		Enabled:  true,
		URL:      server.URL,
		Settings: customSettings,
		Retry:    catalog.NewRetryPolicy(1, 0),
	}
	clientCustom := NewFromConfig(cfgCustom)
	clientCustom.SetLimiter(rate.NewLimiter(rate.Inf, 100))

	_, err = clientCustom.FetchMovieStreams(ctx, "tt0111161")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expectedCustomURI := "/" + customSettings + "/stream/movie/tt0111161.json"
	if lastURI != expectedCustomURI {
		t.Fatalf("expected custom RequestURI %q, got %q", expectedCustomURI, lastURI)
	}

	// Case 3: Empty settings — should NOT have double slashes
	clientEmpty := NewClient(server.URL, "")
	clientEmpty.SetRetryPolicy(catalog.NewRetryPolicy(1, 0))
	clientEmpty.SetLimiter(rate.NewLimiter(rate.Inf, 100))

	_, err = clientEmpty.FetchMovieStreams(ctx, "tt1234567")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expectedCleanMovie := "/stream/movie/tt1234567.json"
	if lastPath != expectedCleanMovie {
		t.Fatalf("expected clean movie URL %q, got %q", expectedCleanMovie, lastPath)
	}

	_, err = clientEmpty.FetchEpisodeStreams(ctx, "tt1234567", 1, 3)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expectedCleanSeries := "/stream/series/tt1234567:1:3.json"
	if lastPath != expectedCleanSeries {
		t.Fatalf("expected clean series URL %q, got %q", expectedCleanSeries, lastPath)
	}

	// Case 4: UpdateConfig dynamically updates settings
	clientEmpty.UpdateConfig(server.URL, "sort=seeds")
	_, err = clientEmpty.FetchMovieStreams(ctx, "tt9999999")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if lastPath != "/sort=seeds/stream/movie/tt9999999.json" {
		t.Fatalf("expected updated settings URL, got %q", lastPath)
	}
}

func TestTorrentioProvider_IsTimeoutOrEOF(t *testing.T) {
	if !isTimeoutOrEOF(io.EOF) {
		t.Error("io.EOF should be recognized as timeout/EOF")
	}
	if !isTimeoutOrEOF(io.ErrUnexpectedEOF) {
		t.Error("io.ErrUnexpectedEOF should be recognized as timeout/EOF")
	}
	if !isTimeoutOrEOF(context.DeadlineExceeded) {
		t.Error("context.DeadlineExceeded should be recognized as timeout/EOF")
	}
	if !isTimeoutOrEOF(&net.OpError{Err: &customTimeoutErr{}}) {
		t.Error("net.OpError with timeout should be recognized")
	}
	if !isTimeoutOrEOF(errors.New("connection reset by peer: unexpected EOF")) {
		t.Error("error string containing EOF should be recognized")
	}
	if isTimeoutOrEOF(errors.New("404 not found")) {
		t.Error("404 should not be recognized as timeout/EOF")
	}
}

func TestTorrentioProvider_ParseStremioJSON(t *testing.T) {
	stremioResponse := `{
		"streams": [
			{
				"name": "Torrentio\n1080p",
				"title": "Big.Buck.Bunny.1080p\n👤 25 ⬇️ 5\n💾 1.50 GB",
				"infoHash": "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2",
				"fileIdx": 0,
				"behaviorHints": {
					"bingeGroup": "torrentio-1080p"
				}
			}
		]
	}`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(stremioResponse))
	}))
	defer srv.Close()

	client := NewClient(srv.URL, "")
	client.SetRetryPolicy(catalog.NewRetryPolicy(1, 0))
	client.SetLimiter(rate.NewLimiter(rate.Inf, 100))

	streams, err := client.FetchMovieStreams(context.Background(), "tt1234567")
	if err != nil {
		t.Fatalf("FetchMovieStreams failed: %v", err)
	}

	if len(streams) != 1 {
		t.Fatalf("expected 1 stream, got %d", len(streams))
	}

	s := streams[0]
	if s.Name != "Torrentio\n1080p" {
		t.Errorf("expected Name 'Torrentio\\n1080p', got %q", s.Name)
	}
	if s.InfoHash != "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2" {
		t.Errorf("expected infoHash, got %q", s.InfoHash)
	}
	if s.Seeders != 25 {
		t.Errorf("expected 25 seeders, got %d", s.Seeders)
	}
	if s.Leechers != 5 {
		t.Errorf("expected 5 leechers, got %d", s.Leechers)
	}
	if s.Resolution != "1080p" {
		t.Errorf("expected resolution 1080p, got %q", s.Resolution)
	}
	// 1.50 GB in bytes = 1.5 * 1024^3 = 1610612736
	expectedSize := int64(1.5 * 1024 * 1024 * 1024)
	if s.Size != expectedSize {
		t.Errorf("expected size %d, got %d", expectedSize, s.Size)
	}
}

func TestTorrentioProvider_CloudflareChallenge403(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte("<!DOCTYPE html><html><body>Just a moment... Cloudflare challenge</body></html>"))
	}))
	defer srv.Close()

	client := NewClient(srv.URL, "")
	client.SetRetryPolicy(catalog.NewRetryPolicy(1, 0))
	client.SetLimiter(rate.NewLimiter(rate.Inf, 100))

	_, err := client.FetchMovieStreams(context.Background(), "tt1234567")
	if err == nil {
		t.Fatal("expected error on Cloudflare challenge 403, got nil")
	}

	if !errors.Is(err, ErrCloudflareChallenge) {
		t.Errorf("expected error to be ErrCloudflareChallenge, got: %v", err)
	}

	// Verify circuit breaker failures counter is NOT incremented
	if failures := client.circuitBreaker.failures.Load(); failures != 0 {
		t.Errorf("expected circuit breaker failures to remain 0, got %d", failures)
	}
}
