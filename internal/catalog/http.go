package catalog

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"
)

// defaultMaxAttempts and defaultBaseDelay are the compiled-in fallback values.
const (
	defaultMaxAttempts = 3
	defaultBaseDelay   = time.Second
)

// ProxyFunc is an explicit type for HTTP proxy selection functions.
type ProxyFunc func(*http.Request) (*url.URL, error)

// RetryPolicy provides thread-safe configuration for request retries.
type RetryPolicy struct {
	mu          sync.RWMutex
	maxAttempts int
	baseDelay   time.Duration
}

// NewRetryPolicy constructs a RetryPolicy.
// If maxAttempts <= 0, defaultMaxAttempts (3) is used.
// If baseDelay < 0, defaultBaseDelay (1s) is used.
// baseDelay == 0 is allowed and preserved for fast unit tests without backoff sleep.
func NewRetryPolicy(maxAttempts int, baseDelay time.Duration) *RetryPolicy {
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}
	if baseDelay < 0 {
		baseDelay = defaultBaseDelay
	}
	return &RetryPolicy{
		maxAttempts: maxAttempts,
		baseDelay:   baseDelay,
	}
}

// Set atomically updates retry attempts and base delay.
func (p *RetryPolicy) Set(maxAttempts int, baseDelay time.Duration) {
	if p == nil {
		return
	}
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}
	if baseDelay < 0 {
		baseDelay = defaultBaseDelay
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.maxAttempts = maxAttempts
	p.baseDelay = baseDelay
}

// Values safely retrieves maxAttempts and baseDelay.
// If p == nil, defaultMaxAttempts and defaultBaseDelay are returned.
func (p *RetryPolicy) Values() (int, time.Duration) {
	if p == nil {
		return defaultMaxAttempts, defaultBaseDelay
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.maxAttempts, p.baseDelay
}

// NewClient creates an HTTP client with the given timeout and optional proxy function.
// It does NOT read or mutate http.DefaultTransport.
func NewClient(timeout time.Duration, proxy ProxyFunc) *http.Client {
	proxyFn := proxy
	if proxyFn == nil {
		proxyFn = http.ProxyFromEnvironment
	}

	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			Proxy:               proxyFn,
			MaxIdleConns:        10,
			MaxIdleConnsPerHost: 5,
			IdleConnTimeout:     30 * time.Second,
		},
	}
}

// Do executes an HTTP request with retry logic using the default attempts and delay (0 globals).
func Do(ctx context.Context, client *http.Client, req *http.Request) (*http.Response, error) {
	return DoWithAttempts(ctx, client, req, defaultMaxAttempts, defaultBaseDelay)
}

// DoWithPolicy executes an HTTP request with retry logic governed by the given RetryPolicy.
func DoWithPolicy(ctx context.Context, client *http.Client, req *http.Request, policy *RetryPolicy) (*http.Response, error) {
	attempts, delay := policy.Values()
	return DoWithAttempts(ctx, client, req, attempts, delay)
}

// DoWithPolicyCap executes an HTTP request with retry logic governed by policy,
// but caps the attempt count at maxAttemptsCap (if > 0).
func DoWithPolicyCap(ctx context.Context, client *http.Client, req *http.Request, policy *RetryPolicy, maxAttemptsCap int) (*http.Response, error) {
	attempts, delay := policy.Values()
	if maxAttemptsCap > 0 && attempts > maxAttemptsCap {
		attempts = maxAttemptsCap
	}
	return DoWithAttempts(ctx, client, req, attempts, delay)
}

// DoWithAttempts executes an HTTP request with explicit maxAttempts and baseDelay.
func DoWithAttempts(ctx context.Context, client *http.Client, req *http.Request, maxAttempts int, baseDelay time.Duration) (*http.Response, error) {
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}
	if baseDelay < 0 {
		baseDelay = defaultBaseDelay
	}

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 && baseDelay > 0 {
			delay := baseDelay * time.Duration(1<<uint(attempt-1))
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(delay):
			}
		}

		attemptReq := req.Clone(ctx)
		if req.GetBody != nil {
			body, err := req.GetBody()
			if err != nil {
				return nil, fmt.Errorf("failed to get request body for retry attempt %d: %w", attempt, err)
			}
			attemptReq.Body = body
		}

		resp, err := client.Do(attemptReq)
		if err != nil {
			lastErr = err
			continue
		}

		if resp.StatusCode >= 500 {
			resp.Body.Close()
			lastErr = fmt.Errorf("server error: %d", resp.StatusCode)
			continue
		}

		return resp, nil
	}

	return nil, fmt.Errorf("all %d attempts failed: %w", maxAttempts, lastErr)
}

// ReadAll reads and closes the response body.
func ReadAll(resp *http.Response) ([]byte, error) {
	defer resp.Body.Close()
	return io.ReadAll(resp.Body)
}
