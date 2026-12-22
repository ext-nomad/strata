package catalog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRetryPolicy_Defaults(t *testing.T) {
	// (0, -1) -> fallback to defaults (3, 1s)
	p1 := NewRetryPolicy(0, -1)
	if max, delay := p1.Values(); max != 3 || delay != time.Second {
		t.Errorf("expected (3, 1s), got (%d, %v)", max, delay)
	}

	// (2, 0) -> preserves 0 baseDelay for fast tests
	p2 := NewRetryPolicy(2, 0)
	if max, delay := p2.Values(); max != 2 || delay != 0 {
		t.Errorf("expected (2, 0), got (%d, %v)", max, delay)
	}

	// nil-receiver Values() -> defaults (3, 1s)
	var pNil *RetryPolicy
	if max, delay := pNil.Values(); max != 3 || delay != time.Second {
		t.Errorf("expected nil receiver to return (3, 1s), got (%d, %v)", max, delay)
	}

	// nil-receiver Set() should safely do nothing without panicking
	pNil.Set(5, 2*time.Second)
}

func TestRetryPolicy_Set_And_Concurrent(t *testing.T) {
	p := NewRetryPolicy(1, time.Second)
	p.Set(5, 250*time.Millisecond)
	if max, delay := p.Values(); max != 5 || delay != 250*time.Millisecond {
		t.Fatalf("expected (5, 250ms), got (%d, %v)", max, delay)
	}

	// Concurrent Set and Values access under -race
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(2)
		go func(n int) {
			defer wg.Done()
			p.Set(n+1, time.Duration(n)*time.Millisecond)
		}(i)
		go func() {
			defer wg.Done()
			m, d := p.Values()
			if m <= 0 || d < 0 {
				t.Errorf("unexpected invalid values: %d, %v", m, d)
			}
		}()
	}
	wg.Wait()
}

func TestNewClient_ProxyFunc(t *testing.T) {
	var proxyCalled atomic.Bool
	proxyFn := func(req *http.Request) (*url.URL, error) {
		proxyCalled.Store(true)
		return nil, nil // direct connection
	}

	beforeTransport := http.DefaultTransport
	client := NewClient(5*time.Second, proxyFn)

	if http.DefaultTransport != beforeTransport {
		t.Fatal("http.DefaultTransport was modified by NewClient")
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	req, err := http.NewRequest(http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	resp.Body.Close()

	if !proxyCalled.Load() {
		t.Errorf("expected ProxyFunc to be called during request")
	}

	if http.DefaultTransport != beforeTransport {
		t.Fatal("http.DefaultTransport was modified after making a request")
	}
}

func TestDoWithPolicy_SuccessFirstAttempt(t *testing.T) {
	var callCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount.Add(1)
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	}))
	defer srv.Close()

	client := srv.Client()
	req, err := http.NewRequest(http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	policy := NewRetryPolicy(3, 0)
	resp, err := DoWithPolicy(context.Background(), client, req, policy)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer resp.Body.Close()

	if callCount.Load() != 1 {
		t.Errorf("expected exactly 1 call, got %d", callCount.Load())
	}
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200 OK, got %d", resp.StatusCode)
	}
}

func TestDoWithPolicy_RetryOn500_503(t *testing.T) {
	var callCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c := callCount.Add(1)
		switch c {
		case 1:
			w.WriteHeader(http.StatusInternalServerError)
		case 2:
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			w.WriteHeader(http.StatusOK)
			w.Write([]byte("recovered"))
		}
	}))
	defer srv.Close()

	client := srv.Client()
	req, err := http.NewRequest(http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	policy := NewRetryPolicy(3, 0)
	resp, err := DoWithPolicy(context.Background(), client, req, policy)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer resp.Body.Close()

	if callCount.Load() != 3 {
		t.Errorf("expected 3 calls, got %d", callCount.Load())
	}
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200 OK on 3rd attempt, got %d", resp.StatusCode)
	}
}

func TestDoWithPolicy_RetryPOST_PreservesBody(t *testing.T) {
	var callCount atomic.Int32
	var receivedBodies []string
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c := callCount.Add(1)
		bodyBytes, _ := io.ReadAll(r.Body)
		mu.Lock()
		receivedBodies = append(receivedBodies, string(bodyBytes))
		mu.Unlock()

		if c == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	}))
	defer srv.Close()

	client := srv.Client()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL, strings.NewReader("payload"))
	if err != nil {
		t.Fatalf("failed to create POST request: %v", err)
	}

	policy := NewRetryPolicy(3, 0)
	resp, err := DoWithPolicy(context.Background(), client, req, policy)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer resp.Body.Close()

	if callCount.Load() != 2 {
		t.Errorf("expected 2 calls, got %d", callCount.Load())
	}

	mu.Lock()
	defer mu.Unlock()
	if len(receivedBodies) != 2 {
		t.Fatalf("expected 2 bodies captured, got %d", len(receivedBodies))
	}
	if receivedBodies[0] != "payload" {
		t.Errorf("expected attempt 1 body 'payload', got %q", receivedBodies[0])
	}
	if receivedBodies[1] != "payload" {
		t.Errorf("expected attempt 2 body 'payload', got %q", receivedBodies[1])
	}
}

func TestDoWithPolicy_NoRetryOn4xx(t *testing.T) {
	statusCodes := []int{http.StatusBadRequest, http.StatusNotFound, http.StatusTooManyRequests}

	for _, code := range statusCodes {
		t.Run(fmt.Sprintf("status_%d", code), func(t *testing.T) {
			var callCount atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				callCount.Add(1)
				w.WriteHeader(code)
			}))
			defer srv.Close()

			client := srv.Client()
			req, err := http.NewRequest(http.MethodGet, srv.URL, nil)
			if err != nil {
				t.Fatalf("failed to create request: %v", err)
			}

			policy := NewRetryPolicy(3, 0)
			resp, err := DoWithPolicy(context.Background(), client, req, policy)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			defer resp.Body.Close()

			if callCount.Load() != 1 {
				t.Errorf("expected exactly 1 call for status %d, got %d", code, callCount.Load())
			}
			if resp.StatusCode != code {
				t.Errorf("expected status %d, got %d", code, resp.StatusCode)
			}
		})
	}
}

type failingRoundTripper struct {
	err error
}

func (f *failingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return nil, f.err
}

func TestDoWithPolicy_NetworkErrorUntilExhausted(t *testing.T) {
	simulatedErr := errors.New("simulated network connection failure")
	client := &http.Client{
		Transport: &failingRoundTripper{err: simulatedErr},
	}

	req, err := http.NewRequest(http.MethodGet, "http://127.0.0.1:54321/network-fail", nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	policy := NewRetryPolicy(3, 0)
	resp, err := DoWithPolicy(context.Background(), client, req, policy)
	if resp != nil {
		resp.Body.Close()
		t.Fatal("expected nil response on network error")
	}
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !strings.Contains(err.Error(), "all 3 attempts failed") {
		t.Errorf("expected 'all 3 attempts failed' in error message, got: %v", err)
	}
	if !errors.Is(err, simulatedErr) && !strings.Contains(err.Error(), simulatedErr.Error()) {
		t.Errorf("expected simulated error to be wrapped, got: %v", err)
	}
}

func TestDoWithPolicy_ContextCanceledDuringBackoff(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	client := srv.Client()
	req, err := http.NewRequest(http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	// baseDelay = 50ms so backoff actually waits
	policy := NewRetryPolicy(3, 50*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	// Cancel quickly so it cancels during backoff wait
	time.AfterFunc(5*time.Millisecond, cancel)

	_, err = DoWithPolicy(ctx, client, req, policy)
	if err == nil {
		t.Fatal("expected error on canceled context, got nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}
}

func TestDoWithPolicyCap(t *testing.T) {
	var callCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	client := srv.Client()
	req, err := http.NewRequest(http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	// Policy has maxAttempts = 5, but cap = 2
	policy := NewRetryPolicy(5, 0)
	_, err = DoWithPolicyCap(context.Background(), client, req, policy, 2)
	if err == nil {
		t.Fatal("expected error on persistent 500, got nil")
	}

	if callCount.Load() != 2 {
		t.Errorf("expected capped attempts = 2, got %d", callCount.Load())
	}
	if !strings.Contains(err.Error(), "all 2 attempts failed") {
		t.Errorf("expected error to mention 'all 2 attempts failed', got: %v", err)
	}
}

func TestDoWithPolicy_RedactsURLSecretsAndPreservesContextError(t *testing.T) {
	const secret = "supersecret-token-value"
	targetURL := "http://127.0.0.1:54321/api?api_key=" + secret + "&page=1"
	client := &http.Client{
		Transport: &failingRoundTripper{
			err: &url.Error{
				Op:  "Get",
				URL: targetURL,
				Err: context.Canceled,
			},
		},
	}

	req, err := http.NewRequest(http.MethodGet, targetURL, nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	_, err = DoWithPolicy(context.Background(), client, req, NewRetryPolicy(1, 0))
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaked secret: %v", err)
	}
	if !strings.Contains(err.Error(), "api_key=***") {
		t.Fatalf("expected masked api_key in error, got: %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled to remain unwrappable, got: %v", err)
	}
	var ue *url.Error
	if !errors.As(err, &ue) {
		t.Fatalf("expected *url.Error to remain unwrappable, got: %v", err)
	}
}
