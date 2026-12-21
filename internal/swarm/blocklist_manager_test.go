package swarm

import (
	"bytes"
	"compress/gzip"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBlockListManager_StartStop(t *testing.T) {
	bm := NewBlockListManager(nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	bm.StartLoop(ctx, "http://127.0.0.1:65534/dummy")
	time.Sleep(10 * time.Millisecond)
	cancel()
	bm.Stop()
}

func TestBlockListManager_UpdatePlainGzipFreshnessAndURLChange(t *testing.T) {
	plainContent := "Range1:1.1.1.0-1.1.1.255\nRange2:2.2.2.0-2.2.2.255\n"
	gzipSource := "Range3:3.3.3.0-3.3.3.255\n"

	var gzipBuf bytes.Buffer
	gw := gzip.NewWriter(&gzipBuf)
	if _, err := gw.Write([]byte(gzipSource)); err != nil {
		t.Fatalf("gzip write error: %v", err)
	}
	_ = gw.Close()

	var plainReqCount atomic.Int64
	var gzipReqCount atomic.Int64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/plain":
			plainReqCount.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(plainContent))
		case "/gzip":
			gzipReqCount.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(gzipBuf.Bytes())
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tmpDir := t.TempDir()
	eng := NewEngine(EngineOptions{StateDir: tmpDir, BlocklistEnabled: true})
	bm := &BlockListManager{eng: eng, httpClient: srv.Client()}

	plainURL := srv.URL + "/plain"
	gzipURL := srv.URL + "/gzip"
	destPath := filepath.Join(tmpDir, "blocklist")

	// 1. Initial download: plain
	bm.update(context.Background(), plainURL)
	if plainReqCount.Load() != 1 {
		t.Fatalf("expected 1 request to plain, got %d", plainReqCount.Load())
	}
	b, err := os.ReadFile(destPath)
	if err != nil {
		t.Fatalf("failed to read destPath: %v", err)
	}
	if string(b) != plainContent {
		t.Fatalf("expected destPath to have plain content, got %q", string(b))
	}

	// 2. Freshness check: same URL within 24 hours should skip download
	bm.update(context.Background(), plainURL)
	if plainReqCount.Load() != 1 {
		t.Fatalf("expected plain download to be skipped, request count was %d", plainReqCount.Load())
	}

	// 3. URL change: new URL triggers download even if previous file was recent
	bm.update(context.Background(), gzipURL)
	if gzipReqCount.Load() != 1 {
		t.Fatalf("expected 1 request to gzip, got %d", gzipReqCount.Load())
	}
	b, err = os.ReadFile(destPath)
	if err != nil {
		t.Fatalf("failed to read destPath after gzip: %v", err)
	}
	if string(b) != gzipSource {
		t.Fatalf("expected destPath to have decompressed gzip content, got %q", string(b))
	}
}

func TestBlockListManager_UpdateRejectsMalformedPreservesExisting(t *testing.T) {
	validContent := "Range1:1.1.1.0-1.1.1.255\n"
	var mode atomic.Value
	mode.Store("valid")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m := mode.Load().(string)
		w.WriteHeader(http.StatusOK)
		switch m {
		case "valid":
			_, _ = w.Write([]byte(validContent))
		case "malformed":
			_, _ = w.Write([]byte("a:b-c\ninvalid_range_line\n"))
		case "empty":
			_, _ = w.Write([]byte(""))
		}
	}))
	defer srv.Close()

	tmpDir := t.TempDir()
	eng := NewEngine(EngineOptions{StateDir: tmpDir, BlocklistEnabled: true})
	bm := &BlockListManager{eng: eng, httpClient: srv.Client()}

	urlStr := srv.URL + "/list"
	destPath := filepath.Join(tmpDir, "blocklist")

	// 1. Download valid list
	bm.update(context.Background(), urlStr)
	b, err := os.ReadFile(destPath)
	if err != nil {
		t.Fatalf("failed to read destPath: %v", err)
	}
	if string(b) != validContent {
		t.Fatalf("content mismatch: got %q, want %q", string(b), validContent)
	}

	// 2. Server serves malformed list -> update should reject and preserve existing
	mode.Store("malformed")
	// Touch urlPath to force update check or use different URL query to bypass freshness
	bm.update(context.Background(), urlStr+"?v=malformed")
	b, err = os.ReadFile(destPath)
	if err != nil {
		t.Fatalf("destPath disappeared: %v", err)
	}
	if string(b) != validContent {
		t.Fatalf("malformed content clobbered existing file: got %q", string(b))
	}

	// 3. Server serves empty body -> update should reject and preserve existing
	mode.Store("empty")
	bm.update(context.Background(), urlStr+"?v=empty")
	b, err = os.ReadFile(destPath)
	if err != nil {
		t.Fatalf("destPath disappeared: %v", err)
	}
	if string(b) != validContent {
		t.Fatalf("empty content clobbered existing file: got %q", string(b))
	}
}

func TestBlockListManager_ConcurrentStartStop(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("Range1:1.1.1.0-1.1.1.255\n"))
	}))
	defer srv.Close()

	tmpDir := t.TempDir()
	eng := NewEngine(EngineOptions{StateDir: tmpDir, BlocklistEnabled: true})

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			bm := &BlockListManager{eng: eng, httpClient: srv.Client()}
			ctx, cancel := context.WithCancel(context.Background())
			bm.StartLoop(ctx, srv.URL)
			time.Sleep(time.Duration(idx%3) * time.Millisecond)
			cancel()
			bm.Stop()
		}(i)
	}
	wg.Wait()
}
