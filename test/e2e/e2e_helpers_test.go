package e2e_test

import (
	"context"
	"flag"
	"fmt"
	"os"
	"runtime/debug"
	"strconv"
	"testing"
	"time"

	"strata/test/e2e"
)

const (
	maxDefaultE2EParallel = 6
	defaultE2EMemLimit    = 1536 << 20
)

func capDefaultParallel(maxParallel int) {
	explicit := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "test.parallel" {
			explicit = true
		}
	})
	if explicit {
		return
	}
	f := flag.Lookup("test.parallel")
	if f == nil {
		return
	}
	cur, err := strconv.Atoi(f.Value.String())
	if err != nil || cur <= maxParallel {
		return
	}
	_ = flag.Set("test.parallel", strconv.Itoa(maxParallel))
}

func TestMain(m *testing.M) {
	flag.Parse()
	capDefaultParallel(maxDefaultE2EParallel)
	if os.Getenv("GOMEMLIMIT") == "" {
		debug.SetMemoryLimit(defaultE2EMemLimit)
	}
	if !testing.Verbose() && os.Getenv("STRATA_TEST_LOGS") != "1" {
		e2e.SilenceDefaultLogs()
	}
	os.Exit(m.Run())
}

func waitForZeroLeak(t *testing.T, env *e2e.Env, hash string) {
	t.Helper()
	var snap e2e.Snapshot
	check := func() bool {
		snap = env.Snapshot(hash)
		return snap.ActivePumps == 0 && snap.SlotsUsed == 0 && snap.L1UsedBytes == 0 &&
			snap.L1Playheads == 0 && snap.ActiveTorrents == 0 && snap.LiveHandles == 0
	}
	if check() {
		return
	}
	const maxWait = 200 * time.Second
	var elapsed time.Duration
	for elapsed < maxWait {
		var step time.Duration
		switch {
		case elapsed < 100*time.Millisecond:
			step = 100 * time.Millisecond
		case elapsed < time.Second:
			step = 500 * time.Millisecond
		case elapsed < 10*time.Second:
			step = time.Second
		default:
			step = 5 * time.Second
		}
		if elapsed+step > maxWait {
			step = maxWait - elapsed
		}
		time.Sleep(step)
		elapsed += step
		if check() {
			return
		}
	}
	t.Fatalf("zero-leak audit failed: ActivePumps=%d, SlotsUsed=%d, L1UsedBytes=%d, L1Playheads=%d, ActiveTorrents=%d, LiveHandles=%d",
		snap.ActivePumps, snap.SlotsUsed, snap.L1UsedBytes, snap.L1Playheads, snap.ActiveTorrents, snap.LiveHandles)
}

func waitUntil(t *testing.T, timeout, step time.Duration, cond func() bool, diag func() string) {
	t.Helper()
	for deadline := time.Now().Add(timeout); ; {
		if cond() {
			return
		}
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(step)
	}
	if diag != nil {
		t.Fatalf("%s", diag())
	}
	t.Fatalf("condition not met within %v", timeout)
}

func sendWebhook(t *testing.T, env *e2e.Env, payload string) {
	t.Helper()
	if code := env.SendWebhook(payload); code != 200 {
		t.Fatalf("SendWebhook(%s) returned HTTP %d, want 200", payload, code)
	}
}

func sendPlay(t *testing.T, env *e2e.Env, path string) {
	t.Helper()
	sendWebhook(t, env, fmt.Sprintf(`{"event":"media.play","ItemPath":%q}`, path))
}

func sendPause(t *testing.T, env *e2e.Env, path string) {
	t.Helper()
	sendWebhook(t, env, fmt.Sprintf(`{"event":"media.pause","ItemPath":%q}`, path))
}

func sendResume(t *testing.T, env *e2e.Env, path string) {
	t.Helper()
	sendWebhook(t, env, fmt.Sprintf(`{"event":"media.resume","ItemPath":%q}`, path))
}

func sendStop(t *testing.T, env *e2e.Env, path string) {
	t.Helper()
	sendWebhook(t, env, fmt.Sprintf(`{"event":"media.stop","ItemPath":%q}`, path))
}

func mustOpen(t *testing.T, ctx context.Context, env *e2e.Env, media *e2e.Media) *e2e.Handle {
	t.Helper()
	h, err := env.Open(ctx, media)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	return h
}

func mustOpenFile(t *testing.T, ctx context.Context, env *e2e.Env, media *e2e.Media, fileID int) *e2e.Handle {
	t.Helper()
	h, err := env.OpenFile(ctx, media, fileID)
	if err != nil {
		t.Fatalf("OpenFile(%d) failed: %v", fileID, err)
	}
	return h
}

func mustRead(t *testing.T, ctx context.Context, h *e2e.Handle, media *e2e.Media, off, length int64) {
	t.Helper()
	badOff, err := h.VerifyReadRange(ctx, media, off, length)
	if err != nil {
		t.Fatalf("ReadRange(off=%d, len=%d) failed: %v", off, length, err)
	}
	if badOff >= 0 {
		t.Fatalf("VerifyRange(off=%d, len=%d) failed at offset %d", off, length, badOff)
	}
}

func mustReadSeq(t *testing.T, ctx context.Context, h *e2e.Handle, media *e2e.Media, startOff, endOff, step int64, delay time.Duration) {
	t.Helper()
	for off := startOff; off < endOff; off += step {
		n := step
		if off+n > endOff {
			n = endOff - off
		}
		mustRead(t, ctx, h, media, off, n)
		if delay > 0 {
			time.Sleep(delay)
		}
	}
}

func promoteOrganic(t *testing.T, ctx context.Context, h *e2e.Handle, media *e2e.Media, startOff int64, steady bool) int64 {
	t.Helper()
	const chunk = int64(512 * 1024)
	curOff := startOff
	warmEnd := curOff + 10*chunk
	mustReadSeq(t, ctx, h, media, curOff, warmEnd, chunk, 250*time.Millisecond)
	curOff = warmEnd
	if steady {
		steadyEnd := curOff + 20*chunk
		mustReadSeq(t, ctx, h, media, curOff, steadyEnd, chunk, 700*time.Millisecond)
		curOff = steadyEnd
	}
	return curOff
}

func stopAndWaitZeroLeak(t *testing.T, env *e2e.Env, hash string, handles ...*e2e.Handle) {
	t.Helper()
	for _, h := range handles {
		if err := h.Close(); err != nil {
			t.Fatalf("handle.Close failed: %v", err)
		}
		sendStop(t, env, h.Path())
	}
	waitForZeroLeak(t, env, hash)
}
