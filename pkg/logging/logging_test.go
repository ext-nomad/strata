package logging

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestFormatModule(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"DiskWarmup", "[DiskWarmup]"},
		{"Swarm", "[Swarm-----]"},
		{"Engine", "[TorrEngine]"},
		{"Tuner", "[Tuner-----]"},
		{"TVSync", "[TVSync----]"},
		{"MovieSync", "[MovieSync-]"},
		{"Watchlist", "[Watchlist-]"},
		{"TVWorker", "[TVWorker--]"},
		{"MovieWork", "[MovieWork-]"},
		{"Scheduler", "[Scheduler-]"},
		{"TwoLevelCache", "[TwoLevelCa]"},
		{"VFS", "[VFS-------]"},
		{"[Swarm]", "[Swarm-----]"},
		{"[Swarm-]", "[Swarm-----]"},
	}

	for _, tc := range tests {
		got := FormatModule(tc.input)
		if got != tc.expected {
			t.Errorf("FormatModule(%q) = %q, want %q", tc.input, got, tc.expected)
		}
		// Invariant: length inside brackets is always exactly 10 characters
		inner := strings.Trim(got, "[]")
		if len(inner) != 10 {
			t.Errorf("Inner module length for %q is %d, want 10", got, len(inner))
		}
	}
}

// TestNoLegacyModuleAliases checks that renamed or removed modules are not
// mapped to current module names.
func TestNoLegacyModuleAliases(t *testing.T) {
	legacy := []string{
		"torrent",  // the pre-rename name of the Swarm module
		"warmup",   // the package name of the DiskWarmup module
		"registry", // the old name of the Playback module
		"watchlistsync",
		"movieworker",
		"preload",     // removed preloader package
		"peerpreload", // ditto
		"config",
		"session",
	}
	for _, name := range legacy {
		if _, ok := moduleNames[name]; ok {
			t.Errorf("the legacy module alias %q is mapped again; the registry "+
				"must hold the current module names only", name)
		}
	}
}

// TestLegacyTagsAreNotRewritten pins the consequence: a legacy tag is kept
// verbatim in the line instead of being rewritten into a module.
func TestLegacyTagsAreNotRewritten(t *testing.T) {
	// "Torrent" was the pre-rename name of the Swarm module.
	if got := FormatModule("Torrent"); got == "[Swarm-----]" {
		t.Errorf("the legacy name %q must not be canonicalised, got %q", "Torrent", got)
	}
	// "PeerPreload" was mapped to "Preload" by the old alias table.
	if got := FormatModule("PeerPreload"); got == "[Preload---]" {
		t.Errorf("the legacy name %q must not be canonicalised, got %q", "PeerPreload", got)
	}
	// "MovieWorker" was mapped to "MovieWork".
	if got := FormatModule("MovieWorker"); got == "[MovieWork-]" {
		t.Errorf("the legacy name %q must not be canonicalised, got %q", "MovieWorker", got)
	}
}

func TestFormatTimestamp(t *testing.T) {
	fixed := time.Date(2026, time.October, 18, 13, 36, 15, 0, time.UTC)
	got := FormatTimestamp(fixed)
	expected := "18/10/26-13:36:15"
	if got != expected {
		t.Errorf("FormatTimestamp() = %q, want %q", got, expected)
	}
}

func TestNewLogger(t *testing.T) {
	var buf bytes.Buffer
	logger := New("Swarm", &buf)

	logger.Printf("Native Pump Started: %s", "file.mkv")
	out := buf.String()

	if !strings.HasPrefix(out, "[Swarm-----] ") {
		t.Errorf("Expected [Swarm-----] prefix, got %q", out)
	}
	if !strings.Contains(out, " Native Pump Started: file.mkv\n") {
		t.Errorf("Expected submodule and message, got %q", out)
	}
}

func TestSetLevelAndDebug(t *testing.T) {
	defer SetDebug(false)

	SetLevel("debug")
	if !IsDebug() {
		t.Errorf("expected IsDebug() to be true for 'debug'")
	}

	SetLevel("DEBUG")
	if !IsDebug() {
		t.Errorf("expected IsDebug() to be true for 'DEBUG'")
	}

	SetLevel("info")
	if IsDebug() {
		t.Errorf("expected IsDebug() to be false for 'info'")
	}

	SetLevel("warn")
	if IsDebug() {
		t.Errorf("expected IsDebug() to be false for 'warn'")
	}

	SetLevel("error")
	if IsDebug() {
		t.Errorf("expected IsDebug() to be false for 'error'")
	}

	SetDebug(true)
	if !IsDebug() {
		t.Errorf("expected IsDebug() to be true after SetDebug(true)")
	}

	SetDebug(false)
	if IsDebug() {
		t.Errorf("expected IsDebug() to be false after SetDebug(false)")
	}
}

func TestTailHedgeFiltering(t *testing.T) {
	defer SetDebug(false)

	sentHedge := "[TailHedge] hash=abc Hedging piece=10 begin=0 to 1.2.3.4:5678 (original request exceeded 500ms)\n"
	circuitBreakerTripped := "[TailHedge] hash=abc Circuit breaker tripped: 31 hedges/60s, disabling\n"
	circuitBreakerCooldown := "[TailHedge] hash=abc Circuit breaker cooldown elapsed, re-enabling hedging\n"

	// 1. In non-debug mode (info)
	SetDebug(false)

	var buf bytes.Buffer
	w := NewWriter("TorrEngine", &buf)

	// Sent hedge must be dropped
	buf.Reset()
	w.Write([]byte(sentHedge))
	if buf.Len() != 0 {
		t.Errorf("expected sent hedge log to be dropped in non-debug mode, got: %q", buf.String())
	}

	// Circuit breaker tripped must always be logged
	buf.Reset()
	w.Write([]byte(circuitBreakerTripped))
	if !strings.Contains(buf.String(), "Circuit breaker tripped") {
		t.Errorf("expected circuit breaker tripped to be logged always, got: %q", buf.String())
	}

	// Circuit breaker cooldown must always be logged
	buf.Reset()
	w.Write([]byte(circuitBreakerCooldown))
	if !strings.Contains(buf.String(), "Circuit breaker cooldown") {
		t.Errorf("expected circuit breaker cooldown to be logged always, got: %q", buf.String())
	}

	// 2. In debug mode
	SetDebug(true)

	// Sent hedge must be logged in debug mode
	buf.Reset()
	w.Write([]byte(sentHedge))
	if !strings.Contains(buf.String(), "Hedging piece=10") {
		t.Errorf("expected sent hedge to be logged in debug mode, got: %q", buf.String())
	}

	// Circuit breaker must still be logged in debug mode
	buf.Reset()
	w.Write([]byte(circuitBreakerTripped))
	if !strings.Contains(buf.String(), "Circuit breaker tripped") {
		t.Errorf("expected circuit breaker to be logged in debug mode, got: %q", buf.String())
	}
}

func TestRaCacheFiltering(t *testing.T) {
	defer SetDebug(false)

	budgetEvicted := "[RaCache] Evicted 1048576 bytes for /movies/file.mkv (reason: budget)\n"
	staleEvicted := "[RaCache] Evicted 41943040 bytes for /movies/file.mkv (reason: stale)\n"
	otherPathEvicted := "[RaCache] Evicted 2097152 bytes for /movies/other.mkv (reason: other-path)\n"

	// 1. In non-debug mode (info)
	SetDebug(false)

	var buf bytes.Buffer
	w := NewWriter("Swarm", &buf)

	// Evicted (reason: budget) must be dropped
	buf.Reset()
	w.Write([]byte(budgetEvicted))
	if buf.Len() != 0 {
		t.Errorf("expected budget eviction to be dropped in non-debug mode, got: %q", buf.String())
	}

	// Evicted (reason: stale) must always be logged
	buf.Reset()
	w.Write([]byte(staleEvicted))
	if !strings.Contains(buf.String(), "reason: stale") {
		t.Errorf("expected stale eviction to be logged always, got: %q", buf.String())
	}

	// Evicted (reason: other-path) must always be logged
	buf.Reset()
	w.Write([]byte(otherPathEvicted))
	if !strings.Contains(buf.String(), "reason: other-path") {
		t.Errorf("expected other-path eviction to be logged always, got: %q", buf.String())
	}

	// 2. In debug mode
	SetDebug(true)

	// Evicted (reason: budget) must be logged in debug mode
	buf.Reset()
	w.Write([]byte(budgetEvicted))
	if !strings.Contains(buf.String(), "reason: budget") {
		t.Errorf("expected budget eviction to be logged in debug mode, got: %q", buf.String())
	}

	// Deviating evictions must still be logged
	buf.Reset()
	w.Write([]byte(staleEvicted))
	if !strings.Contains(buf.String(), "reason: stale") {
		t.Errorf("expected stale eviction to be logged in debug mode, got: %q", buf.String())
	}
}

func TestDebugMarkerFiltering(t *testing.T) {
	defer SetDebug(false)

	debugMsg := "[DEBUG] Webhook raw payload\n"
	infoMsg := "Standard info message\n"

	SetDebug(false)
	var buf bytes.Buffer
	w := NewWriter("Playback", &buf)

	w.Write([]byte(debugMsg))
	if buf.Len() != 0 {
		t.Errorf("expected [DEBUG] to be dropped when !IsDebug(), got %q", buf.String())
	}

	buf.Reset()
	w.Write([]byte(infoMsg))
	if !strings.Contains(buf.String(), "Standard info message") {
		t.Errorf("expected info line to be preserved, got %q", buf.String())
	}

	SetDebug(true)
	buf.Reset()
	w.Write([]byte(debugMsg))
	if !strings.Contains(buf.String(), "[DEBUG]") {
		t.Errorf("expected [DEBUG] to be preserved when IsDebug(), got %q", buf.String())
	}
}

func TestLeveledMethods(t *testing.T) {
	defer SetDebug(false)

	var buf bytes.Buffer
	l := New("Swarm", &buf)

	// 1. Non-debug
	SetDebug(false)
	buf.Reset()
	l.Debugf("debug msg %d", 42)
	l.Debug("debug print")
	l.Debugln("debug println")
	if buf.Len() != 0 {
		t.Errorf("expected debug messages to be skipped when !IsDebug(), got %q", buf.String())
	}

	buf.Reset()
	l.Infof("info msg %d", 100)
	if !strings.Contains(buf.String(), "info msg 100") {
		t.Errorf("expected info msg to be logged, got %q", buf.String())
	}

	buf.Reset()
	l.Warnf("warn msg %s", "alert")
	if !strings.Contains(buf.String(), "warn msg alert") {
		t.Errorf("expected warn msg to be logged, got %q", buf.String())
	}

	buf.Reset()
	l.Errorf("error msg %s", "fail")
	if !strings.Contains(buf.String(), "error msg fail") {
		t.Errorf("expected error msg to be logged, got %q", buf.String())
	}

	// 2. Debug enabled
	SetDebug(true)
	buf.Reset()
	l.Debugf("debug msg %d", 42)
	if !strings.Contains(buf.String(), "debug msg 42") {
		t.Errorf("expected debug msg to be logged when IsDebug(), got %q", buf.String())
	}
}

func TestSetDefaultOutput(t *testing.T) {
	var buf1, buf2 bytes.Buffer
	prev := SetDefaultOutput(&buf1)
	defer SetDefaultOutput(prev)

	l := New("Swarm")
	l.Infof("first message")
	if !strings.Contains(buf1.String(), "first message") {
		t.Fatalf("expected first message in buf1, got %q", buf1.String())
	}

	gotPrev := SetDefaultOutput(&buf2)
	if gotPrev != &buf1 {
		t.Fatalf("expected previous writer to be buf1")
	}

	l.Infof("second message")
	if !strings.Contains(buf2.String(), "second message") {
		t.Fatalf("expected second message in buf2, got %q", buf2.String())
	}

	gotPrev = SetDefaultOutput(nil)
	if gotPrev != &buf2 {
		t.Fatalf("expected previous writer to be buf2")
	}
	if getDefaultOutput() == nil {
		t.Fatalf("expected nil reset to restore non-nil default output")
	}
}

func TestLoggerChild(t *testing.T) {
	var explicitBuf, defaultBuf bytes.Buffer
	prev := SetDefaultOutput(&defaultBuf)
	defer SetDefaultOutput(prev)

	parent := New("Parent", &explicitBuf)
	child := parent.Child("Playback")
	child.Infof("hello child")
	if !strings.Contains(explicitBuf.String(), "hello child") || !strings.Contains(explicitBuf.String(), "[Playback--]") {
		t.Fatalf("expected child log in explicitBuf with Playback module, got %q", explicitBuf.String())
	}
	if defaultBuf.Len() != 0 {
		t.Fatalf("expected child with explicit parent writer not to touch default output, got %q", defaultBuf.String())
	}

	var nilParent *Logger
	fallbackChild := nilParent.Child("Sub")
	fallbackChild.Infof("hello default")
	if !strings.Contains(defaultBuf.String(), "hello default") {
		t.Fatalf("expected nil parent child to write to default output, got %q", defaultBuf.String())
	}

	defaultParent := New("DefParent")
	defaultChild := defaultParent.Child("Sub2")
	defaultChild.Infof("hello default 2")
	if !strings.Contains(defaultBuf.String(), "hello default 2") {
		t.Fatalf("expected default parent child to write to default output, got %q", defaultBuf.String())
	}
}
