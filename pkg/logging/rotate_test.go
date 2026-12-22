package logging

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

type errWriter struct {
	err error
}

func (e errWriter) Write([]byte) (int, error) {
	return 0, e.err
}

func TestRotatingFileWriter_EmptyPath(t *testing.T) {
	if _, err := NewRotatingFileWriter(RotatingFileOptions{}); err == nil {
		t.Fatal("expected error for empty path")
	}
}

func TestRotatingFileWriter_ReopenAndPreOversized(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "logs", "app.log")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("1234567890"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Reopening within MaxBytes appends cleanly.
	w, err := NewRotatingFileWriter(RotatingFileOptions{Path: path, MaxBytes: 20, MaxBackups: 2})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := w.Write([]byte("abcde")); err != nil {
		t.Fatalf("append write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "1234567890abcde" {
		t.Fatalf("after append = %q, want %q", string(got), "1234567890abcde")
	}

	// Reopening a file already larger than MaxBytes rotates on the first write.
	w2, err := NewRotatingFileWriter(RotatingFileOptions{Path: path, MaxBytes: 10, MaxBackups: 2})
	if err != nil {
		t.Fatalf("reopen oversized: %v", err)
	}
	defer w2.Close()
	if _, err := w2.Write([]byte("NEW\n")); err != nil {
		t.Fatalf("write after reopen: %v", err)
	}
	active, _ := os.ReadFile(path)
	b1, _ := os.ReadFile(path + ".1")
	if string(active) != "NEW\n" {
		t.Fatalf("active = %q, want %q", string(active), "NEW\n")
	}
	if string(b1) != "1234567890abcde" {
		t.Fatalf("backup .1 = %q, want %q", string(b1), "1234567890abcde")
	}
}

func TestRotatingFileWriter_BackupRotationAndLimit(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "strata.log")
	w, err := NewRotatingFileWriter(RotatingFileOptions{
		Path:       path,
		MaxBytes:   10,
		MaxBackups: 2,
	})
	if err != nil {
		t.Fatalf("NewRotatingFileWriter: %v", err)
	}
	defer w.Close()

	// Each payload is 6 bytes -> every write after the first triggers rotation.
	for _, msg := range []string{"line1\n", "line2\n", "line3\n", "line4\n"} {
		if _, err := w.Write([]byte(msg)); err != nil {
			t.Fatalf("Write(%q): %v", msg, err)
		}
	}

	active, _ := os.ReadFile(path)
	b1, _ := os.ReadFile(path + ".1")
	b2, _ := os.ReadFile(path + ".2")
	if string(active) != "line4\n" {
		t.Fatalf("active = %q, want line4\\n", string(active))
	}
	if string(b1) != "line3\n" {
		t.Fatalf(".1 = %q, want line3\\n", string(b1))
	}
	if string(b2) != "line2\n" {
		t.Fatalf(".2 = %q, want line2\\n", string(b2))
	}
	if _, err := os.Stat(path + ".3"); !os.IsNotExist(err) {
		t.Fatalf("expected .3 not to exist, err=%v", err)
	}
}

func TestRotatingFileWriter_NoBackups(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nobackup.log")
	w, err := NewRotatingFileWriter(RotatingFileOptions{
		Path:       path,
		MaxBytes:   10,
		MaxBackups: -1,
	})
	if err != nil {
		t.Fatalf("NewRotatingFileWriter: %v", err)
	}
	defer w.Close()

	if _, err := w.Write([]byte("123456")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("abcdef")); err != nil {
		t.Fatal(err)
	}

	active, _ := os.ReadFile(path)
	if string(active) != "abcdef" {
		t.Fatalf("active = %q, want abcdef", string(active))
	}
	if _, err := os.Stat(path + ".1"); !os.IsNotExist(err) {
		t.Fatalf("expected no .1 backup when MaxBackups < 0, err=%v", err)
	}
}

func TestRotatingFileWriter_OversizedSingleWrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "big.log")
	w, err := NewRotatingFileWriter(RotatingFileOptions{
		Path:       path,
		MaxBytes:   5,
		MaxBackups: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	payload := "0123456789ABCDEF\n"
	n, err := w.Write([]byte(payload))
	if err != nil || n != len(payload) {
		t.Fatalf("Write = (%d, %v), want (%d, nil)", n, err, len(payload))
	}
	if _, err := os.Stat(path + ".1"); !os.IsNotExist(err) {
		t.Fatalf("expected no empty .1 backup on first oversized write, err=%v", err)
	}
	got, _ := os.ReadFile(path)
	if string(got) != payload {
		t.Fatalf("active = %q, want %q", string(got), payload)
	}
}

func TestRotatingFileWriter_RotateAndClose(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "manual.log")
	w, err := NewRotatingFileWriter(RotatingFileOptions{
		Path:       path,
		MaxBytes:   1024,
		MaxBackups: 2,
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := w.Write([]byte("before\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.Rotate(); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if _, err := w.Write([]byte("after\n")); err != nil {
		t.Fatal(err)
	}

	active, _ := os.ReadFile(path)
	b1, _ := os.ReadFile(path + ".1")
	if string(active) != "after\n" || string(b1) != "before\n" {
		t.Fatalf("got active=%q b1=%q, want after/before", string(active), string(b1))
	}

	if err := w.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := w.Write([]byte("x")); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Write after Close err = %v, want os.ErrClosed", err)
	}
	if err := w.Rotate(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Rotate after Close err = %v, want os.ErrClosed", err)
	}
}

func TestRotatingFileWriter_ConcurrentWrites(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "conc.log")
	const (
		goroutines = 8
		perWorker  = 40
	)
	w, err := NewRotatingFileWriter(RotatingFileOptions{
		Path:       path,
		MaxBytes:   256,
		MaxBackups: 50,
	})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				line := fmt.Sprintf("g%02d-i%03d\n", id, i)
				if _, err := w.Write([]byte(line)); err != nil {
					t.Errorf("concurrent write failed: %v", err)
				}
			}
		}(g)
	}
	wg.Wait()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	seen := make(map[string]bool)
	totalLines := 0
	for i := 0; i <= 50; i++ {
		p := path
		if i > 0 {
			p = fmt.Sprintf("%s.%d", path, i)
		}
		data, err := os.ReadFile(p)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatalf("read %s: %v", p, err)
		}
		for _, line := range strings.Split(strings.TrimRight(string(data), "\n"), "\n") {
			if line == "" {
				continue
			}
			seen[line] = true
			totalLines++
		}
	}
	want := goroutines * perWorker
	if totalLines != want || len(seen) != want {
		t.Fatalf("totalLines=%d unique=%d, want %d", totalLines, len(seen), want)
	}
}

func TestTee_BestEffortAndBroadcast(t *testing.T) {
	var primary, secondary bytes.Buffer
	tee := Tee(&primary, &secondary)
	if n, err := tee.Write([]byte("hello")); err != nil || n != 5 {
		t.Fatalf("Tee.Write = (%d, %v), want (5, nil)", n, err)
	}
	if primary.String() != "hello" || secondary.String() != "hello" {
		t.Fatalf("got primary=%q secondary=%q", primary.String(), secondary.String())
	}

	if Tee(&primary, nil) != &primary {
		t.Fatal("expected Tee(primary, nil) to return primary")
	}
	if Tee(nil, &secondary) != &secondary {
		t.Fatal("expected Tee(nil, secondary) to return secondary")
	}

	// Failing secondary must not block primary write or LogHub broadcast.
	primary.Reset()
	prev := SetDefaultOutput(Tee(&primary, errWriter{err: errors.New("disk full")}))
	defer SetDefaultOutput(prev)

	_, ch, unsub := DefaultHub().Subscribe(0)
	defer unsub()

	l := New("TeeTest")
	l.Infof("still delivered")
	if !strings.Contains(primary.String(), "still delivered") {
		t.Fatalf("expected primary to receive log despite secondary error, got %q", primary.String())
	}
	select {
	case batch := <-ch:
		if len(batch) == 0 || !strings.Contains(batch[0], "still delivered") {
			t.Fatalf("unexpected hub batch: %v", batch)
		}
	default:
		t.Fatal("expected LogHub to receive broadcast despite secondary error")
	}
}
