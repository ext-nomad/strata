package logging

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// DefaultRotateMaxBytes is the default active log file size limit before rotation (10 MiB).
const DefaultRotateMaxBytes int64 = 10 << 20

// DefaultRotateMaxBackups is the default number of rotated backup files (.1 .. .N) retained.
const DefaultRotateMaxBackups = 5

// RotatingFileOptions configures a RotatingFileWriter.
type RotatingFileOptions struct {
	Path       string // Active log file path (required).
	MaxBytes   int64  // Rotate before writing when size + len(p) > MaxBytes (<= 0 uses DefaultRotateMaxBytes).
	MaxBackups int    // Number of rotated backups (.1 .. .N) to keep (0 uses DefaultRotateMaxBackups; < 0 keeps none).
}

// RotatingFileWriter is a thread-safe io.WriteCloser that rotates the active
// log file into numbered backups (.1 .. .N) when it would exceed MaxBytes.
type RotatingFileWriter struct {
	mu         sync.Mutex
	path       string
	maxBytes   int64
	maxBackups int
	file       *os.File
	size       int64
	closed     bool
}

// NewRotatingFileWriter opens (or creates) opts.Path and returns a writer that
// rotates it before writes exceeding MaxBytes.
func NewRotatingFileWriter(opts RotatingFileOptions) (*RotatingFileWriter, error) {
	if opts.Path == "" {
		return nil, errors.New("logging: rotating file path is required")
	}
	maxBytes := opts.MaxBytes
	if maxBytes <= 0 {
		maxBytes = DefaultRotateMaxBytes
	}
	maxBackups := opts.MaxBackups
	if maxBackups == 0 {
		maxBackups = DefaultRotateMaxBackups
	} else if maxBackups < 0 {
		maxBackups = 0
	}

	w := &RotatingFileWriter{
		path:       opts.Path,
		maxBytes:   maxBytes,
		maxBackups: maxBackups,
	}
	if err := w.openLocked(); err != nil {
		return nil, err
	}
	return w, nil
}

// Write appends p to the active log file, rotating first if the current file is
// non-empty and writing p would exceed maxBytes.
func (w *RotatingFileWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return 0, os.ErrClosed
	}
	if w.file == nil {
		if err := w.openLocked(); err != nil {
			return 0, err
		}
	}
	if w.size > 0 && w.size+int64(len(p)) > w.maxBytes {
		if err := w.rotateLocked(); err != nil {
			return 0, err
		}
	}
	n, err := w.file.Write(p)
	w.size += int64(n)
	return n, err
}

// Rotate closes the active log file, shifts existing backups, and opens a fresh file.
func (w *RotatingFileWriter) Rotate() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return os.ErrClosed
	}
	return w.rotateLocked()
}

// Close closes the active log file. It is safe to call multiple times.
func (w *RotatingFileWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return nil
	}
	w.closed = true
	if w.file != nil {
		err := w.file.Close()
		w.file = nil
		return err
	}
	return nil
}

func (w *RotatingFileWriter) openLocked() error {
	if err := os.MkdirAll(filepath.Dir(w.path), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(w.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	w.file = f
	w.size = st.Size()
	return nil
}

func (w *RotatingFileWriter) rotateLocked() error {
	if w.file != nil {
		_ = w.file.Close()
		w.file = nil
		w.size = 0
	}
	if w.maxBackups == 0 {
		_ = os.Remove(w.path)
	} else {
		_ = os.Remove(fmt.Sprintf("%s.%d", w.path, w.maxBackups))
		for i := w.maxBackups - 1; i >= 1; i-- {
			_ = os.Rename(fmt.Sprintf("%s.%d", w.path, i), fmt.Sprintf("%s.%d", w.path, i+1))
		}
		_ = os.Rename(w.path, w.path+".1")
	}
	return w.openLocked()
}

type bestEffortTee struct {
	primary   io.Writer
	secondary io.Writer
}

func (t bestEffortTee) Write(p []byte) (int, error) {
	n, err := t.primary.Write(p)
	_, _ = t.secondary.Write(p)
	return n, err
}

// Tee returns a writer that writes to primary and then mirrors the write to
// secondary on a best-effort basis, ignoring secondary write errors so a full
// or read-only log directory cannot disrupt primary output or LogHub delivery.
func Tee(primary, secondary io.Writer) io.Writer {
	if primary == nil {
		return secondary
	}
	if secondary == nil {
		return primary
	}
	return bestEffortTee{primary: primary, secondary: secondary}
}
