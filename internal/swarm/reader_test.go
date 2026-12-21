package swarm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
)

type mockReadCloser struct {
	readFn  func(p []byte) (int, error)
	closeFn func() error
	closed  atomic.Bool
}

func (m *mockReadCloser) Read(p []byte) (int, error) {
	if m.closed.Load() {
		return 0, io.ErrClosedPipe
	}
	if m.readFn != nil {
		return m.readFn(p)
	}
	return 0, io.EOF
}

func (m *mockReadCloser) Close() error {
	m.closed.Store(true)
	if m.closeFn != nil {
		return m.closeFn()
	}
	return nil
}

type chunkReader struct {
	data []byte
	off  int
	err  error
}

func (c *chunkReader) Read(p []byte) (int, error) {
	if c.off >= len(c.data) {
		if c.err != nil {
			return 0, c.err
		}
		return 0, io.EOF
	}
	n := copy(p, c.data[c.off:])
	c.off += n
	if c.off >= len(c.data) && c.err != nil {
		return n, c.err
	}
	return n, nil
}

func (c *chunkReader) Close() error {
	return nil
}

type offsetReader struct {
	cur int64
}

func (o *offsetReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = byte(o.cur)
		o.cur++
	}
	return len(p), nil
}

func TestStreamReader_EOFAndPartialTailNoSpin(t *testing.T) {
	eng := &Engine{}
	r := &StreamReader{
		fileSize: 100,
		engine:   eng,
	}
	var opens atomic.Int32
	data := make([]byte, 100)
	for i := range data {
		data[i] = byte(i + 1)
	}
	r.openReader = func(ctx context.Context, off int64) (io.ReadCloser, error) {
		opens.Add(1)
		if off >= int64(len(data)) {
			return io.NopCloser(bytes.NewReader(nil)), nil
		}
		return io.NopCloser(bytes.NewReader(data[off:])), nil
	}

	// 1. off >= fileSize returns (0, io.EOF) and does not call openReader
	buf := make([]byte, 20)
	n, err := r.ReadAt(buf, 100)
	if n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("expected (0, EOF), got (%d, %v)", n, err)
	}
	if got := opens.Load(); got != 0 {
		t.Fatalf("expected 0 opens, got %d", got)
	}

	// 2. Reading crossing EOF: off = 90, requested 20 bytes (remaining = 10)
	n, err = r.ReadAt(buf, 90)
	if n != 10 {
		t.Fatalf("expected n=10, got %d", n)
	}
	if err != nil {
		t.Fatalf("expected nil error on partial tail read, got %v", err)
	}
	if !bytes.Equal(buf[:10], data[90:]) {
		t.Fatalf("data mismatch in partial tail read")
	}
	if got := opens.Load(); got != 1 {
		t.Fatalf("expected exactly 1 open, got %d", got)
	}
	if stream, _ := eng.ShortReadCounts(); stream != 0 {
		t.Fatalf("expected shortReadStream == 0, got %d", stream)
	}
}

func TestStreamReader_PrematureEOFRepairedAndUnfilled(t *testing.T) {
	t.Run("Repaired", func(t *testing.T) {
		eng := &Engine{}
		r := &StreamReader{
			fileSize: 200,
			engine:   eng,
		}
		var attempt atomic.Int32
		r.openReader = func(ctx context.Context, off int64) (io.ReadCloser, error) {
			att := attempt.Add(1)
			if att == 1 {
				return &chunkReader{
					data: make([]byte, 40),
					err:  io.ErrUnexpectedEOF,
				}, nil
			}
			return io.NopCloser(bytes.NewReader(make([]byte, 60))), nil
		}

		buf := make([]byte, 100)
		n, err := r.ReadAt(buf, 0)
		if n != 100 || err != nil {
			t.Fatalf("expected (100, nil), got (%d, %v)", n, err)
		}
		stream, _ := eng.ShortReadCounts()
		repaired, unfilled := eng.ShortReadRepairCounts()
		if stream != 1 {
			t.Fatalf("expected shortReadStream == 1, got %d", stream)
		}
		if repaired != 1 || unfilled != 0 {
			t.Fatalf("expected (repaired=1, unfilled=0), got (%d, %d)", repaired, unfilled)
		}
	})

	t.Run("Unfilled", func(t *testing.T) {
		eng := &Engine{}
		r := &StreamReader{
			fileSize: 200,
			engine:   eng,
		}
		r.openReader = func(ctx context.Context, off int64) (io.ReadCloser, error) {
			return &chunkReader{
				data: make([]byte, 10),
				err:  io.ErrUnexpectedEOF,
			}, nil
		}

		buf := make([]byte, 100)
		n, err := r.ReadAt(buf, 0)
		if n != 40 || err != nil {
			t.Fatalf("expected (40, nil), got (%d, %v)", n, err)
		}
		repaired, unfilled := eng.ShortReadRepairCounts()
		if repaired != 0 || unfilled != 1 {
			t.Fatalf("expected (repaired=0, unfilled=1), got (%d, %d)", repaired, unfilled)
		}
	})

	t.Run("EmptyEOFZeroSize", func(t *testing.T) {
		eng := &Engine{}
		r := &StreamReader{
			fileSize: 0,
			engine:   eng,
		}
		r.openReader = func(ctx context.Context, off int64) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(nil)), nil
		}

		buf := make([]byte, 100)
		n, err := r.ReadAt(buf, 0)
		if n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("expected (0, EOF), got (%d, %v)", n, err)
		}
		repaired, unfilled := eng.ShortReadRepairCounts()
		if repaired != 0 || unfilled != 1 {
			t.Fatalf("expected (repaired=0, unfilled=1), got (%d, %d)", repaired, unfilled)
		}
	})
}

func TestStreamReader_SequentialSmartSeekHardSeek(t *testing.T) {
	eng := &Engine{}
	r := &StreamReader{
		fileSize: 10 * 1024 * 1024,
		engine:   eng,
	}
	var opens atomic.Int32
	r.openReader = func(ctx context.Context, off int64) (io.ReadCloser, error) {
		opens.Add(1)
		return io.NopCloser(&offsetReader{cur: off}), nil
	}

	// 1. Initial sequential read at off=0 (opens becomes 1)
	buf1 := make([]byte, 1024)
	n, err := r.ReadAt(buf1, 0)
	if n != 1024 || err != nil {
		t.Fatalf("initial read failed: (%d, %v)", n, err)
	}
	if got := opens.Load(); got != 1 {
		t.Fatalf("expected 1 open, got %d", got)
	}

	// Sequential read at off=1024 (opens should remain 1)
	buf2 := make([]byte, 1024)
	n, err = r.ReadAt(buf2, 1024)
	if n != 1024 || err != nil {
		t.Fatalf("sequential read failed: (%d, %v)", n, err)
	}
	if got := opens.Load(); got != 1 {
		t.Fatalf("expected still 1 open for sequential read, got %d", got)
	}

	// 2. Smart Seek: jump forward by 1024 bytes (< 2MB): off = 2048 + 1024 = 3072
	buf3 := make([]byte, 512)
	n, err = r.ReadAt(buf3, 3072)
	if n != 512 || err != nil {
		t.Fatalf("smart seek read failed: (%d, %v)", n, err)
	}
	if got := opens.Load(); got != 1 {
		t.Fatalf("expected still 1 open after smart seek, got %d", got)
	}

	// 3. Hard Seek: jump forward by >= 2MB: off = 3072 + 512 + 3*1024*1024
	curr := int64(3072 + 512)
	hardOff := curr + 3*1024*1024
	buf4 := make([]byte, 512)
	n, err = r.ReadAt(buf4, hardOff)
	if n != 512 || err != nil {
		t.Fatalf("hard seek forward failed: (%d, %v)", n, err)
	}
	if got := opens.Load(); got != 2 {
		t.Fatalf("expected 2 opens after hard seek forward, got %d", got)
	}

	// Hard Seek backwards: off = 0 (opens becomes 3)
	n, err = r.ReadAt(buf1, 0)
	if n != 1024 || err != nil {
		t.Fatalf("hard seek backward failed: (%d, %v)", n, err)
	}
	if got := opens.Load(); got != 3 {
		t.Fatalf("expected 3 opens after hard seek backward, got %d", got)
	}
}

func TestStreamReader_InterruptDuringStartStream(t *testing.T) {
	r := &StreamReader{
		fileSize: 1000,
	}
	inOpen := make(chan struct{})
	interruptDone := make(chan struct{})

	var readCalled atomic.Bool
	var readerClosed atomic.Bool

	mockRC := &mockReadCloser{
		readFn: func(p []byte) (int, error) {
			readCalled.Store(true)
			return len(p), nil
		},
		closeFn: func() error {
			readerClosed.Store(true)
			return nil
		},
	}

	r.openReader = func(ctx context.Context, off int64) (io.ReadCloser, error) {
		close(inOpen)
		<-interruptDone
		return mockRC, nil
	}

	go func() {
		<-inOpen
		r.Interrupt()
		close(interruptDone)
	}()

	buf := make([]byte, 100)
	n, err := r.ReadAt(buf, 0)
	if !errors.Is(err, ErrInterrupted) {
		t.Fatalf("expected ErrInterrupted, got (%d, %v)", n, err)
	}
	if readCalled.Load() {
		t.Fatalf("expected Read never to be called on reader")
	}
	if !readerClosed.Load() {
		t.Fatalf("expected reader to be closed")
	}
}

func TestStreamReader_CloseReturnsClosedPipeNotInterrupted(t *testing.T) {
	r := &StreamReader{
		fileSize: 1000,
	}

	inRead := make(chan struct{})
	readBlocked := make(chan struct{})
	var closeOnce sync.Once

	mockRC := &mockReadCloser{
		readFn: func(p []byte) (int, error) {
			select {
			case inRead <- struct{}{}:
			default:
			}
			<-readBlocked
			return 0, io.ErrClosedPipe
		},
		closeFn: func() error {
			closeOnce.Do(func() {
				close(readBlocked)
			})
			return nil
		},
	}

	r.openReader = func(ctx context.Context, off int64) (io.ReadCloser, error) {
		return mockRC, nil
	}

	readErrCh := make(chan error, 1)
	buf := make([]byte, 100)
	go func() {
		_, err := r.ReadAt(buf, 0)
		readErrCh <- err
	}()

	<-inRead
	// Close() while ReadAt is blocked in mockRC.Read
	if err := r.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	err1 := <-readErrCh
	if !errors.Is(err1, io.ErrClosedPipe) {
		t.Fatalf("expected io.ErrClosedPipe on concurrent Close(), got %v", err1)
	}
	if errors.Is(err1, ErrInterrupted) {
		t.Fatalf("did not expect ErrInterrupted on concurrent Close()")
	}

	// Repeated ReadAt after Close()
	_, err2 := r.ReadAt(buf, 0)
	if !errors.Is(err2, io.ErrClosedPipe) {
		t.Fatalf("expected io.ErrClosedPipe on ReadAt after Close(), got %v", err2)
	}
	if errors.Is(err2, ErrInterrupted) {
		t.Fatalf("did not expect ErrInterrupted on ReadAt after Close()")
	}
}

func TestStreamReader_UnderlyingClosedPipeReconnects(t *testing.T) {
	eng := &Engine{}
	r := &StreamReader{
		fileSize: 100,
		engine:   eng,
	}
	var opens atomic.Int32
	data := make([]byte, 100)
	for i := range data {
		data[i] = byte(i + 1)
	}

	r.openReader = func(ctx context.Context, off int64) (io.ReadCloser, error) {
		att := opens.Add(1)
		if att == 1 {
			var readCount atomic.Int32
			return &mockReadCloser{
				readFn: func(p []byte) (int, error) {
					if readCount.Add(1) == 1 {
						n := copy(p, data[off:off+30])
						return n, nil
					}
					return 0, io.ErrClosedPipe
				},
			}, nil
		}
		if off >= int64(len(data)) {
			return io.NopCloser(bytes.NewReader(nil)), nil
		}
		return io.NopCloser(bytes.NewReader(data[off:])), nil
	}

	buf1 := make([]byte, 30)
	n, err := r.ReadAt(buf1, 0)
	if n != 30 || err != nil {
		t.Fatalf("first ReadAt failed: got (%d, %v), expected (30, nil)", n, err)
	}
	if !bytes.Equal(buf1, data[:30]) {
		t.Fatalf("first ReadAt data mismatch")
	}

	buf2 := make([]byte, 70)
	n, err = r.ReadAt(buf2, 30)
	if n != 70 || err != nil {
		t.Fatalf("second ReadAt failed: got (%d, %v), expected (70, nil)", n, err)
	}
	if !bytes.Equal(buf2, data[30:]) {
		t.Fatalf("second ReadAt data mismatch")
	}

	if got := opens.Load(); got != 2 {
		t.Fatalf("expected 2 opens, got %d", got)
	}

	repaired, _ := eng.ShortReadRepairCounts()
	if repaired != 0 {
		t.Fatalf("expected shortReadRepaired == 0, got %d", repaired)
	}
}
