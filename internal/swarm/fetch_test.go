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

func TestFetchAheadFromReader_ProgressiveFillAndVerified(t *testing.T) {
	eng := &Engine{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const (
		headSize = 100
		bufSize  = fetchFillFirstStep + 1000
	)
	dest := make([]byte, headSize)
	buf := make([]byte, bufSize)

	data := make([]byte, bufSize)
	for i := range data {
		data[i] = byte(i % 256)
	}

	type fillEvent struct {
		n        int
		done     bool
		verified bool
		err      error
	}
	var events []fillEvent
	var mu sync.Mutex
	doneCh := make(chan struct{})

	onFill := func(n int, done bool, verified bool, err error) {
		mu.Lock()
		events = append(events, fillEvent{n: n, done: done, verified: verified, err: err})
		mu.Unlock()
		if done {
			close(doneCh)
		}
	}

	reader := io.NopCloser(bytes.NewReader(data))
	n, err := eng.fetchAheadFromReader(ctx, cancel, reader, int64(bufSize), 0, 0, true, "testhash", 0, 0, buf, dest, onFill)
	if n != headSize || err != nil {
		t.Fatalf("head read failed: expected (%d, nil), got (%d, %v)", headSize, n, err)
	}
	if !bytes.Equal(dest, data[:headSize]) {
		t.Fatalf("dest does not match source data")
	}

	<-doneCh

	if !bytes.Equal(buf, data) {
		t.Fatalf("buf does not match source data after completion")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(events) < 2 {
		t.Fatalf("expected at least 2 fill events (head/intermediate and final), got %d", len(events))
	}
	last := events[len(events)-1]
	if last.n != bufSize || !last.done || !last.verified || last.err != nil {
		t.Fatalf("expected final event (n=%d, done=true, verified=true, err=nil), got %+v", bufSize, last)
	}
	for i := 0; i < len(events)-1; i++ {
		ev := events[i]
		if ev.done {
			t.Fatalf("intermediate event %d has done=true: %+v", i, ev)
		}
		if !ev.verified || ev.err != nil {
			t.Fatalf("intermediate event %d invalid: %+v", i, ev)
		}
	}
}

func TestFetchAheadFromReader_PrematureEOFCountsShortRead(t *testing.T) {
	t.Run("PrematureEOF", func(t *testing.T) {
		eng := &Engine{}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		dest := make([]byte, 100)
		buf := make([]byte, 200)
		reader := io.NopCloser(bytes.NewReader(make([]byte, 50)))

		doneCh := make(chan struct{})
		onFill := func(n int, done bool, v bool, err error) {
			if done {
				close(doneCh)
			}
		}

		n, err := eng.fetchAheadFromReader(ctx, cancel, reader, 200, 0, 0, true, "hash", 0, 0, buf, dest, onFill)
		if n != 50 || err != nil {
			t.Fatalf("expected (50, nil), got (%d, %v)", n, err)
		}
		<-doneCh
		_, fetch := eng.ShortReadCounts()
		if fetch != 1 {
			t.Fatalf("expected shortReadFetch == 1, got %d", fetch)
		}
	})

	t.Run("EOFAtFileSize", func(t *testing.T) {
		eng := &Engine{}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		dest := make([]byte, 100)
		buf := make([]byte, 200)
		reader := io.NopCloser(bytes.NewReader(make([]byte, 50)))

		doneCh := make(chan struct{})
		onFill := func(n int, done bool, v bool, err error) {
			if done {
				close(doneCh)
			}
		}

		n, err := eng.fetchAheadFromReader(ctx, cancel, reader, 50, 0, 0, true, "hash", 0, 0, buf, dest, onFill)
		if n != 50 || err != nil {
			t.Fatalf("expected (50, nil), got (%d, %v)", n, err)
		}
		<-doneCh
		_, fetch := eng.ShortReadCounts()
		if fetch != 0 {
			t.Fatalf("expected shortReadFetch == 0, got %d", fetch)
		}
	})
}

func TestFetchAheadFromReader_CancelDuringHeadCopiesPartialBytes(t *testing.T) {
	eng := &Engine{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dest := make([]byte, 100)
	buf := make([]byte, 200)

	const partial = 30
	partialData := make([]byte, partial)
	for i := range partialData {
		partialData[i] = byte(i + 42)
	}

	mockR := &mockReadCloser{
		readFn: func(p []byte) (int, error) {
			copy(p, partialData)
			return partial, context.Canceled
		},
	}

	var callCount atomic.Int32
	var lastN int
	var lastDone bool
	var lastErr error
	var mu sync.Mutex

	onFill := func(n int, done bool, v bool, err error) {
		callCount.Add(1)
		mu.Lock()
		lastN = n
		lastDone = done
		lastErr = err
		mu.Unlock()
	}

	n, err := eng.fetchAheadFromReader(ctx, cancel, mockR, 200, 0, 0, false, "h", 0, 0, buf, dest, onFill)
	if n != partial {
		t.Fatalf("expected n=%d, got %d", partial, n)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if !bytes.Equal(dest[:partial], partialData) {
		t.Fatalf("dest[:n] does not match partial data")
	}
	if got := callCount.Load(); got != 1 {
		t.Fatalf("expected onFill to be called exactly once, got %d", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if lastN != partial || !lastDone || !errors.Is(lastErr, context.Canceled) {
		t.Fatalf("expected onFill(30, true, false, context.Canceled), got (%d, %v, %v)", lastN, lastDone, lastErr)
	}
}

func TestFetchAheadFromReader_CancelDuringTailFillClosesReader(t *testing.T) {
	eng := &Engine{}
	ctx, cancel := context.WithCancel(context.Background())

	dest := make([]byte, 10)
	buf := make([]byte, 50)

	tailBlocked := make(chan struct{})
	readerClosed := make(chan struct{})
	var closeOnce sync.Once

	mockR := &mockReadCloser{
		readFn: func(p []byte) (int, error) {
			if len(p) == 10 {
				return 10, nil
			}
			select {
			case <-tailBlocked:
			default:
				close(tailBlocked)
			}
			<-readerClosed
			return 0, context.Canceled
		},
		closeFn: func() error {
			closeOnce.Do(func() {
				close(readerClosed)
			})
			return nil
		},
	}

	doneCh := make(chan struct{})
	var finalErr error
	var finalDone bool
	var mu sync.Mutex

	onFill := func(n int, done bool, v bool, err error) {
		if done {
			mu.Lock()
			finalDone = done
			finalErr = err
			mu.Unlock()
			close(doneCh)
		}
	}

	n, err := eng.fetchAheadFromReader(ctx, cancel, mockR, 50, 0, 0, false, "h", 0, 0, buf, dest, onFill)
	if n != 10 || err != nil {
		t.Fatalf("head read failed: expected (10, nil), got (%d, %v)", n, err)
	}

	// Wait until background goroutine is blocked on tail read
	<-tailBlocked

	// Cancel context
	cancel()

	// Wait for background goroutine to complete via onFill done
	<-doneCh

	mu.Lock()
	defer mu.Unlock()
	if !finalDone {
		t.Fatalf("expected done == true")
	}
	if !errors.Is(finalErr, context.Canceled) {
		t.Fatalf("expected context.Canceled on tail cancellation, got %v", finalErr)
	}

	select {
	case <-readerClosed:
	default:
		t.Fatalf("expected reader to be closed")
	}
}

func TestFetchAheadFromReader_CancelReturningUnexpectedEOFDoesNotCountShortRead(t *testing.T) {
	eng := &Engine{}
	ctx, cancel := context.WithCancel(context.Background())

	dest := make([]byte, 10)
	buf := make([]byte, 50)

	tailBlocked := make(chan struct{})
	readerClosed := make(chan struct{})
	var closeOnce sync.Once

	mockR := &mockReadCloser{
		readFn: func(p []byte) (int, error) {
			if len(p) == 10 {
				return 10, nil
			}
			select {
			case <-tailBlocked:
			default:
				close(tailBlocked)
			}
			<-readerClosed
			return 5, io.ErrUnexpectedEOF
		},
		closeFn: func() error {
			closeOnce.Do(func() {
				close(readerClosed)
			})
			return nil
		},
	}

	doneCh := make(chan struct{})
	var finalErr error
	var mu sync.Mutex

	onFill := func(n int, done bool, v bool, err error) {
		if done {
			mu.Lock()
			finalErr = err
			mu.Unlock()
			close(doneCh)
		}
	}

	n, err := eng.fetchAheadFromReader(ctx, cancel, mockR, 50, 0, 0, false, "h", 0, 0, buf, dest, onFill)
	if n != 10 || err != nil {
		t.Fatalf("head read failed: expected (10, nil), got (%d, %v)", n, err)
	}

	<-tailBlocked
	cancel()
	<-doneCh

	mu.Lock()
	defer mu.Unlock()
	if !errors.Is(finalErr, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", finalErr)
	}
	_, fetchShort := eng.ShortReadCounts()
	if fetchShort != 0 {
		t.Fatalf("expected shortReadFetch == 0, got %d", fetchShort)
	}
}
