package torrent

import (
	"io"
	"time"

	"github.com/anacrolix/missinggo/v2/panicif"
	"golang.org/x/time/rate"
)

const rateLimitSleepQuantum = 50 * time.Millisecond

func newRateLimitedReader(r io.Reader, l *rate.Limiter) io.Reader {
	return newRateLimitedReaderWithDone(r, l, nil)
}

func newRateLimitedReaderWithDone(r io.Reader, l *rate.Limiter, done <-chan struct{}) io.Reader {
	if l == nil {
		// Avoids taking Limiter lock to check limit, and allows type assertions to bypass Read.
		return r
	}
	return rateLimitedReader{
		l:    l,
		r:    r,
		done: done,
	}
}

type rateLimitedReader struct {
	l    *rate.Limiter
	r    io.Reader
	done <-chan struct{}
}

func sleepRateDelay(d time.Duration, l *rate.Limiter, done <-chan struct{}) bool {
	if d <= rateLimitSleepQuantum && done == nil {
		time.Sleep(d)
		return true
	}
	for d > 0 {
		if l.Limit() == rate.Inf {
			return false
		}
		step := min(d, rateLimitSleepQuantum)
		timer := time.NewTimer(step)
		select {
		case <-done:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return false
		case <-timer.C:
			d -= step
		}
	}
	return true
}

func (me rateLimitedReader) Read(b []byte) (n int, err error) {
	// Avoid truncating the read if everything is permitted anyway.
	if me.l.Limit() == rate.Inf {
		return me.r.Read(b)
	}
	// If the burst is zero, let the limiter method handle errors.
	if burst := me.l.Burst(); burst != 0 {
		b = b[:min(len(b), burst)]
	}
	n, err = me.r.Read(b)
	if n <= 0 {
		return
	}
	for rem := n; rem > 0; {
		if me.l.Limit() == rate.Inf {
			break
		}
		take := rem
		if burst := me.l.Burst(); burst > 0 && take > burst {
			take = burst
		}
		r := me.l.ReserveN(time.Now(), take)
		if !r.OK() {
			// Burst may have shrunk concurrently between Burst() and ReserveN().
			if curBurst := me.l.Burst(); curBurst > 0 && curBurst < take {
				continue
			}
			panicif.False(r.OK())
		}
		if d := r.Delay(); d > 0 {
			if !sleepRateDelay(d, me.l, me.done) {
				break
			}
		}
		rem -= take
	}
	return
}
