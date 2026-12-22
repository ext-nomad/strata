package logging

import "sync"

const defaultLogHubCapacity = 256

// LogHub is an in-process bounded ring buffer and non-blocking pub-sub for live log streaming.
type LogHub struct {
	mu    sync.Mutex
	cap   int
	ring  []string
	head  int
	count int
	subs  map[chan []string]struct{}
}

var defaultHub = NewHub(defaultLogHubCapacity)

// DefaultHub returns the shared in-process LogHub used for live log streaming.
func DefaultHub() *LogHub {
	return defaultHub
}

// NewHub creates a LogHub with the given ring buffer capacity.
func NewHub(capacity int) *LogHub {
	if capacity <= 0 {
		capacity = defaultLogHubCapacity
	}
	return &LogHub{
		cap:  capacity,
		ring: make([]string, capacity),
		subs: make(map[chan []string]struct{}),
	}
}

// Publish appends a batch of log lines to the ring buffer and broadcasts them non-blockingly.
func (h *LogHub) Publish(lines []string) {
	if h == nil || len(lines) == 0 {
		return
	}

	h.mu.Lock()
	if h.cap <= 0 {
		h.cap = defaultLogHubCapacity
	}
	if len(h.ring) != h.cap {
		h.ring = make([]string, h.cap)
		h.head = 0
		h.count = 0
	}

	if len(lines) >= h.cap {
		copy(h.ring, lines[len(lines)-h.cap:])
		h.head = 0
		h.count = h.cap
	} else {
		for _, line := range lines {
			if h.count < h.cap {
				h.ring[(h.head+h.count)%h.cap] = line
				h.count++
			} else {
				h.ring[h.head] = line
				h.head = (h.head + 1) % h.cap
			}
		}
	}

	if len(h.subs) > 0 {
		batch := append([]string(nil), lines...)
		for ch := range h.subs {
			select {
			case ch <- batch:
			default:
				// Slow client: drop batch, never block the logger.
			}
		}
	}
	h.mu.Unlock()
}

// Tail returns up to the last n buffered lines without registering a subscriber.
func (h *LogHub) Tail(n int) []string {
	if h == nil || n <= 0 {
		return []string{}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.tailLocked(n)
}

func (h *LogHub) tailLocked(tail int) []string {
	initial := []string{}
	if tail > 0 && h.count > 0 && h.cap > 0 && len(h.ring) == h.cap {
		n := min(tail, h.count)
		initial = make([]string, n)
		start := (h.head + h.count - n) % h.cap
		first := min(n, h.cap-start)
		copy(initial, h.ring[start:start+first])
		if first < n {
			copy(initial[first:], h.ring[:n-first])
		}
	}
	return initial
}

// Subscribe returns up to tail buffered lines, a live batch channel, and an unsubscribe function.
func (h *LogHub) Subscribe(tail int) (initial []string, ch <-chan []string, unsub func()) {
	if h == nil {
		return []string{}, nil, func() {}
	}
	subCh := make(chan []string, 64)

	h.mu.Lock()
	initial = h.tailLocked(tail)
	if h.subs == nil {
		h.subs = make(map[chan []string]struct{})
	}
	h.subs[subCh] = struct{}{}
	h.mu.Unlock()

	unsub = func() {
		h.mu.Lock()
		delete(h.subs, subCh)
		h.mu.Unlock()
	}
	return initial, subCh, unsub
}
