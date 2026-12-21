package torrent

import "time"

// The per-peer mean delivery latency (request to chunk) is sampled on every satisfied request,
// independent of which queue controller is active (the adaptive pipeline or neither).
// It is the peer's typical time to deliver, which the per-peer steal grace reads.
const (
	peerMeanLatencyWindow = 600
	peerMeanLatencyWarmup = 10
)

// requestMeanLatencyAvg returns the peer's mean-latency measurement, creating it on first use.
// Call under t.cl's lock.
func (cn *Peer) requestMeanLatencyAvg() *expAvgMeasurement {
	if cn.requestMeanLatency == nil {
		cn.requestMeanLatency = newExpAvgMeasurement(peerMeanLatencyWindow, peerMeanLatencyWarmup)
	}
	return cn.requestMeanLatency
}

// recordMeanLatency feeds one request-to-chunk latency sample into the peer's mean. Call under
// t.cl's lock.
func (cn *Peer) recordMeanLatency(d time.Duration) {
	cn.requestMeanLatencyAvg().add(float64(d))
}

// meanLatency returns the peer's mean request-to-chunk latency and whether it has seen enough
// samples to be representative. Call under t.cl's lock.
func (cn *Peer) meanLatency() (time.Duration, bool) {
	if cn.requestMeanLatency == nil || !cn.requestMeanLatency.ready() {
		return 0, false
	}
	return time.Duration(cn.requestMeanLatency.get()), true
}

// expAvgMeasurement is Netflix's ExpAvgMeasurement: a simple average for the first warmupWindow
// samples, then an exponential average with factor 2/(window+1).
type expAvgMeasurement struct {
	value        float64
	sum          float64
	count        int
	window       int
	warmupWindow int
}

func newExpAvgMeasurement(window, warmupWindow int) *expAvgMeasurement {
	return &expAvgMeasurement{window: window, warmupWindow: warmupWindow}
}

func (m *expAvgMeasurement) add(sample float64) float64 {
	if m.count < m.warmupWindow {
		m.count++
		m.sum += sample
		m.value = m.sum / float64(m.count)
	} else {
		factor := 2.0 / float64(m.window+1)
		m.value = m.value*(1-factor) + sample*factor
	}
	return m.value
}

func (m *expAvgMeasurement) get() float64 { return m.value }

// ready reports whether the measurement has seen its whole warmup window, so a consumer can tell
// a representative average from a few samples.
func (m *expAvgMeasurement) ready() bool { return m.count >= m.warmupWindow }
