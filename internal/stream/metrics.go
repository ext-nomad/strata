package stream

import (
	"sync/atomic"

	"strata/internal/cache"
)

// Metrics holds the streaming chain counters owned by a Manager instance.
// No mutable package globals are used.
type Metrics struct {
	pumpChunkSnap    atomic.Int64
	pumpThrottle     atomic.Int64
	pumpPrematureEOF atomic.Int64
	pumpFailed       atomic.Int64
	pumpNoSlot       atomic.Int64
	warmupHandover   atomic.Int64
	warmupSkipped    atomic.Int64
	warmupMirrored   atomic.Int64
	playbackReads    atomic.Int64
	fetchFlightDedup atomic.Int64
	inferredPauses   atomic.Int64
	reanchorForward  atomic.Int64
	reanchorBackward atomic.Int64
}

// NewMetrics creates an initialized Metrics instance.
func NewMetrics() *Metrics {
	return &Metrics{}
}

func (m *Metrics) CountChunkSnap()        { m.pumpChunkSnap.Add(1) }
func (m *Metrics) CountThrottle()         { m.pumpThrottle.Add(1) }
func (m *Metrics) CountPumpPrematureEOF() { m.pumpPrematureEOF.Add(1) }
func (m *Metrics) CountPumpFailed()       { m.pumpFailed.Add(1) }
func (m *Metrics) CountPumpNoSlot()       { m.pumpNoSlot.Add(1) }
func (m *Metrics) CountWarmupHandover()   { m.warmupHandover.Add(1) }
func (m *Metrics) CountWarmupSkipped()    { m.warmupSkipped.Add(1) }
func (m *Metrics) CountWarmupMirrored(n int64) {
	if n > 0 {
		m.warmupMirrored.Add(n)
	}
}
func (m *Metrics) CountPlaybackRead()  { m.playbackReads.Add(1) }
func (m *Metrics) CountFlightDedup()   { m.fetchFlightDedup.Add(1) }
func (m *Metrics) CountInferredPause() { m.inferredPauses.Add(1) }

func (m *Metrics) CountReanchor(reason string) {
	switch reason {
	case ReanchorForward:
		m.reanchorForward.Add(1)
	case ReanchorBackward:
		m.reanchorBackward.Add(1)
	}
}

// MetricsSnapshot is the immutable snapshot of the streaming-chain counters.
type MetricsSnapshot struct {
	PumpReanchor        map[string]int64 `json:"pump_reanchor_total"`
	PumpChunkSnap       int64            `json:"pump_chunk_snap_total"`
	PumpThrottle        int64            `json:"pump_throttle_total"`
	PumpPrematureEOF    int64            `json:"pump_premature_eof_total"`
	PumpFailed          int64            `json:"pump_failed_total"`
	PumpNoSlot          int64            `json:"pump_no_slot_total"`
	WarmupHandover      int64            `json:"warmup_handover_total"`
	WarmupSkipped       int64            `json:"warmup_skipped_total"`
	WarmupMirroredBytes int64            `json:"warmup_mirrored_bytes_total"`
	PlaybackReads       int64            `json:"playback_reads_total"`
	L1ChunkSizeBytes    int64            `json:"l1_chunk_size_bytes"`
	L1EvictedBytes      int64            `json:"l1_evicted_bytes_total"`
	L1EvictedEvents     int64            `json:"l1_evicted_events_total"`
	PumpActive          int64            `json:"pump_active"`
	PumpPlayers         int64            `json:"pump_players"`
	PumpConcurrency     int64            `json:"pump_concurrency"`
	PumpSlotsUsed       int64            `json:"pump_slots_used"`
	FetchFlightDedup    int64            `json:"fetch_flight_dedup_total"`
	InferredPauses      int64            `json:"inferred_pauses_total"`
}

// Snapshot gathers the current values of all counters into a MetricsSnapshot.
func (m *Metrics) Snapshot(c *cache.Store, activePumps, playerSources, concurrency, slotsUsed int) MetricsSnapshot {
	var evictedBytes, evictedEvents, l1ChunkSize int64
	if c != nil && c.RAM() != nil {
		evictedBytes, evictedEvents = c.RAM().EvictionStats()
		l1ChunkSize = int64(c.RAM().ChunkSize(""))
	}

	snap := MetricsSnapshot{
		PumpReanchor: map[string]int64{
			ReanchorForward:  m.reanchorForward.Load(),
			ReanchorBackward: m.reanchorBackward.Load(),
		},
		PumpChunkSnap:       m.pumpChunkSnap.Load(),
		PumpThrottle:        m.pumpThrottle.Load(),
		PumpPrematureEOF:    m.pumpPrematureEOF.Load(),
		PumpFailed:          m.pumpFailed.Load(),
		PumpNoSlot:          m.pumpNoSlot.Load(),
		WarmupHandover:      m.warmupHandover.Load(),
		WarmupSkipped:       m.warmupSkipped.Load(),
		WarmupMirroredBytes: m.warmupMirrored.Load(),
		PlaybackReads:       m.playbackReads.Load(),
		L1ChunkSizeBytes:    l1ChunkSize,
		L1EvictedBytes:      evictedBytes,
		L1EvictedEvents:     evictedEvents,
		PumpActive:          int64(activePumps),
		PumpPlayers:         int64(playerSources),
		PumpConcurrency:     int64(concurrency),
		PumpSlotsUsed:       int64(slotsUsed),
		FetchFlightDedup:    m.fetchFlightDedup.Load(),
		InferredPauses:      m.inferredPauses.Load(),
	}
	return snap
}
