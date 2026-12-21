package telemetry

import (
	"fmt"
	"sync"
	"time"
)

// ReadTiming collects per-read latency metrics for profiling.
type ReadTiming struct {
	StartTime          time.Time
	MetadataLookupTime time.Duration
	HTTPFetchTime      time.Duration
	CacheHitTime       time.Duration
	TotalTime          time.Duration
	BytesRead          int
	IsStreaming        bool
	UsedCache          bool
}

// ProfilingSnapshot represents an immutable point-in-time snapshot of profiling statistics.
type ProfilingSnapshot struct {
	TotalReads        int64
	CacheHits         int64
	HTTPFetches       int64
	StreamingReads    int64
	NonStreamingReads int64
	AvgHTTPLatency    time.Duration
	AvgCacheLatency   time.Duration
	CacheHitRatePct   float64
}

// ReadProfiler tracks read latency and cache efficiency.
type ReadProfiler struct {
	mu                sync.RWMutex
	totalReads        int64
	cacheHits         int64
	httpFetches       int64
	avgHTTPLatency    time.Duration
	avgCacheLatency   time.Duration
	streamingReads    int64
	nonStreamingReads int64
}

// NewReadProfiler creates a new ReadProfiler instance.
func NewReadProfiler() *ReadProfiler {
	return &ReadProfiler{}
}

// RecordRead updates profiling statistics with a completed read timing.
func (p *ReadProfiler) RecordRead(t *ReadTiming) {
	if p == nil || t == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	p.totalReads++
	if t.UsedCache {
		oldCount := p.cacheHits
		p.cacheHits++
		p.avgCacheLatency = time.Duration((int64(p.avgCacheLatency)*oldCount + int64(t.CacheHitTime)) / p.cacheHits)
	} else {
		oldCount := p.httpFetches
		p.httpFetches++
		p.avgHTTPLatency = time.Duration((int64(p.avgHTTPLatency)*oldCount + int64(t.HTTPFetchTime)) / p.httpFetches)
	}

	if t.IsStreaming {
		p.streamingReads++
	} else {
		p.nonStreamingReads++
	}
}

// Snapshot returns an immutable snapshot of current profiling metrics.
func (p *ReadProfiler) Snapshot() ProfilingSnapshot {
	if p == nil {
		return ProfilingSnapshot{}
	}
	p.mu.RLock()
	defer p.mu.RUnlock()

	var cacheHitRate float64
	if p.totalReads > 0 {
		cacheHitRate = float64(p.cacheHits) / float64(p.totalReads) * 100.0
	}
	return ProfilingSnapshot{
		TotalReads:        p.totalReads,
		CacheHits:         p.cacheHits,
		HTTPFetches:       p.httpFetches,
		StreamingReads:    p.streamingReads,
		NonStreamingReads: p.nonStreamingReads,
		AvgHTTPLatency:    p.avgHTTPLatency,
		AvgCacheLatency:   p.avgCacheLatency,
		CacheHitRatePct:   cacheHitRate,
	}
}

// HitRatePct returns the current cache hit rate percentage (0..100).
func (p *ReadProfiler) HitRatePct() float64 {
	if p == nil {
		return 0
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.totalReads == 0 {
		return 0
	}
	return float64(p.cacheHits) / float64(p.totalReads) * 100.0
}

// Stats returns current profiling statistics.
func (p *ReadProfiler) Stats() (totalReads, cacheHits, httpFetches, streamingReads int64, avgHTTPLatency, avgCacheLatency time.Duration, cacheHitRate float64) {
	if p == nil {
		return 0, 0, 0, 0, 0, 0, 0.0
	}
	snap := p.Snapshot()
	return snap.TotalReads, snap.CacheHits, snap.HTTPFetches, snap.StreamingReads,
		snap.AvgHTTPLatency, snap.AvgCacheLatency, snap.CacheHitRatePct
}

// MetricsJSON renders the JSON format matching /metrics/profiling endpoint.
func (p *ReadProfiler) MetricsJSON(version string, maxConnsPerHost int) string {
	if p == nil {
		return fmt.Sprintf(`{"version":"%s","total_reads":0,"cache_hits":0,"cache_hit_rate_pct":0.00,"http_fetches":0,"streaming_reads":0,"non_streaming_reads":0,"avg_http_latency_ms":0.00,"avg_cache_latency_ms":0.00,"max_conns_per_host":%d}`,
			version, maxConnsPerHost)
	}
	snap := p.Snapshot()
	return fmt.Sprintf(`{"version":"%s","total_reads":%d,"cache_hits":%d,"cache_hit_rate_pct":%.2f,"http_fetches":%d,"streaming_reads":%d,"non_streaming_reads":%d,"avg_http_latency_ms":%.2f,"avg_cache_latency_ms":%.2f,"max_conns_per_host":%d}`,
		version,
		snap.TotalReads,
		snap.CacheHits,
		snap.CacheHitRatePct,
		snap.HTTPFetches,
		snap.StreamingReads,
		snap.NonStreamingReads,
		float64(snap.AvgHTTPLatency.Microseconds())/1000.0,
		float64(snap.AvgCacheLatency.Microseconds())/1000.0,
		maxConnsPerHost,
	)
}
