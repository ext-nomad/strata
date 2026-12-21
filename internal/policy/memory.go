package policy

import "fmt"

const (
	// DefaultPumpConcurrency is the number of files that may be streamed
	// concurrently — one background pump each — when the configuration does not
	// say otherwise.
	DefaultPumpConcurrency = 4

	// MaxPumpConcurrency is the hard upper bound of the concurrent pumps. It
	// exists so that a mistyped configuration cannot flood the swarm with
	// background downloads.
	MaxPumpConcurrency = 8

	// DefaultChunkSize is the fallback L1 chunk size (the v1.0.0 ReadAheadBase).
	DefaultChunkSize = 16 * 1024 * 1024

	// DefaultRewindProtectionPct is the v1.0.0 rewind protection percentage: the share
	// of the read-ahead budget the L1 keeps behind the playhead.
	DefaultRewindProtectionPct = 15

	// DefaultReadAheadBudget is the fallback used when the configuration does not provide
	// a read-ahead budget.
	DefaultReadAheadBudget = 256 * 1024 * 1024

	// MinL2CacheMB is the minimum safe assembly buffer floor for Swarm L2.
	MinL2CacheMB = 96
)

// MemoryProfile holds calculated RAM allocations across FUSE L1 and Swarm L2.
type MemoryProfile struct {
	TotalBudgetMB       int64 `json:"total_budget_mb"`
	FuseBudgetMB        int64 `json:"fuse_budget_mb"`
	SwarmBudgetMB       int64 `json:"swarm_budget_mb"`
	RewindGuardMB       int64 `json:"rewind_guard_mb"`
	PumpLeadLimitMB     int64 `json:"pump_lead_limit_mb"`
	SwarmReserveMB      int64 `json:"swarm_reserve_mb"`
	RewindProtectionPct int   `json:"rewind_protection_pct"`
	GOMEMLIMITBytes     int64 `json:"gomemlimit_bytes"`
}

// CalculateMemoryProfile derives the USMA memory allocations for a given total budget and rewind percentage.
func CalculateMemoryProfile(totalMB int64, rewindPct int) MemoryProfile {
	if totalMB < 256 {
		totalMB = 256
	}
	if rewindPct < 5 {
		rewindPct = 5
	} else if rewindPct > 25 {
		rewindPct = 25
	}

	// L2 assembly buffer: ~20% of total budget (aligned to 16MB), clamped to [128MB, 256MB].
	// For small budgets, cap L2 so FUSE L1 retains at least ~60% of total RAM (floor 96MB for L2).
	swarmMB := ((totalMB * 20 / 100) + 8) / 16 * 16
	if swarmMB < 128 {
		swarmMB = 128
	}
	if swarmMB > 256 {
		swarmMB = 256
	}
	minFuseMB := ((totalMB * 60 / 100) + 8) / 16 * 16
	if minFuseMB < 64 {
		minFuseMB = 64
	}
	if maxL2 := totalMB - minFuseMB; swarmMB > maxL2 {
		swarmMB = maxL2
	}
	if swarmMB < MinL2CacheMB {
		swarmMB = MinL2CacheMB
	}

	fuseMB := totalMB - swarmMB
	if fuseMB < 64 {
		fuseMB = 64
	}

	rewindMB := (fuseMB*int64(rewindPct) + 50) / 100
	if rewindMB < 8 {
		rewindMB = 8
	}
	leadMB := fuseMB - rewindMB
	swarmReserveMB := swarmMB / 2

	// Soft memory limit for Go GC pacer: totalMB * 1.5 + 256 MB.
	gomemlimitBytes := totalMB*1024*1024*3/2 + 256*1024*1024
	if gomemlimitBytes < 640*1024*1024 {
		gomemlimitBytes = 640 * 1024 * 1024
	}

	return MemoryProfile{
		TotalBudgetMB:       totalMB,
		FuseBudgetMB:        fuseMB,
		SwarmBudgetMB:       swarmMB,
		RewindGuardMB:       rewindMB,
		PumpLeadLimitMB:     leadMB,
		SwarmReserveMB:      swarmReserveMB,
		RewindProtectionPct: rewindPct,
		GOMEMLIMITBytes:     gomemlimitBytes,
	}
}

// GOMEMLIMIT returns the calculated soft memory limit in bytes.
func (p MemoryProfile) GOMEMLIMIT() int64 {
	return p.GOMEMLIMITBytes
}

// ClampPumpConcurrency bounds the number of pumps that may run concurrently.
func ClampPumpConcurrency(requested int, profile MemoryProfile, chunkMB int64) int {
	if requested <= 0 {
		requested = DefaultPumpConcurrency
	}
	if requested > MaxPumpConcurrency {
		requested = MaxPumpConcurrency
	}
	if chunkMB <= 0 {
		chunkMB = 16
	}
	byBudget := int(profile.FuseBudgetMB / chunkMB)
	if byBudget < 1 {
		byBudget = 1
	}
	if requested > byBudget {
		requested = byBudget
	}
	return requested
}

// PieceAlignedChunkSize returns the chunk size of a path whose torrent has the piece
// length pl: the largest multiple of the piece length that fits into the base chunk
// size.
func PieceAlignedChunkSize(base, pl int64) int64 {
	if pl <= 0 {
		return base
	}
	if n := base / pl; n > 0 {
		return n * pl
	}
	return base
}

// RewindWindow returns the number of bytes the L1 reserves behind the playhead.
func RewindWindow(budget, chunkSize, rewindPct int64) int64 {
	if budget <= 0 {
		return 0
	}
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}
	if rewindPct <= 0 {
		rewindPct = DefaultRewindProtectionPct
	}

	window := budget * rewindPct / 100
	if min := 3 * chunkSize; window < min {
		window = min
	}
	if max := budget / 4; window > max {
		window = max
	}
	// The floor: the window must leave room for the chunk that is in flight.
	if window < chunkSize {
		window = chunkSize
	}
	if window > budget {
		window = budget
	}
	return window
}

// LeadWindowFromRewind computes the forward L1 window in bytes from an effective
// L1 budget, chunk size, and rewind window in bytes. It subtracts 2*chunkSize of
// chunk-alignment slack so [playhead-rewind, playhead+lead] never spans more than
// budget/chunkSize chunks for any unaligned playhead. For small budgets, it preserves
// a floor of min(chunkSize, budget-rewind).
func LeadWindowFromRewind(budget, chunkSize, rewindBytes int64) int64 {
	if budget <= 0 {
		return 0
	}
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}
	if rewindBytes < 0 {
		rewindBytes = 0
	}
	remaining := budget - rewindBytes
	if remaining <= 0 {
		return 0
	}
	lead := remaining - 2*chunkSize
	floor := min(chunkSize, remaining)
	if lead < floor {
		lead = floor
	}
	return lead
}

// CalculatePumpLeadLimit computes the forward buffering budget before backpressure throttles the swarm.
func CalculatePumpLeadLimit(budget, chunkSize, rewindGuardPct int64) int64 {
	if budget <= 0 {
		budget = DefaultReadAheadBudget
	}
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}
	return LeadWindowFromRewind(budget, chunkSize, RewindWindow(budget, chunkSize, rewindGuardPct))
}

// CheckCacheCoupling verifies that Swarm's BitTorrent cache size is appropriately
// sized relative to the FUSE read-ahead budget.
func CheckCacheCoupling(l1BudgetBytes, l2CacheSizeBytes int64) (ok bool, msg string) {
	if l2CacheSizeBytes <= 0 {
		return true, ""
	}
	const minL2Bytes = int64(MinL2CacheMB) * 1024 * 1024
	if l2CacheSizeBytes < minL2Bytes {
		return false, fmt.Sprintf("WARNING: Swarm CacheSize (%d MB) is below safe assembly floor (%d MB)",
			l2CacheSizeBytes/(1024*1024), MinL2CacheMB)
	}
	return true, fmt.Sprintf("Cache coupling OK: FUSE ReadAheadBudget=%d MB, Swarm CacheSize=%d MB",
		l1BudgetBytes/(1024*1024), l2CacheSizeBytes/(1024*1024))
}
