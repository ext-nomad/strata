package policy

import "time"

// SessionTier represents the tier of confidence that a session is an active playback.
type SessionTier int32

const (
	TierProbe SessionTier = iota
	TierInferredWarm
	TierInferredSteady
	TierConfirmed
)

func (t SessionTier) String() string {
	switch t {
	case TierProbe:
		return "PROBE"
	case TierInferredWarm:
		return "INFERRED_WARM"
	case TierInferredSteady:
		return "INFERRED_STEADY"
	case TierConfirmed:
		return "CONFIRMED"
	default:
		return "UNKNOWN"
	}
}

// PlayerMinOffset is the cumulative offset threshold required before a sequential
// read stream can count towards player promotion. No ffprobe handle
// should ever be promoted to Player.
const PlayerMinOffset = 2 * 1024 * 1024 // 2 MB

const (
	WarmMinBytes          = int64(4 * 1024 * 1024) // 4 MB
	WarmMinDuration       = 2 * time.Second
	SteadyMinBytes        = int64(8 * 1024 * 1024) // 8 MB over Warm (sum >= 12 MB)
	SteadyMinWarmDuration = 12 * time.Second
	SteadyBucketWindow    = 4 * time.Second
	SteadyMinBuckets      = int32(3)

	BulkRateMinBytesPerSec = 5.0 * 1024 * 1024  // 5 MB/s
	BulkRateMaxBytesPerSec = 20.0 * 1024 * 1024 // 20 MB/s
	BulkRateDivisorSec     = 900.0              // whole file faster than 15 min

	ProbeReadTimeout = 10 * time.Second
	WakeTimeout      = 45 * time.Second

	ProbeMaxLeadBytes      = 32 * 1024 * 1024
	WarmMaxLeadBytes       = int64(64 * 1024 * 1024)  // 64 MB
	SteadyDefaultLeadBytes = int64(128 * 1024 * 1024) // 128 MB fallback when demandRate == 0
	SteadyLeadSeconds      = 60.0
)

// BulkRateThreshold returns the upper plausible playback bitrate for a file of fileSize bytes.
// Sustained unconfirmed read rates above this threshold indicate local ffmpeg/scanner bursts.
func BulkRateThreshold(fileSize int64) float64 {
	if fileSize <= 0 {
		return BulkRateMaxBytesPerSec
	}
	rate := float64(fileSize) / BulkRateDivisorSec
	if rate < BulkRateMinBytesPerSec {
		return BulkRateMinBytesPerSec
	}
	if rate > BulkRateMaxBytesPerSec {
		return BulkRateMaxBytesPerSec
	}
	return rate
}

// EffectiveLeadLimit computes the maximum lead limit based on the session tier, refcount, and demand rate.
func EffectiveLeadLimit(tier SessionTier, refCount int32, demandRate float64, fullLeadLimit int64) int64 {
	if tier != TierConfirmed && refCount <= 0 {
		return 0
	}
	switch tier {
	case TierConfirmed:
		return fullLeadLimit
	case TierInferredSteady:
		if demandRate > 0 {
			target := int64(demandRate * SteadyLeadSeconds)
			if target < WarmMaxLeadBytes {
				target = WarmMaxLeadBytes
			}
			if target > fullLeadLimit {
				target = fullLeadLimit
			}
			return target
		}
		if fullLeadLimit < SteadyDefaultLeadBytes {
			return fullLeadLimit
		}
		return SteadyDefaultLeadBytes
	case TierInferredWarm:
		if fullLeadLimit < WarmMaxLeadBytes {
			return fullLeadLimit
		}
		return WarmMaxLeadBytes
	default: // TierProbe
		if fullLeadLimit < ProbeMaxLeadBytes {
			return fullLeadLimit
		}
		return ProbeMaxLeadBytes
	}
}

// StickyPlayerOffset returns the position the player must be reported at.
func StickyPlayerOffset(live, previous, rewindWindow int64) int64 {
	if previous > live && previous-live <= rewindWindow {
		return previous
	}
	return live
}

// AdvanceProvesStreaming reports whether one read looks like the player moving forward
// through the file: non-empty, sequential from the previous read, and outside the
// tail metadata probe zone.
func AdvanceProvesStreaming(prevOff, off, readLen, size, tolerance int64, tailCfg TailProbeConfig) bool {
	if prevOff < 0 || off <= prevOff || readLen <= 0 {
		return false
	}
	if off-prevOff > readLen+tolerance {
		return false
	}
	return !tailCfg.IsTailProbe(off, size)
}
