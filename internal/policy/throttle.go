package policy

import (
	"math"
	"time"
)

// ThrottleDecision holds the computed swarm rate limit and backpressure state for a pump tick.
type ThrottleDecision struct {
	// RateLimitKB is the download rate limit in KB/s (0 = unconstrained, or 0 when HardStop is true).
	RateLimitKB int

	// HardStop indicates whether the pump must pause chunk fetching and assert SwarmBackpressure
	// (e.g. buffer lead reached limit or stayed above release threshold while backpressure was active).
	HardStop bool

	// Engaged reports whether SwarmThrottle (proportional rate limiting or hard stop) is active.
	Engaged bool

	// Braking reports whether the decision intentionally slows the swarm below player
	// consumption rate (HardStop or proportional multiplier < 1.0), independent of DisplayPct hysteresis.
	Braking bool

	// DisplayPct is the signed swarm speed delta relative to player consumption rate,
	// quantized to 10% steps:
	//   +90% .. +10% : controlled fill above player consumption (1.9x .. 1.1x playerRate)
	//     0%         : equilibrium (1.0x playerRate) when Engaged, or unconstrained when !Engaged
	//   -10% .. -90% : active swarm braking below player consumption (0.9x .. 0.1x playerRate)
	//   -100%        : hard stop / backpressure (0.0x playerRate)
	DisplayPct int
}

// IsBraking reports whether the decision intentionally slows the swarm below the player's
// consumption rate.
func (d ThrottleDecision) IsBraking() bool {
	return d.Braking
}

const (
	// DefaultFallbackPlayerRate is used by Pump.run() when demandRate cannot be determined
	// from either PlaybackState or StarvationWatchdog during active playback in proportional zones.
	DefaultFallbackPlayerRate = 4.0 * 1024 * 1024 // 4 MB/s (32 Mbps)

	// throttleStartRatio begins smooth proportional rate control at 30% of leadLimit.
	throttleStartRatio   = 0.30
	throttleMaxMult      = 1.90 // +90% relative to playerRate at 30% lead
	throttleMinMult      = 0.10 // -90% relative to playerRate at 100% lead
	brakingMultThreshold = 1.0 - 1e-9
	throttleFloorKB      = 64 // 64 KB/s minimum cap (4 BitTorrent chunks/s)
)

func throttleMultiplier(leadBytes, leadLimit int64) (float64, bool) {
	if leadLimit <= 0 {
		return 0, false
	}
	if leadBytes < 0 {
		leadBytes = 0
	}
	ratio := float64(leadBytes) / float64(leadLimit)
	if ratio <= throttleStartRatio {
		return 0, false
	}
	t := (ratio - throttleStartRatio) / (1.0 - throttleStartRatio)
	if t < 0 {
		t = 0
	} else if t > 1 {
		t = 1
	}
	return throttleMaxMult - t*(throttleMaxMult-throttleMinMult), true
}

func throttleHoldRadius(leadLimit, chunkSize int64) float64 {
	const (
		baseHold = 0.085
		maxHold  = 0.13
	)
	if leadLimit <= 0 || chunkSize <= 0 {
		return baseHold
	}
	chunkRatio := float64(chunkSize) / float64(leadLimit)
	chunkMultSpan := chunkRatio / (1.0 - throttleStartRatio) * (throttleMaxMult - throttleMinMult)
	hold := 0.05 + chunkMultSpan*0.5
	if hold < baseHold {
		hold = baseHold
	} else if hold > maxHold {
		hold = maxHold
	}
	return hold
}

// ThrottleFor computes the throttling decision for a pump given current player consumption and lead.
func ThrottleFor(playerRate float64, leadBytes, leadLimit, releaseLimit int64, isStarving bool, isPaused bool, isBPActive bool) ThrottleDecision {
	if leadBytes < 0 {
		leadBytes = 0
	}

	if leadLimit <= 0 {
		return ThrottleDecision{}
	}

	if releaseLimit <= 0 {
		releaseLimit = leadLimit * 7 / 10
	}

	// Buffer full hard stop ceiling: never allow buffer to overrun 100% capacity.
	if leadBytes >= leadLimit {
		return ThrottleDecision{
			RateLimitKB: 0,
			HardStop:    true,
			Engaged:     true,
			Braking:     true,
			DisplayPct:  -100,
		}
	}

	// Anti-starvation rule: a starving player gets full bandwidth immediately,
	// overriding active backpressure hysteresis when lead is within capacity.
	if isStarving {
		return ThrottleDecision{}
	}

	// Buffer full hard stop with state memory (hysteresis):
	// If backpressure is already active, stay in hard stop until lead drops to releaseLimit.
	if isBPActive && leadBytes > releaseLimit {
		return ThrottleDecision{
			RateLimitKB: 0,
			HardStop:    true,
			Engaged:     true,
			Braking:     true,
			DisplayPct:  -100,
		}
	}

	// When playback is paused, allow buffers to continue filling at maximum swarm speed until leadLimit.
	if isPaused {
		return ThrottleDecision{}
	}

	// If player consumption rate is unknown or non-positive, do not throttle.
	if playerRate <= 0 {
		return ThrottleDecision{}
	}

	multiplier, ok := throttleMultiplier(leadBytes, leadLimit)
	if !ok {
		return ThrottleDecision{}
	}
	targetRate := playerRate * multiplier

	kb := int(math.Round(targetRate / 1024.0))
	if kb < throttleFloorKB {
		kb = throttleFloorKB
	}

	// Signed percentage relative to playerRate: +90% .. 0% .. -90%, quantized to 10%.
	deltaPct := int(math.Round((multiplier-1.0)*10.0)) * 10
	if deltaPct > 90 {
		deltaPct = 90
	} else if deltaPct < -90 {
		deltaPct = -90
	}

	return ThrottleDecision{
		RateLimitKB: kb,
		HardStop:    false,
		Engaged:     true,
		Braking:     multiplier < brakingMultThreshold,
		DisplayPct:  deltaPct,
	}
}

// ThrottleForStable computes the throttling decision with hysteresis on DisplayPct to prevent
// sawtooth quantization oscillations caused by discrete chunk consumption and arrival.
func ThrottleForStable(playerRate float64, leadBytes, leadLimit, releaseLimit int64, isStarving, isPaused, isBPActive, prevEngaged bool, prevPct int, chunkSize int64) ThrottleDecision {
	if leadBytes < 0 {
		leadBytes = 0
	}
	if isPaused && !isStarving && leadLimit > 0 && chunkSize > 0 && leadBytes+chunkSize > leadLimit {
		return ThrottleDecision{
			RateLimitKB: 0,
			HardStop:    true,
			Engaged:     true,
			Braking:     true,
			DisplayPct:  -100,
		}
	}
	d := ThrottleFor(playerRate, leadBytes, leadLimit, releaseLimit, isStarving, isPaused, isBPActive)
	if !d.Engaged || d.HardStop || !prevEngaged || prevPct <= -100 || d.DisplayPct == prevPct {
		return d
	}
	mult, ok := throttleMultiplier(leadBytes, leadLimit)
	if !ok {
		return d
	}
	prevCenter := 1.0 + float64(prevPct)/100.0
	if math.Abs(mult-prevCenter) < throttleHoldRadius(leadLimit, chunkSize) {
		d.DisplayPct = prevPct
	}
	return d
}

const starvationLeadLimit = 16 * 1024 * 1024

type watchSample struct {
	t         time.Time
	offset    int64
	playerOff int64
}

// StarvationWatchdog monitors the divergence between the pump's download rate
// and the player's consumption rate over a sliding window. If the pump falls behind
// while lead is thin, it signals a starvation revival.
type StarvationWatchdog struct {
	samples     []watchSample
	lastRevival time.Time
	cooldown    time.Duration
	windowSec   float64
}

// NewStarvationWatchdog constructs a StarvationWatchdog with lastRevival set to zero time.
func NewStarvationWatchdog(cooldown time.Duration) *StarvationWatchdog {
	if cooldown <= 0 {
		cooldown = 60 * time.Second
	}
	return &StarvationWatchdog{
		samples:   make([]watchSample, 0, 16),
		cooldown:  cooldown,
		windowSec: 9.0,
	}
}

func (w *StarvationWatchdog) effectiveWindowSec() float64 {
	return w.windowSec
}

func (w *StarvationWatchdog) Record(t time.Time, pumpOff, playerOff int64) {
	winSec := w.effectiveWindowSec()
	minStep := time.Duration(winSec / 8.0 * float64(time.Second))
	if minStep < 50*time.Millisecond {
		minStep = 50 * time.Millisecond
	}

	if n := len(w.samples); n >= 2 && t.Sub(w.samples[n-1].t) < minStep {
		w.samples[n-1] = watchSample{t: t, offset: pumpOff, playerOff: playerOff}
		return
	}

	w.samples = append(w.samples, watchSample{t: t, offset: pumpOff, playerOff: playerOff})
	cutoff := t.Add(-time.Duration(winSec * float64(time.Second)))
	for len(w.samples) > 2 && w.samples[1].t.Before(cutoff) {
		w.samples = w.samples[1:]
	}
	if len(w.samples) > 16 {
		w.samples = w.samples[len(w.samples)-16:]
	}
}

func (w *StarvationWatchdog) Reset() {
	w.samples = w.samples[:0]
}

// IsStarving reports whether the pump is within an active starvation recovery window following a revival
// and buffer lead remains thin (< 16 MB).
func (w *StarvationWatchdog) IsStarving(now time.Time, leadBytes int64) bool {
	if leadBytes >= starvationLeadLimit || w.lastRevival.IsZero() {
		return false
	}
	winSec := w.effectiveWindowSec()
	return now.Sub(w.lastRevival) < time.Duration(winSec*float64(time.Second))
}

// Rates returns the sliding-window pump and player rates in bytes/sec without mutating state.
func (w *StarvationWatchdog) Rates() (pumpRate, playerRate, elapsed float64, ok bool) {
	if len(w.samples) < 2 {
		return 0, 0, 0, false
	}
	first, last := w.samples[0], w.samples[len(w.samples)-1]
	elapsed = last.t.Sub(first.t).Seconds()

	windowSec := w.effectiveWindowSec()
	minElapsed := 0.100
	if windowSec < minElapsed {
		minElapsed = windowSec * 0.5
	}
	if elapsed < minElapsed {
		return 0, 0, 0, false
	}

	pumpRate = float64(last.offset-first.offset) / elapsed
	playerRate = float64(last.playerOff-first.playerOff) / elapsed
	if pumpRate < 0 {
		pumpRate = 0
	}
	if playerRate < 0 {
		playerRate = 0
	}
	return pumpRate, playerRate, elapsed, true
}

// Check evaluates whether the pump has stalled or crawls behind the player.
func (w *StarvationWatchdog) Check(confirmed bool, now time.Time, leadBytes int64) (bool, float64, float64) {
	return w.CheckWithBulkLimit(confirmed, now, leadBytes, 0)
}

// CheckWithBulkLimit evaluates starvation revival eligibility with an optional upper limit on playerRate.
func (w *StarvationWatchdog) CheckWithBulkLimit(eligible bool, now time.Time, leadBytes int64, maxPlayerRate float64) (bool, float64, float64) {
	pumpRate, playerRate, elapsed, ok := w.Rates()
	if !ok {
		return false, 0, 0
	}
	windowSec := w.effectiveWindowSec()
	cooldown := w.cooldown

	if !eligible || (!w.lastRevival.IsZero() && now.Sub(w.lastRevival) < cooldown) || elapsed < windowSec {
		return false, pumpRate, playerRate
	}

	if playerRate <= 0 || leadBytes >= starvationLeadLimit {
		return false, pumpRate, playerRate
	}

	if maxPlayerRate > 0 && playerRate > maxPlayerRate {
		return false, pumpRate, playerRate
	}

	if pumpRate < playerRate*0.75 {
		w.lastRevival = now
		w.Reset()
		return true, pumpRate, playerRate
	}

	return false, pumpRate, playerRate
}

const (
	DiscoveryAnnounceCooldown = 120 * time.Second
	WeakSwarmRatio            = 0.15
	WeakSwarmMaxSeeders       = 5
	MinRemainingForBoost      = 128 << 20
	MaxProgressRatioBoost     = 0.95
)

// SwarmWeak reports whether the seeder count and download speed classify as a weak swarm.
func SwarmWeak(connectedSeeders int, speedMBs, fileSizeGB float64) bool {
	return connectedSeeders < WeakSwarmMaxSeeders && speedMBs < fileSizeGB*WeakSwarmRatio
}

// ShouldBoostDiscovery holds every reason not to re-announce: only a confirmed playback is worth
// boosting, completed torrents have nothing to discover, private trackers do not tolerate
// unscheduled announces, backpressure means speed is zero by intentional throttling/pause,
// and paused streams or completed files must never trigger announces.
func ShouldBoostDiscovery(connectedSeeders int, speedMBs float64, loaded, size int64, private, priority, backpressure, isPaused, eofReached bool) bool {
	if private || !priority || backpressure || isPaused || eofReached {
		return false
	}
	if size > 0 && (loaded >= size || size-loaded <= MinRemainingForBoost || float64(loaded)/float64(size) >= MaxProgressRatioBoost) {
		return false
	}
	return SwarmWeak(connectedSeeders, speedMBs, float64(size)/(1024*1024*1024))
}

// AnnounceDue reports whether enough time has passed since the last announce.
func AnnounceDue(now, last time.Time) bool {
	return last.IsZero() || now.Sub(last) >= DiscoveryAnnounceCooldown
}
