package policy

import (
	"math"
	"testing"
	"time"
)

// TestThrottleFor_Zones tests the continuous signed graded throttle zones:
//   - 0% - 30%: RateLimitKB = 0, Engaged = false, DisplayPct = 0 (unconstrained fill)
//   - >30% - 65%: positive/equilibrium ramp from 1.9 * playerRate (+90%) to 1.0 * playerRate (0%), IsBraking() = false
//   - >65% - <100%: braking ramp from <1.0 * playerRate (-10%) to 0.1 * playerRate (-90%, floor 64 KB/s), IsBraking() = true
//   - >= 100%: HardStop = true, Engaged = true, DisplayPct = -100, IsBraking() = true
func TestThrottleFor_Zones(t *testing.T) {
	leadLimit := int64(100 * 1024 * 1024) // 100 MB
	releaseLimit := int64(70 * 1024 * 1024)
	playerRate := 1024.0 * 1024.0 // 1 MB/s = 1024 KB/s

	// 1. Zone 0% - 30%: unconstrained fill
	for _, pct := range []float64{0.0, 0.15, 0.29, 0.30} {
		lead := int64(pct * float64(leadLimit))
		d := ThrottleFor(playerRate, lead, leadLimit, releaseLimit, false, false, false)
		if d.RateLimitKB != 0 || d.HardStop || d.Engaged || d.DisplayPct != 0 || d.IsBraking() {
			t.Errorf("lead %.0f%%: expected unconstrained {RateLimitKB:0 HardStop:false Engaged:false DisplayPct:0}, got %+v", pct*100, d)
		}
	}

	// 2. Positive fill zone (>30% - 65%): Engaged = true, DisplayPct >= 0, IsBraking() = false
	// At 50% lead: t = (0.50 - 0.30) / 0.70 = 2/7 -> multiplier ≈ 1.3857 -> ~1419 KB/s (+40%)
	lead50 := int64(0.50 * float64(leadLimit))
	d50 := ThrottleFor(playerRate, lead50, leadLimit, releaseLimit, false, false, false)
	if d50.HardStop || !d50.Engaged || d50.IsBraking() {
		t.Errorf("at 50%% lead: expected HardStop=false, Engaged=true, IsBraking=false, got %+v", d50)
	}
	expected50Mult := throttleMaxMult - ((0.50-throttleStartRatio)/(1.0-throttleStartRatio))*(throttleMaxMult-throttleMinMult)
	expected50KB := int(math.Round(expected50Mult * 1024.0)) // 1419 KB/s
	if diff := d50.RateLimitKB - expected50KB; diff < -5 || diff > 5 {
		t.Errorf("at 50%% lead: expected ~%d KB/s, got %d KB/s", expected50KB, d50.RateLimitKB)
	}
	if d50.DisplayPct != 40 {
		t.Errorf("at 50%% lead: expected DisplayPct=40, got %d", d50.DisplayPct)
	}

	// At 65% (exact midpoint of 30%-100%): equilibrium 1.0x playerRate -> 1024 KB/s (0%), IsBraking() = false
	lead65 := int64(0.65 * float64(leadLimit))
	d65 := ThrottleFor(playerRate, lead65, leadLimit, releaseLimit, false, false, false)
	if d65.HardStop || !d65.Engaged || d65.IsBraking() {
		t.Errorf("at 65%% lead: expected HardStop=false, Engaged=true, IsBraking=false, got %+v", d65)
	}
	expected65KB := int(math.Round(1.0 * 1024.0)) // 1024 KB/s
	if diff := d65.RateLimitKB - expected65KB; diff < -5 || diff > 5 {
		t.Errorf("at 65%% lead: expected ~%d KB/s, got %d KB/s", expected65KB, d65.RateLimitKB)
	}
	if d65.DisplayPct != 0 {
		t.Errorf("at 65%% lead: expected DisplayPct=0, got %d", d65.DisplayPct)
	}

	// 3. Braking zone (>65% - <100%): Engaged = true, DisplayPct < 0, IsBraking() = true
	// At 80% lead: t = (0.80 - 0.30) / 0.70 = 5/7 -> multiplier ≈ 0.6143 -> ~629 KB/s (-40%)
	lead80 := int64(0.80 * float64(leadLimit))
	d80 := ThrottleFor(playerRate, lead80, leadLimit, releaseLimit, false, false, false)
	if d80.HardStop || !d80.Engaged || !d80.IsBraking() {
		t.Errorf("at 80%% lead: expected HardStop=false, Engaged=true, IsBraking=true, got %+v", d80)
	}
	expected80Mult := throttleMaxMult - ((0.80-throttleStartRatio)/(1.0-throttleStartRatio))*(throttleMaxMult-throttleMinMult)
	expected80KB := int(math.Round(expected80Mult * 1024.0)) // 629 KB/s
	if diff := d80.RateLimitKB - expected80KB; diff < -5 || diff > 5 {
		t.Errorf("at 80%% lead: expected ~%d KB/s, got %d KB/s", expected80KB, d80.RateLimitKB)
	}
	if d80.DisplayPct != -40 {
		t.Errorf("at 80%% lead: expected DisplayPct=-40, got %d", d80.DisplayPct)
	}

	// At 90% lead: t = (0.90 - 0.30) / 0.70 = 6/7 -> multiplier ≈ 0.3571 -> ~366 KB/s (-60%)
	lead90 := int64(0.90 * float64(leadLimit))
	d90 := ThrottleFor(playerRate, lead90, leadLimit, releaseLimit, false, false, false)
	if d90.HardStop || !d90.Engaged || !d90.IsBraking() {
		t.Errorf("at 90%% lead: expected HardStop=false, Engaged=true, IsBraking=true, got %+v", d90)
	}
	expected90Mult := throttleMaxMult - ((0.90-throttleStartRatio)/(1.0-throttleStartRatio))*(throttleMaxMult-throttleMinMult)
	expected90KB := int(math.Round(expected90Mult * 1024.0)) // 366 KB/s
	if diff := d90.RateLimitKB - expected90KB; diff < -5 || diff > 5 {
		t.Errorf("at 90%% lead: expected ~%d KB/s, got %d KB/s", expected90KB, d90.RateLimitKB)
	}
	if d90.DisplayPct != -60 {
		t.Errorf("at 90%% lead: expected DisplayPct=-60, got %d", d90.DisplayPct)
	}

	// 4. Floor check: even if targetRate is very small, throttleFloorKB = 64 KB/s applies
	lowPlayerRate := 50.0 * 1024.0 // 50 KB/s
	lead95 := int64(0.95 * float64(leadLimit))
	dLow := ThrottleFor(lowPlayerRate, lead95, leadLimit, releaseLimit, false, false, false)
	if dLow.RateLimitKB != throttleFloorKB {
		t.Errorf("expected floor %d KB/s, got %d KB/s", throttleFloorKB, dLow.RateLimitKB)
	}

	// 5. Zone >= 100%: HardStop (DisplayPct = -100, Engaged = true, IsBraking = true)
	lead100 := int64(1.00 * float64(leadLimit))
	d100 := ThrottleFor(playerRate, lead100, leadLimit, releaseLimit, false, false, false)
	if !d100.HardStop || !d100.Engaged || !d100.IsBraking() {
		t.Errorf("at 100%% lead: expected HardStop=true, Engaged=true, IsBraking=true, got %+v", d100)
	}
	if d100.DisplayPct != -100 {
		t.Errorf("at 100%% lead: expected DisplayPct=-100, got %d", d100.DisplayPct)
	}

	lead110 := int64(1.10 * float64(leadLimit))
	d110 := ThrottleFor(playerRate, lead110, leadLimit, releaseLimit, false, false, false)
	if !d110.HardStop || !d110.Engaged || d110.DisplayPct != -100 {
		t.Errorf("at 110%% lead: expected HardStop=true, DisplayPct=-100, got %+v", d110)
	}
}

// TestThrottleFor_Hysteresis tests that once HardStop is engaged (isBPActive=true),
// backpressure remains active until lead drops to or below releaseLimit (70% leadLimit),
// where it smoothly hands off to -10% SwarmThrottle braking.
func TestThrottleFor_Hysteresis(t *testing.T) {
	leadLimit := int64(100 * 1024 * 1024)
	releaseLimit := int64(70 * 1024 * 1024)
	playerRate := 1024.0 * 1024.0

	// 1. Lead is at 80% (between releaseLimit and leadLimit)
	// Without backpressure: graded throttle, NOT HardStop
	dNoBP := ThrottleFor(playerRate, 80*1024*1024, leadLimit, releaseLimit, false, false, false)
	if dNoBP.HardStop {
		t.Errorf("expected HardStop=false at 80%% without active BP, got true")
	}

	// With backpressure active: HardStop must remain engaged (hysteresis)
	dWithBP := ThrottleFor(playerRate, 80*1024*1024, leadLimit, releaseLimit, false, false, true)
	if !dWithBP.HardStop || !dWithBP.Engaged || dWithBP.DisplayPct != -100 {
		t.Errorf("expected HardStop=true, DisplayPct=-100 at 80%% with active BP, got %+v", dWithBP)
	}

	// 2. Lead drops to releaseLimit (70MB)
	// Even with backpressure active, dropping <= releaseLimit releases HardStop and enters -10% braking!
	dReleased := ThrottleFor(playerRate, 70*1024*1024, leadLimit, releaseLimit, false, false, true)
	if dReleased.HardStop {
		t.Errorf("expected HardStop=false when lead drops to releaseLimit, got true")
	}
	if dReleased.RateLimitKB == 0 {
		t.Errorf("expected non-zero graded rate limit when released, got 0")
	}
	if dReleased.DisplayPct != -10 || !dReleased.IsBraking() {
		t.Errorf("expected DisplayPct=-10 and IsBraking=true at 70%% releaseLimit, got %+v", dReleased)
	}

	// 3. Lead drops below releaseLimit (65MB = equilibrium)
	dBelow := ThrottleFor(playerRate, 65*1024*1024, leadLimit, releaseLimit, false, false, true)
	if dBelow.HardStop || dBelow.IsBraking() {
		t.Errorf("expected HardStop=false and IsBraking=false at 65%% equilibrium, got %+v", dBelow)
	}
}

// TestThrottleFor_PauseBuffersUntilLeadLimit verifies that
// SwarmBackpressure turns on ONLY upon reaching the upper lead limit (leadBytes >= leadLimit),
// NOT immediately upon pause, allowing buffers to continue filling during pause.
func TestThrottleFor_PauseBuffersUntilLeadLimit(t *testing.T) {
	leadLimit := int64(100 * 1024 * 1024)
	releaseLimit := int64(70 * 1024 * 1024)
	playerRate := 1.5 * 1024 * 1024

	// 1. Paused and lead is 50MB (< leadLimit): must return unconstrained fill (HardStop: false, RateLimitKB: 0)
	d1 := ThrottleFor(playerRate, int64(50*1024*1024), leadLimit, releaseLimit, false, true, false)
	if d1.HardStop || d1.Engaged {
		t.Fatalf("expected HardStop == false and Engaged == false at 50MB when paused, got %+v", d1)
	}
	if d1.RateLimitKB != 0 {
		t.Fatalf("expected RateLimitKB == 0 (unconstrained fill) when paused, got %d", d1.RateLimitKB)
	}

	// 2. Paused and lead is 80MB (in active throttle zone): still must NOT trigger HardStop or throttle while paused
	d2 := ThrottleFor(playerRate, int64(80*1024*1024), leadLimit, releaseLimit, false, true, false)
	if d2.HardStop || d2.Engaged {
		t.Fatalf("expected HardStop == false and Engaged == false at 80MB when paused, got %+v", d2)
	}
	if d2.RateLimitKB != 0 {
		t.Fatalf("expected RateLimitKB == 0 when paused, got %d", d2.RateLimitKB)
	}

	// 3. Paused and lead reaches 100MB (leadLimit): NOW HardStop engages!
	d3 := ThrottleFor(playerRate, int64(100*1024*1024), leadLimit, releaseLimit, false, true, false)
	if !d3.HardStop || !d3.Engaged {
		t.Fatalf("expected HardStop == true and Engaged == true when lead >= leadLimit, got %+v", d3)
	}
	if d3.DisplayPct != -100 {
		t.Errorf("expected DisplayPct == -100 on hard stop, got %d", d3.DisplayPct)
	}
}

// TestThrottleFor_AntiStarvation verifies the anti-starvation rule:
// A starving player must immediately receive unconstrained bandwidth (0 KB/s cap, HardStop: false),
// overriding active backpressure hysteresis when lead is within capacity.
// However, leadBytes >= leadLimit MUST ALWAYS enforce HardStop: true to prevent buffer overruns.
func TestThrottleFor_AntiStarvation(t *testing.T) {
	leadLimit := int64(100 * 1024 * 1024)
	releaseLimit := int64(70 * 1024 * 1024)
	leadBytes := int64(12 * 1024 * 1024) // 12 MB (thin buffer in starvation zone)
	playerRate := 1.5 * 1024 * 1024
	isStarving := true

	// 1. Starving without active backpressure
	decision := ThrottleFor(playerRate, leadBytes, leadLimit, releaseLimit, isStarving, false, false)

	if decision.RateLimitKB != 0 {
		t.Errorf("expected 0 KB/s (unlimited) when starving, got %d", decision.RateLimitKB)
	}
	if decision.HardStop || decision.Engaged {
		t.Errorf("expected HardStop == false and Engaged == false when starving, got %+v", decision)
	}
	if decision.DisplayPct != 0 {
		t.Errorf("expected DisplayPct == 0 when starving, got %d", decision.DisplayPct)
	}

	// 2. Starving WITH active backpressure (e.g. after draining from full buffer):
	// isStarving MUST override backpressure hard stop immediately!
	decisionBP := ThrottleFor(playerRate, leadBytes, leadLimit, releaseLimit, isStarving, false, true)

	if decisionBP.RateLimitKB != 0 {
		t.Errorf("expected 0 KB/s (unlimited) when starving with BP active, got %d", decisionBP.RateLimitKB)
	}
	if decisionBP.HardStop || decisionBP.Engaged {
		t.Errorf("expected HardStop == false and Engaged == false when starving with BP active, got %+v", decisionBP)
	}
	if decisionBP.DisplayPct != 0 {
		t.Errorf("expected DisplayPct == 0 when starving with BP active, got %d", decisionBP.DisplayPct)
	}

	// 3. Buffer capacity ceiling: even if isStarving == true, leadBytes >= leadLimit
	// MUST ALWAYS enforce HardStop: true and DisplayPct: -100 to prevent buffer overruns!
	decisionFull := ThrottleFor(playerRate, leadLimit, leadLimit, releaseLimit, isStarving, false, false)
	if !decisionFull.HardStop || !decisionFull.Engaged || decisionFull.RateLimitKB != 0 || decisionFull.DisplayPct != -100 {
		t.Errorf("expected HardStop == true and DisplayPct == -100 at leadLimit even when isStarving, got %+v", decisionFull)
	}

	decisionOver := ThrottleFor(playerRate, leadLimit+10*1024*1024, leadLimit, releaseLimit, isStarving, false, true)
	if !decisionOver.HardStop || !decisionOver.Engaged || decisionOver.RateLimitKB != 0 || decisionOver.DisplayPct != -100 {
		t.Errorf("expected HardStop == true and DisplayPct == -100 above leadLimit even when isStarving, got %+v", decisionOver)
	}
}

func TestThrottleFor_Quantization(t *testing.T) {
	leadLimit := int64(100 * 1024 * 1024)
	releaseLimit := int64(70 * 1024 * 1024)
	playerRate := 1.5 * 1024 * 1024

	for mb := int64(0); mb <= 100; mb += 5 {
		leadBytes := mb * 1024 * 1024
		d := ThrottleFor(playerRate, leadBytes, leadLimit, releaseLimit, false, false, false)
		if d.DisplayPct%10 != 0 {
			t.Errorf("lead %dMB: DisplayPct %d is not a multiple of 10", mb, d.DisplayPct)
		}
	}
}

// TestThrottleFor_ZeroOrNegativePlayerRate verifies that when playerRate is unknown or non-positive (<= 0),
// ThrottleFor returns unconstrained fill (RateLimitKB = 0, HardStop = false) for all lead buffer levels
// up to leadLimit, and engages HardStop backpressure only when lead reaches leadLimit (>= leadLimit).
func TestThrottleFor_ZeroOrNegativePlayerRate(t *testing.T) {
	leadLimit := int64(100 * 1024 * 1024) // 100 MB
	releaseLimit := int64(70 * 1024 * 1024)

	for _, zeroOrNegRate := range []float64{0.0, -1.0, -1024.0} {
		// 1. Zone 0% - 30%: unconstrained fill
		dCold := ThrottleFor(zeroOrNegRate, 30*1024*1024, leadLimit, releaseLimit, false, false, false)
		if dCold.RateLimitKB != 0 || dCold.HardStop || dCold.Engaged {
			t.Errorf("rate %.0f, 30%% lead: expected RateLimitKB=0, HardStop=false, got %+v", zeroOrNegRate, dCold)
		}

		// 2. Zone 30% - 65%: unconstrained fill (no rate known to scale throttle)
		d65 := ThrottleFor(zeroOrNegRate, 65*1024*1024, leadLimit, releaseLimit, false, false, false)
		if d65.RateLimitKB != 0 || d65.HardStop || d65.Engaged {
			t.Errorf("rate %.0f, 65%% lead: expected RateLimitKB=0, HardStop=false, got %+v", zeroOrNegRate, d65)
		}

		// 3. Zone 65% - 100%: unconstrained fill
		d90 := ThrottleFor(zeroOrNegRate, 90*1024*1024, leadLimit, releaseLimit, false, false, false)
		if d90.RateLimitKB != 0 || d90.HardStop || d90.Engaged {
			t.Errorf("rate %.0f, 90%% lead: expected RateLimitKB=0, HardStop=false, got %+v", zeroOrNegRate, d90)
		}

		// 4. Zone >= 100%: HardStop backpressure still engages to protect buffer envelope
		dFull := ThrottleFor(zeroOrNegRate, 100*1024*1024, leadLimit, releaseLimit, false, false, false)
		if !dFull.HardStop || !dFull.Engaged || dFull.DisplayPct != -100 {
			t.Errorf("rate %.0f, 100%% lead: expected HardStop=true, DisplayPct=-100, got %+v", zeroOrNegRate, dFull)
		}

		// 5. Active backpressure hysteresis stays engaged above releaseLimit even with rate <= 0
		dBP := ThrottleFor(zeroOrNegRate, 85*1024*1024, leadLimit, releaseLimit, false, false, true)
		if !dBP.HardStop || !dBP.Engaged || dBP.DisplayPct != -100 {
			t.Errorf("rate %.0f, 85%% lead (BP active): expected HardStop=true, DisplayPct=-100, got %+v", zeroOrNegRate, dBP)
		}
	}
}

func TestShouldBoostDiscovery(t *testing.T) {
	fileSize := int64(10 * 1024 * 1024 * 1024) // 10 GB

	// Normal weak swarm during active priority playback -> should boost
	if !ShouldBoostDiscovery(2, 0.5, 1024*1024, fileSize, false, true, false, false, false) {
		t.Errorf("expected ShouldBoostDiscovery to be true for weak swarm")
	}

	// Backpressure active (throttled or paused) -> should NOT boost
	if ShouldBoostDiscovery(2, 0.5, 1024*1024, fileSize, false, true, true, false, false) {
		t.Errorf("expected ShouldBoostDiscovery to be false when backpressure is active")
	}

	// Not priority playback -> should NOT boost
	if ShouldBoostDiscovery(2, 0.5, 1024*1024, fileSize, false, false, false, false, false) {
		t.Errorf("expected ShouldBoostDiscovery to be false when priority is false")
	}

	// Private tracker -> should NOT boost
	if ShouldBoostDiscovery(2, 0.5, 1024*1024, fileSize, true, true, false, false, false) {
		t.Errorf("expected ShouldBoostDiscovery to be false for private tracker")
	}

	// Already fully loaded -> should NOT boost
	if ShouldBoostDiscovery(2, 0.5, fileSize, fileSize, false, true, false, false, false) {
		t.Errorf("expected ShouldBoostDiscovery to be false when file is fully downloaded")
	}

	// Reached EOF -> should NOT boost
	if ShouldBoostDiscovery(2, 0.5, 1024*1024, fileSize, false, true, false, false, true) {
		t.Errorf("expected ShouldBoostDiscovery to be false when EOF is reached")
	}

	// Active playback paused -> should NOT boost
	if ShouldBoostDiscovery(2, 0.5, 1024*1024, fileSize, false, true, false, true, false) {
		t.Errorf("expected ShouldBoostDiscovery to be false when stream is paused")
	}

	// Healthy swarm (10 seeders) -> should NOT boost
	if ShouldBoostDiscovery(10, 0.5, 1024*1024, fileSize, false, true, false, false, false) {
		t.Errorf("expected ShouldBoostDiscovery to be false when seeders >= 5")
	}
}

func TestThrottleForStable_NoSawtoothOscillationAtLeadLimit(t *testing.T) {
	leadLimit := int64(354 * 1024 * 1024)
	releaseLimit := leadLimit * 7 / 10
	chunkSize := int64(16 * 1024 * 1024)
	playerRate := 1.5 * 1024 * 1024 // 1.5 MB/s

	leadLow := int64(338 * 1024 * 1024)
	leadHigh := int64(353 * 1024 * 1024)

	prevEngaged := false
	prevPct := 0
	transitions := 0

	// 20 cycles oscillating between 338 MB and 353 MB
	for cycle := 0; cycle < 20; cycle++ {
		// Low phase: 338 MB
		dLow := ThrottleForStable(playerRate, leadLow, leadLimit, releaseLimit, false, false, false, prevEngaged, prevPct, chunkSize)
		if !dLow.Engaged || dLow.HardStop {
			t.Fatalf("cycle %d low: expected Engaged=true, HardStop=false, got %+v", cycle, dLow)
		}
		if prevEngaged && dLow.DisplayPct != prevPct {
			transitions++
		}
		prevEngaged = dLow.Engaged
		prevPct = dLow.DisplayPct

		// High phase: 353 MB
		dHigh := ThrottleForStable(playerRate, leadHigh, leadLimit, releaseLimit, false, false, false, prevEngaged, prevPct, chunkSize)
		if !dHigh.Engaged || dHigh.HardStop {
			t.Fatalf("cycle %d high: expected Engaged=true, HardStop=false, got %+v", cycle, dHigh)
		}
		if prevEngaged && dHigh.DisplayPct != prevPct {
			transitions++
		}
		prevEngaged = dHigh.Engaged
		prevPct = dHigh.DisplayPct
	}

	if transitions > 1 {
		t.Errorf("expected <= 1 transitions during 20 oscillation cycles, got %d", transitions)
	}

	// Real drop to 250 MB (-10%)
	lead250 := int64(250 * 1024 * 1024)
	d250 := ThrottleForStable(playerRate, lead250, leadLimit, releaseLimit, false, false, false, prevEngaged, prevPct, chunkSize)
	if !d250.Engaged || d250.HardStop || d250.DisplayPct != -10 {
		t.Errorf("at 250MB lead: expected Engaged=true, HardStop=false, DisplayPct=-10, got %+v", d250)
	}
	prevEngaged = d250.Engaged
	prevPct = d250.DisplayPct

	// Real drop to 100 MB (unconstrained fill)
	lead100 := int64(100 * 1024 * 1024)
	d100 := ThrottleForStable(playerRate, lead100, leadLimit, releaseLimit, false, false, false, prevEngaged, prevPct, chunkSize)
	if d100.Engaged || d100.HardStop || d100.DisplayPct != 0 || d100.RateLimitKB != 0 {
		t.Errorf("at 100MB lead: expected unconstrained fill (Engaged=false, HardStop=false, DisplayPct=0), got %+v", d100)
	}
	prevEngaged = d100.Engaged
	prevPct = d100.DisplayPct

	// HardStop check (lead >= leadLimit): always triggers immediately
	dFull := ThrottleForStable(playerRate, leadLimit, leadLimit, releaseLimit, false, false, false, prevEngaged, prevPct, chunkSize)
	if !dFull.HardStop || !dFull.Engaged || dFull.DisplayPct != -100 {
		t.Errorf("at leadLimit: expected HardStop=true, DisplayPct=-100, got %+v", dFull)
	}

	// isStarving check: always triggers immediately
	dStarving := ThrottleForStable(playerRate, leadHigh, leadLimit, releaseLimit, true, false, false, true, -80, chunkSize)
	if dStarving.HardStop || dStarving.Engaged || dStarving.DisplayPct != 0 {
		t.Errorf("when isStarving: expected Engaged=false, HardStop=false, DisplayPct=0, got %+v", dStarving)
	}
}

func TestThrottleForStable_BrakingReleasesImmediatelyAboveEquilibrium(t *testing.T) {
	leadLimit := int64(100 * 1024 * 1024)
	releaseLimit := int64(70 * 1024 * 1024)
	chunkSize := int64(16 * 1024 * 1024)
	playerRate := 1024.0 * 1024.0

	// At 64% lead, multiplier is ~1.026 >= 1.0, within holdRadius of prevPct=-10 (0.90)
	// so DisplayPct stays -10 due to hysteresis, yet Braking / IsBraking() must release immediately.
	lead64 := int64(64 * 1024 * 1024)
	d := ThrottleForStable(playerRate, lead64, leadLimit, releaseLimit, false, false, false, true, -10, chunkSize)
	if d.DisplayPct != -10 {
		t.Fatalf("expected DisplayPct=-10 due to hysteresis at 64%% lead, got %d", d.DisplayPct)
	}
	if d.Braking || d.IsBraking() {
		t.Fatalf("expected Braking=false and IsBraking()=false when multiplier >= 1.0, got %+v", d)
	}

	// Below equilibrium (66% lead -> multiplier < 1.0), Braking must remain true.
	lead66 := int64(66 * 1024 * 1024)
	dBrake := ThrottleForStable(playerRate, lead66, leadLimit, releaseLimit, false, false, false, true, -10, chunkSize)
	if !dBrake.Braking || !dBrake.IsBraking() {
		t.Fatalf("expected Braking=true when multiplier < 1.0 at 66%% lead, got %+v", dBrake)
	}
}

func TestStarvationWatchdog_RevivalCooldownAndBulkLimit(t *testing.T) {
	w := NewStarvationWatchdog(60 * time.Second)
	t0 := time.Unix(1000, 0)

	// Record lagging pump (+2MB over 10s = 0.2 MB/s) vs faster player (+6MB over 10s = 0.6 MB/s).
	w.Record(t0, 10<<20, 5<<20)
	w.Record(t0.Add(10*time.Second), 12<<20, 11<<20)

	pumpRate, playerRate, elapsed, ok := w.Rates()
	if !ok {
		t.Fatal("expected Rates() ok=true after 10s window")
	}
	if elapsed < 9.0 {
		t.Fatalf("expected elapsed >= 9s, got %.2f", elapsed)
	}
	if pumpRate <= 0 || playerRate <= 0 || pumpRate >= playerRate*0.75 {
		t.Fatalf("unexpected rates: pump=%.0f player=%.0f", pumpRate, playerRate)
	}

	// Lead < 16MB, but maxPlayerRate (400 KB/s) < playerRate (0.6 MB/s) blocks revival for unconfirmed/bulk streams.
	revive, _, _ := w.CheckWithBulkLimit(true, t0.Add(10*time.Second), 1<<20, 400*1024)
	if revive {
		t.Fatal("expected CheckWithBulkLimit=false when playerRate exceeds maxPlayerRate")
	}

	// Lead >= 16MB does not trigger revival.
	revive, _, _ = w.CheckWithBulkLimit(true, t0.Add(10*time.Second), 16<<20, 0)
	if revive {
		t.Fatal("expected CheckWithBulkLimit=false when leadBytes >= 16MB")
	}

	// With lead < 16MB and no blocking bulk limit, revival fires.
	reviveTime := t0.Add(10 * time.Second)
	revive, _, _ = w.CheckWithBulkLimit(true, reviveTime, 1<<20, 2*1024*1024)
	if !revive {
		t.Fatal("expected CheckWithBulkLimit=true when pumpRate < 0.75*playerRate and lead < 16MB")
	}

	// IsStarving window is active for 9s after revival while lead < 16MB.
	if !w.IsStarving(reviveTime.Add(5*time.Second), 1<<20) {
		t.Fatal("expected IsStarving=true inside recovery window with thin lead")
	}
	if w.IsStarving(reviveTime.Add(5*time.Second), 16<<20) {
		t.Fatal("expected IsStarving=false when lead >= 16MB")
	}
	if w.IsStarving(reviveTime.Add(10*time.Second), 1<<20) {
		t.Fatal("expected IsStarving=false after 9s recovery window expires")
	}

	// Cooldown (60s) suppresses subsequent revival even with fresh lagging samples.
	w.Record(reviveTime.Add(11*time.Second), 12<<20, 11<<20)
	w.Record(reviveTime.Add(21*time.Second), 13<<20, 17<<20)
	revive, _, _ = w.CheckWithBulkLimit(true, reviveTime.Add(21*time.Second), 1<<20, 0)
	if revive {
		t.Fatal("expected CheckWithBulkLimit=false while within 60s cooldown")
	}

	// After 60s cooldown expires, fresh lagging samples trigger revival again.
	w.Record(reviveTime.Add(55*time.Second), 20<<20, 18<<20)
	w.Record(reviveTime.Add(65*time.Second), 21<<20, 24<<20)
	revive, _, _ = w.CheckWithBulkLimit(true, reviveTime.Add(65*time.Second), 1<<20, 0)
	if !revive {
		t.Fatal("expected CheckWithBulkLimit=true after cooldown expires")
	}
}

func TestThrottleForStable_PausedChunkBoundaryHardStop(t *testing.T) {
	const (
		leadLimit    = int64(88 << 20)
		releaseLimit = leadLimit * 7 / 10
		chunkSize    = int64(16 << 20)
		leadBytes    = int64(79 << 20) // < leadLimit, yet leadBytes + chunkSize = 95MB > leadLimit
		playerRate   = 4.0 * 1024 * 1024
	)

	dPaused := ThrottleForStable(playerRate, leadBytes, leadLimit, releaseLimit, false, true, false, false, 0, chunkSize)
	if !dPaused.HardStop || !dPaused.Braking || !dPaused.Engaged || dPaused.RateLimitKB != 0 || dPaused.DisplayPct != -100 {
		t.Fatalf("paused near leadLimit: expected HardStop decision, got %+v", dPaused)
	}

	dPlaying := ThrottleForStable(playerRate, leadBytes, leadLimit, releaseLimit, false, false, false, false, 0, chunkSize)
	if dPlaying.HardStop {
		t.Fatalf("active playback below leadLimit must not HardStop, got %+v", dPlaying)
	}

	dStarving := ThrottleForStable(playerRate, leadBytes, leadLimit, releaseLimit, true, true, false, false, 0, chunkSize)
	if dStarving.HardStop {
		t.Fatalf("starving paused stream below leadLimit must not HardStop, got %+v", dStarving)
	}
}
