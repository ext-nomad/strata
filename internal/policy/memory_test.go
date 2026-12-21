package policy

import (
	"testing"
)

func TestCalculateMemoryProfile(t *testing.T) {
	tests := []struct {
		name          string
		totalMB       int64
		rewindPct     int
		wantFuseMB    int64
		wantSwarmL2MB int64
		wantRewindMB  int64
		wantLeadMB    int64
		wantSwarmMB   int64
		wantRewindPct int
	}{
		{
			name:          "Profile 256 MB (Low RAM)",
			totalMB:       256,
			rewindPct:     15,
			wantFuseMB:    160,
			wantSwarmL2MB: 96,
			wantRewindMB:  24, // (160*15+50)/100 = 24
			wantLeadMB:    136,
			wantSwarmMB:   48,
			wantRewindPct: 15,
		},
		{
			name:          "Profile 512 MB (Default)",
			totalMB:       512,
			rewindPct:     15,
			wantFuseMB:    384,
			wantSwarmL2MB: 128,
			wantRewindMB:  58, // (384*15+50)/100 = 58
			wantLeadMB:    326,
			wantSwarmMB:   64,
			wantRewindPct: 15,
		},
		{
			name:          "Profile 1024 MB (Performance)",
			totalMB:       1024,
			rewindPct:     15,
			wantFuseMB:    816,
			wantSwarmL2MB: 208,
			wantRewindMB:  122, // (816*15+50)/100 = 122
			wantLeadMB:    694,
			wantSwarmMB:   104,
			wantRewindPct: 15,
		},
		{
			name:          "Profile 1536 MB (L2 Cap 256 MB)",
			totalMB:       1536,
			rewindPct:     15,
			wantFuseMB:    1280,
			wantSwarmL2MB: 256,
			wantRewindMB:  192, // (1280*15+50)/100 = 192
			wantLeadMB:    1088,
			wantSwarmMB:   128,
			wantRewindPct: 15,
		},
		{
			name:          "Clamp totalMB below minimum 256",
			totalMB:       100,
			rewindPct:     15,
			wantFuseMB:    160,
			wantSwarmL2MB: 96,
			wantRewindMB:  24,
			wantLeadMB:    136,
			wantSwarmMB:   48,
			wantRewindPct: 15,
		},
		{
			name:          "Clamp rewindPct bounds",
			totalMB:       512,
			rewindPct:     2, // clamp to 5
			wantFuseMB:    384,
			wantSwarmL2MB: 128,
			wantRewindMB:  19, // (384*5+50)/100 = 19
			wantLeadMB:    365,
			wantSwarmMB:   64,
			wantRewindPct: 5,
		},
		{
			name:          "Clamp rewindPct high bound",
			totalMB:       512,
			rewindPct:     40, // clamp to 25
			wantFuseMB:    384,
			wantSwarmL2MB: 128,
			wantRewindMB:  96, // (384*25+50)/100 = 96
			wantLeadMB:    288,
			wantSwarmMB:   64,
			wantRewindPct: 25,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := CalculateMemoryProfile(tt.totalMB, tt.rewindPct)
			if p.FuseBudgetMB != tt.wantFuseMB {
				t.Errorf("FuseBudgetMB = %d, want %d", p.FuseBudgetMB, tt.wantFuseMB)
			}
			if p.SwarmBudgetMB != tt.wantSwarmL2MB {
				t.Errorf("SwarmBudgetMB = %d, want %d", p.SwarmBudgetMB, tt.wantSwarmL2MB)
			}
			if p.RewindGuardMB != tt.wantRewindMB {
				t.Errorf("RewindGuardMB = %d, want %d", p.RewindGuardMB, tt.wantRewindMB)
			}
			if p.PumpLeadLimitMB != tt.wantLeadMB {
				t.Errorf("PumpLeadLimitMB = %d, want %d", p.PumpLeadLimitMB, tt.wantLeadMB)
			}
			if p.SwarmReserveMB != tt.wantSwarmMB {
				t.Errorf("SwarmReserveMB = %d, want %d", p.SwarmReserveMB, tt.wantSwarmMB)
			}
			if p.RewindProtectionPct != tt.wantRewindPct {
				t.Errorf("RewindProtectionPct = %d, want %d", p.RewindProtectionPct, tt.wantRewindPct)
			}
		})
	}
}

func TestCalculateMemoryProfile_GOMEMLIMITFloor(t *testing.T) {
	const mb = 1024 * 1024

	// Task 1.6: for a 1024 MB budget, assert GOMEMLIMIT <= 1800 MB (1792 MB, not 4096 MB or forced 2.5 GB).
	p1024 := CalculateMemoryProfile(1024, 15)
	gomemlimitMB := p1024.GOMEMLIMITBytes / mb
	if gomemlimitMB > 1800 {
		t.Errorf("GOMEMLIMIT for 1024MB budget = %d MB, want <= 1800 MB", gomemlimitMB)
	}
	if p1024.GOMEMLIMITBytes != 1792*mb {
		t.Errorf("GOMEMLIMITBytes for 1024MB budget = %d bytes (%d MB), want 1792 MB (%d bytes)",
			p1024.GOMEMLIMITBytes, gomemlimitMB, int64(1792*mb))
	}

	// AGENTS.md invariant: GOMEMLIMIT <= TotalBudgetMB * 2 + 256 MB
	maxAllowed := int64(p1024.TotalBudgetMB)*2*mb + 256*mb
	if p1024.GOMEMLIMITBytes > maxAllowed {
		t.Errorf("GOMEMLIMITBytes (%d) exceeds TotalBudgetMB * 2 + 256MB (%d)", p1024.GOMEMLIMITBytes, maxAllowed)
	}

	// Safety floor does not force a 2.5 GB+ limit on small budgets (256 MB budget yields 640 MB, not 2560 MB).
	p256 := CalculateMemoryProfile(256, 15)
	if p256.GOMEMLIMITBytes != 640*mb {
		t.Errorf("GOMEMLIMITBytes for 256MB budget = %d MB, want 640 MB", p256.GOMEMLIMITBytes/mb)
	}
	if p256.GOMEMLIMITBytes >= 2560*mb {
		t.Errorf("GOMEMLIMITBytes for 256MB budget forced 2.5GB+ floor: %d MB", p256.GOMEMLIMITBytes/mb)
	}

	// Default 512 MB budget yields 1024 MB
	p512 := CalculateMemoryProfile(512, 15)
	if p512.GOMEMLIMITBytes != 1024*mb {
		t.Errorf("GOMEMLIMITBytes for 512MB budget = %d MB, want 1024 MB", p512.GOMEMLIMITBytes/mb)
	}
}

func TestClampPumpConcurrency(t *testing.T) {
	const (
		defaultProfile = 512 // MB of streaming RAM -> 384MB FUSE budget
		minimalProfile = 256 // MB of streaming RAM -> 160MB FUSE budget
		chunkMB        = 16
	)

	big := CalculateMemoryProfile(defaultProfile, 15)
	small := CalculateMemoryProfile(minimalProfile, 15)
	tight := MemoryProfile{FuseBudgetMB: 112}

	cases := []struct {
		name      string
		requested int
		profile   MemoryProfile
		want      int
	}{
		{
			name:      "an unset value falls back to the default",
			requested: 0,
			profile:   big,
			want:      DefaultPumpConcurrency,
		},
		{
			name:      "a negative value falls back to the default",
			requested: -3,
			profile:   big,
			want:      DefaultPumpConcurrency,
		},
		{
			name:      "the default profile admits the default",
			requested: DefaultPumpConcurrency,
			profile:   big,
			want:      DefaultPumpConcurrency,
		},
		{
			name:      "four concurrent pumps are allowed",
			requested: 4,
			profile:   big,
			want:      4,
		},
		{
			name:      "the hard cap is eight",
			requested: 25,
			profile:   big,
			want:      MaxPumpConcurrency,
		},
		{
			name:      "minimal 256MB profile still allows MaxPumpConcurrency (160MB / 16MB = 10)",
			requested: 25,
			profile:   small,
			want:      MaxPumpConcurrency,
		},
		{
			name:      "the memory budget binds below the hard cap",
			requested: 8,
			profile:   tight,
			want:      7, // a 112MB FUSE budget carries seven 16MB chunks
		},
		{
			name:      "a value above the budget is pulled down to it",
			requested: 25,
			profile:   tight,
			want:      7,
		},
		{
			name:      "a value below the budget is kept",
			requested: 2,
			profile:   small,
			want:      2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ClampPumpConcurrency(tc.requested, tc.profile, chunkMB); got != tc.want {
				t.Fatalf("expected a concurrency of %d, got %d", tc.want, got)
			}
		})
	}
}

func TestClampPumpConcurrency_NeverBelowOne(t *testing.T) {
	degenerate := MemoryProfile{FuseBudgetMB: 0}
	if got := ClampPumpConcurrency(8, degenerate, 16); got < 1 {
		t.Fatalf("expected at least one pump, got %d", got)
	}
}

func TestCalculatePumpLeadLimit_ChunkAlignmentInvariant(t *testing.T) {
	const mb = int64(1024 * 1024)
	budgets := []int64{48 * mb, 56 * mb, 64 * mb, 128 * mb, 160 * mb, 384 * mb, 408 * mb, 816 * mb, 839 * mb, 1024 * mb, 2048 * mb}
	chunkSizes := []int64{8 * mb, 15 * mb, 16 * mb}
	rewindPcts := []int64{5, 15, 25}

	for _, budget := range budgets {
		for _, chunkSize := range chunkSizes {
			maxChunks := budget / chunkSize
			for _, pct := range rewindPcts {
				rewind := RewindWindow(budget, chunkSize, pct)
				lead := CalculatePumpLeadLimit(budget, chunkSize, pct)
				if budget >= 3*chunkSize {
					if lead < chunkSize {
						t.Fatalf("budget=%dMB chunk=%dMB pct=%d: lead=%d < chunkSize=%d",
							budget/mb, chunkSize/mb, pct, lead, chunkSize)
					}
					probeOffsets := []int64{
						0,
						1,
						chunkSize / 3,
						chunkSize - 1,
						chunkSize,
						chunkSize + 1,
						2*chunkSize - 1,
						2 * chunkSize,
						2*chunkSize + 1,
						3*chunkSize - 1,
					}
					for _, rel := range probeOffsets {
						playhead := rewind + rel
						protStart := playhead - rewind
						protEnd := playhead + lead
						spanned := (protEnd / chunkSize) - (protStart / chunkSize) + 1
						if spanned > maxChunks {
							t.Fatalf("budget=%dMB chunk=%dMB pct=%d playhead=%d: protected window [%d, %d] spans %d chunks > max %d",
								budget/mb, chunkSize/mb, pct, playhead, protStart, protEnd, spanned, maxChunks)
						}
					}
				}
			}
		}
	}

	// Small-budget floor preserves at least one chunk instead of collapsing to 0.
	for _, budget := range []int64{32 * mb, 48 * mb} {
		lead := CalculatePumpLeadLimit(budget, 16*mb, 15)
		if lead < 16*mb {
			t.Fatalf("small budget %dMB with 16MB chunk collapsed lead to %d, want >= 16MB", budget/mb, lead)
		}
	}
}
