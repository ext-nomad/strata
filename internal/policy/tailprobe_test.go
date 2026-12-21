package policy

import "testing"

func TestTailProbeZone_Clamps(t *testing.T) {
	// 5% of 40GB is 2GB, but capped at the 32MB practical tail zone limit.
	if zone := TailProbeZone(40 * 1024 * 1024 * 1024); zone != 32*1024*1024 {
		t.Fatalf("expected the 32MB ceiling for a 40GB file, got %dMB", zone>>20)
	}

	// 5% of 4GB is 204.75MB, but capped at the 32MB practical tail zone limit.
	if zone := TailProbeZone(4 * 1024 * 1024 * 1024); zone != 32*1024*1024 {
		t.Fatalf("expected 32MB for 4GB, got %dMB", zone>>20)
	}

	// 5% of 500MB is 25MB, min is 64MB, but capped at the 32MB practical tail zone limit.
	if zone := TailProbeZone(500 * 1024 * 1024); zone != 32*1024*1024 {
		t.Fatalf("expected the 32MB cap for a 500MB file, got %dMB", zone>>20)
	}

	// A tiny file never gets a zone larger than itself.
	if zone := TailProbeZone(1024); zone != 1024 {
		t.Fatalf("expected the zone to be capped at the file size, got %d", zone)
	}

	if zone := TailProbeZone(0); zone != 0 {
		t.Fatalf("expected no zone for an unknown size, got %d", zone)
	}
}

func TestStartupTailProbeZone_AndIsStartupTailProbe(t *testing.T) {
	const mib = int64(1024 * 1024)
	const gib = int64(1024 * mib)

	cases := []struct {
		name string
		size int64
		want int64
	}{
		{"40GiB", 40 * gib, 2 * gib},
		{"11GiB", 11 * gib, (11 * gib) * 5 / 100},
		{"4GiB", 4 * gib, (4 * gib) * 5 / 100},
		{"500MiB", 500 * mib, 64 * mib},
		{"384MiB", 384 * mib, 64 * mib},
		{"100MiB", 100 * mib, 25 * mib},
		{"tiny", 1024, 1024},
		{"zero", 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := StartupTailProbeZone(tc.size); got != tc.want {
				t.Fatalf("StartupTailProbeZone(%d) = %d, want %d", tc.size, got, tc.want)
			}
		})
	}

	// An offset 50 MiB before EOF of an 11 GiB file is outside the 32 MiB steady zone
	// but inside the extended 5% startup zone.
	size11G := 11 * gib
	off := size11G - 50*mib
	if IsTailProbe(off, size11G) {
		t.Fatalf("expected 50MiB from EOF to be outside steady 32MiB tail zone")
	}
	if !IsStartupTailProbe(off, size11G) {
		t.Fatalf("expected 50MiB from EOF to be inside extended startup tail zone")
	}
	if IsStartupTailProbe(size11G-StartupTailProbeZone(size11G)-1, size11G) {
		t.Fatalf("expected offset before startup zone boundary to be outside")
	}

	custom := TailProbeConfig{Pct: 1, MinMB: 1, MaxMB: 1}
	if got := custom.StartupZone(4 * gib); got != mib {
		t.Fatalf("custom StartupZone(4GiB) = %d, want %d", got, mib)
	}
}

func TestIsTailProbe(t *testing.T) {
	size := int64(40 * 1024 * 1024 * 1024)
	zone := TailProbeZone(size)

	if IsTailProbe(size-1, size) != true {
		t.Fatalf("expected the last byte to be inside the probe zone")
	}
	if IsTailProbe(size-zone, size) != true {
		t.Fatalf("expected the zone boundary to be inside the probe zone")
	}
	if IsTailProbe(size-zone-1, size) != false {
		t.Fatalf("expected the byte before the zone to be outside it")
	}
	if IsTailProbe(0, 0) != false {
		t.Fatalf("expected an unknown size to have no probe zone")
	}
}

func TestTailProbeConfig_Custom(t *testing.T) {
	cfg := TailProbeConfig{Pct: 10, MinMB: 32, MaxMB: 512}
	if zone := cfg.Zone(4 * 1024 * 1024 * 1024); zone != 32*1024*1024 {
		t.Fatalf("expected 32MB practical tail zone cap for 4GB, got %dMB", zone>>20)
	}

	// A partially filled config falls back to the defaults.
	normalized := (TailProbeConfig{}).Normalized()
	if normalized.Pct != DefaultTailProbeConfig.Pct || normalized.MinMB != DefaultTailProbeConfig.MinMB || normalized.MaxMB != DefaultTailProbeConfig.MaxMB {
		t.Fatalf("expected the defaults to be restored, got %+v", normalized)
	}
}

// TestShouldServeTailFromSSD pins the tail rule of the SSD warm-up: a read
// inside the tail window (the last `tailWarmupSize` bytes of the file) may be
// served from the tail file on disk.
func TestShouldServeTailFromSSD(t *testing.T) {
	const tail = 16 * 1024 * 1024
	const size = int64(100 * 1024 * 1024)
	tailStart := size - tail

	cases := []struct {
		name string
		off  int64
		size int64
		tail int64
		want bool
	}{
		{"inside the tail window", tailStart, size, tail, true},
		{"at the very end", size - 1, size, tail, true},
		{"exactly at the boundary", tailStart - 1, size, tail, false},
		{"far from the tail", 0, size, tail, false},
		{"the whole file is the tail", 0, tail, tail, true},
		{"an unknown size serves nothing", 0, 0, tail, false},
		{"an unknown tail window serves nothing", 0, size, 0, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ShouldServeTailFromSSD(tc.off, tc.size, tc.tail); got != tc.want {
				t.Errorf("ShouldServeTailFromSSD(%d, %d, %d) = %v, want %v",
					tc.off, tc.size, tc.tail, got, tc.want)
			}
		})
	}
}
