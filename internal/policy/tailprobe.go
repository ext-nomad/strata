package policy

// TailPlaybackConfirmBytes is the sequential byte span in the tail zone required
// to confirm active playback rather than an isolated metadata probe.
const TailPlaybackConfirmBytes = int64(512 << 10)

// TailProbeConfig describes the bounds of the tail metadata probe zone.
type TailProbeConfig struct {
	// Pct is the zone size as a percentage of the file size.
	Pct int `json:"tail_probe_zone_pct"`
	// MinMB is the lower clamp of the zone size, in megabytes.
	MinMB int `json:"tail_probe_zone_min_mb"`
	// MaxMB is the upper clamp of the zone size, in megabytes.
	MaxMB int `json:"tail_probe_zone_max_mb"`
}

// DefaultTailProbeConfig is the v1.0.0 rule: 5%, clamped to [64MB, 2GB].
var DefaultTailProbeConfig = TailProbeConfig{Pct: 5, MinMB: 64, MaxMB: 2048}

// Normalized returns a copy of c with non-positive values replaced by defaults
// and MaxMB >= MinMB enforced.
func (c TailProbeConfig) Normalized() TailProbeConfig {
	if c.Pct <= 0 {
		c.Pct = DefaultTailProbeConfig.Pct
	}
	if c.MinMB <= 0 {
		c.MinMB = DefaultTailProbeConfig.MinMB
	}
	if c.MaxMB <= 0 {
		c.MaxMB = DefaultTailProbeConfig.MaxMB
	}
	if c.MaxMB < c.MinMB {
		c.MaxMB = c.MinMB
	}
	return c
}

// Zone returns the size of the tail metadata probe zone of a file of the
// given size: Pct% of the file, clamped to [MinMB, MaxMB] and never larger than the
// file itself. For smaller files, the MinMB floor is dynamically capped so that
// the probe zone does not swallow a disproportionate share of the file.
func (c TailProbeConfig) Zone(size int64) int64 {
	if size <= 0 {
		return 0
	}
	c = c.Normalized()
	zone := size * int64(c.Pct) / 100
	minB := int64(c.MinMB) * 1024 * 1024
	maxB := int64(c.MaxMB) * 1024 * 1024
	if zone < minB {
		zone = minB
	}
	if zone > maxB {
		zone = maxB
	}
	// Cap the tail probe zone so it never swallows more than 25% of small files
	// or more than 32 MB on normal media files unless explicitly configured smaller.
	maxCap := size * 25 / 100
	const oneMB = 1024 * 1024
	const maxPracticalTailZone = 32 * 1024 * 1024
	if maxCap < oneMB {
		maxCap = oneMB
	}
	if maxCap > maxPracticalTailZone {
		maxCap = maxPracticalTailZone
	}
	if zone > maxCap {
		zone = maxCap
	}
	if zone > size {
		zone = size
	}
	return zone
}

// IsTailProbe reports whether a read at off falls inside the tail metadata probe zone.
func (c TailProbeConfig) IsTailProbe(off, size int64) bool {
	if size <= 0 {
		return false
	}
	zone := c.Zone(size)
	if zone <= 0 {
		return false
	}
	return off >= size-zone
}

// StartupZone returns the extended tail probe zone used before playback is
// established for a path: Pct% of the file clamped to [MinMB, MaxMB] and
// capped at 25% of smaller files (with a 1 MB floor) and the file size.
func (c TailProbeConfig) StartupZone(size int64) int64 {
	if size <= 0 {
		return 0
	}
	c = c.Normalized()
	zone := size * int64(c.Pct) / 100
	minB := int64(c.MinMB) * 1024 * 1024
	maxB := int64(c.MaxMB) * 1024 * 1024
	if zone < minB {
		zone = minB
	}
	if zone > maxB {
		zone = maxB
	}
	maxCap := size * 25 / 100
	const oneMB = 1024 * 1024
	if maxCap < oneMB {
		maxCap = oneMB
	}
	if zone > maxCap {
		zone = maxCap
	}
	if zone > size {
		zone = size
	}
	return zone
}

// IsStartupTailProbe reports whether a read at off falls inside the extended
// startup tail probe zone.
func (c TailProbeConfig) IsStartupTailProbe(off, size int64) bool {
	if size <= 0 {
		return false
	}
	zone := c.StartupZone(size)
	if zone <= 0 {
		return false
	}
	return off >= size-zone
}

// TailProbeZone returns the size of the tail metadata probe zone using DefaultTailProbeConfig.
func TailProbeZone(size int64) int64 {
	return DefaultTailProbeConfig.Zone(size)
}

// StartupTailProbeZone returns the extended startup tail probe zone using DefaultTailProbeConfig.
func StartupTailProbeZone(size int64) int64 {
	return DefaultTailProbeConfig.StartupZone(size)
}

// IsTailProbe reports whether a read at off falls inside the default tail metadata probe zone.
func IsTailProbe(off, size int64) bool {
	return DefaultTailProbeConfig.IsTailProbe(off, size)
}

// IsStartupTailProbe reports whether a read at off falls inside the default
// extended startup tail probe zone.
func IsStartupTailProbe(off, size int64) bool {
	return DefaultTailProbeConfig.IsStartupTailProbe(off, size)
}

// ShouldServeTailFromSSD reports whether a read at off can be served from the tail warmup file.
func ShouldServeTailFromSSD(off, size, tailWarmupSize int64) bool {
	if size <= 0 || tailWarmupSize <= 0 {
		return false
	}
	tailStart := size - tailWarmupSize
	if tailStart < 0 {
		tailStart = 0
	}
	return off >= tailStart
}
