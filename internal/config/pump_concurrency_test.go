package config

import (
	"testing"

	"strata/internal/policy"
)

// TestFinalize_ClampsPumpConcurrency covers the wiring: the configuration layer
// applies the rule to the loaded config.
func TestFinalize_ClampsPumpConcurrency(t *testing.T) {
	cfg := LoadConfig(t.TempDir() + "/missing.json")
	if cfg.Cache.PumpConcurrency != policy.DefaultPumpConcurrency {
		t.Fatalf("expected the default concurrency %d, got %d", policy.DefaultPumpConcurrency, cfg.Cache.PumpConcurrency)
	}

	cfg.Cache.PumpConcurrency = 100
	cfg.finalize()
	if cfg.Cache.PumpConcurrency > policy.MaxPumpConcurrency {
		t.Fatalf("expected the concurrency to be capped at %d, got %d", policy.MaxPumpConcurrency, cfg.Cache.PumpConcurrency)
	}
}
