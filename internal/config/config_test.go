package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestConfigJSONExampleFile(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "config.json.example"))
	if err != nil {
		t.Fatalf("failed to read config.json.example: %v", err)
	}

	var cfg Config
	cleanData := stripJSONComments(data)
	if err := json.Unmarshal(cleanData, &cfg); err != nil {
		t.Fatalf("failed to unmarshal config.json.example: %v", err)
	}

	cfg.finalize()

	if cfg.Storage.PhysicalSourcePath != "/mnt/mkv-real" {
		t.Errorf("expected Storage.PhysicalSourcePath '/mnt/mkv-real', got %q", cfg.Storage.PhysicalSourcePath)
	}
	if cfg.Storage.FuseMountPath != "/mnt/mkv-virtual" {
		t.Errorf("expected Storage.FuseMountPath '/mnt/mkv-virtual', got %q", cfg.Storage.FuseMountPath)
	}
	if cfg.Network.MetricsPort != 9080 {
		t.Errorf("expected Network.MetricsPort 9080, got %d", cfg.Network.MetricsPort)
	}
	if cfg.MediaServer.Type != "plex" {
		t.Errorf("expected MediaServer.Type 'plex', got %q", cfg.MediaServer.Type)
	}
	if cfg.MediaServer.URL != "http://127.0.0.1:32400" {
		t.Errorf("expected MediaServer.URL 'http://127.0.0.1:32400', got %q", cfg.MediaServer.URL)
	}
	if !cfg.Torrentio.Enabled || cfg.Torrentio.URL != "https://torrentio.strem.fun" {
		t.Errorf("expected Torrentio enabled and valid URL, got %+v", cfg.Torrentio)
	}
	if !cfg.Discovery.Movies || cfg.Discovery.TV {
		t.Errorf("expected Discovery.Movies=true, Discovery.TV=false, got %+v", cfg.Discovery)
	}
	if !cfg.Upgrade.Movies || !cfg.Upgrade.TV {
		t.Errorf("expected Upgrade.Movies=true, Upgrade.TV=true, got %+v", cfg.Upgrade)
	}
	if cfg.Resilience.MasterConcurrencyLimit != 25 {
		t.Errorf("expected MasterConcurrencyLimit 25, got %d", cfg.Resilience.MasterConcurrencyLimit)
	}
	if cfg.Cache.StreamingRAMBudgetMB != 512 {
		t.Errorf("expected StreamingRAMBudgetMB 512, got %d", cfg.Cache.StreamingRAMBudgetMB)
	}
	if cfg.Cache.RewindProtectionPct != 15 {
		t.Errorf("expected RewindProtectionPct 15, got %d", cfg.Cache.RewindProtectionPct)
	}
	if cfg.Cache.ReadAheadBudgetMB != 384 {
		t.Errorf("expected ReadAheadBudgetMB 384, got %d", cfg.Cache.ReadAheadBudgetMB)
	}
	if cfg.Warmup.UseDisk {
		t.Errorf("expected Warmup.UseDisk=false, got true")
	}
	if cfg.Warmup.Path != "" {
		t.Errorf("expected Warmup.Path '', got %q", cfg.Warmup.Path)
	}
	if cfg.Warmup.QuotaGB != 15 {
		t.Errorf("expected Warmup.QuotaGB 15, got %d", cfg.Warmup.QuotaGB)
	}
}

func TestMarshalJSON_CleanCanonicalSchema(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "config.json.example"))
	if err != nil {
		t.Fatalf("failed to read config.json.example: %v", err)
	}

	var cfg Config
	cleanData := stripJSONComments(data)
	if err := json.Unmarshal(cleanData, &cfg); err != nil {
		t.Fatalf("failed to unmarshal config.json.example: %v", err)
	}

	marshaled, err := json.MarshalIndent(&cfg, "", "  ")
	if err != nil {
		t.Fatalf("failed to marshal cfg: %v", err)
	}

	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(marshaled, &rawMap); err != nil {
		t.Fatalf("failed to unmarshal marshaled result into raw map: %v", err)
	}

	requiredDomainKeys := []string{
		"log_level",
		"storage",
		"network",
		"media_server",
		"torrentio",
		"prowlarr",
		"seerr",
		"tmdb",
		"discovery",
		"upgrade",
		"scheduler",
		"quality_scoring",
		"language",
		"blocklist",
		"fuse",
		"cache",
		"warmup",
		"resilience",
		"swarm",
	}

	for _, k := range requiredDomainKeys {
		if _, exists := rawMap[k]; !exists {
			t.Errorf("required domain key %q missing in marshaled JSON", k)
		}
	}

	var warmupMap map[string]json.RawMessage
	if err := json.Unmarshal(rawMap["warmup"], &warmupMap); err != nil {
		t.Fatalf("failed to unmarshal warmup section: %v", err)
	}
	for _, k := range []string{"use_disk", "path", "quota_gb"} {
		if _, exists := warmupMap[k]; !exists {
			t.Errorf("required warmup key %q missing in marshaled JSON", k)
		}
	}
}

// TestRemovedConfigKeysAreGone checks that removed config keys do not return in
// either the schema or config.json.example:
//   - `preload` section
//   - `resilience.rescue_grace_period_seconds` / `rescue_cooldown_hours`
//   - `warmup.head_size_mb` (fixed by cache warmup constants)
//   - `database` section (consolidated into /state SQLite DB)
//   - `swarm.use_disk` and `swarm.torrents_save_path` (moved to `warmup.use_disk`
//     and `warmup.path`).
func TestRemovedConfigKeysAreGone(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "config.json.example"))
	if err != nil {
		t.Fatalf("failed to read config.json.example: %v", err)
	}

	// 1. The example file must not mention them.
	cleanData := stripJSONComments(data)
	var example map[string]json.RawMessage
	if err := json.Unmarshal(cleanData, &example); err != nil {
		t.Fatalf("failed to unmarshal config.json.example: %v", err)
	}
	if _, exists := example["preload"]; exists {
		t.Error("the removed `preload` section is back in config.json.example")
	}
	if _, exists := example["database"]; exists {
		t.Error("the removed `database` section is back in config.json.example")
	}
	for _, section := range []string{"resilience", "warmup"} {
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(example[section], &raw); err != nil {
			t.Fatalf("failed to unmarshal the %q section: %v", section, err)
		}
		for _, k := range []string{"rescue_grace_period_seconds", "rescue_cooldown_hours", "head_size_mb"} {
			if _, exists := raw[k]; exists {
				t.Errorf("the removed key %q is back in the %q section", k, section)
			}
		}
	}
	{
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(example["swarm"], &raw); err != nil {
			t.Fatalf("failed to unmarshal the \"swarm\" section: %v", err)
		}
		for _, k := range []string{"use_disk", "torrents_save_path"} {
			if _, exists := raw[k]; exists {
				t.Errorf("the removed key %q is back in the \"swarm\" section of config.json.example", k)
			}
		}
	}

	// 2. The schema must not serialise them either.
	var cfg Config
	if err := json.Unmarshal(cleanData, &cfg); err != nil {
		t.Fatalf("failed to unmarshal config.json.example: %v", err)
	}
	marshaled, err := json.MarshalIndent(&cfg, "", "  ")
	if err != nil {
		t.Fatalf("failed to marshal cfg: %v", err)
	}
	var out map[string]json.RawMessage
	if err := json.Unmarshal(marshaled, &out); err != nil {
		t.Fatalf("failed to unmarshal the marshaled result: %v", err)
	}
	if _, exists := out["preload"]; exists {
		t.Error("the removed `preload` section is back in the marshaled config")
	}
	if _, exists := out["database"]; exists {
		t.Error("the removed `database` section is back in the marshaled config")
	}
	for _, section := range []string{"resilience", "warmup"} {
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(out[section], &raw); err != nil {
			t.Fatalf("failed to unmarshal the marshaled %q section: %v", section, err)
		}
		for _, k := range []string{"rescue_grace_period_seconds", "rescue_cooldown_hours", "head_size_mb"} {
			if _, exists := raw[k]; exists {
				t.Errorf("the removed key %q is back in the %q section", k, section)
			}
		}
	}
	{
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(out["swarm"], &raw); err != nil {
			t.Fatalf("failed to unmarshal the marshaled \"swarm\" section: %v", err)
		}
		for _, k := range []string{"use_disk", "torrents_save_path"} {
			if _, exists := raw[k]; exists {
				t.Errorf("the removed key %q is back in the marshaled \"swarm\" section", k)
			}
		}
	}
}

func TestEnvOverrides(t *testing.T) {
	_ = os.Setenv("CONCURRENCY", "42")
	_ = os.Setenv("STREAMING_RAM_BUDGET", "1024MB")
	_ = os.Setenv("REWIND_PROTECTION_PCT", "20")
	_ = os.Setenv("LOG_LEVEL", "DEBUG")
	defer func() {
		_ = os.Unsetenv("CONCURRENCY")
		_ = os.Unsetenv("STREAMING_RAM_BUDGET")
		_ = os.Unsetenv("REWIND_PROTECTION_PCT")
		_ = os.Unsetenv("LOG_LEVEL")
	}()

	cfg := LoadConfig()
	if cfg.Resilience.MasterConcurrencyLimit != 42 {
		t.Errorf("expected MasterConcurrencyLimit 42, got %d", cfg.Resilience.MasterConcurrencyLimit)
	}
	if cfg.Cache.StreamingRAMBudgetMB != 1024 {
		t.Errorf("expected StreamingRAMBudgetMB 1024, got %d", cfg.Cache.StreamingRAMBudgetMB)
	}
	if cfg.Cache.RewindProtectionPct != 20 {
		t.Errorf("expected RewindProtectionPct 20, got %d", cfg.Cache.RewindProtectionPct)
	}
	if cfg.LogLevel != "DEBUG" {
		t.Errorf("expected LogLevel 'DEBUG', got %q", cfg.LogLevel)
	}
}

func TestSaveAndLoad(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "strata-cfg-test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	cfgPath := filepath.Join(tmpDir, "config.json")
	cfg := LoadConfig()
	cfg.ConfigPath = cfgPath
	cfg.Storage.PhysicalSourcePath = "/test/real"
	cfg.Storage.FuseMountPath = "/test/virtual"
	cfg.Cache.StreamingRAMBudgetMB = 768
	cfg.Warmup.UseDisk = true
	cfg.Warmup.Path = "/test/warmup"
	cfg.Warmup.QuotaGB = 30

	if err := cfg.Save(); err != nil {
		t.Fatalf("failed to save config: %v", err)
	}

	_ = os.Setenv("CONFIG_PATH", cfgPath)
	defer os.Unsetenv("CONFIG_PATH")

	loaded := LoadConfig()
	if loaded.Storage.PhysicalSourcePath != "/test/real" {
		t.Errorf("expected PhysicalSourcePath '/test/real', got %q", loaded.Storage.PhysicalSourcePath)
	}
	if loaded.Storage.FuseMountPath != "/test/virtual" {
		t.Errorf("expected FuseMountPath '/test/virtual', got %q", loaded.Storage.FuseMountPath)
	}
	if loaded.Cache.StreamingRAMBudgetMB != 768 {
		t.Errorf("expected StreamingRAMBudgetMB 768, got %d", loaded.Cache.StreamingRAMBudgetMB)
	}
	if !loaded.Warmup.UseDisk {
		t.Errorf("expected Warmup.UseDisk true, got false")
	}
	if loaded.Warmup.Path != "/test/warmup" {
		t.Errorf("expected Warmup.Path '/test/warmup', got %q", loaded.Warmup.Path)
	}
	if loaded.Warmup.QuotaGB != 30 {
		t.Errorf("expected Warmup.QuotaGB 30, got %d", loaded.Warmup.QuotaGB)
	}
}

func TestCustomPathAndLogLevelPersistence(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "strata-nested-test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	nestedPath := filepath.Join(tmpDir, "sub", "dir", "config.json")
	cfg := LoadConfig()
	cfg.ConfigPath = nestedPath
	cfg.LogLevel = "DEBUG"

	if err := cfg.Save(); err != nil {
		t.Fatalf("expected Save() to create nested directories and save, got: %v", err)
	}

	loaded := LoadConfig(nestedPath)
	if loaded.ConfigPath != nestedPath {
		t.Errorf("expected ConfigPath %q, got %q", nestedPath, loaded.ConfigPath)
	}
	if loaded.LogLevel != "DEBUG" {
		t.Errorf("expected LogLevel DEBUG, got %q", loaded.LogLevel)
	}

	// Verify finalize sets default INFO and Warmup.QuotaGB=15 if empty/zero
	cfgEmpty := Config{}
	cfgEmpty.finalize()
	if cfgEmpty.LogLevel != "INFO" {
		t.Errorf("expected LogLevel to default to INFO, got %q", cfgEmpty.LogLevel)
	}
	if cfgEmpty.Warmup.QuotaGB != 15 {
		t.Errorf("expected Warmup.QuotaGB to default to 15, got %d", cfgEmpty.Warmup.QuotaGB)
	}
}
