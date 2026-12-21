package config

import (
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"strata/internal/policy"
)

// DailyJobConfig: task that can run on specific days of the week.
// DaysOfWeek uses JS convention: 0=Sunday … 6=Saturday.
type DailyJobConfig struct {
	Enabled    bool  `json:"enabled"`
	DaysOfWeek []int `json:"days_of_week"` // 0=Sun, 1=Mon, …, 6=Sat
	Hour       int   `json:"hour"`
	Minute     int   `json:"minute"`
}

type WatchlistSyncConfig struct {
	Enabled       bool `json:"enabled"`
	IntervalHours int  `json:"interval_hours"` // 1,2,3,4,6,8,12,24
}

type SchedulerConfig struct {
	Enabled       bool                `json:"enabled"`
	MoviesSync    DailyJobConfig      `json:"movies_sync"`
	TVSync        DailyJobConfig      `json:"tv_sync"`
	WatchlistSync WatchlistSyncConfig `json:"watchlist_sync"`
}

// MovieWeights holds the scoring weights and size gates used by the movie engine.
type MovieWeights struct {
	Res4K                int `json:"res_4k"`
	Res1080p             int `json:"res_1080p"`
	HDR                  int `json:"hdr"`
	DolbyVision          int `json:"dolby_vision"`
	Atmos                int `json:"atmos"`
	Audio51              int `json:"audio_5_1"`
	StereoPenalty        int `json:"stereo_penalty"`
	Remux                int `json:"remux"`
	PreferredLanguage    int `json:"preferred_language"`
	UnknownSize4KPenalty int `json:"unknown_size_4k_penalty"`
	SeederCap            int `json:"seeder_cap"`
	MinSeeders           int `json:"min_seeders"`
	Min4KGB              int `json:"min_4k_gb"`
	Max4KGB              int `json:"max_4k_gb"`
	Min1080pGB           int `json:"min_1080p_gb"`
	Max1080pGB           int `json:"max_1080p_gb"`
}

// TVWeights holds the scoring weights and gates used by the TV engine.
type TVWeights struct {
	Res4K             int `json:"res_4k"`
	Res1080p          int `json:"res_1080p"`
	HDR               int `json:"hdr"`
	DolbyVision       int `json:"dolby_vision"`
	Atmos             int `json:"atmos"`
	Audio51           int `json:"audio_5_1"`
	PreferredLanguage int `json:"preferred_language"`
	Fullpack          int `json:"fullpack"`
	SeederTier100     int `json:"seeder_tier_100"`
	SeederTier50      int `json:"seeder_tier_50"`
	SeederTier20      int `json:"seeder_tier_20"`
	MinSeeders        int `json:"min_seeders"`
	MinSeeders4K      int `json:"min_seeders_4k"`
	SeasonSkipScore   int `json:"season_skip_score"`
}

// QualityScoringConfig carries optional per-profile overrides.
type QualityScoringConfig struct {
	Movies *MovieWeights `json:"movies,omitempty"`
	TV     *TVWeights    `json:"tv,omitempty"`
}

// DefaultMovieWeights returns the shipped movie scoring profile.
func DefaultMovieWeights() MovieWeights {
	return MovieWeights{
		Res4K: 1000, Res1080p: 200, HDR: 60, DolbyVision: 100,
		Atmos: 50, Audio51: 25, StereoPenalty: -50, Remux: 30,
		PreferredLanguage: 60, UnknownSize4KPenalty: -5,
		SeederCap: 50, MinSeeders: 15,
		Min4KGB: 10, Max4KGB: 40, Min1080pGB: 4, Max1080pGB: 20,
	}
}

// DefaultTVWeights returns the shipped TV scoring profile.
func DefaultTVWeights() TVWeights {
	return TVWeights{
		Res4K: 1000, Res1080p: 200, HDR: 100, DolbyVision: 150, Atmos: 50, Audio51: 25,
		PreferredLanguage: 40, Fullpack: 500,
		SeederTier100: 100, SeederTier50: 50, SeederTier20: 10, MinSeeders: 5,
		MinSeeders4K: 5, SeasonSkipScore: 1000,
	}
}

// MovieWeights resolves the profile to use: the configured one when present, defaults otherwise.
func (q QualityScoringConfig) MovieWeights() MovieWeights {
	if q.Movies == nil {
		return DefaultMovieWeights()
	}
	return *q.Movies
}

// TVWeights resolves the TV profile the same way.
func (q QualityScoringConfig) TVWeights() TVWeights {
	if q.TV == nil {
		return DefaultTVWeights()
	}
	return *q.TV
}

// LanguageConfig controls preferred/excluded audio-language matching used
// by the Movie and TV sync engines when scoring and filtering torrents.
type LanguageConfig struct {
	PreferredTerms []string `json:"preferred_terms"`
	PreferredFlags []string `json:"preferred_flags"`
	ExcludedFlags  []string `json:"excluded_flags"`
}

// ---------------------------------------------------------------------------
// Domain-specific configuration groups
// ---------------------------------------------------------------------------

// StorageConfig holds physical and virtual mount paths.
type StorageConfig struct {
	PhysicalSourcePath string `json:"physical_source_path"` // Real MKV dir (e.g. /mnt/mkv-real)
	FuseMountPath      string `json:"fuse_mount_path"`      // FUSE virtual mount (e.g. /mnt/mkv-virtual)
}

// FUSEConfig holds filesystem-level timeout and inflight parameters.
type FUSEConfig struct {
	BlockSizeBytes         int     `json:"block_size_bytes"`
	AttrTimeoutSeconds     float64 `json:"attr_timeout_seconds"`
	EntryTimeoutSeconds    float64 `json:"entry_timeout_seconds"`
	NegativeTimeoutSeconds float64 `json:"negative_timeout_seconds"`
	MaxInflightMB          int64   `json:"max_inflight_mb"`
}

// CacheConfig holds memory, read-ahead and threshold tuning.
type CacheConfig struct {
	MetadataSizeMB       int64 `json:"metadata_size_mb"`
	StreamingRAMBudgetMB int64 `json:"streaming_ram_budget_mb,omitempty"`
	RewindProtectionPct  int   `json:"rewind_protection_pct,omitempty"`
	ReadAheadBudgetMB    int64 `json:"read_ahead_budget_mb,omitempty"`
	MaxEntries           int   `json:"max_entries"`
	CleanupIntervalMin   int   `json:"cleanup_interval_min"`

	// TailProbeZone bounds the region at the end of a file treated as a
	// metadata probe zone (MKV cues / seek index). Reads inside it do not count
	// as playback progress unless confirmed as sequential tail playback.
	TailProbeZonePct   int `json:"tail_probe_zone_pct,omitempty"`
	TailProbeZoneMinMB int `json:"tail_probe_zone_min_mb,omitempty"`
	TailProbeZoneMaxMB int `json:"tail_probe_zone_max_mb,omitempty"`

	// PumpConcurrency limits concurrent background streaming pumps. It is
	// clamped to [1, 8] and to what the USMA budget can hold (see
	// ClampPumpConcurrency), keeping pump memory separate from
	// resilience.master_concurrency_limit.
	PumpConcurrency int `json:"pump_concurrency,omitempty"`
}

// WarmupConfig controls SSD warmup cache allocation.
type WarmupConfig struct {
	UseDisk bool   `json:"use_disk"`
	Path    string `json:"path"`
	QuotaGB int64  `json:"quota_gb"`
}

// SwarmConfig holds user-configurable settings for the embedded Swarm BitTorrent engine.
type SwarmConfig struct {
	ConnectionsLimit         int  `json:"connections_limit"`
	DownloadRateLimit        int  `json:"download_rate_limit"`
	UploadRateLimit          int  `json:"upload_rate_limit"`
	TorrentDisconnectTimeout int  `json:"torrent_disconnect_timeout"`
	PeersListenPort          int  `json:"peers_listen_port"`
	RetrackersMode           int  `json:"retrackers_mode"`
	EnableIPv6               bool `json:"enable_ipv6"`
	DisableDHT               bool `json:"disable_dht"`
	DisablePEX               bool `json:"disable_pex"`
	DisableTCP               bool `json:"disable_tcp"`
	DisableUTP               bool `json:"disable_utp"`
	DisableUpload            bool `json:"disable_upload"`
	ForceEncrypt             bool `json:"force_encrypt"`
	ResponsiveMode           bool `json:"responsive_mode"`
	AdaptiveShield           bool `json:"adaptive_shield"`
}

// DefaultSwarmConfig returns the default configuration for the embedded Swarm engine.
func DefaultSwarmConfig() SwarmConfig {
	return SwarmConfig{
		ConnectionsLimit:         25,
		DownloadRateLimit:        0,
		UploadRateLimit:          0,
		TorrentDisconnectTimeout: 30,
		PeersListenPort:          0,
		RetrackersMode:           1,
		EnableIPv6:               true,
		DisableDHT:               false,
		DisablePEX:               false,
		DisableTCP:               false,
		DisableUTP:               true,
		DisableUpload:            false,
		ForceEncrypt:             false,
		ResponsiveMode:           true,
		AdaptiveShield:           true,
	}
}

// ResilienceConfig controls HTTP concurrency and retry policies.
type ResilienceConfig struct {
	MasterConcurrencyLimit int `json:"master_concurrency_limit"`
	MaxRetries             int `json:"max_retries"`
	RetryDelayMS           int `json:"retry_delay_ms"`
}

// NetworkConfig holds ports and external gateway addresses.
type NetworkConfig struct {
	MetricsPort int    `json:"metrics_port"`
	ProxyURL    string `json:"proxy_url,omitempty"`
}

// BlocklistConfig holds peer blocklist filters and URLs.
type BlocklistConfig struct {
	Enabled bool   `json:"enabled"`
	URL     string `json:"url"`
	Filter  string `json:"filter"`
}

// MediaServerLibraries identifies target section IDs for library scans.
type MediaServerLibraries struct {
	Movies int `json:"movies"`
	TV     int `json:"tv"`
}

// MediaServerConfig holds unified media server connection settings (Plex or Jellyfin).
type MediaServerConfig struct {
	Type      string               `json:"type"` // "plex" | "jellyfin" | "none"
	URL       string               `json:"url"`
	Token     string               `json:"token"`
	Libraries MediaServerLibraries `json:"libraries"`
}

// TorrentioConfig holds configuration for the Torrentio stream provider.
type TorrentioConfig struct {
	Enabled  bool   `json:"enabled"`
	URL      string `json:"url"`
	Settings string `json:"settings"`
}

type ProwlarrConfig struct {
	Enabled    bool   `json:"enabled"`
	APIKey     string `json:"api_key"`
	IndexerIDS string `json:"indexer_ids"`
	URL        string `json:"url"`
}

type SeerrConfig struct {
	Enabled bool   `json:"enabled"`
	APIKey  string `json:"api_key"`
	URL     string `json:"url"`
}

// TMDBConfig holds API credentials for TheMovieDatabase.
type TMDBConfig struct {
	APIKey string `json:"api_key"`
}

// DiscoveryConfig holds sync discovery toggles.
type DiscoveryConfig struct {
	Movies bool `json:"movies"`
	TV     bool `json:"tv"`
}

// UpgradeConfig holds sync upgrade toggles.
type UpgradeConfig struct {
	Movies bool `json:"movies"`
	TV     bool `json:"tv"`
}

// Config holds all configurable parameters for Strata.
// It strictly maps to the canonical config.json.example schema.
type Config struct {
	// --- Internal / Derived Fields ---
	ConfigPath string `json:"-"`
	LogDir     string `json:"-"`
	RootPath   string `json:"-"`

	LogLevel string `json:"log_level"`

	// --- Domain Sub-Configs ---
	Storage              StorageConfig        `json:"storage"`
	Network              NetworkConfig        `json:"network"`
	MediaServer          MediaServerConfig    `json:"media_server"`
	Torrentio            TorrentioConfig      `json:"torrentio"`
	Prowlarr             ProwlarrConfig       `json:"prowlarr"`
	Seerr                SeerrConfig          `json:"seerr"`
	TMDB                 TMDBConfig           `json:"tmdb"`
	Discovery            DiscoveryConfig      `json:"discovery"`
	Upgrade              UpgradeConfig        `json:"upgrade"`
	Scheduler            SchedulerConfig      `json:"scheduler"`
	Language             LanguageConfig       `json:"language"`
	QualityScoringConfig QualityScoringConfig `json:"quality_scoring"`
	Blocklist            BlocklistConfig      `json:"blocklist"`
	FUSE                 FUSEConfig           `json:"fuse"`
	Cache                CacheConfig          `json:"cache"`
	Warmup               WarmupConfig         `json:"warmup"`
	Resilience           ResilienceConfig     `json:"resilience"`
	Swarm                SwarmConfig          `json:"swarm"`

	// --- Derived / Internal Runtime Fields ---
	// Every field below is computed by finalize() from the canonical schema
	// above. A field that is written but never read does not belong here.
	ReadAheadBudget     int64  `json:"-"`
	MetadataCacheSize   int64  `json:"-"`
	ReadAheadBase       int64  `json:"-"`
	SequentialTolerance int64  `json:"-"`
	MaxConnsPerHost     int    `json:"-"`
	ConcurrencyLimit    int    `json:"-"`
	UID                 uint32 `json:"-"`
	GID                 uint32 `json:"-"`
}

// Save persists the current configuration to config.json atomically.
func (c *Config) Save() error {
	if c.ConfigPath == "" {
		if _, err := os.Stat("/config"); err == nil {
			c.ConfigPath = "/config/config.json"
		} else {
			c.ConfigPath = "config.json"
		}
	}
	dir := filepath.Dir(c.ConfigPath)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return err
		}
	}
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	tmpFile, err := os.CreateTemp(dir, ".config-*.json.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmpFile.Name()
	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Chmod(tmpPath, 0644); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return os.Rename(tmpPath, c.ConfigPath)
}

// DefaultBlockListURL is the list the filter below is written for.
const DefaultBlockListURL = "https://list.iblocklist.com/?list=ydxerpxkpcfqjaybcssw&fileformat=p2p&archiveformat=gz"

// DefaultBlockListFilter keeps only the anti-P2P section of a published blocklist.
const DefaultBlockListFilter = `(?i)\bap2p\b|anti-?p2p`

// LoadConfig loads configuration from config.json with environment variable overrides and defaults.
func LoadConfig(customPath ...string) Config {
	cfg := Config{
		LogLevel: "INFO",

		Storage: StorageConfig{
			PhysicalSourcePath: "/mnt/swarm",
			FuseMountPath:      "/mnt/swarm-go",
		},
		Network: NetworkConfig{
			MetricsPort: 9080,
			ProxyURL:    "",
		},
		MediaServer: MediaServerConfig{
			Type: "plex",
		},
		Torrentio: TorrentioConfig{
			Enabled:  true,
			URL:      "https://torrentio.strem.fun",
			Settings: "sort=qualitysize|qualityfilter=480p,720p,scr,cam",
		},
		Discovery: DiscoveryConfig{
			Movies: true,
			TV:     false,
		},
		Upgrade: UpgradeConfig{
			Movies: true,
			TV:     true,
		},
		Blocklist: BlocklistConfig{
			Enabled: false,
			URL:     DefaultBlockListURL,
			Filter:  DefaultBlockListFilter,
		},
		FUSE: FUSEConfig{
			BlockSizeBytes:         1048576,
			AttrTimeoutSeconds:     1.0,
			EntryTimeoutSeconds:    1.0,
			NegativeTimeoutSeconds: 0.0,
			MaxInflightMB:          0,
		},
		Cache: CacheConfig{
			MetadataSizeMB:       50,
			StreamingRAMBudgetMB: 512,
			RewindProtectionPct:  15,
			ReadAheadBudgetMB:    320,
			MaxEntries:           10000,
			CleanupIntervalMin:   5,
			TailProbeZonePct:     5,
			TailProbeZoneMinMB:   64,
			TailProbeZoneMaxMB:   2048,
			PumpConcurrency:      policy.DefaultPumpConcurrency,
		},
		Warmup: WarmupConfig{
			UseDisk: false,
			Path:    "",
			QuotaGB: 15,
		},
		Resilience: ResilienceConfig{
			MasterConcurrencyLimit: 25,
			MaxRetries:             6,
			RetryDelayMS:           500,
		},
		Swarm: DefaultSwarmConfig(),

		Language: LanguageConfig{
			PreferredTerms: []string{"ita", "multi", "dual"},
			PreferredFlags: []string{"IT"},
			ExcludedFlags: []string{
				"ES", "FR", "DE", "RU", "CN", "JP", "KR", "TH", "PT", "BR",
				"UA", "PL", "NL", "TR", "SA", "IN", "CZ", "HU", "RO",
			},
		},

		Scheduler: SchedulerConfig{
			Enabled:       false,
			MoviesSync:    DailyJobConfig{Enabled: true, DaysOfWeek: []int{1, 4}, Hour: 3, Minute: 0},
			TVSync:        DailyJobConfig{Enabled: true, DaysOfWeek: []int{3, 5}, Hour: 4, Minute: 0},
			WatchlistSync: WatchlistSyncConfig{Enabled: true, IntervalHours: 1},
		},

		// Internal defaults
		ReadAheadBase:       16 * 1024 * 1024,
		SequentialTolerance: 512 * 1024,
		UID:                 1000,
		GID:                 1000,
	}

	// 2. Resolve Config Path
	if len(customPath) > 0 && customPath[0] != "" {
		cfg.ConfigPath = customPath[0]
	} else if p := os.Getenv("CONFIG_PATH"); p != "" {
		cfg.ConfigPath = p
	} else if _, err := os.Stat("/config/config.json"); err == nil {
		cfg.ConfigPath = "/config/config.json"
	} else if _, err := os.Stat("config.json"); err == nil {
		cfg.ConfigPath = "config.json"
	} else {
		exe, err := os.Executable()
		if err == nil {
			candidate := filepath.Join(filepath.Dir(exe), "config.json")
			if _, err := os.Stat(candidate); err == nil {
				cfg.ConfigPath = candidate
			} else {
				cfg.ConfigPath = "config.json"
			}
		} else {
			cfg.ConfigPath = "config.json"
		}
	}

	// 3. Try to load JSON
	if data, err := os.ReadFile(cfg.ConfigPath); err == nil {
		cleanData := stripJSONComments(data)
		if err := json.Unmarshal(cleanData, &cfg); err != nil {
			log.Printf("[Config] WARNING: Failed to parse %s: %v", cfg.ConfigPath, err)
		} else {
			log.Printf("[Config] Loaded settings from %s", cfg.ConfigPath)
		}
	}

	// 4. Override from environment (Highest Priority)
	cfg.applyEnvOverrides()

	// 5. Finalize and map derived fields
	cfg.finalize()

	if cfg.LogDir == "" {
		cfg.LogDir = filepath.Join(filepath.Dir(cfg.ConfigPath), "logs")
	}

	return cfg
}

// stripJSONComments removes // comments from JSON data and preserves valid syntax.
func stripJSONComments(data []byte) []byte {
	lines := strings.Split(string(data), "\n")
	var result []string
	for _, line := range lines {
		idx := strings.Index(line, "//")
		if idx != -1 {
			if idx > 0 && line[idx-1] == ':' {
				secondIdx := strings.Index(line[idx+2:], "//")
				if secondIdx != -1 {
					line = line[:idx+2+secondIdx]
				}
			} else {
				line = line[:idx]
			}
		}
		trimmed := strings.TrimSpace(line)
		if trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return []byte(strings.Join(result, " "))
}

func (c *Config) applyEnvOverrides() {
	if v := os.Getenv("CONCURRENCY"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			c.Resilience.MasterConcurrencyLimit = n
		}
	}
	if v := os.Getenv("STREAMING_RAM_BUDGET"); v != "" {
		if size, err := parseBytes(v); err == nil {
			c.Cache.StreamingRAMBudgetMB = size / (1024 * 1024)
		}
	}
	if v := os.Getenv("REWIND_PROTECTION_PCT"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 5 && n <= 25 {
			c.Cache.RewindProtectionPct = n
		}
	}
	if v := os.Getenv("READ_AHEAD_BUDGET"); v != "" {
		if size, err := parseBytes(v); err == nil {
			c.Cache.ReadAheadBudgetMB = size / (1024 * 1024)
		}
	}
	if v := firstEnv("PROXY_URL"); v != "" {
		c.Network.ProxyURL = v
	}
	if v := os.Getenv("LOG_DIR"); v != "" {
		c.LogDir = v
	}
	if v := firstEnv("MEDIA_SERVER_URL", "PLEX_URL"); v != "" {
		c.MediaServer.URL = v
	}
	if v := firstEnv("MEDIA_SERVER_TOKEN", "PLEX_TOKEN"); v != "" {
		c.MediaServer.Token = v
	}
	if v := os.Getenv("LOG_LEVEL"); v != "" {
		c.LogLevel = v
	}
	if v := os.Getenv("UID"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 32); err == nil {
			c.UID = uint32(n)
		}
	}
	if v := os.Getenv("GID"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 32); err == nil {
			c.GID = uint32(n)
		}
	}
}

func firstEnv(keys ...string) string {
	for _, key := range keys {
		if value := os.Getenv(key); value != "" {
			return value
		}
	}
	return ""
}

func (c *Config) finalize() {
	if c.LogLevel == "" {
		c.LogLevel = "INFO"
	}

	if c.Resilience.MasterConcurrencyLimit < 1 {
		c.Resilience.MasterConcurrencyLimit = 1
	}

	c.ConcurrencyLimit = c.Resilience.MasterConcurrencyLimit
	c.MaxConnsPerHost = c.Resilience.MasterConcurrencyLimit

	if c.Cache.StreamingRAMBudgetMB <= 0 {
		if c.Cache.ReadAheadBudgetMB > 0 {
			c.Cache.StreamingRAMBudgetMB = c.Cache.ReadAheadBudgetMB * 2
		} else {
			c.Cache.StreamingRAMBudgetMB = 512
		}
	}
	if c.Cache.RewindProtectionPct <= 0 {
		c.Cache.RewindProtectionPct = 15
	}
	if c.Cache.TailProbeZonePct <= 0 {
		c.Cache.TailProbeZonePct = 5
	}
	if c.Cache.TailProbeZoneMinMB <= 0 {
		c.Cache.TailProbeZoneMinMB = 64
	}
	if c.Cache.TailProbeZoneMaxMB <= 0 {
		c.Cache.TailProbeZoneMaxMB = 2048
	}
	if c.Cache.TailProbeZoneMaxMB < c.Cache.TailProbeZoneMinMB {
		c.Cache.TailProbeZoneMaxMB = c.Cache.TailProbeZoneMinMB
	}

	profile := policy.CalculateMemoryProfile(c.Cache.StreamingRAMBudgetMB, c.Cache.RewindProtectionPct)
	c.Cache.RewindProtectionPct = profile.RewindProtectionPct
	c.Cache.ReadAheadBudgetMB = profile.FuseBudgetMB
	c.ReadAheadBudget = profile.FuseBudgetMB * 1024 * 1024
	if c.ReadAheadBudget < 10*1024*1024 {
		c.ReadAheadBudget = 10 * 1024 * 1024 // Min 10MB
	}
	if c.ReadAheadBudget < c.ReadAheadBase {
		c.ReadAheadBudget = c.ReadAheadBase
	}

	// The number of concurrent pumps: the configured value, bounded by the hard
	// cap and by what the memory budget can carry (see ClampPumpConcurrency).
	c.Cache.PumpConcurrency = policy.ClampPumpConcurrency(c.Cache.PumpConcurrency, profile, c.ReadAheadBase/(1024*1024))

	if c.FUSE.MaxInflightMB < 0 {
		c.FUSE.MaxInflightMB = 0
	} else if c.FUSE.MaxInflightMB > 0 && c.FUSE.MaxInflightMB < 16 {
		c.FUSE.MaxInflightMB = 16
	}

	c.MetadataCacheSize = c.Cache.MetadataSizeMB * 1024 * 1024
	if c.MetadataCacheSize < 1*1024*1024 {
		c.MetadataCacheSize = 1 * 1024 * 1024 // Min 1MB
	}

	if c.Warmup.QuotaGB <= 0 {
		c.Warmup.QuotaGB = 15
	}

	if c.Swarm.ConnectionsLimit <= 0 {
		c.Swarm.ConnectionsLimit = 25
	}
	if c.Swarm.TorrentDisconnectTimeout <= 0 {
		c.Swarm.TorrentDisconnectTimeout = 30
	}
	if c.Swarm.RetrackersMode < 0 || c.Swarm.RetrackersMode > 3 {
		c.Swarm.RetrackersMode = 1
	}
}

// parseBytes parses byte size strings like "80MB", "128KB", "1GB".
func parseBytes(s string) (int64, error) {
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n, nil
	}
	multipliers := map[string]int64{
		"KB": 1024, "MB": 1024 * 1024, "GB": 1024 * 1024 * 1024,
		"K": 1024, "M": 1024 * 1024, "G": 1024 * 1024 * 1024,
	}
	for suffix, mult := range multipliers {
		if len(s) > len(suffix) && s[len(s)-len(suffix):] == suffix {
			numPart := s[:len(s)-len(suffix)]
			if n, err := strconv.ParseInt(numPart, 10, 64); err == nil {
				return n * mult, nil
			}
		}
	}
	return 0, strconv.ErrSyntax
}

// LogConfig logs the active configuration.
func (c *Config) LogConfig(logger *log.Logger) {
	logger.Printf("=== Configuration ===")
	logger.Printf("Source: %s", c.ConfigPath)
	logger.Printf("MasterConcurrencyLimit: %d", c.Resilience.MasterConcurrencyLimit)
	logger.Printf("Streaming RAM Budget: %d MB (Rewind Guard: %d%%)", c.Cache.StreamingRAMBudgetMB, c.Cache.RewindProtectionPct)
	logger.Printf("ReadAheadBudget: %d MB", c.Cache.ReadAheadBudgetMB)
	logger.Printf("FUSE Block Size: %d", c.FUSE.BlockSizeBytes)
	logger.Printf("LogLevel: %s", c.LogLevel)
	logger.Printf("MediaServer: Type=%s URL=%s", c.MediaServer.Type, c.MediaServer.URL)
	logger.Printf("Torrentio: Enabled=%t URL=%s", c.Torrentio.Enabled, c.Torrentio.URL)
	logger.Printf("Prowlarr: Enabled=%t URL=%s", c.Prowlarr.Enabled, c.Prowlarr.URL)
	logger.Printf("FUSE Timeouts (Attr/Entry/Neg): %.1f/%.1f/%.1f", c.FUSE.AttrTimeoutSeconds, c.FUSE.EntryTimeoutSeconds, c.FUSE.NegativeTimeoutSeconds)
	if c.FUSE.MaxInflightMB > 0 {
		logger.Printf("FUSE MaxInflightRequestBytes: %d MB", c.FUSE.MaxInflightMB)
	} else {
		logger.Printf("FUSE MaxInflightRequestBytes: unlimited")
	}
	logger.Printf("HTTP Retries: %d, Delay: %dms", c.Resilience.MaxRetries, c.Resilience.RetryDelayMS)
	logger.Printf("Cache Management: Cleanup=%dm, MaxEntries=%d", c.Cache.CleanupIntervalMin, c.Cache.MaxEntries)
	logger.Printf("Network: MetricsPort=%d", c.Network.MetricsPort)
	logger.Printf("=====================")
}
