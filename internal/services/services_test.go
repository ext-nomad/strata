package services

import (
	"testing"
	"time"

	"strata/internal/config"
)

func TestContainerInitialization(t *testing.T) {
	var cfg config.Config
	cfg.TMDB.APIKey = "tmdb-test-key"
	cfg.Torrentio.Enabled = true
	cfg.Torrentio.URL = "https://torrentio.strem.fun"
	cfg.Torrentio.Settings = "sort=qualityfilter"
	cfg.MediaServer.Type = "plex"
	cfg.MediaServer.URL = "http://127.0.0.1:32400"
	cfg.MediaServer.Token = "plex-test-token"
	cfg.Prowlarr = config.ProwlarrConfig{
		Enabled: true,
		URL:     "http://127.0.0.1:9696",
		APIKey:  "prowlarr-key",
	}
	cfg.Seerr = config.SeerrConfig{
		Enabled: true,
		URL:     "http://127.0.0.1:5055",
		APIKey:  "seerr-key",
	}

	container := NewContainer(&cfg, nil, nil)

	if container.GetSwarmClient() == nil {
		t.Fatal("expected swarm client to be initialized")
	}
	if container.GetTMDB() == nil {
		t.Fatal("expected TMDB client to be initialized")
	}
	if container.GetTorrentio() == nil {
		t.Fatal("expected Torrentio client to be initialized")
	}
	if container.GetMediaServer() == nil {
		t.Fatal("expected MediaServer client to be initialized")
	}
	if container.GetProwlarr() == nil {
		t.Fatal("expected Prowlarr client to be initialized")
	}
	if container.GetSeerr() == nil {
		t.Fatal("expected Seerr client to be initialized")
	}
	if container.GetProxy() == nil {
		t.Fatal("expected Proxy to be initialized")
	}
	if container.GetRetryPolicy() == nil {
		t.Fatal("expected Retry to be initialized")
	}
}

func TestContainer_ApplyConfig_HotReload(t *testing.T) {
	var cfg config.Config
	cfg.Network.ProxyURL = "http://127.0.0.1:8080"
	cfg.Resilience.MaxRetries = 4
	cfg.Resilience.RetryDelayMS = 250
	cfg.Prowlarr.Enabled = false
	cfg.Seerr.Enabled = false

	container := NewContainer(&cfg, nil, nil)

	// 1. Initial configuration checks
	if container.GetProxy().ProxyURL() != "http://127.0.0.1:8080" {
		t.Errorf("expected initial ProxyURL 'http://127.0.0.1:8080', got %q", container.GetProxy().ProxyURL())
	}
	maxAttempts, delay := container.GetRetryPolicy().Values()
	if maxAttempts != 4 || delay != 250*time.Millisecond {
		t.Errorf("expected initial retry (4, 250ms), got (%d, %v)", maxAttempts, delay)
	}
	if container.GetProwlarr() != nil {
		t.Errorf("expected Prowlarr to be nil when disabled")
	}
	if container.GetSeerr() != nil {
		t.Errorf("expected Seerr to be nil when disabled")
	}

	// 2. Change ProxyURL and Resilience with RetryDelayMS == 0
	// When RetryDelayMS == 0, retryDelayFromConfig returns -1, which catalog.RetryPolicy translates to default 1s (never 0)
	cfg.Network.ProxyURL = "socks5://127.0.0.1:1080"
	cfg.Resilience.MaxRetries = 2
	cfg.Resilience.RetryDelayMS = 0

	// Enable Prowlarr and Seerr
	cfg.Prowlarr = config.ProwlarrConfig{
		Enabled: true,
		URL:     "http://127.0.0.1:9696",
		APIKey:  "prowlarr-reload-key",
	}
	cfg.Seerr = config.SeerrConfig{
		Enabled: true,
		URL:     "http://127.0.0.1:5055",
		APIKey:  "seerr-reload-key",
	}

	container.ApplyConfig(&cfg)

	// Verify ProxyURL changed
	if container.GetProxy().ProxyURL() != "socks5://127.0.0.1:1080" {
		t.Errorf("expected updated ProxyURL 'socks5://127.0.0.1:1080', got %q", container.GetProxy().ProxyURL())
	}

	// Verify RetryPolicy updated: attempts = 2, delay is default 1s (not 0)
	maxAttempts, delay = container.GetRetryPolicy().Values()
	if maxAttempts != 2 {
		t.Errorf("expected MaxRetries = 2, got %d", maxAttempts)
	}
	if delay != time.Second {
		t.Errorf("expected default delay 1s when RetryDelayMS == 0, got %v", delay)
	}

	// Verify Prowlarr and Seerr are now non-nil
	if container.GetProwlarr() == nil {
		t.Error("expected Prowlarr to be non-nil after enabling")
	}
	if container.GetSeerr() == nil {
		t.Error("expected Seerr to be non-nil after enabling")
	}

	// 3. Disable Prowlarr and Seerr again -> must become nil
	cfg.Prowlarr.Enabled = false
	cfg.Seerr.Enabled = false

	container.ApplyConfig(&cfg)

	if container.GetProwlarr() != nil {
		t.Error("expected Prowlarr to be nil after disabling")
	}
	if container.GetSeerr() != nil {
		t.Error("expected Seerr to be nil after disabling")
	}
}
