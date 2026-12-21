package services

import (
	"sync"
	"time"

	"strata/internal/catalog"
	"strata/internal/catalog/mediaserver"
	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/providers/rottentomatoes"
	"strata/internal/catalog/providers/seerr"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/catalog/providers/tmdb"
	"strata/internal/catalog/providers/torrentio"
	"strata/internal/config"
	"strata/internal/metadb"
	"strata/internal/swarm"
	"strata/pkg/network"
)

func retryDelayFromConfig(delayMS int) time.Duration {
	if delayMS <= 0 {
		return -1 // use catalog default (1s), never silently disable backoff on unset config
	}
	return time.Duration(delayMS) * time.Millisecond
}

// Container holds thread-safe service singletons for dependency injection.
type Container struct {
	mu sync.RWMutex

	DB             *metadb.DB
	Proxy          *network.ProxyManager
	Retry          *catalog.RetryPolicy
	MediaServer    mediaserver.Client
	SwarmClient    *swarmclient.Client
	Torrentio      *torrentio.Client
	TMDB           *tmdb.Client
	Prowlarr       *prowlarr.Client
	Seerr          *seerr.Client
	RottenTomatoes *rottentomatoes.Client
}

// NewContainer initializes service clients based on configuration.
// If db or proxy is nil, defaults are created.
func NewContainer(cfg *config.Config, db *metadb.DB, proxy *network.ProxyManager, eng ...*swarm.Engine) *Container {
	if proxy == nil {
		proxy = network.NewProxyManager()
	}

	var retry *catalog.RetryPolicy
	if cfg != nil {
		retry = catalog.NewRetryPolicy(cfg.Resilience.MaxRetries, retryDelayFromConfig(cfg.Resilience.RetryDelayMS))
	} else {
		retry = catalog.NewRetryPolicy(0, -1)
	}

	c := &Container{
		DB:    db,
		Proxy: proxy,
		Retry: retry,
	}

	c.RottenTomatoes = rottentomatoes.NewClient(
		rottentomatoes.WithProxy(c.Proxy.HTTPProxyFunc()),
		rottentomatoes.WithRetry(c.Retry),
	)

	if cfg != nil {
		c.ApplyConfig(cfg)
	}

	if len(eng) > 0 && eng[0] != nil {
		c.setSwarm(eng[0])
	}

	return c
}

// setSwarm wires a swarm engine to the swarm client.
func (c *Container) setSwarm(eng *swarm.Engine) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.SwarmClient == nil {
		c.SwarmClient = swarmclient.NewClient()
	}
	if eng != nil {
		c.SwarmClient.SetBackend(swarmclient.NewEngineBackend(eng))
	}
}

// ApplyConfig configures or hot-reloads clients from configuration.
func (c *Container) ApplyConfig(cfg *config.Config) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Update proxy configuration
	if c.Proxy == nil {
		c.Proxy = network.NewProxyManager()
	}
	_ = c.Proxy.SetProxy(cfg.Network.ProxyURL)

	// Update retry policy
	retryDelay := retryDelayFromConfig(cfg.Resilience.RetryDelayMS)
	if c.Retry == nil {
		c.Retry = catalog.NewRetryPolicy(cfg.Resilience.MaxRetries, retryDelay)
	} else {
		c.Retry.Set(cfg.Resilience.MaxRetries, retryDelay)
	}

	proxyFn := c.Proxy.HTTPProxyFunc()
	retryPolicy := c.Retry

	// MediaServer client
	c.MediaServer = mediaserver.NewFromConfig(mediaserver.Config{
		Type:  cfg.MediaServer.Type,
		URL:   cfg.MediaServer.URL,
		Token: cfg.MediaServer.Token,
		Libraries: mediaserver.Libraries{
			Movies: cfg.MediaServer.Libraries.Movies,
			TV:     cfg.MediaServer.Libraries.TV,
		},
		Proxy: proxyFn,
		Retry: retryPolicy,
	})

	// Swarm client (direct in-process engine)
	if c.SwarmClient == nil {
		c.SwarmClient = swarmclient.NewClient()
	}

	// Torrentio client
	if !cfg.Torrentio.Enabled || cfg.Torrentio.URL == "" {
		c.Torrentio = nil
	} else if c.Torrentio == nil {
		c.Torrentio = torrentio.NewFromConfig(torrentio.Config{
			Enabled:  cfg.Torrentio.Enabled,
			URL:      cfg.Torrentio.URL,
			Settings: cfg.Torrentio.Settings,
			Proxy:    proxyFn,
			Retry:    retryPolicy,
		})
	} else {
		c.Torrentio.UpdateConfig(cfg.Torrentio.URL, cfg.Torrentio.Settings)
		c.Torrentio.SetRetryPolicy(retryPolicy)
	}

	// TMDB client
	if c.TMDB == nil {
		c.TMDB = tmdb.NewClient(
			cfg.TMDB.APIKey,
			tmdb.WithProxy(proxyFn),
			tmdb.WithRetry(retryPolicy),
		)
	} else {
		c.TMDB.UpdateAPIKey(cfg.TMDB.APIKey)
	}

	// Prowlarr client
	if cfg.Prowlarr.Enabled {
		if c.Prowlarr == nil {
			c.Prowlarr = prowlarr.NewClient(
				cfg.Prowlarr,
				prowlarr.WithProxy(proxyFn),
				prowlarr.WithRetry(retryPolicy),
			)
		} else {
			c.Prowlarr.UpdateConfig(cfg.Prowlarr)
		}
	} else {
		c.Prowlarr = nil
	}

	// Seerr client
	if cfg.Seerr.Enabled {
		if c.Seerr == nil {
			c.Seerr = seerr.NewClient(cfg.Seerr)
		} else {
			c.Seerr.UpdateConfig(cfg.Seerr)
		}
	} else {
		c.Seerr = nil
	}
}

// GetMediaServer returns the current MediaServer client thread-safely.
func (c *Container) GetMediaServer() mediaserver.Client {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.MediaServer
}

// GetTorrentio returns the current Torrentio client thread-safely.
func (c *Container) GetTorrentio() *torrentio.Client {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Torrentio
}

// GetProwlarr returns the current Prowlarr client thread-safely.
func (c *Container) GetProwlarr() *prowlarr.Client {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Prowlarr
}

// GetTMDB returns the current TMDB client thread-safely.
func (c *Container) GetTMDB() *tmdb.Client {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.TMDB
}

// GetSwarmClient returns the current swarm client thread-safely.
func (c *Container) GetSwarmClient() *swarmclient.Client {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.SwarmClient
}

// GetSeerr returns the current Seerr client thread-safely.
func (c *Container) GetSeerr() *seerr.Client {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Seerr
}

// GetRottenTomatoes returns the current RottenTomatoes client thread-safely.
func (c *Container) GetRottenTomatoes() *rottentomatoes.Client {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.RottenTomatoes
}

// GetDB returns the state DB thread-safely.
func (c *Container) GetDB() *metadb.DB {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.DB
}

// GetRetryPolicy returns the current RetryPolicy safely.
func (c *Container) GetRetryPolicy() *catalog.RetryPolicy {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Retry
}

// GetProxy returns the current ProxyManager safely.
func (c *Container) GetProxy() *network.ProxyManager {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Proxy
}

// GetProxyFunc returns the current catalog.ProxyFunc safely.
func (c *Container) GetProxyFunc() catalog.ProxyFunc {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.Proxy != nil {
		return c.Proxy.HTTPProxyFunc()
	}
	return nil
}
