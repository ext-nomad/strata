package seerr

import (
	"sync"
)

// Client queries the Seerr API and returns results in Stremio/Torrentio format.
// Thread-safe: all methods are safe for concurrent use.
type Client struct {
	mu  sync.RWMutex
	cfg ConfigSeerr
}

// NewClient creates a Seerr client from the given configuration.
// Returns nil if Seerr is not enabled.
func NewClient(cfg ConfigSeerr) *Client {
	if !cfg.Enabled {
		return nil
	}

	return &Client{
		cfg: cfg,
	}
}

// UpdateConfig updates Seerr configuration at runtime on hot reload.
func (c *Client) UpdateConfig(cfg ConfigSeerr) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cfg = cfg
}

// Config returns the current configuration safely.
func (c *Client) Config() ConfigSeerr {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.cfg
}
