package swarm

import (
	"bufio"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"strata/pkg/logging"
)

// BlockListManager handles periodic downloading and applying of the IP blocklist with cancelable context.
type BlockListManager struct {
	mu         sync.Mutex
	updateMu   sync.Mutex
	httpClient *http.Client
	eng        *Engine
	logger     *logging.Logger
	cancel     context.CancelFunc
	wg         sync.WaitGroup
}

// NewBlockListManager creates a new BlockListManager instance.
func NewBlockListManager(eng *Engine, logger *logging.Logger) *BlockListManager {
	if logger == nil {
		logger = logging.New("BlockList")
	}
	return &BlockListManager{eng: eng, logger: logger}
}

// StartLoop begins the periodic 24-hour update loop for the given blocklist URL.
func (m *BlockListManager) StartLoop(ctx context.Context, urlStr string) {
	if urlStr == "" {
		return
	}
	m.mu.Lock()
	if m.cancel != nil {
		m.cancel()
	}
	loopCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.wg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.wg.Done()
		m.update(loopCtx, urlStr)
		ticker := time.NewTicker(24 * time.Hour)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				m.update(loopCtx, urlStr)
			case <-loopCtx.Done():
				return
			}
		}
	}()
}

// Stop signals any active blocklist update loop to exit and waits for completion.
func (m *BlockListManager) Stop() {
	m.mu.Lock()
	if m.cancel != nil {
		m.cancel()
		m.cancel = nil
	}
	m.mu.Unlock()
	m.wg.Wait()
}

func (m *BlockListManager) update(ctx context.Context, urlStr string) {
	if urlStr == "" {
		return
	}

	m.updateMu.Lock()
	defer m.updateMu.Unlock()

	var targetDir string
	if m.eng != nil {
		dir, err := m.eng.blocklistDir()
		if err != nil {
			if m.logger != nil {
				m.logger.Printf("[BlockList] Error getting blocklist dir: %v", err)
			}
			return
		}
		targetDir = dir
	} else {
		exePath, err := os.Executable()
		if err != nil {
			if m.logger != nil {
				m.logger.Printf("[BlockList] Error getting executable path: %v", err)
			}
			return
		}
		targetDir = filepath.Dir(exePath)
	}

	if err := os.MkdirAll(targetDir, 0755); err != nil {
		if m.logger != nil {
			m.logger.Printf("[BlockList] Error creating directory %s: %v", targetDir, err)
		}
		return
	}

	destPath := filepath.Join(targetDir, "blocklist")
	urlPath := destPath + ".url"

	prevURL := ""
	if b, err := os.ReadFile(urlPath); err == nil {
		prevURL = strings.TrimSpace(string(b))
	}
	if info, err := os.Stat(destPath); err == nil && prevURL == urlStr {
		if time.Since(info.ModTime()) < 24*time.Hour {
			if m.logger != nil {
				m.logger.Printf("[BlockList] Existing blocklist is recent, skipping update")
			}
			return
		}
	}
	if prevURL != "" && prevURL != urlStr && m.logger != nil {
		m.logger.Printf("[BlockList] URL changed, refreshing now")
	}

	if m.logger != nil {
		m.logger.Printf("[BlockList] Updating from %s...", urlStr)
	}

	req, err := http.NewRequestWithContext(ctx, "GET", urlStr, nil)
	if err != nil {
		return
	}
	client := m.httpClient
	if client == nil {
		client = &http.Client{Timeout: 2 * time.Minute}
	}
	resp, err := client.Do(req)
	if err != nil {
		if m.logger != nil && !errors.Is(err, context.Canceled) {
			m.logger.Printf("[BlockList] Download error: %v", err)
		}
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		if m.logger != nil {
			m.logger.Printf("[BlockList] Download failed: status %d", resp.StatusCode)
		}
		return
	}

	buffered := bufio.NewReader(resp.Body)
	var reader io.Reader = buffered
	if magic, err := buffered.Peek(2); err == nil && magic[0] == 0x1f && magic[1] == 0x8b {
		gz, err := gzip.NewReader(buffered)
		if err != nil {
			if m.logger != nil {
				m.logger.Printf("[BlockList] Gzip error: %v", err)
			}
			return
		}
		defer gz.Close()
		reader = gz
	}

	tmpFile, err := os.CreateTemp(targetDir, "blocklist.*.tmp")
	if err != nil {
		if m.logger != nil {
			m.logger.Printf("[BlockList] File create error: %v", err)
		}
		return
	}
	tmpPath := tmpFile.Name()
	defer func() {
		if tmpPath != "" {
			_ = os.Remove(tmpPath)
		}
	}()

	n, err := io.Copy(tmpFile, reader)
	if err != nil {
		_ = tmpFile.Close()
		if m.logger != nil && !errors.Is(err, context.Canceled) {
			m.logger.Printf("[BlockList] File write error: %v", err)
		}
		return
	}
	if err := tmpFile.Close(); err != nil {
		if m.logger != nil {
			m.logger.Printf("[BlockList] File close error: %v", err)
		}
		return
	}

	parsed, err := parseBlocklistFile(tmpPath, nil)
	if err != nil {
		if m.logger != nil {
			m.logger.Printf("[BlockList] Refused: %d bytes downloaded but no usable ranges — keeping previous list: %v", n, err)
		}
		return
	}

	if err := os.Rename(tmpPath, destPath); err != nil {
		if m.logger != nil {
			m.logger.Printf("[BlockList] File rename error: %v", err)
		}
		return
	}
	tmpPath = ""

	if err := os.WriteFile(urlPath, []byte(urlStr), 0644); err != nil && m.logger != nil {
		m.logger.Printf("[BlockList] WARNING: could not record source URL: %v", err)
	}

	if m.logger != nil {
		m.logger.Printf("[BlockList] Updated successfully: %d bytes saved to %s", n, destPath)
	}

	if m.eng != nil {
		if m.eng.blocklistEnabled.Load() {
			if m.eng.blocklistFilter.Load() == nil {
				m.eng.SetIPBlocklist(parsed)
				if m.logger != nil {
					m.logger.Printf("[BlockList] Live-reloaded into running engine")
				}
			} else {
				if list, err := m.eng.readBlockedIP(); err == nil {
					m.eng.SetIPBlocklist(list)
					if m.logger != nil {
						m.logger.Printf("[BlockList] Live-reloaded into running engine")
					}
				} else if m.logger != nil {
					m.logger.Printf("[BlockList] WARNING: downloaded but failed to reload live: %v", err)
				}
			}
		}
	}
}
