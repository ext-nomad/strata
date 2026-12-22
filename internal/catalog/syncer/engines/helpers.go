package engines

import (
	"context"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"strata/internal/catalog/library"
	"strata/internal/catalog/mediaserver"
	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/providers/rottentomatoes"
	"strata/internal/catalog/providers/seerr"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/catalog/providers/tmdb"
	"strata/internal/catalog/providers/torrentio"
	"strata/internal/metadb"
	"strata/internal/services"
	"strata/pkg/logging"
)

func defaultLogsDir() string {
	exe, _ := os.Executable()
	binDir := filepath.Dir(exe)
	return filepath.Join(binDir, "logs")
}

const (
	syncLogMaxBytes   int64 = 5 << 20 // 5 MiB per active sync log
	syncLogMaxBackups       = 3       // <= 20 MiB per sync log including active file
)

func openSyncLogger(logsDir, filename, module string) (*log.Logger, io.Closer) {
	if logsDir != "" {
		path := filepath.Join(logsDir, filename)
		if rot, err := logging.NewRotatingFileWriter(logging.RotatingFileOptions{
			Path:       path,
			MaxBytes:   syncLogMaxBytes,
			MaxBackups: syncLogMaxBackups,
		}); err == nil {
			return logging.NewStd(module, logging.Tee(os.Stdout, rot)), rot
		}
	}
	return logging.NewStd(module, os.Stdout), nil
}

// BlacklistData holds blocked hashes and titles.
type BlacklistData struct {
	Hashes map[string]string // hash -> reason
	Titles []string          // normalized titles
}

func (b BlacklistData) MatchTitle(title string) bool {
	normalized := normalizeTitle(title)
	for _, bt := range b.Titles {
		if bt == normalized {
			return true
		}
	}
	return false
}

func (b BlacklistData) MatchHash(hash string) bool {
	if b.Hashes == nil {
		return false
	}
	_, ok := b.Hashes[strings.ToLower(hash)]
	return ok
}

var (
	reNormYear    = regexp.MustCompile(`\(?((?:19|20)\d{2})\)?`)
	reNormQuality = regexp.MustCompile(`(?i)\b(2160p|1080p|720p|4k|uhd|hdr|dv|dovi|web|bluray|remux)\b.*`)
)

func normalizeTitle(title string) string {
	t := strings.ToLower(title)
	t = reNormYear.ReplaceAllString(t, "")
	t = reNormQuality.ReplaceAllString(t, "")
	return library.StripNonAlnum(t)
}

type imdbMemoryCache struct {
	mu      sync.RWMutex
	loaded  bool
	entries map[int]string
}

type clientSource struct {
	services    *services.Container
	swarmClient *swarmclient.Client
	mediasrv    mediaserver.Client
	tmdb        *tmdb.Client
	torrentio   *torrentio.Client
	prowlarr    *prowlarr.Client
	seerr       *seerr.Client
	rt          *rottentomatoes.Client
	db          *metadb.DB
	imdbCache   imdbMemoryCache
}

func (c *clientSource) getTMDB() *tmdb.Client {
	if c.tmdb != nil {
		return c.tmdb
	}
	if c.services != nil {
		return c.services.GetTMDB()
	}
	return nil
}

func (c *clientSource) getSwarmClient() *swarmclient.Client {
	if c.swarmClient != nil {
		return c.swarmClient
	}
	if c.services != nil {
		return c.services.GetSwarmClient()
	}
	return nil
}

func (c *clientSource) getMediaServer() mediaserver.Client {
	if c.mediasrv != nil {
		return c.mediasrv
	}
	if c.services != nil {
		return c.services.GetMediaServer()
	}
	return nil
}

func (c *clientSource) getTorrentio() *torrentio.Client {
	if c.torrentio != nil {
		return c.torrentio
	}
	if c.services != nil {
		return c.services.GetTorrentio()
	}
	return nil
}

func (c *clientSource) getProwlarr() *prowlarr.Client {
	if c.prowlarr != nil {
		return c.prowlarr
	}
	if c.services != nil {
		return c.services.GetProwlarr()
	}
	return nil
}

func (c *clientSource) getSeerr() *seerr.Client {
	if c.seerr != nil {
		return c.seerr
	}
	if c.services != nil {
		return c.services.GetSeerr()
	}
	return nil
}

func (c *clientSource) getRottenTomatoes() *rottentomatoes.Client {
	if c.rt != nil {
		return c.rt
	}
	if c.services != nil {
		return c.services.GetRottenTomatoes()
	}
	return nil
}

func (c *clientSource) getDB() *metadb.DB {
	if c.db != nil {
		return c.db
	}
	if c.services != nil {
		return c.services.GetDB()
	}
	return nil
}

func (c *clientSource) loadIMDBCache() {
	db := c.getDB()
	if db == nil {
		c.imdbCache.mu.Lock()
		if c.imdbCache.entries == nil {
			c.imdbCache.entries = make(map[int]string)
		}
		c.imdbCache.loaded = true
		c.imdbCache.mu.Unlock()
		return
	}
	rows, err := db.LoadIMDBCache()
	if err != nil {
		return
	}
	fresh := make(map[int]string, len(rows))
	for tmdbID, row := range rows {
		fresh[tmdbID] = row.IMDBID
	}
	c.imdbCache.mu.Lock()
	c.imdbCache.entries = fresh
	c.imdbCache.loaded = true
	c.imdbCache.mu.Unlock()
}

func (c *clientSource) getCachedIMDB(tmdbID int) (string, bool) {
	c.imdbCache.mu.RLock()
	loaded := c.imdbCache.loaded
	c.imdbCache.mu.RUnlock()
	if !loaded {
		c.loadIMDBCache()
	}

	c.imdbCache.mu.RLock()
	defer c.imdbCache.mu.RUnlock()
	if c.imdbCache.entries == nil {
		return "", false
	}
	id, ok := c.imdbCache.entries[tmdbID]
	return id, ok
}

// resolveMovieIMDB resolves an IMDB ID for a movie given tmdbID, title, and year.
// It checks the in-memory cache and metadb.imdb_cache, falling back to TMDB ExternalIDs
// and SearchMovieBest if needed.
func (c *clientSource) resolveMovieIMDB(ctx context.Context, tmdbID int, title, year string) (string, error) {
	c.imdbCache.mu.RLock()
	loaded := c.imdbCache.loaded
	c.imdbCache.mu.RUnlock()
	if !loaded {
		c.loadIMDBCache()
	}

	if tmdbID > 0 {
		c.imdbCache.mu.RLock()
		if imdbID, ok := c.imdbCache.entries[tmdbID]; ok && imdbID != "" {
			c.imdbCache.mu.RUnlock()
			return imdbID, nil
		}
		c.imdbCache.mu.RUnlock()
	}

	tmdbClient := c.getTMDB()
	if tmdbClient == nil {
		return "", errors.New("tmdb client not available")
	}

	resolvedTMDBID := tmdbID
	cacheTitle := title
	if resolvedTMDBID == 0 {
		if title == "" {
			return "", errors.New("cannot resolve movie without tmdb id or title")
		}
		movie, err := tmdbClient.SearchMovieBest(ctx, title, year)
		if err != nil {
			return "", err
		}
		if movie.ID == 0 {
			return "", errors.New("movie not found on tmdb")
		}
		resolvedTMDBID = movie.ID
		if movie.Title != "" {
			cacheTitle = movie.Title
		}

		c.imdbCache.mu.RLock()
		if imdbID, ok := c.imdbCache.entries[resolvedTMDBID]; ok && imdbID != "" {
			c.imdbCache.mu.RUnlock()
			return imdbID, nil
		}
		c.imdbCache.mu.RUnlock()
	}

	imdbID, err := tmdbClient.ExternalIDs(ctx, resolvedTMDBID)
	if err != nil {
		return "", err
	}
	if imdbID == "" {
		return "", errors.New("imdb id not found in tmdb external ids")
	}

	now := time.Now().Unix()
	c.imdbCache.mu.Lock()
	if c.imdbCache.entries == nil {
		c.imdbCache.entries = make(map[int]string)
	}
	c.imdbCache.entries[resolvedTMDBID] = imdbID
	c.imdbCache.mu.Unlock()

	if db := c.getDB(); db != nil {
		_ = db.UpsertIMDBCache(resolvedTMDBID, imdbID, cacheTitle, now)
	}

	return imdbID, nil
}

// refreshLibrary triggers a library refresh on the configured media server (Plex/Jellyfin).
func (c *clientSource) refreshLibrary(ctx context.Context, logger *log.Logger, sectionID int, mediaType string) {
	ms := c.getMediaServer()
	if ms == nil {
		return
	}
	if err := ms.RefreshLibrary(ctx, sectionID); err != nil {
		if logger != nil {
			if mediaType != "" {
				logger.Printf("Warning: media server %s library refresh failed: %v", mediaType, err)
			} else {
				logger.Printf("Warning: media server library refresh failed: %v", err)
			}
		}
	}
}
