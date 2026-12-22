package engines

import (
	"context"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"strata/internal/catalog/library"
	"strata/internal/catalog/mediaserver"
	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/catalog/providers/tmdb"
	"strata/internal/catalog/providers/torrentio"
	"strata/internal/config"
	"strata/internal/metadb"
	"strata/internal/services"
)

// TV thresholds
const (
	tvMinEpisodeSize   = 104857600   // 100MB
	tvMaxEpisodeSize   = 32212254720 // 30GB
	tvShowMatchEnforce = true
	tvUpgradeThreshold = 1.2
	tvSinglesLimit     = 15
	tvMaxShowAgeDays   = 180
)

var reTVSeries = regexp.MustCompile(`(?i)s\d+e\d+|season|episode`)

var tvExcludedGenreIDs = map[int]bool{99: true, 10763: true, 10764: true, 10767: true, 16: true}

// TVEpisodeEntry is a single entry in the TV episode registry.
type TVEpisodeEntry struct {
	QualityScore int    `json:"quality_score"`
	Hash         string `json:"hash"`
	FilePath     string `json:"file_path"`
	Source       string `json:"source"`
	Created      int64  `json:"created"`
}

// TVSyncStats tracks sync statistics.
type TVSyncStats struct {
	Shows           int `json:"shows"`
	EpisodesCreated int `json:"episodes_created"`
	EpisodesSkipped int `json:"episodes_skipped"`
	Upgrades        int `json:"upgrades"`
}

// TVEngineConfig holds config for the TV engine.
type TVEngineConfig struct {
	Services       *services.Container
	SectionID      int
	TVDir          string
	LogsDir        string
	InvalidatePath func(string)
	Language       config.LanguageConfig
	Weights        config.TVWeights
	Discovery      bool
	Upgrade        bool
	QualityScoring config.QualityScoringConfig
	DB             *metadb.DB

	// Direct clients / overrides (useful for testing or backwards compatibility)
	SwarmClient *swarmclient.Client
	MediaServer mediaserver.Client
	TMDB        *tmdb.Client
	Torrentio   *torrentio.Client
	Prowlarr    *prowlarr.Client
}

// TVEngine orchestrates the TV show sync pipeline: discovery,
// reconciliation, reaper invocation, and orphaned torrent cleanup,
// delegating show processing directly to TVWorker.
type TVEngine struct {
	clientSource
	plexTVLib int
	tvDir     string
	logger    *log.Logger
	logCloser io.Closer
	registry  map[string]TVEpisodeEntry
	stats     TVSyncStats

	deadEpisodeKeys map[string]bool
	deadPackHashes  map[string]bool

	exclLanguages map[string]bool
	worker        *TVWorker
	discovery     bool
	upgrade       bool
	knownShows    map[string]TVShowItem
}

// NewTVEngine creates a new TVEngine and initializes its TVWorker.
func NewTVEngine(cfg TVEngineConfig) *TVEngine {
	if cfg.TVDir == "" {
		cfg.TVDir = "/mnt/swarm/tv"
	}
	if cfg.LogsDir == "" {
		cfg.LogsDir = defaultLogsDir()
	}
	if cfg.Weights == (config.TVWeights{}) {
		cfg.Weights = cfg.QualityScoring.TVWeights()
	}

	logger, logCloser := openSyncLogger(cfg.LogsDir, "tv-sync.log", "TVSync")

	workerCfg := TVWorkerConfig{
		Services:       cfg.Services,
		SwarmClient:    cfg.SwarmClient,
		TMDB:           cfg.TMDB,
		Torrentio:      cfg.Torrentio,
		Prowlarr:       cfg.Prowlarr,
		DB:             cfg.DB,
		TVDir:          cfg.TVDir,
		LogsDir:        cfg.LogsDir,
		Logger:         logger,
		Language:       cfg.Language,
		Weights:        cfg.Weights,
		InvalidatePath: cfg.InvalidatePath,
	}
	worker := NewTVWorker(workerCfg)

	e := &TVEngine{
		clientSource: clientSource{
			services:    cfg.Services,
			swarmClient: cfg.SwarmClient,
			mediasrv:    cfg.MediaServer,
			tmdb:        cfg.TMDB,
			torrentio:   cfg.Torrentio,
			prowlarr:    cfg.Prowlarr,
			db:          cfg.DB,
		},
		plexTVLib:       cfg.SectionID,
		tvDir:           cfg.TVDir,
		logger:          logger,
		logCloser:       logCloser,
		deadEpisodeKeys: make(map[string]bool),
		deadPackHashes:  make(map[string]bool),
		exclLanguages:   ExcludedLanguageSet(cfg.Language.ExcludedFlags),
		worker:          worker,
		registry:        worker.Registry(),
		discovery:       cfg.Discovery,
		upgrade:         cfg.Upgrade,
		knownShows:      make(map[string]TVShowItem),
	}

	return e
}

// Close closes the underlying rotating log file, if any.
func (e *TVEngine) Close() error {
	if e == nil || e.logCloser == nil {
		return nil
	}
	return e.logCloser.Close()
}

// Worker returns the underlying TVWorker instance.
func (e *TVEngine) Worker() *TVWorker {
	return e.worker
}

// Discovery reports whether new TV show discovery is enabled.
func (e *TVEngine) Discovery() bool {
	return e.discovery
}

// SetDiscovery enables or disables new TV show discovery.
func (e *TVEngine) SetDiscovery(enabled bool) {
	e.discovery = enabled
}

// Upgrade reports whether TV show upgrade is enabled.
func (e *TVEngine) Upgrade() bool {
	return e.upgrade
}

// SetUpgrade enables or disables TV show upgrade.
func (e *TVEngine) SetUpgrade(enabled bool) {
	e.upgrade = enabled
}

func (e *TVEngine) Name() string { return "tv" }

// Run runs one TV sync cycle: discovers shows, delegates processing to TVWorker,
// handles reaper tasks, and cleans orphaned torrents.
func (e *TVEngine) Run(ctx context.Context) error {
	e.logger.Printf("Starting TV sync...")
	e.stats = TVSyncStats{}
	e.deadEpisodeKeys = make(map[string]bool)
	e.deadPackHashes = make(map[string]bool)

	e.populateRegistryFromExisting()
	e.reconcileRegistry()

	// Flagged before discovery: the reaper does not depend on it, and a TMDB outage or
	// a filter that empties the list must not leave dead packs untouched for days.
	deadPacks := e.flagDeadPacks()

	existing, err := e.existingShows(ctx)
	if err != nil {
		e.logger.Printf("Existing shows error: %v", err)
	}

	existingIDs := make(map[int]bool, len(existing))
	existingTitles := make(map[string]bool, len(existing))
	for _, s := range existing {
		if s.TMDBID != 0 {
			existingIDs[s.TMDBID] = true
		}
		if s.Title != "" {
			existingTitles[normalizeTitle(s.Title)] = true
		}
	}

	var showItems []TVShowItem
	seenShowIDs := make(map[int]bool)

	if e.discovery {
		e.logger.Printf("Starting discovery...")
		shows, err := e.discoverShows(ctx)
		if err != nil {
			e.logger.Printf("Discover error: %v", err)
		} else {
			e.logger.Printf("Discovered %d shows", len(shows))
			for _, s := range shows {
				if seenShowIDs[s.ID] {
					continue
				}
				isExisting := (s.ID != 0 && existingIDs[s.ID]) || (s.Name != "" && existingTitles[normalizeTitle(s.Name)])
				if !e.upgrade && isExisting {
					continue
				}
				seenShowIDs[s.ID] = true
				showItems = append(showItems, TVShowItemFromTMDB(s))
			}
		}
	} else {
		e.logger.Printf("Discovery disabled: skipping new show discovery")
	}

	if !e.upgrade {
		e.logger.Printf("Upgrade disabled: skipping quality upgrades for existing shows")
	}

	if e.upgrade {
		added := 0
		for _, s := range existing {
			if s.TMDBID != 0 && seenShowIDs[s.TMDBID] {
				continue
			}
			if s.TMDBID != 0 {
				seenShowIDs[s.TMDBID] = true
			}
			showItems = append(showItems, s)
			added++
		}
		e.logger.Printf("Loaded %d existing shows from library (%d added to process list)", len(existing), added)
	} else {
		e.logger.Printf("Loaded %d existing shows from library (upgrade disabled, skipped)", len(existing))
	}

	if len(showItems) > 0 {
		pStats, err := e.worker.ProcessCollection(ctx, showItems)
		if err != nil && !errors.Is(err, context.Canceled) {
			e.logger.Printf("ProcessCollection error: %v", err)
		}
		e.stats.Shows = pStats.Shows
		e.stats.EpisodesCreated = pStats.EpisodesCreated
		e.stats.EpisodesSkipped = pStats.EpisodesSkipped
		e.stats.Upgrades = pStats.Upgrades
	} else {
		e.logger.Printf("No shows to process")
	}

	// After the loop: a pack that died on an old season is outside the discovery
	// window, so this is the only pass that reaches it. Before the cleanup, which
	// deletes anything the registry no longer lists.
	e.reapDeadPacks(ctx, deadPacks)
	// After the reaper. A hole opened in this run is skipped here: it was just created
	// by a search that failed on the same season, so retrying it now would cost a full
	// season search to learn nothing.
	e.repairEpisodeGaps(ctx)

	// B6.1: rehydrate before cleanup — if an MKV file exists on disk but its
	// torrent is missing from the swarm engine, restore it first. cleanupOrphanedFiles
	// runs after so it cannot delete a file that rehydrate still needs.
	e.rehydrateMissingTorrents(ctx)
	e.cleanupOrphanedFiles(ctx)
	_ = e.cleanupOrphanedTorrents(ctx)

	e.logger.Printf("TV sync complete: %d shows, %d episodes created, %d skipped, %d upgrades",
		e.stats.Shows, e.stats.EpisodesCreated, e.stats.EpisodesSkipped, e.stats.Upgrades)

	// Notify the media server. Plex skips this without a section ID; Jellyfin refreshes
	// every library and ignores it.
	if e.stats.EpisodesCreated > 0 {
		e.refreshLibrary(context.Background(), e.logger, e.plexTVLib, "")
	}

	return nil
}

func (e *TVEngine) discoverShows(ctx context.Context) ([]tmdb.TVShow, error) {
	tmdbClient := e.getTMDB()
	if tmdbClient == nil {
		return nil, nil
	}
	cutoff := time.Now().AddDate(0, 0, -tvMaxShowAgeDays).Format("2006-01-02")

	var all []tmdb.TVShow
	seen := make(map[int]bool)

	endpoints := []struct {
		fn    func(context.Context, int) ([]tmdb.TVShow, error)
		pages int
	}{
		{tmdbClient.TVOnTheAir, 3},
		{tmdbClient.TVAiringToday, 2},
		{tmdbClient.TVTrending, 3},
	}

	for _, ep := range endpoints {
		shows, err := ep.fn(ctx, ep.pages)
		if err != nil {
			continue
		}
		for _, s := range shows {
			if !seen[s.ID] && e.passesShowFilters(s) {
				seen[s.ID] = true
				all = append(all, s)
			}
		}
	}

	// Discover English recent shows
	discShows, err := tmdbClient.DiscoverTV(ctx, "en", cutoff, "", 5)
	if err == nil {
		for _, s := range discShows {
			if !seen[s.ID] && e.passesShowFilters(s) {
				seen[s.ID] = true
				all = append(all, s)
			}
		}
	}

	return all, nil
}

func (e *TVEngine) passesShowFilters(show tmdb.TVShow) bool {
	// Genre filter
	for _, gid := range show.GenreIDs {
		if tvExcludedGenreIDs[gid] {
			return false
		}
	}

	// Language: explicitly excluded languages are a hard reject regardless of
	// provider availability; English is always accepted; other languages need
	// a premium IT provider.
	if e.exclLanguages[show.Language] {
		return false
	}
	if show.Language == "en" {
		return true
	}

	tmdbClient := e.getTMDB()
	if tmdbClient == nil {
		return false
	}

	details, err := tmdbClient.TVDetails(context.Background(), show.ID)
	if err != nil {
		return false
	}

	return tmdb.HasPremiumProvider(details.WatchProviders)
}

func (e *TVEngine) populateRegistryFromExisting() {
	if _, err := os.Stat(e.tvDir); err != nil {
		return
	}

	var torrents []library.TorrentStats
	var scLoaded bool

	_ = filepath.Walk(e.tvDir, func(path string, info os.FileInfo, err error) error {
		if err != nil || !strings.HasSuffix(strings.ToLower(path), ".mkv") {
			return nil
		}

		if _, ok := e.registryByPath(path); ok {
			return nil
		}

		filename := filepath.Base(path)
		showName, season, episode, hash8, ok := library.ParseEpisodeStubName(filename)
		if !ok {
			return nil
		}
		key := library.EpisodeKey(showName, season, episode)

		if _, exists := e.registry[key]; exists {
			return nil
		}

		// Try to read full hash from file content first
		fullHash := e.readHashFromMKV(path)
		if fullHash == "" {
			// Fallback: resolve via swarm engine lookup
			if !scLoaded {
				if sc := e.getSwarmClient(); sc != nil {
					torrents, _ = sc.ListTorrents(context.Background())
				}
				scLoaded = true
			}
			for _, t := range torrents {
				if strings.HasPrefix(strings.ToLower(t.Hash), hash8) {
					fullHash = strings.ToLower(t.Hash)
					break
				}
			}
			if fullHash == "" {
				fullHash = hash8
			}
		}

		e.registry[key] = TVEpisodeEntry{
			QualityScore: 1,
			Hash:         fullHash,
			FilePath:     path,
			Source:       "existing",
			Created:      info.ModTime().Unix(),
		}

		return nil
	})
}

func (e *TVEngine) readHashFromMKV(path string) string {
	st, ok := library.ReadStub(path)
	if !ok {
		return ""
	}
	return st.Hash
}

func (e *TVEngine) registryByPath(path string) (string, bool) {
	for key, entry := range e.registry {
		if entry.FilePath == path {
			return key, true
		}
	}
	return "", false
}

// reconcileRegistry removes registry entries whose backing MKV file no longer
// exists on disk (ghost entries). It runs before the main show-processing loop
// so that the current sync can immediately search for and recreate missing episodes.
func (e *TVEngine) reconcileRegistry() {
	removed := 0
	for key, entry := range e.registry {
		if _, err := os.Stat(entry.FilePath); os.IsNotExist(err) {
			e.worker.DeregisterEpisode(key)
			removed++
			e.logger.Printf("Ghost entry removed: %s (missing: %s)", key, entry.FilePath)
		}
	}
	if removed > 0 {
		e.logger.Printf("Reconciliation complete: %d ghost entries removed", removed)
	}
}

func (e *TVEngine) cleanupOrphanedFiles(ctx context.Context) {
	if _, err := os.Stat(e.tvDir); err != nil {
		return
	}

	regPaths := make(map[string]bool)
	for _, entry := range e.registry {
		regPaths[entry.FilePath] = true
	}

	_ = filepath.Walk(e.tvDir, func(path string, info os.FileInfo, err error) error {
		if err != nil || !strings.HasSuffix(strings.ToLower(path), ".mkv") {
			return nil
		}
		if !regPaths[path] {
			e.worker.RemoveStub(ctx, path, e.readHashFromMKV(path))
		}
		return nil
	})

	// Remove empty season and show directories (deepest first)
	var dirs []string
	_ = filepath.Walk(e.tvDir, func(path string, info os.FileInfo, err error) error {
		if err == nil && info.IsDir() && path != e.tvDir {
			dirs = append(dirs, path)
		}
		return nil
	})
	for i := len(dirs) - 1; i >= 0; i-- {
		entries, _ := os.ReadDir(dirs[i])
		if len(entries) == 0 {
			e.worker.RemoveStub(ctx, dirs[i], "")
		}
	}
}

func (e *TVEngine) rehydrateMissingTorrents(ctx context.Context) {
	sc := e.getSwarmClient()
	if sc == nil {
		return
	}
	torrents, err := sc.ListTorrents(ctx)
	if err != nil {
		return
	}
	activeHashes := make(map[string]bool)
	for _, t := range torrents {
		activeHashes[t.Hash] = true
	}

	if _, err := os.Stat(e.tvDir); err != nil {
		return
	}

	rehydrated := 0
	e.logger.Printf("Scanning for missing torrents to rehydrate...")

	_ = filepath.Walk(e.tvDir, func(path string, info os.FileInfo, err error) error {
		if err != nil || !strings.HasSuffix(strings.ToLower(path), ".mkv") {
			return nil
		}
		st, ok := library.ReadStub(path)
		if !ok || st.Hash == "" {
			return nil
		}

		if activeHashes[st.Hash] {
			return nil
		}

		if strings.HasPrefix(st.Magnet, "magnet:?") {
			displayTitle := library.TitleFromFilename(info.Name())
			freshMagnet := library.BuildMagnet(st.Hash, displayTitle, library.DefaultTrackers())
			e.logger.Printf("Rehydrating #%d: %s...", rehydrated+1, info.Name())
			if _, err := sc.AddTorrent(ctx, freshMagnet, displayTitle); err == nil {
				e.worker.CreateMKV(path, st.URL, st.Size, freshMagnet)
				rehydrated++
				activeHashes[st.Hash] = true
				time.Sleep(5 * time.Second)
			}
		}

		return nil
	})

	if rehydrated > 0 {
		e.logger.Printf("Rehydrated %d missing torrents", rehydrated)
	} else {
		e.logger.Printf("No torrents needed rehydration")
	}
}

// cleanupOrphanedTorrents removes series torrents that have neither registry nor disk representation.
// Returns how many torrents were actually removed; a torrent withheld because
// audio still owns it is not counted.
func (e *TVEngine) cleanupOrphanedTorrents(ctx context.Context) int {
	sc := e.getSwarmClient()
	if sc == nil {
		return 0
	}
	torrents, err := sc.ListTorrents(ctx)
	if err != nil {
		return 0
	}

	registryHashes := make(map[string]bool)
	for _, entry := range e.registry {
		registryHashes[strings.ToLower(entry.Hash)] = true
	}

	// Also collect hashes from disk files
	diskHashes := make(map[string]bool)
	_ = filepath.Walk(e.tvDir, func(path string, info os.FileInfo, err error) error {
		if err != nil || !strings.HasSuffix(strings.ToLower(path), ".mkv") {
			return nil
		}
		st, ok := library.ReadStub(path)
		if ok && st.Hash != "" {
			diskHashes[st.Hash] = true
		}
		return nil
	})

	removed := 0

	for _, t := range torrents {
		h := strings.ToLower(t.Hash)
		if h == "" {
			continue
		}
		if !reTVSeries.MatchString(t.Title) {
			continue
		}
		if registryHashes[h] || diskHashes[h] {
			continue
		}
		// Only an actual removal counts: a torrent withheld because audio still
		// owns it is not an orphan that was reaped.
		if didRemove, _ := e.worker.dropTorrent(ctx, h); didRemove {
			removed++
			e.logger.Printf("Removed orphaned torrent: %s...", h[:8])
		}
	}

	if removed > 0 {
		e.logger.Printf("Removed %d orphaned torrents", removed)
	}
	return removed
}

// existingShows inspects the library and registry for existing shows, resolves their
// identities via TMDB if needed, and constructs TVShowItem entries for processing.
func (e *TVEngine) existingShows(ctx context.Context) ([]TVShowItem, error) {
	var entries []metadb.EpisodeEntry
	if db := e.getDB(); db != nil {
		var err error
		entries, err = db.AllEpisodes()
		if err != nil {
			e.logger.Printf("Warning: failed to read episodes from metadb: %v", err)
		}
	}
	if len(entries) == 0 {
		for key, entry := range e.registry {
			entries = append(entries, metadb.EpisodeEntry{
				EpisodeKey:   key,
				QualityScore: entry.QualityScore,
				Hash:         entry.Hash,
				FilePath:     entry.FilePath,
				Source:       entry.Source,
				Created:      entry.Created,
			})
		}
	}

	if len(entries) == 0 {
		return nil, nil
	}

	byShow := make(map[string][]metadb.EpisodeEntry)
	for _, ep := range entries {
		name, year := library.ShowQueryFromPath(ep.FilePath)
		if name == "" {
			continue
		}
		key := strings.ToLower(name)
		if year != "" {
			key += "_" + year
		}
		byShow[key] = append(byShow[key], ep)
	}

	items := make([]TVShowItem, 0, len(byShow))
	for cacheKey, group := range byShow {
		if len(group) == 0 {
			continue
		}
		seasons := seasonsOf(group)

		if cached, ok := e.knownShows[cacheKey]; ok {
			cached.Seasons = seasons
			items = append(items, cached)
			continue
		}

		show, imdbID, err := e.resolveShow(ctx, group)
		if err != nil {
			name, _ := library.ShowQueryFromPath(group[0].FilePath)
			e.logger.Printf("Existing show %q: cannot resolve (%v)", name, err)
			continue
		}

		item := TVShowItemFromTMDB(show)
		item.IMDBID = imdbID
		item.Seasons = seasons

		if e.knownShows == nil {
			e.knownShows = make(map[string]TVShowItem)
		}
		e.knownShows[cacheKey] = item
		items = append(items, item)
	}

	return items, nil
}

func seasonsOf(episodes []metadb.EpisodeEntry) []int {
	seen := make(map[int]bool)
	for _, ep := range episodes {
		if sn := seasonFromEpisodeKey(ep.EpisodeKey); sn > 0 {
			seen[sn] = true
		}
	}
	seasons := make([]int, 0, len(seen))
	for sn := range seen {
		seasons = append(seasons, sn)
	}
	sort.Ints(seasons)
	return seasons
}
