package engines

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"golang.org/x/time/rate"

	"strata/internal/catalog/library"
	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/catalog/providers/tmdb"
	"strata/internal/catalog/providers/torrentio"
	"strata/internal/config"
	"strata/internal/metadb"
	"strata/internal/services"
)

// TVShowItem represents a TV show candidate to be processed by TVWorker.
type TVShowItem struct {
	TMDBID       int    `json:"tmdb_id,omitempty"`
	IMDBID       string `json:"imdb_id,omitempty"`
	Title        string `json:"title"`
	FirstAirDate string `json:"first_air_date,omitempty"`
	Year         int    `json:"year,omitempty"`
	Seasons      []int  `json:"seasons,omitempty"` // If empty, all active seasons
}

// TVShowItemFromTMDB converts a tmdb.TVShow struct to a TVShowItem.
func TVShowItemFromTMDB(s tmdb.TVShow) TVShowItem {
	name := s.Name
	if name == "" {
		name = s.OriginalName
	}
	year := 0
	if len(s.FirstAirDate) >= 4 {
		year, _ = strconv.Atoi(s.FirstAirDate[:4])
	}
	return TVShowItem{
		TMDBID:       s.ID,
		Title:        name,
		FirstAirDate: s.FirstAirDate,
		Year:         year,
	}
}

// TVProcessStats holds statistics from processing TV shows.
type TVProcessStats struct {
	Shows           int
	EpisodesCreated int
	EpisodesSkipped int
	Upgrades        int
}

// TVStream represents a classified and scored TV stream candidate.
type TVStream struct {
	Title         string
	Hash          string
	IsFullpack    bool
	IsPartialPack bool
	QualityScore  int
	Season         int
	EpisodeNum     int
	Seeders        int
	ScrapedSeeders int
	SizeGB         float64
	Priority       int
	DownloadURL    string
}

// seasonSearch tracks indexer search results for a given season.
type seasonSearch struct {
	Complete bool
	RawSeen  bool
}

// TVWorkerConfig holds configuration for TVWorker.
type TVWorkerConfig struct {
	Services       *services.Container
	SwarmClient    *swarmclient.Client
	TMDB           *tmdb.Client
	Torrentio      *torrentio.Client
	Prowlarr       *prowlarr.Client
	DB             *metadb.DB
	TVDir          string
	LogsDir        string
	Logger         *log.Logger
	Language       config.LanguageConfig
	Weights        config.TVWeights
	InvalidatePath func(string)
	Registry       map[string]TVEpisodeEntry
}

// TVWorker is a reusable executor pipeline that processes TV shows:
// querying stream indexers, scoring candidates, adding torrents,
// writing stubs, handling dead releases, and registering episodes in metadb.
type TVWorker struct {
	clientSource
	tvDir   string
	limiter   *rate.Limiter
	logger    *log.Logger
	logCloser io.Closer

	registry map[string]TVEpisodeEntry

	processedThisRun map[string]bool
	deadEpisodeKeys  map[string]bool
	deadPackHashes   map[string]bool
	negativeCache    map[string]CacheEntry

	blacklist BlacklistData

	invalidatePath func(string)

	reITA       *regexp.Regexp
	reExclLang  *regexp.Regexp
	weights     config.TVWeights
	knownTitles map[int][]string
	tmdbLangs   []string
}

// NewTVWorker creates a new TVWorker instance.
func NewTVWorker(cfg TVWorkerConfig) *TVWorker {
	logger := cfg.Logger
	var logCloser io.Closer
	if logger == nil {
		logger, logCloser = openSyncLogger(cfg.LogsDir, "tv-sync.log", "TVWorker")
	}

	w := &TVWorker{
		clientSource: clientSource{
			services:    cfg.Services,
			swarmClient: cfg.SwarmClient,
			tmdb:        cfg.TMDB,
			torrentio:   cfg.Torrentio,
			prowlarr:    cfg.Prowlarr,
			db:          cfg.DB,
		},
		tvDir:            cfg.TVDir,
		limiter:          rate.NewLimiter(rate.Every(500*time.Millisecond), 1),
		logger:           logger,
		logCloser:        logCloser,
		processedThisRun: make(map[string]bool),
		deadEpisodeKeys:  make(map[string]bool),
		deadPackHashes:   make(map[string]bool),
		negativeCache:    make(map[string]CacheEntry),
		knownTitles:      make(map[int][]string),
		invalidatePath:   cfg.InvalidatePath,
		reITA:            CompileLanguageRegex(cfg.Language.PreferredTerms, cfg.Language.PreferredFlags),
		reExclLang:       CompileLanguageRegex(ExcludedTitleTerms(cfg.Language.ExcludedFlags), cfg.Language.ExcludedFlags),
		weights:          cfg.Weights,
		tmdbLangs:        TMDBEpisodeLanguages(cfg.Language.PreferredFlags),
	}

	if cfg.Registry != nil {
		w.registry = cfg.Registry
	} else {
		w.registry = w.loadRegistry()
	}
	w.blacklist = w.loadBlacklist()
	w.refreshNegativeCache()

	return w
}

func (w *TVWorker) refreshNegativeCache() {
	db := w.getDB()
	if db == nil {
		return
	}
	neg, err := db.LoadNegatives()
	if err != nil {
		w.logger.Printf("WARNING: could not reload negative cache from DB: %v", err)
		return
	}
	fresh := make(map[string]CacheEntry, len(neg))
	for hash, entry := range neg {
		ts, err := time.Parse(time.RFC3339, entry.Timestamp)
		if err != nil {
			continue
		}
		fresh[strings.ToLower(hash)] = CacheEntry{Reason: entry.Reason, TS: ts.Unix()}
	}
	w.negativeCache = fresh
}

func (w *TVWorker) isNegativeCached(hash string, ttl time.Duration) bool {
	key := strings.ToLower(hash)
	entry, ok := w.negativeCache[key]
	if !ok {
		return false
	}
	if time.Since(time.Unix(entry.TS, 0)) > ttl {
		delete(w.negativeCache, key)
		return false
	}
	return true
}

func (w *TVWorker) setNegativeCache(hash, reason string) {
	key := strings.ToLower(hash)
	now := time.Now()
	if w.negativeCache == nil {
		w.negativeCache = make(map[string]CacheEntry)
	}
	w.negativeCache[key] = CacheEntry{Reason: reason, TS: now.Unix()}
	if db := w.getDB(); db != nil {
		_ = db.UpsertNegative(key, reason, now)
	}
}

// Close closes the rotating log file owned by this worker, if any.
func (w *TVWorker) Close() error {
	if w == nil || w.logCloser == nil {
		return nil
	}
	return w.logCloser.Close()
}

// Registry returns the in-memory episode registry.
func (w *TVWorker) Registry() map[string]TVEpisodeEntry {
	return w.registry
}

// SetDeadPacks sets the current run's dead pack hashes and dead episode keys.
func (w *TVWorker) SetDeadPacks(deadHashes map[string]bool, deadEpisodeKeys map[string]bool) {
	if deadHashes != nil {
		w.deadPackHashes = deadHashes
	}
	if deadEpisodeKeys != nil {
		w.deadEpisodeKeys = deadEpisodeKeys
	}
}

// RemoveStub deletes a stub file/dir, invalidates its FUSE cache state, removes the
// torrent from the swarm engine if no longer used, and clears failure counters in DB.
func (w *TVWorker) RemoveStub(ctx context.Context, path, hash string) {
	if hash != "" {
		if _, err := w.dropTorrent(ctx, hash); err != nil {
			w.logger.Printf("WARNING: failed to remove torrent %s: %v", hash[:8], err)
		}
		if db := w.getDB(); db != nil {
			if err := db.ClearMetadataFailure(hash); err != nil {
				w.logger.Printf("WARNING: failed to clear metadata failures for %s: %v", hash, err)
			}
		}
	}
	w.RemoveStubFile(path)
}

// RemoveStubFile drops the stub file without touching the torrent, for callers that share
// one torrent across many files (reapDeadPacks, when the whole season pack is replaced).
func (w *TVWorker) RemoveStubFile(path string) {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		w.logger.Printf("Warning: could not remove stub %s: %v", path, err)
		return
	}
	if w.invalidatePath != nil {
		w.invalidatePath(path)
	}
	if w.tvDir != "" {
		library.RemoveEmptyParents(filepath.Dir(path), w.tvDir, w.invalidatePath)
	}
}

// DeregisterEpisode removes an episode from memory registry and DB storage.
func (w *TVWorker) DeregisterEpisode(key string) {
	delete(w.registry, key)
	if db := w.getDB(); db != nil {
		if err := db.DeleteEpisode(key); err != nil {
			w.logger.Printf("Warning: failed to deregister %s from DB: %v", key, err)
		}
	}
}

func (w *TVWorker) loadBlacklist() BlacklistData {
	db := w.getDB()
	if db == nil {
		return BlacklistData{Hashes: make(map[string]string), Titles: []string{}}
	}
	hashes, titles, err := db.LoadBlacklist()
	if err != nil {
		w.logger.Printf("Warning: failed to load blacklist from DB: %v", err)
		return BlacklistData{Hashes: make(map[string]string), Titles: []string{}}
	}
	return BlacklistData{Hashes: hashes, Titles: titles}
}

// isDeadPackHash reports a release this run already found silent.
func (w *TVWorker) isDeadPackHash(hash string) bool {
	return w.deadPackHashes[strings.ToLower(hash)]
}

func (w *TVWorker) loadRegistry() map[string]TVEpisodeEntry {
	db := w.getDB()
	if db == nil {
		return make(map[string]TVEpisodeEntry)
	}
	entries, err := db.AllEpisodes()
	if err != nil {
		w.logger.Printf("Warning: failed to load registry from DB: %v", err)
		return make(map[string]TVEpisodeEntry)
	}
	reg := make(map[string]TVEpisodeEntry)
	for _, entry := range entries {
		reg[entry.EpisodeKey] = TVEpisodeEntry{
			QualityScore: entry.QualityScore,
			Hash:         entry.Hash,
			FilePath:     entry.FilePath,
			Source:       entry.Source,
			Created:      entry.Created,
		}
	}
	w.logger.Printf("Loaded %d episodes from StateDB", len(reg))
	return reg
}

// isDeadEpisode reports whether an episode's release stopped answering. A dead entry
// must not win a quality comparison: it is still on disk, but it cannot be played.
func (w *TVWorker) isDeadEpisode(key string) bool {
	return w.deadEpisodeKeys[key]
}

func (w *TVWorker) registerEpisode(key string, score int, hash, path, source, showIMDB string) {
	created := time.Now().Unix()
	// The episode has a live release again: it must stop being treated as absent in
	// the comparisons for the rest of the run.
	delete(w.deadEpisodeKeys, key)
	w.registry[key] = TVEpisodeEntry{
		QualityScore: score,
		Hash:         hash,
		FilePath:     path,
		Source:       source,
		Created:      created,
	}
	if db := w.getDB(); db != nil {
		if err := db.UpsertEpisode(key, metadb.EpisodeEntry{
			EpisodeKey:   key,
			QualityScore: score,
			Hash:         hash,
			FilePath:     path,
			Source:       source,
			Created:      created,
			ShowIMDB:     showIMDB,
		}); err != nil {
			w.logger.Printf("Warning: failed to record episode %s in StateDB: %v", key, err)
		}
	}
}

// isShowRecent returns true if the show has had recent activity within tvMaxShowAgeDays.
// Mirrors Python's _is_show_recent(): checks first_air_date, last_air_date, and
// next_episode_to_air so that old shows with new seasons (e.g. Stranger Things S5)
// are not incorrectly filtered out.
func isShowRecent(details *tmdb.TVDetail) bool {
	cutoff := time.Now().AddDate(0, 0, -tvMaxShowAgeDays)
	parse := func(s string) (time.Time, bool) {
		t, err := time.Parse("2006-01-02", s)
		return t, err == nil && !t.IsZero()
	}

	if t, ok := parse(details.FirstAirDate); ok && t.After(cutoff) {
		return true
	}
	if t, ok := parse(details.LastAirDate); ok && t.After(cutoff) {
		return true
	}
	if details.NextEpisodeToAir != nil {
		return true
	}
	return false
}

// ProcessCollection processes a list of TV shows and returns aggregated statistics.
func (w *TVWorker) ProcessCollection(ctx context.Context, shows []TVShowItem) (TVProcessStats, error) {
	w.refreshNegativeCache()

	var totalStats TVProcessStats
	w.processedThisRun = make(map[string]bool)

	for i, show := range shows {
		select {
		case <-ctx.Done():
			w.logger.Printf("Stopped after %d/%d shows (%d episodes created)", i, len(shows), totalStats.EpisodesCreated)
			return totalStats, ctx.Err()
		default:
		}

		w.logger.Printf("[%d/%d] %s", i+1, len(shows), show.Title)
		stats, _, err := w.ProcessShow(ctx, show, show.Seasons...)
		if err != nil {
			w.logger.Printf("Failed to process show %s: %v", show.Title, err)
			continue
		}
		totalStats.Shows += stats.Shows
		totalStats.EpisodesCreated += stats.EpisodesCreated
		totalStats.EpisodesSkipped += stats.EpisodesSkipped
		totalStats.Upgrades += stats.Upgrades
	}
	return totalStats, nil
}

// ProcessShow searches one show and acquires what it is missing. seasons, when given,
// replaces the default window of the last two: the reaper needs the seasons a dead
// release covers. The returned map says which of them were conclusively searched.
func (w *TVWorker) ProcessShow(ctx context.Context, show TVShowItem, seasons ...int) (TVProcessStats, map[int]seasonSearch, error) {
	w.refreshNegativeCache()
	var stats TVProcessStats
	showName := show.Title
	if showName == "" {
		return stats, nil, nil
	}

	// Blacklist check at show level
	if w.blacklist.MatchTitle(showName) {
		w.logger.Printf("[Blacklist] skipping show '%s'", showName)
		return stats, nil, nil
	}

	t0 := time.Now()
	tmdbID := show.TMDBID
	imdbID := show.IMDBID

	tmdbClient := w.getTMDB()
	if tmdbClient == nil {
		return stats, nil, fmt.Errorf("tmdb client not available")
	}

	if imdbID == "" && tmdbID != 0 {
		var err error
		imdbID, err = tmdbClient.TVExternalIDs(ctx, tmdbID)
		if err != nil || imdbID == "" {
			w.logger.Printf("  Warning: could not resolve IMDb ID for TMDB ID %d (%q): %v", tmdbID, showName, err)
			return stats, nil, nil
		}
	}

	if tmdbID == 0 {
		return stats, nil, fmt.Errorf("TMDB ID missing for show %q", showName)
	}

	details, err := tmdbClient.TVDetails(ctx, tmdbID)
	if err != nil {
		return stats, nil, err
	}
	w.logger.Printf("  TMDB lookups: %v", time.Since(t0).Round(time.Millisecond))

	if len(seasons) == 0 && len(show.Seasons) > 0 {
		seasons = show.Seasons
	}

	// Age check: skip shows with no recent activity (mirrors Python _is_show_recent).
	// TVOnTheAir/AiringToday endpoints guarantee recency, but TVTrending and Discover
	// can surface old shows. We check all three conditions on TVDetail fields:
	//   1. premiered recently (first_air_date)
	//   2. aired recently — catches old shows with new seasons (last_air_date)
	//   3. has upcoming episodes planned (next_episode_to_air)
	// The recency gate keeps the routine sync on shows still airing. The reaper asks
	// for explicit seasons, and it asks because a release there is already dead: a
	// show off the air is exactly the case it exists for.
	if len(seasons) == 0 && len(show.Seasons) == 0 && !isShowRecent(details) {
		w.logger.Printf("  Skipping '%s' — no recent activity (last: %s, next: %v)", showName, details.LastAirDate, details.NextEpisodeToAir != nil)
		return stats, nil, nil
	}

	// Check complete seasons
	completeSeasons := w.getCompleteSeasons(showName, details)
	skippedSeasons := make(map[int]bool)

	// Determine target seasons range
	numSeasons := details.NumberOfSeasons
	if numSeasons == 0 {
		numSeasons = 5
	}
	maxSeasons := 2
	startSeason := numSeasons - maxSeasons + 1
	if startSeason < 1 {
		startSeason = 1
	}
	endSeason := numSeasons
	if len(seasons) > 0 {
		startSeason, endSeason = seasons[0], seasons[0]
		for _, sn := range seasons {
			if sn < startSeason {
				startSeason = sn
			}
			if sn > endSeason {
				endSeason = sn
			}
		}
	}

	allTargetComplete := true
	for s := startSeason; s <= endSeason; s++ {
		if avgScore, ok := completeSeasons[s]; ok && avgScore >= float64(w.weights.SeasonSkipScore) {
			skippedSeasons[s] = true
		} else {
			allTargetComplete = false
		}
	}

	// If ALL target seasons are complete, skip entire show immediately
	if allTargetComplete {
		w.logger.Printf("Skipping '%s' — all %d target seasons complete", showName, endSeason-startSeason+1)
		return stats, nil, nil
	}

	// Get streams
	t1 := time.Now()
	streams, searched := w.getStreams(ctx, imdbID, tmdbID, showName, details, seasons...)
	w.logger.Printf("  getStreams: %v (%d streams)", time.Since(t1).Round(time.Millisecond), len(streams))
	if len(streams) == 0 {
		return stats, searched, nil
	}

	sort.SliceStable(streams, func(i, j int) bool {
		if streams[i].Priority != streams[j].Priority {
			return streams[i].Priority > streams[j].Priority
		}
		if streams[i].ScrapedSeeders != streams[j].ScrapedSeeders {
			return streams[i].ScrapedSeeders > streams[j].ScrapedSeeders
		}
		return streams[i].Seeders > streams[j].Seeders
	})

	created := 0
	upgrades := 0
	skipped := 0
	seasonsComplete := make(map[int]bool)
	seasonsEpCount := make(map[int]int)

	tmdbSeasonEps := make(map[int]int)
	for _, sd := range details.Seasons {
		if sd.SeasonNumber > 0 && sd.EpisodeCount > 0 {
			tmdbSeasonEps[sd.SeasonNumber] = sd.EpisodeCount
		}
	}

	knownTitles := w.showKnownTitles(ctx, tmdbID, details)

	// Process fullpacks first
	fpCount := 0
	for _, s := range streams {
		if s.IsFullpack {
			fpCount++
		}
	}
	w.logger.Printf("  %d fullpacks, %d singles, skippedSeasons=%v", fpCount, len(streams)-fpCount, skippedSeasons)

	for _, stream := range streams {
		if !stream.IsFullpack {
			continue
		}
		if skippedSeasons[stream.Season] {
			continue
		}
		if seasonsComplete[stream.Season] {
			continue
		}
		// Pre-check: if season is already complete in registry at equal/lower quality, skip
		// without fetching torrent info (AddTorrent + GetTorrentInfo can take up to 90s).
		if avgScore, isComplete := completeSeasons[stream.Season]; isComplete {
			if float64(stream.QualityScore) <= avgScore*tvUpgradeThreshold {
				w.logger.Printf("    fullpack S%02d: already complete (registry avg=%.0f, stream=%d) — skipped", stream.Season, avgScore, stream.QualityScore)
				continue
			}
		}

		t2 := time.Now()
		c, u, s := w.processFullpack(ctx, showName, imdbID, stream, show.FirstAirDate, knownTitles)
		w.logger.Printf("    fullpack S%02d: %d created in %v (%s)", stream.Season, c, time.Since(t2).Round(time.Millisecond), stream.Title[:min(60, len(stream.Title))])
		created += c
		upgrades += u
		skipped += s
		if c > 0 {
			seasonsEpCount[stream.Season] += c
			expected := tmdbSeasonEps[stream.Season]
			total := seasonsEpCount[stream.Season]
			if expected > 0 && total >= expected {
				seasonsComplete[stream.Season] = true
			} else if !stream.IsPartialPack && expected == 0 && c >= 5 {
				seasonsComplete[stream.Season] = true
			}
		}
	}

	// Process singles
	singlesProcessed := 0
	for _, stream := range streams {
		if stream.IsFullpack {
			continue
		}
		if singlesProcessed >= tvSinglesLimit {
			break
		}
		if skippedSeasons[stream.Season] {
			continue
		}
		if seasonsComplete[stream.Season] {
			continue
		}

		c, u, s := w.processSingle(ctx, showName, imdbID, stream, show.FirstAirDate, knownTitles)
		created += c
		upgrades += u
		skipped += s
		singlesProcessed++
	}

	if created > 0 || upgrades > 0 {
		stats.Shows = 1
	}
	stats.EpisodesCreated = created
	stats.Upgrades = upgrades
	stats.EpisodesSkipped = skipped
	return stats, searched, nil
}

func (w *TVWorker) getStreams(ctx context.Context, imdbID string, tmdbID int, showName string, details *tmdb.TVDetail, seasons ...int) ([]TVStream, map[int]seasonSearch) {
	numSeasons := details.NumberOfSeasons
	if numSeasons == 0 {
		numSeasons = 5
	}

	maxSeasons := 2
	startSeason := numSeasons - maxSeasons + 1
	if startSeason < 1 {
		startSeason = 1
	}
	endSeason := numSeasons
	if len(seasons) > 0 {
		startSeason, endSeason = seasons[0], seasons[0]
		for _, s := range seasons {
			if s < startSeason {
				startSeason = s
			}
			if s > endSeason {
				endSeason = s
			}
		}
	}

	var allStreams []prowlarr.Stream

	// Build TMDB episode cap per season — used to reject streams beyond the canonical count
	tmdbSeasonEps := make(map[int]int)
	for _, sd := range details.Seasons {
		if sd.SeasonNumber > 0 && sd.EpisodeCount > 0 {
			tmdbSeasonEps[sd.SeasonNumber] = sd.EpisodeCount
		}
	}

	// An episode that has not aired cannot have a release, so the cap for the season
	// still airing is what has aired, not what TMDB lists. Without it the fallback asks
	// Torrentio for future episodes and gets releases of a same-named older show back
	// (production: "Dark Matter S02E10 Take the Shot" is Dark Matter 2015, not 2024).
	airedSeasonEps := make(map[int]int, len(tmdbSeasonEps))
	for season, count := range tmdbSeasonEps {
		airedSeasonEps[season] = count
	}
	if next := details.NextEpisodeToAir; next != nil && next.EpisodeNumber > 0 {
		airedSeasonEps[next.SeasonNumber] = next.EpisodeNumber - 1
	}

	hasSeasonMeta := len(details.Seasons) > 0 || details.NextEpisodeToAir != nil
	var targetSeasons []int
	for s := startSeason; s <= endSeason; s++ {
		if !hasSeasonMeta || airedSeasonEps[s] > 0 {
			targetSeasons = append(targetSeasons, s)
		}
	}

	seasonComplete := make(map[int]seasonSearch, endSeason-startSeason+1)
	if hasSeasonMeta && len(targetSeasons) == 0 {
		for s := startSeason; s <= endSeason; s++ {
			seasonComplete[s] = seasonSearch{Complete: false, RawSeen: false}
		}
		return nil, seasonComplete
	}

	pr := w.getProwlarr()
	tio := w.getTorrentio()

	rawSeen := make(map[int]bool)
	markRawSeen := func(streams []prowlarr.Stream) {
		for _, st := range streams {
			if span := extractTVSeasonSpan(st.Title); span != nil {
				for season := span[0]; season <= span[1]; season++ {
					rawSeen[season] = true
				}
				continue
			}
			if season := extractTVSeason(st.Title); season > 0 {
				rawSeen[season] = true
			}
		}
	}

	// Prowlarr primary
	prowlarrComplete := true
	if pr != nil && len(targetSeasons) > 0 {
		tp := time.Now()
		// Gate before hash resolution so out-of-range or rejected releases from {ImdbId:...}
		// queries do not spend 20s download-proxy round-trips.
		keep := func(st prowlarr.Stream) bool {
			res := w.classifyStreamDetailed(st)
			if res.Stream == nil {
				return false
			}
			reason, _ := checkTVStreamRange(res.Stream, res.SeasonSpan, startSeason, endSeason, airedSeasonEps)
			return reason == ""
		}
		resolved, _, filteredOut, complete, err := pr.FetchTorrentsDetailed(ctx, imdbID, "series", showName, 0, keep, targetSeasons...)
		if err != nil {
			w.logger.Printf("Prowlarr search failed for %s: %v", showName, err)
			prowlarrComplete = false
		} else {
			if !complete {
				w.logger.Printf("Prowlarr answered partially for %s: seasons are not conclusively searched", showName)
				prowlarrComplete = false
			}
			// Raw coverage, before the quality gates: a release that names the season counts
			// even if classifyStream would discard it.
			markRawSeen(filteredOut)
			markRawSeen(resolved)
			allStreams = append(allStreams, dedupStreamsByHash(resolved)...)
		}
		w.logger.Printf("    Prowlarr: %d streams in %v", len(allStreams), time.Since(tp).Round(time.Millisecond))
	}

	// Which target seasons did Prowlarr actually cover? Coverage is per season, not
	// per show: an indexer that ignores the season qualifier answers a "Show s04" query
	// with S03 releases, which are legitimate for the window and would otherwise pass as
	// "Prowlarr worked" and suppress the fallback for the season that has no results at
	// all (production: Dark Matter S02, Ted Lasso S04).
	covered := make(map[int]bool)
	for _, c := range w.classifyAndFilter(allStreams, startSeason, endSeason, airedSeasonEps) {
		covered[c.Season] = true
	}
	var airedMissing []int
	for s := startSeason; s <= endSeason; s++ {
		if !covered[s] && airedSeasonEps[s] > 0 {
			airedMissing = append(airedMissing, s)
		}
	}

	// Torrentio fallback, restricted to the uncovered seasons and merged with Prowlarr's
	// results rather than replacing them, so ITA releases already found are kept.
	// A season Prowlarr covered is as complete as Prowlarr's own answer; one it left
	// to the fallback is complete only if every aired episode was actually fetched.
	for s := startSeason; s <= endSeason; s++ {
		seasonComplete[s] = seasonSearch{Complete: prowlarrComplete && covered[s], RawSeen: rawSeen[s]}
	}

	if len(airedMissing) > 0 {
		tt := time.Now()
		epsFetched := 0
		tioStreamsCount := 0
		for _, season := range airedMissing {
			epCount := airedSeasonEps[season]
			seasonFetchFailed := false
			if tio == nil {
				// Without a fallback client the season was not searched at all,
				// which is not the same as searched and empty.
				seasonFetchFailed = true
			} else {
				for ep := 1; ep <= epCount; ep++ {
					tioStreams, err := tio.FetchEpisodeStreams(ctx, imdbID, season, ep)
					if err != nil {
						seasonFetchFailed = true
						continue
					}
					epsFetched++
					tioStreamsCount += len(tioStreams)
					if len(tioStreams) > 0 {
						// Same meaning as the Prowlarr side: releases came back for this
						// season, whatever the gates will make of them.
						rawSeen[season] = true
					}
					allStreams = append(allStreams, torrentioToProwlarrStreams(tioStreams)...)
					if err := w.limiter.Wait(ctx); err != nil {
						seasonFetchFailed = true
						break
					}
				}
			}
			// RawSeen stays apart from Complete: every episode answering 200 with an
			// empty list is a healthy search of a season with nothing to offer, and is
			// indistinguishable here from a degraded indexer. The caller decides what
			// to do with that, this only reports it.
			seasonComplete[season] = seasonSearch{
				Complete: prowlarrComplete && !seasonFetchFailed,
				RawSeen:  rawSeen[season],
			}
		}
		allStreams = dedupStreamsByHash(allStreams)
		w.logger.Printf("    Torrentio fallback for S%v: %d streams from %d eps in %v", airedMissing, tioStreamsCount, epsFetched, time.Since(tt).Round(time.Millisecond))
	}

	classified := w.classifyAndFilter(allStreams, startSeason, endSeason, airedSeasonEps)
	if len(classified) > 0 {
		seen := make(map[string]struct{}, len(classified))
		hashes := make([]string, 0, len(classified))
		for _, c := range classified {
			h := strings.ToLower(c.Hash)
			if h == "" {
				continue
			}
			if _, dup := seen[h]; dup {
				continue
			}
			seen[h] = struct{}{}
			hashes = append(hashes, h)
		}
		if scrape := w.scrapeCandidateHashes(ctx, hashes, w.logger); scrape != nil {
			classified = w.classifyAndFilterWithScrape(allStreams, startSeason, endSeason, airedSeasonEps, scrape)
		}
	}
	return classified, seasonComplete
}

// classifyAndFilter runs classifyStream on each raw stream and keeps only those matching the
// target season range and TMDB's canonical episode count.
func (w *TVWorker) classifyStreamDetailed(s prowlarr.Stream) tvClassifyResult {
	return w.classifyStreamWithScrape(s, nil)
}

func (w *TVWorker) classifyStreamWithScrape(s prowlarr.Stream, scrape map[string]swarmclient.ScrapeCounts) tvClassifyResult {
	var pref, excl *regexp.Regexp
	var isTitleBlacklisted func(string) bool
	var isHashBlacklisted func(string) bool
	var isDeadPackHash func(string) bool
	var weights config.TVWeights
	if w != nil {
		weights = w.weights
		pref = w.reITA
		excl = w.reExclLang
		isTitleBlacklisted = w.blacklist.MatchTitle
		isHashBlacklisted = w.blacklist.MatchHash
		isDeadPackHash = w.isDeadPackHash
	}
	params := tvClassifyParams{
		Weights:            weights,
		PreferredLang:      pref,
		ExcludedLang:       excl,
		IsTitleBlacklisted: isTitleBlacklisted,
		IsHashBlacklisted:  isHashBlacklisted,
		IsDeadPackHash:     isDeadPackHash,
		Scrape:             scrape,
	}
	return classifyTVRelease(s, params)
}

func (w *TVWorker) classifyAndFilter(streams []prowlarr.Stream, startSeason, endSeason int, tmdbSeasonEps map[int]int) []TVStream {
	return w.classifyAndFilterWithScrape(streams, startSeason, endSeason, tmdbSeasonEps, nil)
}

func (w *TVWorker) classifyAndFilterWithScrape(streams []prowlarr.Stream, startSeason, endSeason int, tmdbSeasonEps map[int]int, scrape map[string]swarmclient.ScrapeCounts) []TVStream {
	var classified []TVStream
	for _, s := range streams {
		res := w.classifyStreamWithScrape(s, scrape)
		if res.Stream == nil {
			continue
		}
		if reason, _ := checkTVStreamRange(res.Stream, res.SeasonSpan, startSeason, endSeason, tmdbSeasonEps); reason != "" {
			continue
		}
		classified = append(classified, *res.Stream)
	}
	return classified
}

func (w *TVWorker) classifyStream(s prowlarr.Stream) *TVStream {
	return w.classifyStreamDetailed(s).Stream
}

func (w *TVWorker) calculateQualityScore(text string, seeders int, weights config.TVWeights) int {
	var pref *regexp.Regexp
	if w != nil {
		pref = w.reITA
	}
	score, _ := scoreTVQualityWithBreakdown(text, seeders, weights, pref)
	return score
}

func (w *TVWorker) processFullpack(ctx context.Context, showName, showIMDB string, stream TVStream, firstAirDate string, knownTitles []string) (int, int, int) {
	if w.getSwarmClient() == nil {
		w.logger.Printf("Swarm client not configured, skipping fullpack")
		return 0, 0, 0
	}
	if w.isNegativeCached(stream.Hash, noMKVCacheTTL) {
		return 0, 0, 0
	}
	res, err := w.resolveTorrent(ctx, stream.Hash, stream.Title, stream.DownloadURL, 90, w.logger)
	if err != nil {
		if errors.Is(err, errTorrentClientMissing) {
			w.logger.Printf("Swarm client not configured, skipping fullpack")
		} else if !errors.Is(err, errTorrentAddFailed) {
			targetHash := stream.Hash
			if res != nil && res.Hash != "" {
				targetHash = res.Hash
			}
			_, _ = w.dropTorrent(ctx, targetHash)
		}
		return 0, 0, 0
	}

	videoFiles := library.FilterVideoFiles(res.Info.FileStats, tvMinEpisodeSize, tvMaxEpisodeSize)
	if len(videoFiles) == 0 {
		_, _ = w.dropTorrent(ctx, res.Hash)
		return 0, 0, 0
	}

	if !w.contentsBelongToShow(videoFiles, knownTitles, showName, stream.Title) {
		_, _ = w.dropTorrent(ctx, res.Hash)
		return 0, 0, 0
	}

	var probeFile *library.FileStat
	for i := range videoFiles {
		vf := videoFiles[i]
		season, episode := library.ParseSeasonEpisode(filepath.Base(vf.Path))
		if season == 0 && episode == 0 {
			continue
		}
		key := library.EpisodeKey(showName, season, episode)
		if w.processedThisRun[key] {
			continue
		}
		if existing, ok := w.registry[key]; ok && !w.isDeadEpisode(key) {
			if float64(stream.QualityScore) <= float64(existing.QualityScore)*tvUpgradeThreshold {
				continue
			}
		}
		probeFile = &videoFiles[i]
		break
	}
	if probeFile != nil {
		if err := w.probeTorrentLiveness(ctx, res.Hash, probeFile.ID, stream.Title, w.logger); err != nil {
			w.setNegativeCache(res.Hash, "swarm_dead")
			if w.deadPackHashes == nil {
				w.deadPackHashes = make(map[string]bool)
			}
			w.deadPackHashes[strings.ToLower(res.Hash)] = true
			_, _ = w.dropTorrent(ctx, res.Hash)
			return 0, 0, 0
		}
	}

	created := 0
	upgrades := 0
	skipped := 0
	cleanShow := library.ShowFolderName(showName, firstAirDate)

	for _, vf := range videoFiles {
		filename := filepath.Base(vf.Path)
		season, episode := library.ParseSeasonEpisode(filename)
		if season == 0 && episode == 0 {
			continue
		}

		key := library.EpisodeKey(showName, season, episode)

		if w.processedThisRun[key] {
			continue
		}

		if existing, ok := w.registry[key]; ok && !w.isDeadEpisode(key) {
			if float64(stream.QualityScore) <= float64(existing.QualityScore)*tvUpgradeThreshold {
				skipped++
				w.processedThisRun[key] = true
				continue
			}
		}

		seasonDir := filepath.Join(w.tvDir, cleanShow, fmt.Sprintf("Season.%02d", season))
		epFilename := library.EpisodeFilename(showName, season, episode, res.Hash[:8])
		epPath := filepath.Join(seasonDir, epFilename)
		streamURL := buildStreamURL(res.BaseURL, res.Hash, vf.ID)

		if w.CreateMKV(epPath, streamURL, vf.Length, res.Magnet) {
			if existing, ok := w.registry[key]; ok && existing.FilePath != "" && existing.FilePath != epPath {
				w.RemoveStub(ctx, existing.FilePath, existing.Hash)
				upgrades++
			}
			w.registerEpisode(key, stream.QualityScore, res.Hash, epPath, "fullpack", showIMDB)
			w.processedThisRun[key] = true
			created++
			w.logger.Printf("Created: %s", epFilename)
		}
	}

	if skipped > 0 && created == 0 {
		w.logger.Printf("  fullpack skipped: %d/%d eps already at sufficient quality (score %d)", skipped, len(videoFiles), stream.QualityScore)
	}
	if created == 0 {
		_, _ = w.dropTorrent(ctx, res.Hash)
	}

	return created, upgrades, skipped
}

func (w *TVWorker) processSingle(ctx context.Context, showName, showIMDB string, stream TVStream, firstAirDate string, knownTitles []string) (int, int, int) {
	if w.getSwarmClient() == nil {
		w.logger.Printf("Swarm client not configured, skipping single episode")
		return 0, 0, 0
	}
	title := stream.Title
	episode := stream.EpisodeNum
	if episode <= 0 {
		episode = extractTVEpisode(title)
	}
	if episode <= 0 {
		return 0, 0, 0
	}
	season := stream.Season

	key := library.EpisodeKey(showName, season, episode)

	if w.processedThisRun[key] {
		return 0, 0, 0
	}
	if w.isNegativeCached(stream.Hash, noMKVCacheTTL) {
		return 0, 0, 0
	}

	if existing, ok := w.registry[key]; ok && !w.isDeadEpisode(key) {
		if float64(stream.QualityScore) <= float64(existing.QualityScore)*tvUpgradeThreshold {
			w.processedThisRun[key] = true
			w.logger.Printf("  Skip S%02dE%02d: score %d <= existing %d (threshold %.0f)", season, episode, stream.QualityScore, existing.QualityScore, float64(existing.QualityScore)*tvUpgradeThreshold)
			return 0, 0, 1
		}
	}

	res, err := w.resolveTorrent(ctx, stream.Hash, title, stream.DownloadURL, 45, w.logger)
	if err != nil {
		if errors.Is(err, errTorrentClientMissing) {
			w.logger.Printf("Swarm client not configured, skipping single episode")
		} else if !errors.Is(err, errTorrentAddFailed) {
			targetHash := stream.Hash
			if res != nil && res.Hash != "" {
				targetHash = res.Hash
			}
			_, _ = w.dropTorrent(ctx, targetHash)
		}
		return 0, 0, 0
	}

	bestFile := library.LargestVideoFile(res.Info.FileStats, tvMinEpisodeSize)
	if bestFile == nil {
		_, _ = w.dropTorrent(ctx, res.Hash)
		return 0, 0, 0
	}

	if !w.contentsBelongToShow([]library.FileStat{*bestFile}, knownTitles, showName, title) {
		_, _ = w.dropTorrent(ctx, res.Hash)
		return 0, 0, 0
	}

	if err := w.probeTorrentLiveness(ctx, res.Hash, bestFile.ID, title, w.logger); err != nil {
		w.setNegativeCache(res.Hash, "swarm_dead")
		_, _ = w.dropTorrent(ctx, res.Hash)
		return 0, 0, 0
	}

	cleanShow := library.ShowFolderName(showName, firstAirDate)
	seasonDir := filepath.Join(w.tvDir, cleanShow, fmt.Sprintf("Season.%02d", season))
	epFilename := library.EpisodeFilename(showName, season, episode, res.Hash[:8])
	epPath := filepath.Join(seasonDir, epFilename)
	streamURL := buildStreamURL(res.BaseURL, res.Hash, bestFile.ID)

	upgrades := 0
	if w.CreateMKV(epPath, streamURL, bestFile.Length, res.Magnet) {
		if existing, ok := w.registry[key]; ok && existing.FilePath != "" && existing.FilePath != epPath {
			w.RemoveStub(ctx, existing.FilePath, existing.Hash)
			upgrades = 1
		}
		w.registerEpisode(key, stream.QualityScore, res.Hash, epPath, "single", showIMDB)
		w.processedThisRun[key] = true
		w.logger.Printf("Created: %s", epFilename)
		return 1, upgrades, 0
	}

	_, _ = w.dropTorrent(ctx, res.Hash)
	return 0, 0, 0
}

func (w *TVWorker) getCompleteSeasons(showName string, details *tmdb.TVDetail) map[int]float64 {
	normalized := library.StripNonAlnum(strings.ToLower(showName))

	seasonEps := make(map[int]int)
	for _, sd := range details.Seasons {
		if sd.SeasonNumber > 0 && sd.EpisodeCount > 0 {
			seasonEps[sd.SeasonNumber] = sd.EpisodeCount
		}
	}

	complete := make(map[int]float64)
	for sn, expected := range seasonEps {
		var scores []int
		// The key is "<normalized show>_sXXeYY", so the show segment has to be anchored:
		// a bare prefix counts every show whose name starts the same way, and "ted"
		// would be filled in by "tedlasso" (nine such pairs in production).
		prefix := fmt.Sprintf("%s_s%02de", normalized, sn)
		for key, entry := range w.registry {
			// A dead episode does not count towards its season: leaving it in would keep
			// the season "complete", and the cascade below would skip the very search
			// meant to replace it.
			if strings.HasPrefix(key, prefix) && !w.isDeadEpisode(key) {
				scores = append(scores, entry.QualityScore)
			}
		}
		if len(scores) >= expected {
			sum := 0
			for _, s := range scores {
				sum += s
			}
			complete[sn] = float64(sum) / float64(len(scores))
		}
	}

	return complete
}

// CreateMKV writes an episode stub. The imdb field stays empty on purpose: the
// webhook matcher pairs a Plex episode event with an open file by looking at states
// whose id is empty, and a series id here would make every open episode of the same
// show match the same event. The show id lives in tv_episodes.show_imdb instead,
// which is where anything that needs to trace a file back to TMDB should read it.
func (w *TVWorker) CreateMKV(path, streamURL string, fileSize int64, magnet string) bool {
	return writeStubAndInvalidate(path, streamURL, fileSize, magnet, "", w.invalidatePath) == nil
}

func (w *TVWorker) showKnownTitles(ctx context.Context, tmdbID int, details *tmdb.TVDetail) []string {
	if t, ok := w.knownTitles[tmdbID]; ok {
		return t
	}
	titles := []string{}
	if details != nil {
		titles = append(titles, details.Name, details.OriginalName)
	}
	tmdbClient := w.getTMDB()
	if tmdbClient == nil {
		w.knownTitles[tmdbID] = titles
		return titles
	}
	if alts, err := tmdbClient.TVAlternativeTitles(ctx, tmdbID); err == nil {
		titles = append(titles, alts...)
	} else {
		w.logger.Printf("    [ShowMatch] alternative titles unavailable for tmdb=%d: %v", tmdbID, err)
	}
	// alternative_titles is incomplete — it carries no Italian entry for Lioness, whose
	// releases are all named "Operazione Speciale Lioness". The localized show name does.
	titles = append(titles, tmdbClient.TVLocalizedNames(ctx, tmdbID, w.tmdbLangs)...)
	w.knownTitles[tmdbID] = titles
	return titles
}

// contentsBelongToShow checks a torrent's real file names against the show we asked
// for. A mismatch is always logged as [ShowMatch]; tvShowMatchEnforce decides
// whether it is also discarded.
func (w *TVWorker) contentsBelongToShow(files []library.FileStat, knownTitles []string, showName, releaseTitle string) bool {
	names := make([]string, 0, len(files))
	for _, f := range files {
		names = append(names, f.Path)
	}
	matched, decidable := filesMatchShow(names, knownTitles)
	if matched || !decidable {
		return true
	}
	w.logger.Printf("    [ShowMatch] %s: contents do not match (%q) — %s",
		showName, showPrefixFromFilename(names[0]), releaseTitle[:min(70, len(releaseTitle))])
	return !tvShowMatchEnforce
}
