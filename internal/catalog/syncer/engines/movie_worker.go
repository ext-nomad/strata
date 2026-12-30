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

	"strata/internal/catalog/library"
	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/catalog/providers/tmdb"
	"strata/internal/catalog/providers/torrentio"
	"strata/internal/config"
	"strata/internal/metadb"
	"strata/internal/services"
)

// MovieItem represents a single movie candidate to be processed by MovieWorker.
type MovieItem struct {
	TMDBID        int    `json:"tmdb_id,omitempty"`
	IMDBID        string `json:"imdb_id,omitempty"`
	Title         string `json:"title"`
	OriginalTitle string `json:"original_title,omitempty"`
	ReleaseDate   string `json:"release_date,omitempty"`
	Year          int    `json:"year,omitempty"`
	DeadStub      bool   `json:"dead_stub,omitempty"` // true if existing release stopped answering and needs replacement or reaping
}

// MovieItemFromTMDB converts a tmdb.Movie struct to a MovieItem.
func MovieItemFromTMDB(m tmdb.Movie) MovieItem {
	year := 0
	if len(m.ReleaseDate) >= 4 {
		year, _ = strconv.Atoi(m.ReleaseDate[:4])
	}
	return MovieItem{
		TMDBID:        m.ID,
		Title:         m.Title,
		OriginalTitle: m.OriginalTitle,
		ReleaseDate:   m.ReleaseDate,
		Year:          year,
	}
}

// ExistingMovie represents a movie stub file currently present on disk.
type ExistingMovie struct {
	Path  string
	IMDB  string
	Hash  string
	Score int
	Is4K  bool
}

// MovieLibraryIndex holds indexed information about movies already present on disk.
type MovieLibraryIndex struct {
	Files      map[string]ExistingMovie // keyed by IMDB ID
	DiskHashes map[string]bool          // trailing 8 hex chars to prevent duplicate torrent additions
}

// MovieProcessStats holds statistics from processing a collection of movies.
type MovieProcessStats struct {
	Total    int
	Created  int
	Upgraded int
	Skipped  int
}

// MovieWorkerConfig holds configuration for MovieWorker.
type MovieWorkerConfig struct {
	Services       *services.Container
	SwarmClient    *swarmclient.Client
	TMDB           *tmdb.Client
	Torrentio      *torrentio.Client
	Prowlarr       *prowlarr.Client
	DB             *metadb.DB
	MoviesDir      string
	LogsDir        string
	Logger         *log.Logger // Optional: reuse existing logger
	Language       config.LanguageConfig
	Weights        config.MovieWeights
	InvalidatePath func(string)
}

// MovieWorker is a reusable executor pipeline that processes a given collection of movies:
// checking negative caches, searching stream indexers, scoring candidates, adding torrents,
// writing stubs, handling dead releases, and persisting negative caches.
type MovieWorker struct {
	clientSource
	moviesDir string
	logger    *log.Logger
	logCloser io.Closer

	// Negative caches
	noMKVCache     map[string]CacheEntry
	noStreamsCache map[string]CacheEntry
	recheckCache   map[string]CacheEntry
	addFailCache   map[string]CacheEntry

	blacklist BlacklistData

	invalidatePath func(string)

	reITA      *regexp.Regexp
	reExclLang *regexp.Regexp

	weights config.MovieWeights
}

// mMovieMetadataWait/mMovie4KMetadataWait are how long a candidate is given to
// produce its metadata. Vars, not consts, so tests can override if needed.
var (
	mMovieMetadataWait   = 12
	mMovie4KMetadataWait = 45
)

// Movie thresholds and TTL durations
const (
	mMovieUpgradePct    = 1.1
	mMovieProcessSleep  = 1 * time.Second
	noMKVCacheTTL       = 12 * time.Hour
	deadReleaseFailures = 3
	deadReleaseSpan     = 24 * time.Hour
	noStreamsCacheTTL   = 14 * 24 * time.Hour // 14 days
	recheckCacheTTL     = 60 * 24 * time.Hour // 60 days
	recheck1080pTTL     = 40 * 24 * time.Hour // 40 days
	recheckNoFileTTL    = 7 * 24 * time.Hour  // 7 days
	addFailCacheTTL     = 5 * 24 * time.Hour  // 5 days
)

// MovieStream holds classified release information from indexers.
type MovieStream struct {
	Title          string
	Hash           string
	Is4K           bool
	QualityScore   int
	Seeders        int
	ScrapedSeeders int
	SizeGB         float64
	DownloadURL    string // Indexer link for the release's .torrent
}

// streamSearch tracks what an indexer search established.
type streamSearch struct {
	HadRaw   bool
	Complete bool
}

// NewMovieWorker creates a new MovieWorker instance.
func NewMovieWorker(cfg MovieWorkerConfig) *MovieWorker {
	logger := cfg.Logger
	var logCloser io.Closer
	if logger == nil {
		logger, logCloser = openSyncLogger(cfg.LogsDir, "movie-worker.log", "MovieWork")
	}

	w := &MovieWorker{
		clientSource: clientSource{
			services:    cfg.Services,
			swarmClient: cfg.SwarmClient,
			tmdb:        cfg.TMDB,
			torrentio:   cfg.Torrentio,
			prowlarr:    cfg.Prowlarr,
			db:          cfg.DB,
		},
		moviesDir: cfg.MoviesDir,
		logger:    logger,
		logCloser: logCloser,

		invalidatePath: cfg.InvalidatePath,

		reITA:      CompileLanguageRegex(cfg.Language.PreferredTerms, cfg.Language.PreferredFlags),
		reExclLang: CompileLanguageRegex(ExcludedTitleTerms(cfg.Language.ExcludedFlags), cfg.Language.ExcludedFlags),

		weights: cfg.Weights,
	}

	w.initCaches()
	w.refreshCachesFromDB()

	return w
}

// Close closes the rotating log file owned by this worker, if any.
func (w *MovieWorker) Close() error {
	if w == nil || w.logCloser == nil {
		return nil
	}
	return w.logCloser.Close()
}

// ScanLibrary scans the movies directory and indexes existing .mkv stubs.
func (w *MovieWorker) ScanLibrary() MovieLibraryIndex {
	return ScanMovieLibrary(w.moviesDir, w.weights)
}

// ScanMovieLibrary scans the given movies directory and indexes existing .mkv stubs.
func ScanMovieLibrary(moviesDir string, weights config.MovieWeights) MovieLibraryIndex {
	index := MovieLibraryIndex{
		Files:      make(map[string]ExistingMovie),
		DiskHashes: make(map[string]bool),
	}
	if _, err := os.Stat(moviesDir); err != nil {
		return index
	}

	_ = filepath.Walk(moviesDir, func(path string, info os.FileInfo, err error) error {
		if err != nil || !strings.HasSuffix(strings.ToLower(path), ".mkv") {
			return nil
		}
		if h8 := library.ExtractStubHash8(info.Name()); h8 != "" {
			index.DiskHashes[h8] = true
		}
		st, ok := library.ReadStub(path)
		if !ok || st.IMDB == "" {
			return nil
		}
		hash := st.Hash
		is4K := library.ParseReleaseMeta(info.Name()).Is4K
		score := scoreMovieRelease(info.Name(), 0, 0, is4K, weights, nil)
		if existing, ok := index.Files[st.IMDB]; !ok || score > existing.Score {
			index.Files[st.IMDB] = ExistingMovie{
				Path:  path,
				IMDB:  st.IMDB,
				Hash:  hash,
				Score: score,
				Is4K:  is4K,
			}
		}
		return nil
	})

	return index
}

// ProcessCollection processes exactly the movies passed to it against the provided library index.
// It does not add or reap movies outside this collection.
func (w *MovieWorker) ProcessCollection(ctx context.Context, movies []MovieItem, index *MovieLibraryIndex) (MovieProcessStats, error) {
	w.refreshCachesFromDB()
	defer w.pruneExpiredCaches()

	stats := MovieProcessStats{Total: len(movies)}
	if index == nil {
		idx := w.ScanLibrary()
		index = &idx
	}

	for i, m := range movies {
		select {
		case <-ctx.Done():
			w.logger.Printf("Processing stopped after %d/%d movies (%d created, %d upgraded)", i, len(movies), stats.Created, stats.Upgraded)
			return stats, ctx.Err()
		default:
		}

		created, upgraded := w.processMovie(ctx, m, index)
		if created {
			if upgraded {
				stats.Upgraded++
			} else {
				stats.Created++
			}
		} else {
			stats.Skipped++
		}
		time.Sleep(mMovieProcessSleep)
	}

	w.logger.Printf("Processing complete: %d created, %d upgraded out of %d items", stats.Created, stats.Upgraded, len(movies))
	return stats, nil
}

// ProcessMovie processes a single movie item against the library index.
func (w *MovieWorker) ProcessMovie(ctx context.Context, movie MovieItem, index *MovieLibraryIndex) (bool, error) {
	w.refreshCachesFromDB()
	defer w.pruneExpiredCaches()

	if index == nil {
		idx := w.ScanLibrary()
		index = &idx
	}
	created, _ := w.processMovie(ctx, movie, index)
	return created, nil
}

func (w *MovieWorker) processMovie(ctx context.Context, movie MovieItem, index *MovieLibraryIndex) (created bool, upgraded bool) {
	title := movie.Title
	if title == "" {
		title = movie.OriginalTitle
	}
	if title == "" {
		return false, false
	}

	if w.blacklist.MatchTitle(title) {
		return false, false
	}

	imdbID := movie.IMDBID
	if imdbID == "" && movie.TMDBID > 0 {
		imdbID = w.resolveIMDB(ctx, movie.TMDBID, title)
	}
	if imdbID == "" {
		return false, false
	}

	year := movie.Year
	if year == 0 && len(movie.ReleaseDate) >= 4 {
		year, _ = strconv.Atoi(movie.ReleaseDate[:4])
	}
	releaseDate := movie.ReleaseDate
	if releaseDate == "" && year > 0 {
		releaseDate = strconv.Itoa(year)
	}

	existing := index.Files[imdbID]
	isUpgrade := existing.Path != ""
	success := w.evaluateTitle(ctx, imdbID, title, releaseDate, year, movie.DeadStub, existing, index)
	return success, success && isUpgrade
}

// candidateBlocked reports whether a candidate clears the upgrade bar for an existing release.
func candidateBlocked(stubDead bool, candidateScore, existingScore int) (blocked, dropDead bool) {
	if float64(candidateScore) > float64(existingScore)*mMovieUpgradePct {
		return false, false
	}
	return true, stubDead
}

func (w *MovieWorker) evaluateTitle(ctx context.Context, imdbID, title, releaseDate string, year int, stubDead bool, existing ExistingMovie, index *MovieLibraryIndex) bool {
	recheckTTL := recheckNoFileTTL
	if existing.Path != "" {
		if existing.Is4K {
			recheckTTL = recheckCacheTTL
		} else {
			recheckTTL = recheck1080pTTL
		}
	}

	// Flagged dead stubs skip negative caches since the current release cannot play.
	if !stubDead {
		if w.isInCache(w.noStreamsCache, imdbID, noStreamsCacheTTL) {
			return false
		}
		if w.isInCache(w.recheckCache, imdbID, recheckTTL) {
			return false
		}
		if w.isInCache(w.addFailCache, imdbID, addFailCacheTTL) {
			return false
		}
	}

	w.logger.Printf("Processing: %s (%s)", title, imdbID)
	candidates, search, err := w.getMovieStreams(ctx, imdbID, title, year)
	if err != nil {
		w.logger.Printf("Search failed for %s, not caching: %v", title, err)
		return false
	}
	if len(candidates) == 0 {
		w.dropDeadStub(ctx, stubDead, existing, search.Complete, search.HadRaw, index)
		if search.HadRaw {
			w.setRecheckCache(imdbID, CacheEntry{Title: title, Reason: "no_valid_stream", TS: time.Now().Unix()})
		} else {
			w.setNoStreamsCache(imdbID, CacheEntry{Title: title, TS: time.Now().Unix()})
		}
		return false
	}
	w.deleteNoStreamsCache(imdbID)

	existingPath := existing.Path
	existingScore := existing.Score
	addFailed := false

	for _, c := range candidates {
		if existingPath != "" {
			blocked, dropDead := candidateBlocked(stubDead, c.QualityScore, existingScore)
			if dropDead {
				continue
			}
			if blocked {
				w.setRecheckCache(imdbID, CacheEntry{Title: title, Reason: "no_better_stream", TS: time.Now().Unix()})
				return false
			}
		}

		if w.isInCache(w.noMKVCache, c.Hash, noMKVCacheTTL) {
			continue
		}

		if index.DiskHashes[strings.ToLower(c.Hash[len(c.Hash)-8:])] {
			continue
		}

		maxWait := mMovieMetadataWait
		if c.Is4K {
			maxWait = mMovie4KMetadataWait
		}

		res, err := w.resolveTorrent(ctx, c.Hash, title, c.DownloadURL, maxWait, w.logger)
		if err != nil {
			if errors.Is(err, errTorrentClientMissing) {
				w.logger.Printf("Swarm client not configured, skipping candidate %s", c.Hash[:min(8, len(c.Hash))])
				continue
			}
			if errors.Is(err, errTorrentAddFailed) {
				addFailed = true
				w.setAddFailCache(imdbID, CacheEntry{Title: title, Reason: "add_failed", TS: time.Now().Unix()})
				continue
			}
			w.deleteAddFailCache(imdbID)
			dropHash := c.Hash
			if res != nil && res.Hash != "" {
				dropHash = res.Hash
			}
			if errors.Is(err, errMetadataTimeout) {
				w.SetNegativeCache(dropHash, CacheEntry{Reason: "metadata_timeout", TS: time.Now().Unix()})
				_, _ = w.dropTorrent(ctx, dropHash)
				continue
			}
			_, _ = w.dropTorrent(ctx, dropHash)
			continue
		}
		w.deleteAddFailCache(imdbID)

		videoFiles := w.filterVideoFiles(res.Info.FileStats, c.Is4K)
		if len(videoFiles) == 0 {
			w.SetNegativeCache(res.Hash, CacheEntry{Reason: "no_valid_files", TS: time.Now().Unix()})
			_, _ = w.dropTorrent(ctx, res.Hash)
			continue
		}

		sort.Slice(videoFiles, func(i, j int) bool {
			return videoFiles[i].Length > videoFiles[j].Length
		})
		bestFile := videoFiles[0]

		if err := w.probeTorrentLiveness(ctx, res.Hash, bestFile.ID, title, w.logger); err != nil {
			w.SetNegativeCache(res.Hash, CacheEntry{Reason: "swarm_dead", TS: time.Now().Unix()})
			_, _ = w.dropTorrent(ctx, res.Hash)
			continue
		}

		filename := w.buildMovieFilename(title, releaseDate, c)
		mkvPath := filepath.Join(w.moviesDir, filename)
		streamURL := buildStreamURL(res.BaseURL, res.Hash, bestFile.ID)

		if w.CreateMKV(mkvPath, streamURL, bestFile.Length, res.Magnet, imdbID) {
			if existing.Path != "" && existing.Path != mkvPath {
				w.logger.Printf("Upgrade: removing old stub %s", filepath.Base(existing.Path))
				if existing.Hash != "" && !strings.EqualFold(existing.Hash, res.Hash) {
					w.RemoveStub(ctx, existing.Path, existing.Hash)
				} else {
					_ = os.Remove(existing.Path)
					if w.invalidatePath != nil {
						w.invalidatePath(existing.Path)
					}
					if existing.Hash != "" {
						if db := w.getDB(); db != nil {
							_ = db.ClearMetadataFailure(existing.Hash)
						}
					}
				}
			}

			resLabel := "4K"
			if !c.Is4K {
				resLabel = "1080p"
			}
			if len(res.Hash) >= 8 {
				index.DiskHashes[strings.ToLower(res.Hash[len(res.Hash)-8:])] = true
			}
			index.Files[imdbID] = ExistingMovie{
				Path:  mkvPath,
				IMDB:  imdbID,
				Hash:  res.Hash,
				Score: c.QualityScore,
				Is4K:  c.Is4K,
			}
			w.logger.Printf("Created: %s (%s, %.1fGB, score:%d)", filename, resLabel, float64(bestFile.Length)/1024/1024/1024, c.QualityScore)
			w.setRecheckCache(imdbID, CacheEntry{Title: title, Reason: "processed", TS: time.Now().Unix()})
			_, _ = w.dropTorrent(ctx, res.Hash)
			return true
		}

		_, _ = w.dropTorrent(ctx, res.Hash)
	}

	w.dropDeadStub(ctx, stubDead, existing, !addFailed && search.Complete, search.HadRaw, index)

	w.setRecheckCache(imdbID, CacheEntry{Title: title, Reason: "no_better_stream", TS: time.Now().Unix()})
	return false
}

// RemoveStub deletes a stub file, invalidates FUSE cache, and drops the torrent.
func (w *MovieWorker) RemoveStub(ctx context.Context, path, hash string) {
	if hash != "" {
		if _, err := w.dropTorrent(ctx, hash); err != nil {
			w.logger.Printf("WARNING: failed to remove torrent %s for %s: %v", hash, filepath.Base(path), err)
		}
		if db := w.getDB(); db != nil {
			if err := db.ClearMetadataFailure(hash); err != nil {
				w.logger.Printf("WARNING: failed to clear metadata failures for %s: %v", hash, err)
			}
		}
	}
	os.Remove(path)
	if w.invalidatePath != nil {
		w.invalidatePath(path)
	}
}

// dropDeadStub removes a dead stub once search confirms no live replacement is available.
func (w *MovieWorker) dropDeadStub(ctx context.Context, stubDead bool, existing ExistingMovie, conclusive, rawSeen bool, index *MovieLibraryIndex) bool {
	if !stubDead || existing.Path == "" {
		return false
	}
	if !conclusive || ctx.Err() != nil {
		w.logger.Printf("Dead release for %s: search was inconclusive, keeping stub", filepath.Base(existing.Path))
		return false
	}
	w.logger.Printf("No live release for %s (raw releases seen: %t): removing dead stub", filepath.Base(existing.Path), rawSeen)
	w.RemoveStub(ctx, existing.Path, existing.Hash)
	delete(index.Files, existing.IMDB)
	return true
}

func (w *MovieWorker) getMovieStreams(ctx context.Context, imdbID, title string, year int) ([]MovieStream, streamSearch, error) {
	var streams []prowlarr.Stream
	prowlarrOK, torrentioOK := false, false
	prowlarrComplete := true

	pr := w.getProwlarr()
	tio := w.getTorrentio()

	if pr != nil {
		keep := func(s prowlarr.Stream) bool {
			ms, _ := w.classifyMovieStream(s)
			return ms != nil
		}
		ps, complete, err := pr.FetchTorrentsStatus(ctx, imdbID, "movie", title, year, keep)
		if err != nil {
			w.logger.Printf("Prowlarr search failed: %v", err)
			prowlarrComplete = false
		} else {
			if !complete {
				w.logger.Printf("Prowlarr answered partially for %s: search is not conclusive", imdbID)
				prowlarrComplete = false
			}
			prowlarrOK = complete || len(ps) > 0
			streams = append(streams, ps...)
		}
	} else {
		prowlarrOK = true
	}

	// Torrentio acts as a safety net: only queried if Prowlarr is not configured or returned no streams
	if tio != nil && len(streams) == 0 {
		tioStreams, err := tio.FetchMovieStreams(ctx, imdbID)
		if err != nil {
			w.logger.Printf("Torrentio search failed: %v", err)
		} else {
			torrentioOK = true
			streams = append(streams, torrentioToProwlarrStreams(tioStreams)...)
		}
	} else {
		torrentioOK = true
	}

	prowlarrFailed := pr != nil && !prowlarrOK
	torrentioFailed := tio != nil && !torrentioOK
	if len(streams) == 0 && (pr != nil || tio != nil) && (pr == nil || prowlarrFailed) && (tio == nil || torrentioFailed) {
		return nil, streamSearch{}, fmt.Errorf("every indexer search failed for %s", imdbID)
	}

	streams = dedupStreamsByHash(streams)
	passed := w.filterMovieStreamsWithScrape(streams, nil)
	if len(passed) > 0 {
		seen := make(map[string]struct{}, len(passed))
		hashes := make([]string, 0, len(passed))
		for _, c := range passed {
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
			passed = w.filterMovieStreamsWithScrape(streams, scrape)
		}
	}
	return passed, streamSearch{
		HadRaw:   len(streams) > 0,
		Complete: prowlarrComplete && torrentioOK,
	}, nil
}

func (w *MovieWorker) filterMovieStreamsWithScrape(streams []prowlarr.Stream, scrape map[string]swarmclient.ScrapeCounts) []MovieStream {
	rejectCounts := map[string]int{}
	var passed []MovieStream
	n4K := 0
	for _, s := range streams {
		res := w.classifyMovieStreamDetailedWithScrape(s, scrape)
		if res.Stream == nil {
			rejectCounts[res.RejectReason]++
			continue
		}
		if res.Stream.Is4K {
			n4K++
		}
		passed = append(passed, *res.Stream)
	}

	if len(streams) > 0 {
		w.logger.Printf("[filter] streams=%d 4K=%d 1080p=%d rejected=%v",
			len(streams), n4K, len(passed)-n4K, rejectCounts)
	}

	sort.SliceStable(passed, func(i, j int) bool {
		if passed[i].QualityScore != passed[j].QualityScore {
			return passed[i].QualityScore > passed[j].QualityScore
		}
		if passed[i].Is4K != passed[j].Is4K {
			return passed[i].Is4K && !passed[j].Is4K
		}
		if passed[i].ScrapedSeeders != passed[j].ScrapedSeeders {
			return passed[i].ScrapedSeeders > passed[j].ScrapedSeeders
		}
		return passed[i].Seeders > passed[j].Seeders
	})
	return passed
}

func (w *MovieWorker) classifyMovieStreamDetailed(s prowlarr.Stream) movieClassifyResult {
	return w.classifyMovieStreamDetailedWithScrape(s, nil)
}

func (w *MovieWorker) classifyMovieStreamDetailedWithScrape(s prowlarr.Stream, scrape map[string]swarmclient.ScrapeCounts) movieClassifyResult {
	var pref, excl *regexp.Regexp
	var isTitleBlacklisted func(string) bool
	var isHashBlacklisted func(string) bool
	var weights config.MovieWeights
	if w != nil {
		weights = w.weights
		pref = w.reITA
		excl = w.reExclLang
		isTitleBlacklisted = w.blacklist.MatchTitle
		isHashBlacklisted = w.blacklist.MatchHash
	}
	params := movieClassifyParams{
		Weights:            weights,
		PreferredLang:      pref,
		ExcludedLang:       excl,
		IsTitleBlacklisted: isTitleBlacklisted,
		IsHashBlacklisted:  isHashBlacklisted,
		Scrape:             scrape,
	}
	return classifyMovieRelease(s, params)
}

func (w *MovieWorker) classifyMovieStream(s prowlarr.Stream) (*MovieStream, string) {
	res := w.classifyMovieStreamDetailed(s)
	return res.Stream, res.RejectReason
}

func (w *MovieWorker) filterVideoFiles(files []library.FileStat, is4K bool) []library.FileStat {
	minSize := int64(w.weights.Min4KGB) * 1024 * 1024 * 1024
	maxSize := int64(w.weights.Max4KGB) * 1024 * 1024 * 1024
	if !is4K {
		minSize = int64(w.weights.Min1080pGB) * 1024 * 1024 * 1024
		maxSize = int64(w.weights.Max1080pGB) * 1024 * 1024 * 1024
	}
	return library.FilterVideoFiles(files, minSize, maxSize)
}

func (w *MovieWorker) buildMovieFilename(title, releaseDate string, stream MovieStream) string {
	return library.BuildMovieFilename(library.MovieName{
		Title: title, ReleaseDate: releaseDate, ReleaseTitle: stream.Title,
		Is4K: stream.Is4K, Hash: stream.Hash,
	})
}

func (w *MovieWorker) resolveIMDB(ctx context.Context, tmdbID int, title string) string {
	imdbID, _ := w.resolveMovieIMDB(ctx, tmdbID, title, "")
	return imdbID
}

// CreateMKV creates a .mkv stub on disk and invalidates its FUSE cache path.
func (w *MovieWorker) CreateMKV(path, streamURL string, fileSize int64, magnet, imdbID string) bool {
	return writeStubAndInvalidate(path, streamURL, fileSize, magnet, imdbID, w.invalidatePath) == nil
}
