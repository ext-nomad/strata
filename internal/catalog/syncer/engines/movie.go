package engines

import (
	"context"
	"fmt"
	"io"
	"log"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"strata/internal/catalog/library"
	"strata/internal/catalog/mediaserver"
	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/providers/rottentomatoes"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/catalog/providers/tmdb"
	"strata/internal/catalog/providers/torrentio"
	"strata/internal/config"
	"strata/internal/metadb"
	"strata/internal/services"
)

// MovieEngineConfig holds config for the movie engine.
type MovieEngineConfig struct {
	Services       *services.Container
	MoviesDir      string
	LogsDir        string
	SectionID      int
	Language       config.LanguageConfig
	QualityScoring config.QualityScoringConfig
	Weights        config.MovieWeights
	InvalidatePath func(string)
	Discovery      bool
	Upgrade        bool

	// Direct clients / overrides (useful for testing)
	SwarmClient    *swarmclient.Client
	MediaServer    mediaserver.Client
	TMDB           *tmdb.Client
	Torrentio      *torrentio.Client
	Prowlarr       *prowlarr.Client
	RottenTomatoes *rottentomatoes.Client
	DB             *metadb.DB
}

// MovieEngine is the Go implementation of movie sync. It discovers movie candidates
// across external sources (TMDB, Rotten Tomatoes), detects dead releases in the library,
// prepares the collection to process, delegates to MovieWorker, and maintains library state.
type MovieEngine struct {
	clientSource
	moviesDir     string
	sectionID     int
	exclLanguages map[string]bool
	logger        *log.Logger
	logCloser     io.Closer
	worker        *MovieWorker
	discovery     bool
	upgrade       bool
}

// NewMovieEngine creates a new Go movie sync engine.
func NewMovieEngine(cfg MovieEngineConfig) *MovieEngine {
	if cfg.MoviesDir == "" {
		cfg.MoviesDir = "/mnt/swarm/movies"
	}
	if cfg.LogsDir == "" {
		cfg.LogsDir = defaultLogsDir()
	}
	if cfg.Weights == (config.MovieWeights{}) {
		cfg.Weights = cfg.QualityScoring.MovieWeights()
	}

	logger, logCloser := openSyncLogger(cfg.LogsDir, "movies-sync.log", "MovieSync")

	workerCfg := MovieWorkerConfig{
		Services:       cfg.Services,
		SwarmClient:    cfg.SwarmClient,
		TMDB:           cfg.TMDB,
		Torrentio:      cfg.Torrentio,
		Prowlarr:       cfg.Prowlarr,
		DB:             cfg.DB,
		MoviesDir:      cfg.MoviesDir,
		LogsDir:        cfg.LogsDir,
		Logger:         logger,
		Language:       cfg.Language,
		Weights:        cfg.Weights,
		InvalidatePath: cfg.InvalidatePath,
	}

	return &MovieEngine{
		clientSource: clientSource{
			services:    cfg.Services,
			swarmClient: cfg.SwarmClient,
			mediasrv:    cfg.MediaServer,
			tmdb:        cfg.TMDB,
			torrentio:   cfg.Torrentio,
			prowlarr:    cfg.Prowlarr,
			rt:          cfg.RottenTomatoes,
			db:          cfg.DB,
		},
		moviesDir:     cfg.MoviesDir,
		sectionID:     cfg.SectionID,
		exclLanguages: ExcludedLanguageSet(cfg.Language.ExcludedFlags),
		logger:        logger,
		logCloser:     logCloser,
		worker:        NewMovieWorker(workerCfg),
		discovery:     cfg.Discovery,
		upgrade:       cfg.Upgrade,
	}
}

// Close closes the underlying rotating log file, if any.
func (e *MovieEngine) Close() error {
	if e == nil || e.logCloser == nil {
		return nil
	}
	return e.logCloser.Close()
}

// Name returns the engine identifier.
func (e *MovieEngine) Name() string { return "movies" }

// Worker returns the underlying MovieWorker instance.
func (e *MovieEngine) Worker() *MovieWorker { return e.worker }

// Discovery reports whether new movie discovery is enabled.
func (e *MovieEngine) Discovery() bool {
	return e.discovery
}

// SetDiscovery enables or disables new movie discovery.
func (e *MovieEngine) SetDiscovery(enabled bool) {
	e.discovery = enabled
}

// Upgrade reports whether movie upgrade is enabled.
func (e *MovieEngine) Upgrade() bool {
	return e.upgrade
}

// SetUpgrade enables or disables movie upgrade.
func (e *MovieEngine) SetUpgrade(enabled bool) {
	e.upgrade = enabled
}

// Run executes the movie sync run: builds existing index, discovers new releases,
// identifies dead releases, constructs the complete collection, delegates execution
// to MovieWorker, and maintains library state.
func (e *MovieEngine) Run(ctx context.Context) error {
	index := e.worker.ScanLibrary()
	e.logger.Printf("Existing index: %d movies, %d hashes on disk", len(index.Files), len(index.DiskHashes))

	deadTitles := e.flagDeadTitles(&index)

	existingByIMDB := make(map[string]bool, len(index.Files))
	existingByTitleYear := make(map[string]bool, len(index.Files))
	for imdbID, mf := range index.Files {
		if imdbID != "" {
			existingByIMDB[strings.ToLower(imdbID)] = true
		}
		title, year := library.TitleFromStubName(filepath.Base(mf.Path))
		if title != "" {
			norm := normalizeTitle(title)
			existingByTitleYear[fmt.Sprintf("%s_%d", norm, year)] = true
			if year == 0 {
				existingByTitleYear[norm] = true
			}
		}
	}

	items := make([]MovieItem, 0, len(index.Files))
	seenIMDB := make(map[string]bool)

	if e.discovery {
		e.logger.Printf("Starting discovery...")
		discovered, err := e.discoverMovies(ctx)
		if err != nil {
			return fmt.Errorf("discover movies: %w", err)
		}
		e.logger.Printf("Discovered %d movies", len(discovered))

		for _, m := range discovered {
			item := MovieItemFromTMDB(m)
			var imdbID string
			if id, ok := e.worker.getCachedIMDB(m.ID); ok && id != "" {
				imdbID = id
				item.IMDBID = imdbID
				if deadTitles[id] {
					item.DeadStub = true
				}
			}

			norm := normalizeTitle(item.Title)
			isExisting := false
			if imdbID != "" && existingByIMDB[strings.ToLower(imdbID)] {
				isExisting = true
			} else if existingByTitleYear[fmt.Sprintf("%s_%d", norm, item.Year)] || (item.Year == 0 && existingByTitleYear[norm]) {
				isExisting = true
			}

			// If upgrade is disabled, deduplicate existing movies so MovieWorker never receives them
			if !e.upgrade && isExisting && !item.DeadStub {
				continue
			}

			if imdbID != "" {
				seenIMDB[imdbID] = true
			}
			items = append(items, item)
		}
	} else {
		e.logger.Printf("Discovery disabled: skipping new movie discovery")
	}

	if !e.upgrade {
		e.logger.Printf("Upgrade disabled: skipping quality upgrades for existing movies")
	}

	existingCount := 0
	for imdbID, mf := range index.Files {
		if !e.upgrade && !deadTitles[imdbID] {
			continue
		}
		if seenIMDB[imdbID] {
			continue
		}
		seenIMDB[imdbID] = true
		title, year := library.TitleFromStubName(filepath.Base(mf.Path))
		if title == "" {
			continue
		}
		releaseDate := ""
		if year > 0 {
			releaseDate = strconv.Itoa(year)
		}
		items = append(items, MovieItem{
			IMDBID:      imdbID,
			Title:       title,
			ReleaseDate: releaseDate,
			Year:        year,
			DeadStub:    deadTitles[imdbID],
		})
		existingCount++
	}

	e.logger.Printf("Collection prepared: %d total items to process (%d existing, %d dead titles)", len(items), existingCount, len(deadTitles))

	_, err := e.worker.ProcessCollection(ctx, items, &index)
	if err != nil {
		return fmt.Errorf("process movie collection: %w", err)
	}

	// Library maintenance: movie torrents are temporary and dropped after stub creation;
	// they are not kept in the swarm engine, so do not rehydrate or prune based on active torrents.

	e.refreshLibrary(context.Background(), e.logger, e.sectionID, "")

	return nil
}

func (e *MovieEngine) flagDeadTitles(index *MovieLibraryIndex) map[string]bool {
	deadTitles := make(map[string]bool)
	db := e.getDB()
	if db == nil {
		return deadTitles
	}
	dead, err := db.MetadataFailuresOver(deadReleaseFailures, deadReleaseSpan)
	if err != nil {
		e.logger.Printf("WARNING: could not read metadata failures: %v", err)
		return deadTitles
	}
	if len(dead) == 0 {
		return deadTitles
	}
	deadSet := make(map[string]bool, len(dead))
	for _, h := range dead {
		deadSet[strings.ToLower(h)] = true
	}
	for imdbID, mf := range index.Files {
		if mf.Hash == "" || !deadSet[strings.ToLower(mf.Hash)] {
			continue
		}
		deadTitles[imdbID] = true
		e.worker.SetNegativeCache(mf.Hash, CacheEntry{Reason: "dead_swarm", TS: time.Now().Unix()})
		e.worker.ClearNegativeCachesForIMDB(imdbID)
		e.logger.Printf("Dead release for %s (%s): re-searching", filepath.Base(mf.Path), mf.Hash[:8])
	}
	return deadTitles
}

func (e *MovieEngine) discoverMovies(ctx context.Context) ([]tmdb.Movie, error) {
	tmdbClient := e.getTMDB()
	if tmdbClient == nil {
		return nil, nil
	}
	cutoff := time.Now().AddDate(0, -6, 0).Format("2006-01-02")
	currentYear := time.Now().Year() + 1
	dateLTE := fmt.Sprintf("%d-12-31", currentYear)

	var all []tmdb.Movie
	seen := make(map[int]bool)

	endpoints := []func(context.Context) ([]tmdb.Movie, error){
		func(ctx context.Context) ([]tmdb.Movie, error) {
			return tmdbClient.DiscoverMovies(ctx, "en", cutoff, dateLTE, 12)
		},
		func(ctx context.Context) ([]tmdb.Movie, error) {
			return tmdbClient.DiscoverMoviesByRegion(ctx, "/movie/now_playing", "US", 1)
		},
		func(ctx context.Context) ([]tmdb.Movie, error) {
			return tmdbClient.DiscoverMoviesByRegion(ctx, "/movie/popular", "US", 3)
		},
		func(ctx context.Context) ([]tmdb.Movie, error) {
			return tmdbClient.TrendingMovies(ctx, 1)
		},
	}

	for _, fn := range endpoints {
		movies, err := fn(ctx)
		if err != nil {
			continue
		}
		for _, m := range movies {
			if !seen[m.ID] && !e.exclLanguages[m.Language] {
				seen[m.ID] = true
				all = append(all, m)
			}
		}
	}

	if rt := e.getRottenTomatoes(); rt != nil {
		if rtMovies, err := rt.FetchMoviesAtHome(ctx); err == nil {
			for _, rm := range rtMovies {
				m, err := tmdbClient.SearchMovieBest(ctx, rm.Title, rm.Year)
				if err != nil {
					continue
				}
				if !seen[m.ID] && !e.exclLanguages[m.Language] {
					seen[m.ID] = true
					all = append(all, m)
				}
			}
		}
	}

	return all, nil
}
