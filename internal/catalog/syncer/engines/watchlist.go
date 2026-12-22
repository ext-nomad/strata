package engines

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"strata/internal/catalog"
	"strata/internal/catalog/mediaserver"
	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/providers/seerr"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/catalog/providers/tmdb"
	"strata/internal/catalog/providers/torrentio"
	"strata/internal/config"
	"strata/internal/metadb"
	"strata/internal/services"
)

// WatchlistEngine is the pure Go implementation of watchlist sync.
// It discovers watchlist items from Plex or Overseerr/Jellyseerr and delegates
// movie processing to MovieWorker and TV show processing to TVWorker.
type WatchlistEngine struct {
	clientSource
	httpClient     *http.Client
	movieSectionID int
	tvSectionID    int
	logger         *log.Logger
	logCloser      io.Closer
	movieWorker    *MovieWorker
	tvWorker       *TVWorker
}

// WatchlistConfig holds configuration needed for WatchlistEngine.
type WatchlistConfig struct {
	Services       *services.Container
	MoviesDir      string
	TVDir          string
	LogsDir        string
	MovieSectionID int
	TVSectionID    int
	Weights        config.MovieWeights
	TVWeights      config.TVWeights
	QualityScoring config.QualityScoringConfig
	Language       config.LanguageConfig
	InvalidatePath func(string)

	// Direct clients / overrides (useful for testing)
	SwarmClient *swarmclient.Client
	MediaServer mediaserver.Client
	TMDB        *tmdb.Client
	Torrentio   *torrentio.Client
	Prowlarr    *prowlarr.Client
	Seerr       *seerr.Client
	DB          *metadb.DB
}

// NewWatchlistEngine creates a new Go watchlist sync engine.
func NewWatchlistEngine(cfg WatchlistConfig) *WatchlistEngine {
	if cfg.MoviesDir == "" {
		cfg.MoviesDir = "/mnt/swarm/movies"
	}
	if cfg.TVDir == "" {
		cfg.TVDir = "/mnt/swarm/tv"
	}
	if cfg.LogsDir == "" {
		cfg.LogsDir = defaultLogsDir()
	}
	if cfg.Weights == (config.MovieWeights{}) {
		cfg.Weights = cfg.QualityScoring.MovieWeights()
	}
	if cfg.TVWeights == (config.TVWeights{}) {
		cfg.TVWeights = cfg.QualityScoring.TVWeights()
	}

	logger, logCloser := openSyncLogger(cfg.LogsDir, "watchlist-sync.log", "Watchlist")

	movieWorkerCfg := MovieWorkerConfig{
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

	tvWorkerCfg := TVWorkerConfig{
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
		Weights:        cfg.TVWeights,
		InvalidatePath: cfg.InvalidatePath,
	}

	return &WatchlistEngine{
		clientSource: clientSource{
			services:    cfg.Services,
			swarmClient: cfg.SwarmClient,
			mediasrv:    cfg.MediaServer,
			tmdb:        cfg.TMDB,
			torrentio:   cfg.Torrentio,
			prowlarr:    cfg.Prowlarr,
			seerr:       cfg.Seerr,
			db:          cfg.DB,
		},
		httpClient: func() *http.Client {
			var p catalog.ProxyFunc
			if cfg.Services != nil {
				p = cfg.Services.GetProxyFunc()
			}
			return catalog.NewClient(20*time.Second, p)
		}(),
		movieSectionID: cfg.MovieSectionID,
		tvSectionID:    cfg.TVSectionID,
		logger:         logger,
		logCloser:      logCloser,
		movieWorker:    NewMovieWorker(movieWorkerCfg),
		tvWorker:       NewTVWorker(tvWorkerCfg),
	}
}

// Close closes the underlying rotating log file, if any.
func (e *WatchlistEngine) Close() error {
	if e == nil || e.logCloser == nil {
		return nil
	}
	return e.logCloser.Close()
}

// Name returns the engine identifier.
func (e *WatchlistEngine) Name() string { return "watchlist" }

// MovieWorker returns the underlying MovieWorker instance.
func (e *WatchlistEngine) MovieWorker() *MovieWorker { return e.movieWorker }

// TVWorker returns the underlying TVWorker instance.
func (e *WatchlistEngine) TVWorker() *TVWorker { return e.tvWorker }

// Run executes the watchlist sync run: fetches watchlist items, prepares movie and TV candidates,
// and processes them via MovieWorker and TVWorker.
func (e *WatchlistEngine) Run(ctx context.Context) error {
	e.logger.Printf("Starting watchlist sync")
	var items []WatchlistItem
	var fetchErrors []string

	seerrClient := e.getSeerr()
	if seerrClient != nil {
		sItems, err := e.fetchSeerr(ctx, seerrClient)
		if err != nil {
			e.logger.Printf("Failed to fetch Seerr requests: %v", err)
			fetchErrors = append(fetchErrors, fmt.Sprintf("seerr: %v", err))
		} else {
			e.logger.Printf("Fetched %d items from Seerr", len(sItems))
			items = append(items, sItems...)
		}
	}

	var plexToken string
	ms := e.getMediaServer()
	if ms != nil && ms.ServerType() == "plex" {
		plexToken = ms.Token()
	}

	if plexToken != "" {
		pItems, err := e.fetchWatchlist(ctx, plexToken)
		if err != nil {
			e.logger.Printf("Failed to fetch Plex watchlist: %v", err)
			fetchErrors = append(fetchErrors, fmt.Sprintf("plex: %v", err))
		} else {
			e.logger.Printf("Fetched %d items from Plex watchlist", len(pItems))
			items = append(items, pItems...)
		}
	}

	if len(fetchErrors) > 0 && len(items) == 0 {
		return fmt.Errorf("all watchlist sources failed: %s", strings.Join(fetchErrors, "; "))
	}

	if len(items) == 0 {
		e.logger.Printf("No items found in watchlist")
		return nil
	}

	e.logger.Printf("Total watchlist items fetched: %d", len(items))

	// Deduplicate items: separate movies and TV shows
	movieItemsMap := make(map[string]*WatchlistItem)
	tvItemsMap := make(map[string]*WatchlistItem)

	for i := range items {
		item := &items[i]
		switch item.Type {
		case "movie":
			key := itemKey(item)
			if existing, exists := movieItemsMap[key]; exists {
				mergeWatchlistItems(existing, item)
			} else {
				copied := *item
				movieItemsMap[key] = &copied
			}
		case "tv":
			key := itemKey(item)
			if existing, exists := tvItemsMap[key]; exists {
				mergeWatchlistItems(existing, item)
			} else {
				copied := *item
				tvItemsMap[key] = &copied
			}
		default:
			e.logger.Printf("Skipping item %q with unknown type %q", item.Title, item.Type)
		}
	}

	// Prepare Movie candidates
	var movieItems []MovieItem
	tmdbClient := e.getTMDB()
	for _, item := range movieItemsMap {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		if item.TMDBID > 0 && item.Title == "" && tmdbClient != nil {
			details, err := tmdbClient.MovieDetails(ctx, item.TMDBID)
			if err != nil {
				e.logger.Printf("Could not fetch TMDB movie details for TMDB ID %d: %v, skipping", item.TMDBID, err)
				continue
			}
			item.Title = details.Title
			if len(details.ReleaseDate) >= 4 {
				item.Year = details.ReleaseDate[:4]
			}
		}

		if item.IMDBID == "" && item.TMDBID != 0 {
			imdbID, err := e.resolveMovieIMDB(ctx, item.TMDBID, item.Title, item.Year)
			if err != nil || imdbID == "" {
				e.logger.Printf("Could not resolve IMDB ID for movie %q (TMDB %d): %v", item.Title, item.TMDBID, err)
			} else {
				item.IMDBID = imdbID
			}
		}

		if item.IMDBID == "" && item.TMDBID == 0 {
			imdbID, err := e.resolveMovieIMDB(ctx, 0, item.Title, item.Year)
			if err != nil || imdbID == "" {
				e.logger.Printf("Could not resolve IMDB ID for %q (%s): %v, skipping", item.Title, item.Year, err)
				continue
			}
			item.IMDBID = imdbID
		}

		year, _ := strconv.Atoi(item.Year)
		movieItems = append(movieItems, MovieItem{
			TMDBID:      item.TMDBID,
			IMDBID:      item.IMDBID,
			Title:       item.Title,
			ReleaseDate: item.Year,
			Year:        year,
		})
	}

	// Prepare TV candidates
	var tvItems []TVShowItem
	for _, item := range tvItemsMap {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		if item.TMDBID == 0 {
			tmdbID, err := e.resolveTV(ctx, item.Title, item.Year)
			if err != nil || tmdbID == 0 {
				e.logger.Printf("Could not resolve TMDB ID for TV show %q (%s): %v, skipping", item.Title, item.Year, err)
				continue
			}
			item.TMDBID = tmdbID
		}

		if item.IMDBID == "" && item.TMDBID != 0 && tmdbClient != nil {
			imdbID, err := tmdbClient.TVExternalIDs(ctx, item.TMDBID)
			if err != nil || imdbID == "" {
				e.logger.Printf("Could not resolve IMDB ID for TV show %q (TMDB %d): %v", item.Title, item.TMDBID, err)
			} else {
				item.IMDBID = imdbID
			}
		}

		firstAirDate := ""
		if (item.Title == "" || len(item.Seasons) == 0 || item.Year == "") && tmdbClient != nil {
			details, err := tmdbClient.TVDetails(ctx, item.TMDBID)
			if err != nil {
				e.logger.Printf("Could not fetch TMDB TV details for TMDB ID %d: %v, skipping", item.TMDBID, err)
				continue
			}
			if item.Title == "" {
				item.Title = details.Name
			}
			if item.Year == "" && len(details.FirstAirDate) >= 4 {
				item.Year = details.FirstAirDate[:4]
			}
			firstAirDate = details.FirstAirDate
			if len(item.Seasons) == 0 {
				numSeasons := details.NumberOfSeasons
				if numSeasons <= 0 {
					numSeasons = 1
				}
				for s := 1; s <= numSeasons; s++ {
					item.Seasons = append(item.Seasons, s)
				}
			}
		}

		year, _ := strconv.Atoi(item.Year)
		tvItems = append(tvItems, TVShowItem{
			TMDBID:       item.TMDBID,
			IMDBID:       item.IMDBID,
			Title:        item.Title,
			FirstAirDate: firstAirDate,
			Year:         year,
			Seasons:      item.Seasons,
		})
	}

	e.logger.Printf("Ready to process %d unique movies and %d unique TV shows", len(movieItems), len(tvItems))
	if len(movieItems) == 0 && len(tvItems) == 0 {
		return nil
	}

	// Process Movies
	var movieRefreshNeeded bool
	if len(movieItems) > 0 {
		e.logger.Printf("Processing %d movies...", len(movieItems))
		index := e.movieWorker.ScanLibrary()
		stats, err := e.movieWorker.ProcessCollection(ctx, movieItems, &index)
		if err != nil {
			e.logger.Printf("Error processing watchlist movies: %v", err)
		} else {
			e.logger.Printf("Movies done: %d created, %d upgraded, %d skipped out of %d items",
				stats.Created, stats.Upgraded, stats.Skipped, len(movieItems))
			if stats.Created > 0 || stats.Upgraded > 0 {
				movieRefreshNeeded = true
			}
		}
	}

	// Process TV Shows
	var tvRefreshNeeded bool
	if len(tvItems) > 0 {
		e.logger.Printf("Processing %d TV shows...", len(tvItems))
		stats, err := e.tvWorker.ProcessCollection(ctx, tvItems)
		if err != nil {
			e.logger.Printf("Error processing watchlist TV shows: %v", err)
		} else {
			e.logger.Printf("TV shows done: %d shows processed, %d episodes created, %d upgraded, %d skipped",
				stats.Shows, stats.EpisodesCreated, stats.Upgrades, stats.EpisodesSkipped)
			if stats.EpisodesCreated > 0 || stats.Upgrades > 0 {
				tvRefreshNeeded = true
			}
		}
	}

	// Trigger library scan if changes were made
	if movieRefreshNeeded {
		e.refreshLibrary(context.Background(), e.logger, e.movieSectionID, "movie")
	}
	if tvRefreshNeeded {
		e.refreshLibrary(context.Background(), e.logger, e.tvSectionID, "TV")
	}

	return nil
}

// WatchlistItem represents an item collected from a watchlist provider (Plex or Overseerr/Jellyseerr).
type WatchlistItem struct {
	TMDBID  int
	Title   string
	Year    string
	IMDBID  string
	Type    string // "movie" or "tv"
	Seasons []int  // for TV shows
}

func itemKey(item *WatchlistItem) string {
	if item.TMDBID > 0 {
		return fmt.Sprintf("tmdb:%d", item.TMDBID)
	}
	if item.IMDBID != "" {
		return fmt.Sprintf("imdb:%s", strings.ToLower(item.IMDBID))
	}
	return fmt.Sprintf("title:%s:%s", strings.ToLower(strings.TrimSpace(item.Title)), item.Year)
}

func mergeWatchlistItems(target *WatchlistItem, source *WatchlistItem) {
	if target.Title == "" && source.Title != "" {
		target.Title = source.Title
	}
	if target.Year == "" && source.Year != "" {
		target.Year = source.Year
	}
	if target.TMDBID == 0 && source.TMDBID != 0 {
		target.TMDBID = source.TMDBID
	}
	if target.IMDBID == "" && source.IMDBID != "" {
		target.IMDBID = source.IMDBID
	}

	// Merge seasons for TV shows:
	// If either requests all seasons (empty Seasons), the merged request is for all seasons.
	if len(target.Seasons) == 0 || len(source.Seasons) == 0 {
		target.Seasons = nil
	} else {
		seasonSet := make(map[int]bool)
		for _, s := range target.Seasons {
			seasonSet[s] = true
		}
		for _, s := range source.Seasons {
			seasonSet[s] = true
		}
		var merged []int
		for s := range seasonSet {
			merged = append(merged, s)
		}
		sort.Ints(merged)
		target.Seasons = merged
	}
}

func (e *WatchlistEngine) fetchWatchlist(ctx context.Context, plexToken string) ([]WatchlistItem, error) {
	if plexToken == "" {
		return nil, nil
	}
	url := fmt.Sprintf("https://discover.provider.plex.tv/library/sections/watchlist/all?X-Plex-Token=%s&X-Plex-Platform=Web&format=json", plexToken)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}

	var retryPolicy *catalog.RetryPolicy
	if e.services != nil {
		retryPolicy = e.services.GetRetryPolicy()
	}
	resp, err := catalog.DoWithPolicy(ctx, e.httpClient, req, retryPolicy)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var result struct {
		MediaContainer struct {
			Metadata []map[string]interface{} `json:"Metadata"`
		} `json:"MediaContainer"`
	}
	if err := json.Unmarshal(data, &result); err != nil {
		return nil, err
	}

	var items []WatchlistItem
	for _, m := range result.MediaContainer.Metadata {
		title, _ := m["title"].(string)
		title = strings.TrimSpace(title)
		if title == "" {
			continue
		}

		year := ""
		if y, ok := m["year"].(float64); ok {
			year = fmt.Sprintf("%.0f", y)
		}
		typ, _ := m["type"].(string)
		typ = strings.ToLower(strings.TrimSpace(typ))

		var itemType string
		switch typ {
		case "movie":
			itemType = "movie"
		case "show", "tv", "series":
			itemType = "tv"
		default:
			continue
		}

		imdbID := ""
		tmdbID := 0
		if guids, ok := m["Guid"].([]interface{}); ok {
			for _, g := range guids {
				if gm, ok := g.(map[string]interface{}); ok {
					if id, ok := gm["id"].(string); ok {
						if strings.HasPrefix(id, "imdb://") {
							imdbID = strings.TrimPrefix(id, "imdb://")
						} else if strings.HasPrefix(id, "tmdb://") {
							if tid, err := strconv.Atoi(strings.TrimPrefix(id, "tmdb://")); err == nil {
								tmdbID = tid
							}
						}
					}
				}
			}
		}

		items = append(items, WatchlistItem{
			TMDBID: tmdbID,
			Title:  title,
			Year:   year,
			IMDBID: imdbID,
			Type:   itemType,
		})
	}

	return items, nil
}

type seerrResponse struct {
	PageInfo struct {
		Pages    int `json:"pages"`
		PageSize int `json:"pageSize"`
		Results  int `json:"results"`
		Page     int `json:"page"`
	} `json:"pageInfo"`
	Results []seerrRequest `json:"results"`
}

type seerrRequest struct {
	ID      int           `json:"id"`
	Status  int           `json:"status"` // 1: Pending, 2: Approved, 3: Declined
	Type    string        `json:"type"`   // "movie" or "tv"
	Media   seerrMedia    `json:"media"`
	Seasons []seerrSeason `json:"seasons"`
}

type seerrMedia struct {
	ID        int    `json:"id"`
	MediaType string `json:"mediaType"` // "movie" or "tv"
	TMDBID    int    `json:"tmdbId"`
	IMDBID    string `json:"imdbId"`
	TVDBID    int    `json:"tvdbId"`
	Status    int    `json:"status"` // 1: Unknown, 2: Pending, 3: Processing, 4: Partially Available, 5: Available
}

type seerrSeason struct {
	ID           int `json:"id"`
	SeasonNumber int `json:"seasonNumber"`
	Status       int `json:"status"`
}

func fetchSeerrRequests(ctx context.Context, httpClient *http.Client, retry *catalog.RetryPolicy, sc *seerr.Client) ([]seerrRequest, error) {
	if sc == nil {
		return nil, nil
	}
	cfg := sc.Config()
	baseURL := strings.TrimRight(cfg.URL, "/")
	take := 100
	skip := 0
	var allRequests []seerrRequest

	for {
		url := fmt.Sprintf("%s/api/v1/request?filter=unavailable&take=%d&skip=%d", baseURL, take, skip)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("X-Api-Key", cfg.APIKey)

		resp, err := catalog.DoWithPolicy(ctx, httpClient, req, retry)
		if err != nil {
			return nil, err
		}

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			return nil, fmt.Errorf("seerr status %d: %s", resp.StatusCode, string(body))
		}

		var page seerrResponse
		err = json.NewDecoder(resp.Body).Decode(&page)
		resp.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("decode seerr response: %w", err)
		}

		allRequests = append(allRequests, page.Results...)
		if len(allRequests) >= page.PageInfo.Results || page.PageInfo.Page >= page.PageInfo.Pages || len(page.Results) == 0 {
			break
		}
		skip += len(page.Results)
	}

	return allRequests, nil
}

func (e *WatchlistEngine) fetchSeerr(ctx context.Context, sc *seerr.Client) ([]WatchlistItem, error) {
	if sc == nil {
		return nil, nil
	}
	var retryPolicy *catalog.RetryPolicy
	if e.services != nil {
		retryPolicy = e.services.GetRetryPolicy()
	}
	allRequests, err := fetchSeerrRequests(ctx, e.httpClient, retryPolicy, sc)
	if err != nil {
		return nil, err
	}

	var items []WatchlistItem
	for _, req := range allRequests {
		// Status 3 is Declined in Overseerr
		if req.Status == 3 {
			continue
		}
		// Status 5 is completely Available
		if req.Media.Status == 5 {
			continue
		}

		mediaType := strings.ToLower(req.Type)
		if mediaType == "" {
			mediaType = strings.ToLower(req.Media.MediaType)
		}
		if mediaType == "show" || mediaType == "series" {
			mediaType = "tv"
		}

		if mediaType != "movie" && mediaType != "tv" {
			continue
		}

		tmdbID := req.Media.TMDBID
		imdbID := strings.TrimSpace(req.Media.IMDBID)

		var seasons []int
		if mediaType == "tv" {
			for _, s := range req.Seasons {
				// Status 5 is AVAILABLE in Overseerr. Skip seasons that are already available.
				if s.Status != 5 && s.SeasonNumber > 0 {
					seasons = append(seasons, s.SeasonNumber)
				}
			}
			// If all seasons had status 5 or seasons list was empty, but request is unavailable:
			if len(seasons) == 0 && len(req.Seasons) > 0 {
				for _, s := range req.Seasons {
					if s.SeasonNumber > 0 {
						seasons = append(seasons, s.SeasonNumber)
					}
				}
			}
			sort.Ints(seasons)
		}

		items = append(items, WatchlistItem{
			TMDBID:  tmdbID,
			IMDBID:  imdbID,
			Type:    mediaType,
			Seasons: seasons,
		})
	}

	return items, nil
}

func (e *WatchlistEngine) resolveTV(ctx context.Context, title, year string) (int, error) {
	tmdbClient := e.getTMDB()
	if tmdbClient == nil {
		return 0, errors.New("tmdb client not available")
	}
	show, err := tmdbClient.SearchTVBest(ctx, title, year)
	if err != nil {
		return 0, err
	}
	return show.ID, nil
}
