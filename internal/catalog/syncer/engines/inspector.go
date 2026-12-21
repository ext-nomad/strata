package engines

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"strata/internal/catalog"
	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/providers/tmdb"
	"strata/internal/config"
	"strata/internal/services"
	"strata/pkg/logging"
)

// StreamInspection represents inspection data for a single torrent release.
type StreamInspection struct {
	Title        string               `json:"title"`
	Source       string               `json:"source"`
	Indexer      string               `json:"indexer,omitempty"`
	InfoHash     string               `json:"info_hash,omitempty"`
	DownloadURL  string               `json:"download_url,omitempty"`
	SizeGB       float64              `json:"size_gb"`
	Seeders      int                  `json:"seeders"`
	Passed       bool                 `json:"passed"`
	RejectReason string               `json:"reject_reason,omitempty"`
	RejectDetail string               `json:"reject_detail,omitempty"`
	Is4K         bool                 `json:"is_4k"`
	Score        int                  `json:"score"`
	Breakdown    []ScoreBreakdownItem `json:"breakdown,omitempty"`
	Season       int                  `json:"season,omitempty"`
	Episode      int                  `json:"episode,omitempty"`
	IsFullpack   bool                 `json:"is_fullpack,omitempty"`
}

// MovieInspectResult holds the outcome of inspecting movie releases.
type MovieInspectResult struct {
	Title        string             `json:"title"`
	Year         int                `json:"year"`
	IMDBID       string             `json:"imdb_id"`
	TMDBID       int                `json:"tmdb_id"`
	TotalStreams int                `json:"total_streams"`
	PassedCount  int                `json:"passed_count"`
	RejectCounts map[string]int     `json:"reject_counts"`
	Winner       *StreamInspection  `json:"winner,omitempty"`
	Streams      []StreamInspection `json:"streams"`
}

// TVInspectResult holds the outcome of inspecting TV show releases.
type TVInspectResult struct {
	Title        string             `json:"title"`
	IMDBID       string             `json:"imdb_id"`
	TMDBID       int                `json:"tmdb_id"`
	KnownTitles  []string           `json:"known_titles"`
	TotalStreams int                `json:"total_streams"`
	PassedCount  int                `json:"passed_count"`
	RejectCounts map[string]int     `json:"reject_counts"`
	Streams      []StreamInspection `json:"streams"`
}

// SeerrRequestInspect mirrors an unavailable request from Seerr for inspection.
type SeerrRequestInspect struct {
	ID        int    `json:"id"`
	Status    int    `json:"status"`
	Type      string `json:"type"`
	TMDBID    int    `json:"tmdb_id"`
	IMDBID    string `json:"imdb_id"`
	Title     string `json:"title"`
	Year      string `json:"year"`
	Seasons   []int  `json:"seasons,omitempty"`
	Requester string `json:"requester,omitempty"`
}

// Inspector provides standalone diagnostics and inspection for catalog syncer engines.
type Inspector struct {
	cfg         *config.Config
	services    *services.Container
	movieWorker *MovieWorker
	tvWorker    *TVWorker
	httpClient  *http.Client
}

// NewInspector creates an Inspector configured from the provided Strata config.
func NewInspector(cfg *config.Config, svc *services.Container) *Inspector {
	if svc == nil {
		svc = services.NewContainer(cfg, nil, nil)
	}
	logger := logging.NewStd("Inspector", os.Stdout)

	movieCfg := MovieWorkerConfig{
		Services:  svc,
		MoviesDir: cfg.Storage.PhysicalSourcePath,
		LogsDir:   filepath.Join(os.TempDir(), "strata-inspect-logs"),
		Logger:    logger,
		Language:  cfg.Language,
		Weights:   cfg.QualityScoringConfig.MovieWeights(),
	}

	tvCfg := TVWorkerConfig{
		Services: svc,
		TVDir:    cfg.Storage.PhysicalSourcePath,
		LogsDir:  filepath.Join(os.TempDir(), "strata-inspect-logs"),
		Logger:   logger,
		Language: cfg.Language,
		Weights:  cfg.QualityScoringConfig.TVWeights(),
	}

	return &Inspector{
		cfg:         cfg,
		services:    svc,
		movieWorker: NewMovieWorker(movieCfg),
		tvWorker:    NewTVWorker(tvCfg),
		httpClient:  catalog.NewClient(20*time.Second, svc.GetProxyFunc()),
	}
}

// InspectMovie evaluates all releases from Prowlarr/Torrentio for a movie and returns
// detailed pass/reject reasons and score breakdowns.
func (insp *Inspector) InspectMovie(ctx context.Context, imdbID, title string, year int) (*MovieInspectResult, error) {
	tmdbClient := insp.services.GetTMDB()
	prowlarrClient := insp.services.GetProwlarr()
	torrentioClient := insp.services.GetTorrentio()

	if tmdbClient != nil && (imdbID == "" || title == "" || year == 0) {
		if imdbID != "" && (title == "" || year == 0) {
			// Try finding movie by IMDB ID via TMDB if needed
		} else if title != "" {
			yrStr := ""
			if year > 0 {
				yrStr = strconv.Itoa(year)
			}
			m, err := tmdbClient.SearchMovieBest(ctx, title, yrStr)
			if err == nil && m.ID > 0 {
				if title == "" {
					title = m.Title
				}
				if year == 0 && len(m.ReleaseDate) >= 4 {
					year, _ = strconv.Atoi(m.ReleaseDate[:4])
				}
				extIMDB, _ := tmdbClient.ExternalIDs(ctx, m.ID)
				if imdbID == "" && extIMDB != "" {
					imdbID = extIMDB
				}
			}
		}
	}

	var allStreams []prowlarr.Stream
	var unresolvedStreams []prowlarr.Stream

	// 1. Fetch from Prowlarr with keep gate (exact same code path as MovieWorker)
	if prowlarrClient != nil {
		keep := func(s prowlarr.Stream) bool {
			ms, _ := insp.movieWorker.classifyMovieStream(s)
			return ms != nil
		}
		resolved, unresolved, filteredOut, _, err := prowlarrClient.FetchTorrentsDetailed(ctx, imdbID, "movie", title, year, keep)
		if err == nil {
			allStreams = append(allStreams, resolved...)
			allStreams = append(allStreams, filteredOut...)
			unresolvedStreams = append(unresolvedStreams, unresolved...)
		}
	}

	// 2. Fetch from Torrentio
	if torrentioClient != nil && imdbID != "" {
		ts, err := torrentioClient.FetchMovieStreams(ctx, imdbID)
		if err == nil {
			allStreams = append(allStreams, torrentioToProwlarrStreams(ts)...)
		}
	}

	allStreams = dedupStreamsByHash(allStreams)

	res := &MovieInspectResult{
		Title:        title,
		Year:         year,
		IMDBID:       imdbID,
		TotalStreams: len(allStreams),
		RejectCounts: make(map[string]int),
		Streams:      make([]StreamInspection, 0, len(allStreams)),
	}

	for _, s := range allStreams {
		item := insp.inspectMovieStream(s)
		res.Streams = append(res.Streams, item)
		if item.Passed {
			res.PassedCount++
		} else {
			res.RejectCounts[item.RejectReason]++
		}
	}

	for _, s := range unresolvedStreams {
		seeders := resolveStreamSeeders(extractSeeders(s.Title), s.Seeders)
		item := StreamInspection{
			Title:        s.Title,
			Source:       "Prowlarr",
			Indexer:      s.Indexer,
			DownloadURL:  s.DownloadURL,
			SizeGB:       s.SizeGB,
			Seeders:      seeders,
			Passed:       false,
			RejectReason: "hash_resolution_failed",
			RejectDetail: fmt.Sprintf("Prowlarr download proxy could not resolve infohash (%s)", s.DownloadURL),
		}
		res.Streams = append(res.Streams, item)
		res.RejectCounts["hash_resolution_failed"]++
	}
	res.TotalStreams = len(res.Streams)

	// Sort streams: passed first (by score desc, 4K first), then rejected by seeders desc
	sort.SliceStable(res.Streams, func(i, j int) bool {
		if res.Streams[i].Passed != res.Streams[j].Passed {
			return res.Streams[i].Passed
		}
		if res.Streams[i].Passed {
			if res.Streams[i].Score != res.Streams[j].Score {
				return res.Streams[i].Score > res.Streams[j].Score
			}
			return res.Streams[i].Is4K && !res.Streams[j].Is4K
		}
		return res.Streams[i].Seeders > res.Streams[j].Seeders
	})

	if res.PassedCount > 0 {
		winner := res.Streams[0]
		res.Winner = &winner
	}

	return res, nil
}

func (insp *Inspector) inspectMovieStream(s prowlarr.Stream) StreamInspection {
	res := insp.movieWorker.classifyMovieStreamDetailed(s)

	src := "Prowlarr"
	if s.Indexer == "Torrentio" || (strings.HasPrefix(s.Name, "Torrentio") && s.Indexer == "") {
		src = "Torrentio"
	}

	item := StreamInspection{
		Title:        s.Title,
		Source:       src,
		Indexer:      s.Indexer,
		InfoHash:     s.InfoHash,
		SizeGB:       res.SizeGB,
		Seeders:      res.Seeders,
		Is4K:         res.Is4K,
		Passed:       res.Stream != nil,
		RejectReason: res.RejectReason,
		RejectDetail: res.RejectDetail,
		Breakdown:    res.Breakdown,
	}

	if res.Stream != nil {
		item.Score = res.Stream.QualityScore
	}
	return item
}

// InspectTV evaluates releases for a TV show across specified seasons.
func (insp *Inspector) InspectTV(ctx context.Context, imdbID, showName string, tmdbID int, seasons ...int) (*TVInspectResult, error) {
	tmdbClient := insp.services.GetTMDB()
	prowlarrClient := insp.services.GetProwlarr()
	torrentioClient := insp.services.GetTorrentio()

	if tmdbClient != nil && (tmdbID == 0 || imdbID == "" || showName == "") {
		if tmdbID == 0 && showName != "" {
			s, err := tmdbClient.SearchTVBest(ctx, showName, "")
			if err == nil && s.ID > 0 {
				tmdbID = s.ID
				if showName == "" {
					showName = s.Name
				}
			}
		}
		if tmdbID > 0 {
			if imdbID == "" {
				imdbID, _ = tmdbClient.TVExternalIDs(ctx, tmdbID)
			}
		}
	}

	var details *tmdb.TVDetail
	if tmdbClient != nil && tmdbID > 0 {
		details, _ = tmdbClient.TVDetails(ctx, tmdbID)
	}

	var knownTitles []string
	if tmdbClient != nil && tmdbID > 0 {
		knownTitles = insp.tvWorker.showKnownTitles(ctx, tmdbID, details)
	}

	var allStreams []prowlarr.Stream
	var unresolvedStreams []prowlarr.Stream

	// 1. Prowlarr with keep gate (exact same code path as TVWorker)
	if prowlarrClient != nil {
		keep := func(s prowlarr.Stream) bool {
			return insp.tvWorker.classifyStream(s) != nil
		}
		resolved, unresolved, filteredOut, _, err := prowlarrClient.FetchTorrentsDetailed(ctx, imdbID, "series", showName, 0, keep, seasons...)
		if err == nil {
			allStreams = append(allStreams, resolved...)
			allStreams = append(allStreams, filteredOut...)
			unresolvedStreams = append(unresolvedStreams, unresolved...)
		}
	}

	// 2. Fetch from Torrentio
	if torrentioClient != nil && imdbID != "" {
		for _, s := range seasons {
			ts, err := torrentioClient.FetchEpisodeStreams(ctx, imdbID, s, 1)
			if err == nil {
				allStreams = append(allStreams, torrentioToProwlarrStreams(ts)...)
			}
		}
	}

	allStreams = dedupStreamsByHash(allStreams)

	res := &TVInspectResult{
		Title:        showName,
		IMDBID:       imdbID,
		TMDBID:       tmdbID,
		KnownTitles:  knownTitles,
		TotalStreams: len(allStreams),
		RejectCounts: make(map[string]int),
		Streams:      make([]StreamInspection, 0, len(allStreams)),
	}

	startSeason := 1
	endSeason := 999
	if len(seasons) > 0 {
		startSeason = seasons[0]
		endSeason = seasons[len(seasons)-1]
	}

	tmdbSeasonEps := make(map[int]int)
	if details != nil {
		for _, s := range details.Seasons {
			if s.SeasonNumber > 0 {
				tmdbSeasonEps[s.SeasonNumber] = s.EpisodeCount
			}
		}
	}

	for _, s := range allStreams {
		item := insp.inspectTVStream(s, startSeason, endSeason, tmdbSeasonEps)
		res.Streams = append(res.Streams, item)
		if item.Passed {
			res.PassedCount++
		} else {
			res.RejectCounts[item.RejectReason]++
		}
	}

	for _, s := range unresolvedStreams {
		seeders := resolveStreamSeeders(extractSeeders(s.Title), s.Seeders)
		item := StreamInspection{
			Title:        s.Title,
			Source:       "Prowlarr",
			Indexer:      s.Indexer,
			DownloadURL:  s.DownloadURL,
			SizeGB:       s.SizeGB,
			Seeders:      seeders,
			Passed:       false,
			RejectReason: "hash_resolution_failed",
			RejectDetail: fmt.Sprintf("Prowlarr download proxy could not resolve infohash (%s)", s.DownloadURL),
		}
		res.Streams = append(res.Streams, item)
		res.RejectCounts["hash_resolution_failed"]++
	}
	res.TotalStreams = len(res.Streams)

	// Sort streams: passed first by score desc, then by seeders desc
	sort.SliceStable(res.Streams, func(i, j int) bool {
		if res.Streams[i].Passed != res.Streams[j].Passed {
			return res.Streams[i].Passed
		}
		if res.Streams[i].Passed {
			return res.Streams[i].Score > res.Streams[j].Score
		}
		return res.Streams[i].Seeders > res.Streams[j].Seeders
	})

	return res, nil
}

func (insp *Inspector) inspectTVStream(s prowlarr.Stream, startSeason, endSeason int, tmdbSeasonEps map[int]int) StreamInspection {
	res := insp.tvWorker.classifyStreamDetailed(s)

	src := "Prowlarr"
	if s.Indexer == "Torrentio" || (strings.HasPrefix(s.Name, "Torrentio") && s.Indexer == "") {
		src = "Torrentio"
	}

	item := StreamInspection{
		Title:        s.Title,
		Source:       src,
		Indexer:      s.Indexer,
		InfoHash:     s.InfoHash,
		SizeGB:       s.SizeGB,
		Seeders:      res.Seeders,
		Is4K:         res.Is4K,
		Passed:       false,
		RejectReason: res.RejectReason,
		RejectDetail: res.RejectDetail,
		Breakdown:    res.Breakdown,
	}

	if res.Stream == nil {
		return item
	}

	item.Season = res.Stream.Season
	item.Episode = res.Stream.EpisodeNum
	item.IsFullpack = res.Stream.IsFullpack

	if reason, detail := checkTVStreamRange(res.Stream, res.SeasonSpan, startSeason, endSeason, tmdbSeasonEps); reason != "" {
		item.Passed = false
		item.RejectReason = reason
		item.RejectDetail = detail
		item.Breakdown = nil
		return item
	}

	item.Passed = true
	item.Score = res.Stream.Priority
	return item
}

// FetchSeerrRequests retrieves all unavailable requests currently pending in Seerr.
func (insp *Inspector) FetchSeerrRequests(ctx context.Context) ([]SeerrRequestInspect, error) {
	seerrClient := insp.services.GetSeerr()
	tmdbClient := insp.services.GetTMDB()
	if seerrClient == nil {
		return nil, fmt.Errorf("seerr is not enabled or configured")
	}

	requests, err := fetchSeerrRequests(ctx, insp.httpClient, insp.services.GetRetryPolicy(), seerrClient)
	if err != nil {
		return nil, err
	}

	var results []SeerrRequestInspect
	for _, r := range requests {
		if r.Status == 3 || r.Media.Status == 5 {
			continue // Declined or Available
		}

		mediaType := strings.ToLower(r.Type)
		if mediaType == "" {
			mediaType = strings.ToLower(r.Media.MediaType)
		}
		if mediaType == "show" || mediaType == "series" {
			mediaType = "tv"
		}

		var seasons []int
		for _, s := range r.Seasons {
			if s.Status != 5 && s.SeasonNumber > 0 {
				seasons = append(seasons, s.SeasonNumber)
			}
		}

		title := ""
		year := ""
		if tmdbClient != nil && r.Media.TMDBID > 0 {
			if mediaType == "movie" {
				if d, err := tmdbClient.MovieDetails(ctx, r.Media.TMDBID); err == nil && d != nil {
					title = d.Title
					if len(d.ReleaseDate) >= 4 {
						year = d.ReleaseDate[:4]
					}
				}
			} else {
				if d, err := tmdbClient.TVDetails(ctx, r.Media.TMDBID); err == nil && d != nil {
					title = d.Name
					if len(d.FirstAirDate) >= 4 {
						year = d.FirstAirDate[:4]
					}
				}
			}
		}

		results = append(results, SeerrRequestInspect{
			ID:      r.ID,
			Status:  r.Status,
			Type:    mediaType,
			TMDBID:  r.Media.TMDBID,
			IMDBID:  r.Media.IMDBID,
			Title:   title,
			Year:    year,
			Seasons: seasons,
		})
	}

	return results, nil
}
