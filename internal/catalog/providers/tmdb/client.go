package tmdb

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"strata/internal/catalog"
)

const defaultBaseURL = "https://api.themoviedb.org/3"

// Option configures Client.
type Option func(*Client)

// WithBaseURL overrides the default TMDB API base URL.
func WithBaseURL(u string) Option {
	return func(c *Client) {
		c.baseURL = strings.TrimRight(u, "/")
	}
}

// WithHTTPClient overrides the underlying http.Client.
func WithHTTPClient(hc *http.Client) Option {
	return func(c *Client) {
		if hc != nil {
			c.http = hc
		}
	}
}

// WithProxy sets the proxy function for the HTTP client.
func WithProxy(p catalog.ProxyFunc) Option {
	return func(c *Client) {
		c.proxy = p
	}
}

// WithRetry sets the retry policy.
func WithRetry(r *catalog.RetryPolicy) Option {
	return func(c *Client) {
		c.retry = r
	}
}

// WithLimiter sets a custom rate limiter.
func WithLimiter(l *rate.Limiter) Option {
	return func(c *Client) {
		if l != nil {
			c.limiter = l
		}
	}
}

// Client is a TMDB API client with rate limiting.
type Client struct {
	mu      sync.RWMutex
	http    *http.Client
	limiter *rate.Limiter
	apiKey  string
	baseURL string
	retry   *catalog.RetryPolicy
	proxy   catalog.ProxyFunc
}

func (c *Client) getBaseURL() string {
	if c == nil || c.baseURL == "" {
		return defaultBaseURL
	}
	return c.baseURL
}

func (c *Client) getAPIKey() string {
	if c == nil {
		return ""
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.apiKey
}

// UpdateAPIKey updates the TMDB API key dynamically for hot reload.
func (c *Client) UpdateAPIKey(apiKey string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.apiKey = apiKey
}

// NewClient creates a TMDB client with 4 req/s rate limit (40/10s official).
func NewClient(apiKey string, opts ...Option) *Client {
	c := &Client{
		limiter: rate.NewLimiter(rate.Every(250*time.Millisecond), 1),
		apiKey:  apiKey,
		baseURL: defaultBaseURL,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.http == nil {
		c.http = catalog.NewClient(30*time.Second, c.proxy)
	}
	return c
}

// Movie is a minimal movie entry from TMDB discover/search.
type Movie struct {
	ID            int    `json:"id"`
	Title         string `json:"title"`
	OriginalTitle string `json:"original_title"`
	ReleaseDate   string `json:"release_date"`
	Language      string `json:"original_language"`
}

// DiscoverResponse is the paginated TMDB response.
type DiscoverResponse struct {
	Page    int     `json:"page"`
	Results []Movie `json:"results"`
}

// DiscoverMovies returns movies from TMDB discover endpoint.
func (c *Client) DiscoverMovies(ctx context.Context, lang string, dateGTE, dateLTE string, pages int) ([]Movie, error) {
	var all []Movie
	for page := 1; page <= pages; page++ {
		urlStr := fmt.Sprintf("%s/discover/movie?api_key=%s&primary_release_date.gte=%s&primary_release_date.lte=%s&with_original_language=%s&sort_by=popularity.desc&include_adult=false&include_video=false&page=%d",
			c.getBaseURL(), c.getAPIKey(), dateGTE, dateLTE, lang, page)

		movies, err := c.fetchDiscoverPage(ctx, urlStr)
		if err != nil {
			return all, err
		}
		all = append(all, movies...)
	}
	return all, nil
}

// DiscoverMoviesByRegion returns movies from a region-specific endpoint (now_playing, popular).
func (c *Client) DiscoverMoviesByRegion(ctx context.Context, endpoint, region string, pages int) ([]Movie, error) {
	var all []Movie
	for page := 1; page <= pages; page++ {
		urlStr := fmt.Sprintf("%s%s?api_key=%s&language=en-US&region=%s&page=%d",
			c.getBaseURL(), endpoint, c.getAPIKey(), region, page)

		movies, err := c.fetchDiscoverPage(ctx, urlStr)
		if err != nil {
			return all, err
		}
		all = append(all, movies...)
	}
	return all, nil
}

// TrendingMovies returns trending movies for the week.
func (c *Client) TrendingMovies(ctx context.Context, pages int) ([]Movie, error) {
	var all []Movie
	for page := 1; page <= pages; page++ {
		urlStr := fmt.Sprintf("%s/trending/movie/week?api_key=%s&page=%d",
			c.getBaseURL(), c.getAPIKey(), page)

		movies, err := c.fetchDiscoverPage(ctx, urlStr)
		if err != nil {
			return all, err
		}
		all = append(all, movies...)
	}
	return all, nil
}

// ExternalIDs returns the IMDB ID for a TMDB movie.
func (c *Client) ExternalIDs(ctx context.Context, tmdbID int) (string, error) {
	if err := c.limiter.Wait(ctx); err != nil {
		return "", err
	}

	urlStr := fmt.Sprintf("%s/movie/%d/external_ids?api_key=%s", c.getBaseURL(), tmdbID, c.getAPIKey())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return "", catalog.RedactError(err)
	}

	resp, err := catalog.DoWithPolicy(ctx, c.http, req, c.retry)
	if err != nil {
		return "", fmt.Errorf("tmdb: request error for movie/%d/external_ids: %w", tmdbID, catalog.RedactError(err))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return "", fmt.Errorf("tmdb: status %d for movie/%d/external_ids: %s", resp.StatusCode, tmdbID, strings.TrimSpace(string(b)))
	}

	var result struct {
		IMDBID string `json:"imdb_id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", fmt.Errorf("tmdb: decode error for movie/%d/external_ids: %w", tmdbID, err)
	}

	if result.IMDBID == "" {
		return "", fmt.Errorf("tmdb: movie/%d has no imdb_id", tmdbID)
	}

	return result.IMDBID, nil
}

// TVExternalIDs returns the IMDB ID for a TMDB TV show.
func (c *Client) TVExternalIDs(ctx context.Context, tmdbID int) (string, error) {
	if err := c.limiter.Wait(ctx); err != nil {
		return "", err
	}

	urlStr := fmt.Sprintf("%s/tv/%d/external_ids?api_key=%s", c.getBaseURL(), tmdbID, c.getAPIKey())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return "", catalog.RedactError(err)
	}

	resp, err := catalog.DoWithPolicy(ctx, c.http, req, c.retry)
	if err != nil {
		return "", fmt.Errorf("tmdb: request error for tv/%d/external_ids: %w", tmdbID, catalog.RedactError(err))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return "", fmt.Errorf("tmdb: status %d for tv/%d/external_ids: %s", resp.StatusCode, tmdbID, strings.TrimSpace(string(b)))
	}

	var result struct {
		IMDBID string `json:"imdb_id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", fmt.Errorf("tmdb: decode error for tv/%d/external_ids: %w", tmdbID, err)
	}

	if result.IMDBID == "" {
		return "", fmt.Errorf("tmdb: tv/%d has no imdb_id", tmdbID)
	}

	return result.IMDBID, nil
}

// MovieDetails returns full movie details including watch providers.
func (c *Client) MovieDetails(ctx context.Context, tmdbID int) (*MovieDetail, error) {
	if err := c.limiter.Wait(ctx); err != nil {
		return nil, err
	}

	urlStr := fmt.Sprintf("%s/movie/%d?api_key=%s&append_to_response=watch/providers", c.getBaseURL(), tmdbID, c.getAPIKey())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return nil, catalog.RedactError(err)
	}

	resp, err := catalog.DoWithPolicy(ctx, c.http, req, c.retry)
	if err != nil {
		return nil, fmt.Errorf("tmdb: request error for movie/%d: %w", tmdbID, catalog.RedactError(err))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("tmdb: status %d for movie/%d: %s", resp.StatusCode, tmdbID, strings.TrimSpace(string(b)))
	}

	var detail MovieDetail
	if err := json.NewDecoder(resp.Body).Decode(&detail); err != nil {
		return nil, fmt.Errorf("tmdb: decode error for movie/%d: %w", tmdbID, err)
	}

	return &detail, nil
}

// TVDetails returns full TV show details.
func (c *Client) TVDetails(ctx context.Context, tmdbID int) (*TVDetail, error) {
	if err := c.limiter.Wait(ctx); err != nil {
		return nil, err
	}

	urlStr := fmt.Sprintf("%s/tv/%d?api_key=%s&append_to_response=watch/providers", c.getBaseURL(), tmdbID, c.getAPIKey())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return nil, catalog.RedactError(err)
	}

	resp, err := catalog.DoWithPolicy(ctx, c.http, req, c.retry)
	if err != nil {
		return nil, fmt.Errorf("tmdb: request error for tv/%d: %w", tmdbID, catalog.RedactError(err))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("tmdb: status %d for tv/%d: %s", resp.StatusCode, tmdbID, strings.TrimSpace(string(b)))
	}

	var detail TVDetail
	if err := json.NewDecoder(resp.Body).Decode(&detail); err != nil {
		return nil, fmt.Errorf("tmdb: decode error for tv/%d: %w", tmdbID, err)
	}

	return &detail, nil
}

// TVAlternativeTitles returns the titles a show is also released under. Release
// names often use the local title ("L'amica geniale" for "My Brilliant Friend")
// or the source novel ("Wool" for "Silo"), so matching on Name alone rejects
// legitimate torrents.
func (c *Client) TVAlternativeTitles(ctx context.Context, tmdbID int) ([]string, error) {
	if err := c.limiter.Wait(ctx); err != nil {
		return nil, err
	}

	urlStr := fmt.Sprintf("%s/tv/%d/alternative_titles?api_key=%s", c.getBaseURL(), tmdbID, c.getAPIKey())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return nil, catalog.RedactError(err)
	}

	resp, err := catalog.DoWithPolicy(ctx, c.http, req, c.retry)
	if err != nil {
		return nil, fmt.Errorf("tmdb: request error for tv/%d/alternative_titles: %w", tmdbID, catalog.RedactError(err))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("tmdb: status %d for tv/%d/alternative_titles: %s", resp.StatusCode, tmdbID, strings.TrimSpace(string(b)))
	}

	var payload struct {
		Results []struct {
			Title string `json:"title"`
		} `json:"results"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, fmt.Errorf("tmdb: decode error for tv/%d/alternative_titles: %w", tmdbID, err)
	}

	titles := make([]string, 0, len(payload.Results))
	for _, r := range payload.Results {
		if r.Title != "" {
			titles = append(titles, r.Title)
		}
	}
	return titles, nil
}

// DiscoverTV returns TV shows from TMDB discover.
func (c *Client) DiscoverTV(ctx context.Context, lang string, dateGTE, dateLTE string, pages int) ([]TVShow, error) {
	var all []TVShow
	for page := 1; page <= pages; page++ {
		urlStr := fmt.Sprintf("%s/discover/tv?api_key=%s&first_air_date.gte=%s&first_air_date.lte=%s&with_original_language=%s&sort_by=popularity.desc&page=%d",
			c.getBaseURL(), c.getAPIKey(), dateGTE, dateLTE, lang, page)

		shows, err := c.fetchTVPage(ctx, urlStr)
		if err != nil {
			return all, err
		}
		all = append(all, shows...)
	}
	return all, nil
}

// TVOnTheAir returns TV shows currently on the air.
func (c *Client) TVOnTheAir(ctx context.Context, pages int) ([]TVShow, error) {
	return c.fetchTVListEndpoint(ctx, "/tv/on_the_air", pages)
}

// TVAiringToday returns TV shows airing today.
func (c *Client) TVAiringToday(ctx context.Context, pages int) ([]TVShow, error) {
	return c.fetchTVListEndpoint(ctx, "/tv/airing_today", pages)
}

// TVPopular returns popular TV shows.
func (c *Client) TVPopular(ctx context.Context, pages int) ([]TVShow, error) {
	return c.fetchTVListEndpoint(ctx, "/tv/popular", pages)
}

// TVTrending returns trending TV shows for the week.
func (c *Client) TVTrending(ctx context.Context, pages int) ([]TVShow, error) {
	var all []TVShow
	for page := 1; page <= pages; page++ {
		urlStr := fmt.Sprintf("%s/trending/tv/week?api_key=%s&page=%d",
			c.getBaseURL(), c.getAPIKey(), page)

		shows, err := c.fetchTVPage(ctx, urlStr)
		if err != nil {
			return all, err
		}
		all = append(all, shows...)
	}
	return all, nil
}

// SearchMovie searches for a movie by query and optional year.
func (c *Client) SearchMovie(ctx context.Context, query, year string) (int, error) {
	if err := c.limiter.Wait(ctx); err != nil {
		return 0, err
	}

	urlStr := fmt.Sprintf("%s/search/movie?api_key=%s&query=%s&page=1",
		c.getBaseURL(), c.getAPIKey(), url.QueryEscape(query))
	if year != "" {
		urlStr += "&year=" + year
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return 0, catalog.RedactError(err)
	}

	resp, err := catalog.DoWithPolicy(ctx, c.http, req, c.retry)
	if err != nil {
		return 0, catalog.RedactError(err)
	}
	defer resp.Body.Close()

	var result struct {
		Results []struct {
			ID int `json:"id"`
		} `json:"results"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return 0, err
	}

	if len(result.Results) == 0 {
		return 0, fmt.Errorf("no results for %q", query)
	}

	return result.Results[0].ID, nil
}

// SearchMovies returns the first page of matches for a free-text title.
func (c *Client) SearchMovies(ctx context.Context, query, year string) ([]Movie, error) {
	urlStr := fmt.Sprintf("%s/search/movie?api_key=%s&query=%s&page=1",
		c.getBaseURL(), c.getAPIKey(), url.QueryEscape(query))
	if year != "" {
		urlStr += "&year=" + year
	}
	return c.fetchDiscoverPage(ctx, urlStr)
}

// SearchTV returns the first page of matches for a show name.
func (c *Client) SearchTV(ctx context.Context, query, firstAirYear string) ([]TVShow, error) {
	urlStr := fmt.Sprintf("%s/search/tv?api_key=%s&query=%s&page=1",
		c.getBaseURL(), c.getAPIKey(), url.QueryEscape(query))
	if firstAirYear != "" {
		urlStr += "&first_air_date_year=" + firstAirYear
	}
	return c.fetchTVPage(ctx, urlStr)
}

// SearchMovieBest returns the best-matching Movie for a free-text title (and optional year),
// using the same response shape as Discover/Popular so callers get title/release_date/language.
func (c *Client) SearchMovieBest(ctx context.Context, query, year string) (Movie, error) {
	movies, err := c.SearchMovies(ctx, query, year)
	if err != nil {
		return Movie{}, err
	}
	if len(movies) == 0 {
		return Movie{}, fmt.Errorf("no results for %q", query)
	}
	return movies[0], nil
}

// SearchTVBest returns the best-matching show for a free-text name, the TV twin of
// SearchMovieBest. Episode stubs written before the show id was persisted carry no
// id at all, so the only way back to TMDB for those is the show's own name.
func (c *Client) SearchTVBest(ctx context.Context, query string, firstAirYear string) (TVShow, error) {
	shows, err := c.SearchTV(ctx, query, firstAirYear)
	if err != nil {
		return TVShow{}, err
	}
	if len(shows) == 0 {
		return TVShow{}, fmt.Errorf("no TV results for %q", query)
	}
	return shows[0], nil
}

func (c *Client) fetchDiscoverPage(ctx context.Context, urlStr string) ([]Movie, error) {
	if err := c.limiter.Wait(ctx); err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return nil, catalog.RedactError(err)
	}

	resp, err := catalog.DoWithPolicy(ctx, c.http, req, c.retry)
	if err != nil {
		return nil, catalog.RedactError(err)
	}
	defer resp.Body.Close()

	var result DiscoverResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}

	return result.Results, nil
}

func (c *Client) fetchTVPage(ctx context.Context, urlStr string) ([]TVShow, error) {
	if err := c.limiter.Wait(ctx); err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return nil, catalog.RedactError(err)
	}

	resp, err := catalog.DoWithPolicy(ctx, c.http, req, c.retry)
	if err != nil {
		return nil, catalog.RedactError(err)
	}
	defer resp.Body.Close()

	// catalog.Do only retries 5xx, so a 401 or a 429 arrives here with an error body
	// that decodes to zero results. Reported as "no show", the reaper would read a
	// rate limit as a title that does not exist.
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("TMDB answered %d", resp.StatusCode)
	}

	var result struct {
		Results []TVShow `json:"results"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}

	return result.Results, nil
}

func (c *Client) fetchTVListEndpoint(ctx context.Context, endpoint string, pages int) ([]TVShow, error) {
	var all []TVShow
	for page := 1; page <= pages; page++ {
		urlStr := fmt.Sprintf("%s%s?api_key=%s&page=%d", c.getBaseURL(), endpoint, c.getAPIKey(), page)

		shows, err := c.fetchTVPage(ctx, urlStr)
		if err != nil {
			return all, err
		}
		all = append(all, shows...)
	}
	return all, nil
}

// MovieDetail is the full movie details response from TMDB.
type MovieDetail struct {
	ID             int                    `json:"id"`
	Title          string                 `json:"title"`
	IMDBID         string                 `json:"imdb_id"`
	ReleaseDate    string                 `json:"release_date"`
	Runtime        int                    `json:"runtime"`
	WatchProviders map[string]interface{} `json:"watch/providers"`
}

// TVShow is a minimal TV show entry from TMDB.
type TVShow struct {
	ID           int    `json:"id"`
	Name         string `json:"name"`
	OriginalName string `json:"original_name"`
	FirstAirDate string `json:"first_air_date"`
	Language     string `json:"original_language"`
	GenreIDs     []int  `json:"genre_ids"`
}

// TVDetail is the full TV show details response from TMDB.
type TVDetail struct {
	ID               int          `json:"id"`
	Name             string       `json:"name"`
	OriginalName     string       `json:"original_name"`
	FirstAirDate     string       `json:"first_air_date"`
	LastAirDate      string       `json:"last_air_date"`
	NextEpisodeToAir *NextEpisode `json:"next_episode_to_air"`
	NumberOfSeasons  int          `json:"number_of_seasons"`
	Seasons          []Season     `json:"seasons"`
	WatchProviders   interface{}  `json:"watch/providers"`
}

// NextEpisode is TMDB's next_episode_to_air: the first episode of the show that
// has not aired yet. Everything before it in that season has aired.
type NextEpisode struct {
	SeasonNumber  int    `json:"season_number"`
	EpisodeNumber int    `json:"episode_number"`
	AirDate       string `json:"air_date"`
}

// TVLocalizedNames returns the show's name in each of the given TMDB language tags.
// A release often uses the localized title ("Operazione speciale: Lioness"), which
// alternative_titles does not always carry. Duplicates and blanks are dropped.
func (c *Client) TVLocalizedNames(ctx context.Context, tmdbID int, languages []string) []string {
	var names []string
	seen := make(map[string]bool)
	for _, lang := range languages {
		if err := c.limiter.Wait(ctx); err != nil {
			return names
		}
		urlStr := fmt.Sprintf("%s/tv/%d?api_key=%s&language=%s", c.getBaseURL(), tmdbID, c.getAPIKey(), url.QueryEscape(lang))
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
		if err != nil {
			continue
		}
		resp, err := catalog.DoWithPolicy(ctx, c.http, req, c.retry)
		if err != nil {
			continue
		}
		var payload struct {
			Name string `json:"name"`
		}
		err = json.NewDecoder(resp.Body).Decode(&payload)
		resp.Body.Close()
		if err != nil || payload.Name == "" || seen[payload.Name] {
			continue
		}
		seen[payload.Name] = true
		names = append(names, payload.Name)
	}
	return names
}

// Season represents a TV season.
type Season struct {
	SeasonNumber int `json:"season_number"`
	EpisodeCount int `json:"episode_count"`
}

// HasPremiumProvider checks if a movie/show is available on premium streaming in Italy.
func HasPremiumProvider(providers interface{}) bool {
	if providers == nil {
		return false
	}

	pm, ok := providers.(map[string]interface{})
	if !ok {
		return false
	}

	results, ok := pm["results"].(map[string]interface{})
	if !ok {
		return false
	}

	it, ok := results["IT"].(map[string]interface{})
	if !ok {
		return false
	}

	flatrate, ok := it["flatrate"].([]interface{})
	if !ok {
		return false
	}

	premiumIDs := map[int]bool{8: true, 9: true, 337: true, 531: true}
	for _, p := range flatrate {
		pm, ok := p.(map[string]interface{})
		if !ok {
			continue
		}
		if id, ok := pm["provider_id"].(float64); ok && premiumIDs[int(id)] {
			return true
		}
	}

	return false
}
