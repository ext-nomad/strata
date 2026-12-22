package tmdb

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"golang.org/x/time/rate"

	"strata/internal/catalog"
)

func newTestClient(serverURL string, apiKey string) *Client {
	return NewClient(
		apiKey,
		WithBaseURL(serverURL),
		WithRetry(catalog.NewRetryPolicy(1, 0)),
		WithLimiter(rate.NewLimiter(rate.Inf, 100)),
	)
}

func TestClient_UpdateAPIKey(t *testing.T) {
	var lastKey atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastKey.Store(r.URL.Query().Get("api_key"))
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"results": [{"id": 101, "title": "Test"}]}`)
	}))
	defer srv.Close()

	client := newTestClient(srv.URL, "key1")

	ctx := context.Background()
	_, err := client.DiscoverMovies(ctx, "en", "2024-01-01", "2024-01-31", 1)
	if err != nil {
		t.Fatalf("DiscoverMovies failed: %v", err)
	}
	if k, _ := lastKey.Load().(string); k != "key1" {
		t.Errorf("expected initial api_key 'key1', got %q", k)
	}

	client.UpdateAPIKey("key2")
	_, err = client.DiscoverMovies(ctx, "en", "2024-01-01", "2024-01-31", 1)
	if err != nil {
		t.Fatalf("DiscoverMovies after UpdateAPIKey failed: %v", err)
	}
	if k, _ := lastKey.Load().(string); k != "key2" {
		t.Errorf("expected updated api_key 'key2', got %q", k)
	}
}

func TestClient_EndpointsParsingAndQueries(t *testing.T) {
	mux := http.NewServeMux()

	mux.HandleFunc("/discover/movie", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("api_key") != "key1" ||
			q.Get("primary_release_date.gte") != "2024-01-01" ||
			q.Get("primary_release_date.lte") != "2024-01-31" ||
			q.Get("with_original_language") != "en" ||
			q.Get("page") != "1" {
			http.Error(w, "bad query", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"page": 1, "results": [{"id": 1, "title": "Movie One", "original_title": "Movie One", "release_date": "2024-01-15", "original_language": "en"}]}`))
	})

	mux.HandleFunc("/movie/1/external_ids", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("api_key") != "key1" {
			http.Error(w, "bad key", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"imdb_id": "tt1234567"}`))
	})

	mux.HandleFunc("/tv/2/external_ids", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("api_key") != "key1" {
			http.Error(w, "bad key", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"imdb_id": "tt7654321"}`))
	})

	mux.HandleFunc("/movie/1", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("append_to_response") != "watch/providers" {
			http.Error(w, "missing append_to_response", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"id": 1, "title": "Movie One", "imdb_id": "tt1234567", "release_date": "2024-01-15", "runtime": 120, "watch/providers": {"results": {"IT": {"flatrate": [{"provider_id": 8}]}}}}`))
	})

	mux.HandleFunc("/tv/2", func(w http.ResponseWriter, r *http.Request) {
		if lang := r.URL.Query().Get("language"); lang != "" {
			w.Header().Set("Content-Type", "application/json")
			if lang == "it-IT" {
				w.Write([]byte(`{"name": "Show in Italian"}`))
			} else {
				w.Write([]byte(`{"name": "Show in French"}`))
			}
			return
		}
		if r.URL.Query().Get("append_to_response") != "watch/providers" {
			http.Error(w, "missing append_to_response", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"id": 2, "name": "Show Two", "original_name": "Show Two", "first_air_date": "2024-02-01", "number_of_seasons": 3, "watch/providers": {}}`))
	})

	mux.HandleFunc("/search/movie", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("query") != "Inception" || q.Get("year") != "2010" {
			http.Error(w, "bad query params", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"results": [{"id": 27205}]}`))
	})

	mux.HandleFunc("/search/tv", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("query") != "Breaking Bad" || q.Get("first_air_date_year") != "2008" {
			http.Error(w, "bad query params", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"results": [{"id": 1396, "name": "Breaking Bad", "original_name": "Breaking Bad"}]}`))
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	client := newTestClient(srv.URL, "key1")
	ctx := context.Background()

	// 1. DiscoverMovies
	movies, err := client.DiscoverMovies(ctx, "en", "2024-01-01", "2024-01-31", 1)
	if err != nil {
		t.Fatalf("DiscoverMovies: %v", err)
	}
	if len(movies) != 1 || movies[0].Title != "Movie One" || movies[0].ID != 1 {
		t.Errorf("unexpected DiscoverMovies result: %+v", movies)
	}

	// 2. ExternalIDs
	imdbID, err := client.ExternalIDs(ctx, 1)
	if err != nil {
		t.Fatalf("ExternalIDs: %v", err)
	}
	if imdbID != "tt1234567" {
		t.Errorf("expected imdb_id tt1234567, got %q", imdbID)
	}

	// 3. TVExternalIDs
	tvIMDB, err := client.TVExternalIDs(ctx, 2)
	if err != nil {
		t.Fatalf("TVExternalIDs: %v", err)
	}
	if tvIMDB != "tt7654321" {
		t.Errorf("expected imdb_id tt7654321, got %q", tvIMDB)
	}

	// 4. MovieDetails
	movieDetail, err := client.MovieDetails(ctx, 1)
	if err != nil {
		t.Fatalf("MovieDetails: %v", err)
	}
	if movieDetail.ID != 1 || movieDetail.Title != "Movie One" || movieDetail.Runtime != 120 {
		t.Errorf("unexpected MovieDetails: %+v", movieDetail)
	}

	// 5. TVDetails
	tvDetail, err := client.TVDetails(ctx, 2)
	if err != nil {
		t.Fatalf("TVDetails: %v", err)
	}
	if tvDetail.ID != 2 || tvDetail.Name != "Show Two" || tvDetail.NumberOfSeasons != 3 {
		t.Errorf("unexpected TVDetails: %+v", tvDetail)
	}

	// 6. SearchMovie
	movieID, err := client.SearchMovie(ctx, "Inception", "2010")
	if err != nil {
		t.Fatalf("SearchMovie: %v", err)
	}
	if movieID != 27205 {
		t.Errorf("expected movie ID 27205, got %d", movieID)
	}

	// 7. SearchTV
	shows, err := client.SearchTV(ctx, "Breaking Bad", "2008")
	if err != nil {
		t.Fatalf("SearchTV: %v", err)
	}
	if len(shows) != 1 || shows[0].ID != 1396 || shows[0].Name != "Breaking Bad" {
		t.Errorf("unexpected SearchTV: %+v", shows)
	}

	// 8. TVLocalizedNames
	names := client.TVLocalizedNames(ctx, 2, []string{"it-IT", "fr-FR"})
	if len(names) != 2 || names[0] != "Show in Italian" || names[1] != "Show in French" {
		t.Errorf("unexpected TVLocalizedNames: %v", names)
	}
}

func TestHasPremiumProvider(t *testing.T) {
	tests := []struct {
		name      string
		providers interface{}
		want      bool
	}{
		{
			name:      "nil providers",
			providers: nil,
			want:      false,
		},
		{
			name:      "wrong type string",
			providers: "not-a-map",
			want:      false,
		},
		{
			name:      "empty map",
			providers: map[string]interface{}{},
			want:      false,
		},
		{
			name: "no IT key",
			providers: map[string]interface{}{
				"results": map[string]interface{}{
					"US": map[string]interface{}{
						"flatrate": []interface{}{
							map[string]interface{}{"provider_id": float64(8)},
						},
					},
				},
			},
			want: false,
		},
		{
			name: "IT flatrate non-premium provider",
			providers: map[string]interface{}{
				"results": map[string]interface{}{
					"IT": map[string]interface{}{
						"flatrate": []interface{}{
							map[string]interface{}{"provider_id": float64(9999)},
						},
					},
				},
			},
			want: false,
		},
		{
			name: "IT flatrate Netflix (8)",
			providers: map[string]interface{}{
				"results": map[string]interface{}{
					"IT": map[string]interface{}{
						"flatrate": []interface{}{
							map[string]interface{}{"provider_id": float64(8)},
						},
					},
				},
			},
			want: true,
		},
		{
			name: "IT flatrate Amazon Prime (9)",
			providers: map[string]interface{}{
				"results": map[string]interface{}{
					"IT": map[string]interface{}{
						"flatrate": []interface{}{
							map[string]interface{}{"provider_id": float64(9)},
						},
					},
				},
			},
			want: true,
		},
		{
			name: "IT flatrate Disney+ (337)",
			providers: map[string]interface{}{
				"results": map[string]interface{}{
					"IT": map[string]interface{}{
						"flatrate": []interface{}{
							map[string]interface{}{"provider_id": float64(337)},
						},
					},
				},
			},
			want: true,
		},
		{
			name: "IT flatrate Paramount+ (531)",
			providers: map[string]interface{}{
				"results": map[string]interface{}{
					"IT": map[string]interface{}{
						"flatrate": []interface{}{
							map[string]interface{}{"provider_id": float64(531)},
						},
					},
				},
			},
			want: true,
		},
		{
			name: "real JSON unmarshalled structure with multiple providers",
			providers: func() interface{} {
				raw := `{
					"results": {
						"IT": {
							"link": "https://www.themoviedb.org/movie/1/watch?locale=IT",
							"flatrate": [
								{"logo_path": "/p.jpg", "provider_id": 10, "provider_name": "Other"},
								{"logo_path": "/n.jpg", "provider_id": 8, "provider_name": "Netflix"}
							]
						}
					}
				}`
				var m map[string]interface{}
				_ = json.Unmarshal([]byte(raw), &m)
				return m
			}(),
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := HasPremiumProvider(tt.providers)
			if got != tt.want {
				t.Errorf("HasPremiumProvider() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestClient_ErrorHandling(t *testing.T) {
	mux := http.NewServeMux()

	mux.HandleFunc("/movie/404/external_ids", func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	})

	mux.HandleFunc("/movie/500", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("internal error"))
	})

	mux.HandleFunc("/bad-json/discover/movie", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("{invalid-json"))
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	client := newTestClient(srv.URL, "testkey")

	// 1. HTTP 404
	t.Run("HTTP 404", func(t *testing.T) {
		_, err := client.ExternalIDs(context.Background(), 404)
		if err == nil {
			t.Fatal("expected error on 404, got nil")
		}
		if !strings.Contains(err.Error(), "404") {
			t.Errorf("expected 404 in error message, got: %v", err)
		}
	})

	// 2. HTTP 500
	t.Run("HTTP 500", func(t *testing.T) {
		_, err := client.MovieDetails(context.Background(), 500)
		if err == nil {
			t.Fatal("expected error on 500, got nil")
		}
		if !strings.Contains(err.Error(), "500") {
			t.Errorf("expected 500 in error message, got: %v", err)
		}
	})

	// 3. Invalid JSON
	t.Run("Invalid JSON", func(t *testing.T) {
		// Hit bad-json directly via DiscoverMovies
		clientBad := newTestClient(srv.URL+"/bad-json", "testkey")
		_, err := clientBad.DiscoverMovies(context.Background(), "en", "2024-01-01", "2024-01-31", 1)
		if err == nil {
			t.Fatal("expected JSON decode error, got nil")
		}
		if strings.Contains(err.Error(), "404") {
			t.Errorf("expected JSON decode error without 404, got: %v", err)
		}
	})

	// 4. Canceled Context
	t.Run("Canceled Context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // immediately canceled
		_, err := client.ExternalIDs(ctx, 1)
		if err == nil {
			t.Fatal("expected error with canceled context, got nil")
		}
	})
}

func TestClient_NetworkErrorRedactsAPIKey(t *testing.T) {
	const secretKey = "tmdb-v3-secret-key"
	closedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	closedURL := closedSrv.URL
	closedSrv.Close()

	client := newTestClient(closedURL, secretKey)

	if _, err := client.DiscoverMovies(context.Background(), "en", "2024-01-01", "2024-01-31", 1); err == nil {
		t.Fatal("DiscoverMovies expected error on closed server, got nil")
	} else if strings.Contains(err.Error(), secretKey) {
		t.Errorf("DiscoverMovies error leaked API key: %v", err)
	}

	if _, err := client.MovieDetails(context.Background(), 42); err == nil {
		t.Fatal("MovieDetails expected error on closed server, got nil")
	} else if strings.Contains(err.Error(), secretKey) {
		t.Errorf("MovieDetails error leaked API key: %v", err)
	}
}
