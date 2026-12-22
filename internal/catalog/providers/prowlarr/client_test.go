package prowlarr

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"

	"strata/internal/catalog"
	"strata/internal/catalog/library"
	"strata/pkg/logging"
)

func TestNewClient_EnabledFalse(t *testing.T) {
	cfg := ConfigProwlarr{
		Enabled: false,
		URL:     "http://127.0.0.1:9696",
		APIKey:  "key123",
	}
	client := NewClient(cfg)
	if client != nil {
		t.Fatalf("expected nil client when Enabled is false, got %+v", client)
	}
}

func TestClient_TrailingSlashNormalization(t *testing.T) {
	cfg := ConfigProwlarr{
		Enabled: true,
		URL:     "http://127.0.0.1:9696/",
		APIKey:  "key123",
	}
	client := NewClient(cfg)
	if client == nil {
		t.Fatal("expected non-nil client")
	}

	_, _, searchURL := client.getParams()
	expectedSearchURL := "http://127.0.0.1:9696/api/v1/search"
	if searchURL != expectedSearchURL {
		t.Errorf("expected searchURL %q, got %q", expectedSearchURL, searchURL)
	}

	// UpdateConfig with multiple trailing slashes
	client.UpdateConfig(ConfigProwlarr{
		Enabled: true,
		URL:     "http://example.com/prowlarr///",
		APIKey:  "newkey",
	})
	_, _, updatedSearchURL := client.getParams()
	expectedUpdatedURL := "http://example.com/prowlarr/api/v1/search"
	if updatedSearchURL != expectedUpdatedURL {
		t.Errorf("expected updated searchURL %q, got %q", expectedUpdatedURL, updatedSearchURL)
	}
}

func TestClient_SearchAndMapping(t *testing.T) {
	rawJSON := `[
		{
			"guid": "guid-test-1",
			"title": "Movie.Title.2024.1080p.BluRay",
			"indexer": "TorrentGalaxy",
			"size": 3221225472,
			"seeders": 55,
			"leechers": 10,
			"infoHash": "0123456789ABCDEF0123456789ABCDEF01234567",
			"downloadUrl": "http://indexer.com/download/1",
			"quality": {
				"quality": {
					"resolution": 1080
				}
			}
		}
	]`

	var receivedAPIKeyHeader, receivedRawQuery, receivedQuery, receivedIndexerIDs string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/search" {
			receivedAPIKeyHeader = r.Header.Get("X-Api-Key")
			receivedRawQuery = r.URL.RawQuery
			receivedQuery = r.URL.Query().Get("query")
			receivedIndexerIDs = r.URL.Query().Get("indexerIds")
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(rawJSON))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	cfg := ConfigProwlarr{
		Enabled:    true,
		URL:        srv.URL,
		APIKey:     "test-api-key",
		IndexerIDS: "15,20",
	}

	client := NewClient(
		cfg,
		WithRetry(catalog.NewRetryPolicy(1, 0)),
	)

	// FetchTorrents for series without seasons -> only IMDb query
	streams, err := client.FetchTorrents(context.Background(), "tt1234567", "series", "Test Series", 0)
	if err != nil {
		t.Fatalf("FetchTorrents failed: %v", err)
	}

	if receivedAPIKeyHeader != "test-api-key" {
		t.Errorf("expected X-Api-Key header 'test-api-key', got %q", receivedAPIKeyHeader)
	}
	if strings.Contains(strings.ToLower(receivedRawQuery), "apikey") {
		t.Errorf("expected apikey omitted from query string, got %q", receivedRawQuery)
	}
	if receivedQuery != "{ImdbId:tt1234567}" {
		t.Errorf("expected query '{ImdbId:tt1234567}', got %q", receivedQuery)
	}
	if receivedIndexerIDs != "15" { // first indexerId added
		t.Errorf("expected indexerIds to contain '15', got %q", receivedIndexerIDs)
	}

	if len(streams) != 1 {
		t.Fatalf("expected 1 stream, got %d", len(streams))
	}

	st := streams[0]
	if st.InfoHash != "0123456789ABCDEF0123456789ABCDEF01234567" {
		t.Errorf("expected uppercase infoHash, got %q", st.InfoHash)
	}
	if !strings.Contains(st.Name, "1080p") {
		t.Errorf("expected resolution 1080p in Name, got %q", st.Name)
	}
	if !strings.Contains(st.Title, "Movie.Title.2024.1080p.BluRay") {
		t.Errorf("expected title in stream, got %q", st.Title)
	}
	if st.Seeders != 55 {
		t.Errorf("expected 55 seeders, got %d", st.Seeders)
	}
	if st.SizeGB < 2.9 || st.SizeGB > 3.1 {
		t.Errorf("expected size ~3.00 GB, got %.2f", st.SizeGB)
	}
}

func TestClient_SearchErrors(t *testing.T) {
	t.Run("HTTP 500 error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer srv.Close()

		cfg := ConfigProwlarr{
			Enabled: true,
			URL:     srv.URL,
			APIKey:  "key",
		}
		client := NewClient(cfg, WithRetry(catalog.NewRetryPolicy(1, 0)))

		_, err := client.FetchTorrents(context.Background(), "tt1234567", "movie", "Movie", 0)
		if err == nil {
			t.Fatal("expected error on 500 response, got nil")
		}
	})

	t.Run("Corrupt JSON error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte("{not-a-valid-json-array"))
		}))
		defer srv.Close()

		cfg := ConfigProwlarr{
			Enabled: true,
			URL:     srv.URL,
			APIKey:  "key",
		}
		client := NewClient(cfg, WithRetry(catalog.NewRetryPolicy(1, 0)))

		_, err := client.FetchTorrents(context.Background(), "tt1234567", "movie", "Movie", 0)
		if err == nil {
			t.Fatal("expected error on corrupt JSON, got nil")
		}
	})
}

func createTestTorrentBytes(t *testing.T) ([]byte, string) {
	t.Helper()
	info := metainfo.Info{
		PieceLength: 256 * 1024,
		Pieces:      make([]byte, 20),
		Name:        "sample.mkv",
		Length:      2048,
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("failed to marshal info: %v", err)
	}

	mi := metainfo.MetaInfo{
		Announce:  "http://tracker.example.com/announce",
		InfoBytes: infoBytes,
	}

	var buf bytes.Buffer
	if err := mi.Write(&buf); err != nil {
		t.Fatalf("failed to write metainfo: %v", err)
	}
	return buf.Bytes(), mi.HashInfoBytes().HexString()
}

func TestClient_FetchTorrent(t *testing.T) {
	torrentData, expectedHash := createTestTorrentBytes(t)
	magnetHash := "0123456789abcdef0123456789abcdef01234567"
	magnetURL := fmt.Sprintf("magnet:?xt=urn:btih:%s&dn=TestRelease&tr=http%%3A%%2F%%2Ftracker.com%%2Fannounce", magnetHash)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, magnetURL, http.StatusFound)
		case "/download-torrent":
			w.Header().Set("Content-Type", "application/x-bittorrent")
			w.WriteHeader(http.StatusOK)
			w.Write(torrentData)
		case "/error500":
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte("server error"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := ConfigProwlarr{
		Enabled: true,
		URL:     srv.URL,
		APIKey:  "key",
	}
	client := NewClient(cfg, WithRetry(catalog.NewRetryPolicy(1, 0)))

	// 1. 302 Redirect to magnet
	t.Run("302 Found to magnet", func(t *testing.T) {
		src, err := client.FetchTorrent(context.Background(), srv.URL+"/redirect")
		if err != nil {
			t.Fatalf("FetchTorrent redirect failed: %v", err)
		}
		if !strings.EqualFold(src.Hash, magnetHash) {
			t.Errorf("expected hash %q, got %q", magnetHash, src.Hash)
		}
		if len(src.Trackers) != 1 || src.Trackers[0] != "http://tracker.com/announce" {
			t.Errorf("expected tracker from magnet, got %v", src.Trackers)
		}
	})

	// 2. 200 OK with valid bencoded .torrent
	t.Run("200 OK bencoded torrent", func(t *testing.T) {
		src, err := client.FetchTorrent(context.Background(), srv.URL+"/download-torrent")
		if err != nil {
			t.Fatalf("FetchTorrent torrent file failed: %v", err)
		}
		if !strings.EqualFold(src.Hash, expectedHash) {
			t.Errorf("expected hash %q, got %q", expectedHash, src.Hash)
		}
		if len(src.File) == 0 {
			t.Error("expected non-empty File bytes")
		}
	})

	// 3. 500 error with apikey=secret123 in URL -> secret is redacted
	t.Run("500 error secret redaction", func(t *testing.T) {
		urlWithSecret := srv.URL + "/error500?apikey=secret123"
		_, err := client.FetchTorrent(context.Background(), urlWithSecret)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if strings.Contains(err.Error(), "secret123") {
			t.Errorf("error contains unredacted secret: %v", err)
		}

		// Also verify library.RedactSecrets directly
		testMsg := fmt.Sprintf("fetch release failed at %s/error500?apikey=secret123&other=param", srv.URL)
		redacted := library.RedactSecrets(testMsg)
		if strings.Contains(redacted, "secret123") {
			t.Errorf("expected secret123 redacted, got: %s", redacted)
		}
		if !strings.Contains(redacted, "apikey=***") {
			t.Errorf("expected 'apikey=***' in redacted string, got: %s", redacted)
		}
	})
}

func TestClient_QueryErrorDoesNotLeakAPIKey(t *testing.T) {
	const secretKey = "top-secret-prowlarr-key"
	closedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	closedURL := closedSrv.URL
	closedSrv.Close()

	cases := []struct {
		name string
		url  string
	}{
		{name: "header key on connection refused", url: closedURL},
		{name: "embedded apikey in base URL", url: closedURL + "?apikey=" + secretKey},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logBuf bytes.Buffer
			client := NewClient(
				ConfigProwlarr{
					Enabled: true,
					URL:     tc.url,
					APIKey:  secretKey,
				},
				WithRetry(catalog.NewRetryPolicy(1, 0)),
				WithLogger(logging.New("Prowlarr", &logBuf)),
			)

			_, err := client.FetchTorrents(context.Background(), "tt1234567", "movie", "Test Movie", 2024)
			if err == nil {
				t.Fatal("expected network error, got nil")
			}
			if strings.Contains(err.Error(), secretKey) {
				t.Errorf("returned error leaked API key: %v", err)
			}
			if strings.Contains(logBuf.String(), secretKey) {
				t.Errorf("log output leaked API key: %s", logBuf.String())
			}
		})
	}
}
