package mediaserver

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"strata/internal/catalog"
)

func TestNoopClient(t *testing.T) {
	c := &NoopClient{}
	if c.ServerType() != "none" {
		t.Errorf("expected server type 'none', got %q", c.ServerType())
	}
	if c.URL() != "" || c.Token() != "" {
		t.Errorf("expected empty URL and token")
	}
	if err := c.RefreshLibrary(context.Background(), 1); err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	sess, err := c.GetSessions(context.Background())
	if err != nil || len(sess) != 0 {
		t.Errorf("expected nil sessions, got %v, err=%v", sess, err)
	}
	st, err := c.GetStatus(context.Background())
	if err != nil || st.OK {
		t.Errorf("expected not ok status for noop client, got %v, err=%v", st, err)
	}
	_, _, err = c.GetThumbnail(context.Background(), "/thumb")
	if err == nil {
		t.Errorf("expected error for GetThumbnail on noop client")
	}
}

func TestPlexClient_GetSessionsAndThumbnail(t *testing.T) {
	xmlPayload := `<?xml version="1.0" encoding="UTF-8"?>
<MediaContainer size="1">
  <Video type="episode" title="Episode 1" grandparentTitle="Breaking Bad" grandparentYear="2008" grandparentThumb="/library/metadata/100/thumb/123">
    <Media videoResolution="1080" audioCodec="eac3" audioChannels="6">
      <Part file="/media/tv/Breaking Bad/Season 01/Breaking_Bad_S01E01_a1b2c3d4.mkv" />
    </Media>
  </Video>
</MediaContainer>`

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status/sessions":
			if r.URL.Query().Get("X-Plex-Token") != "secret" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			w.Write([]byte(xmlPayload))
		case "/library/metadata/100/thumb/123":
			if r.URL.Query().Get("X-Plex-Token") != "secret" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "image/jpeg")
			w.Write([]byte("fake-image-bytes"))
		case "/library/sections/1/refresh":
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client := New("plex", server.URL, "secret")
	if client.ServerType() != "plex" {
		t.Errorf("expected 'plex', got %q", client.ServerType())
	}

	sessions, err := client.GetSessions(context.Background())
	if err != nil {
		t.Fatalf("GetSessions failed: %v", err)
	}
	if len(sessions) != 1 {
		t.Fatalf("expected 1 session, got %d", len(sessions))
	}
	s := sessions[0]
	if s.Hash != "a1b2c3d4" {
		t.Errorf("expected hash 'a1b2c3d4', got %q", s.Hash)
	}
	if s.Title != "Breaking Bad" {
		t.Errorf("expected series title 'Breaking Bad', got %q", s.Title)
	}
	if s.VideoResolution != "1080" {
		t.Errorf("expected resolution '1080', got %q", s.VideoResolution)
	}
	if s.AudioCodec != "eac3" || s.AudioChannels != 6 {
		t.Errorf("expected audio eac3 / 6 channels, got %s / %d", s.AudioCodec, s.AudioChannels)
	}
	if s.Poster != "/api/media-thumb?p=/library/metadata/100/thumb/123" {
		t.Errorf("expected poster path proxy, got %q", s.Poster)
	}

	body, ct, err := client.GetThumbnail(context.Background(), "/library/metadata/100/thumb/123")
	if err != nil {
		t.Fatalf("GetThumbnail failed: %v", err)
	}
	defer body.Close()
	if ct != "image/jpeg" {
		t.Errorf("expected content-type image/jpeg, got %q", ct)
	}
	data, _ := io.ReadAll(body)
	if string(data) != "fake-image-bytes" {
		t.Errorf("unexpected image bytes: %s", string(data))
	}

	if err := client.RefreshLibrary(context.Background(), 1); err != nil {
		t.Errorf("RefreshLibrary failed: %v", err)
	}
}

func TestJellyfinClient_GetSessionsAndThumbnail(t *testing.T) {
	jsonPayload := `[
  {
    "Id": "sess-1",
    "NowPlayingItem": {
      "Name": "Pilot",
      "SeriesName": "Better Call Saul",
      "Type": "Episode",
      "ProductionYear": 2015,
      "SeriesId": "series-123",
      "Id": "ep-456",
      "Path": "/media/tv/Better Call Saul/Better_Call_Saul_S01E01_e5f6a7b8.mkv",
      "MediaSources": [
        {
          "Path": "/media/tv/Better Call Saul/Better_Call_Saul_S01E01_e5f6a7b8.mkv",
          "MediaStreams": [
            {
              "Type": "Video",
              "Height": 2160,
              "Width": 3840
            },
            {
              "Type": "Audio",
              "Codec": "truehd",
              "Channels": 8
            }
          ]
        }
      ]
    }
  }
]`

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/Sessions":
			if r.Header.Get("Authorization") != `MediaBrowser Token="jf-token"` {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(jsonPayload))
		case "/Items/series-123/Images/Primary":
			if r.Header.Get("Authorization") != `MediaBrowser Token="jf-token"` {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "image/png")
			w.Write([]byte("fake-jellyfin-poster"))
		case "/Library/Refresh":
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client := New("jellyfin", server.URL, "jf-token")
	if client.ServerType() != "jellyfin" {
		t.Errorf("expected 'jellyfin', got %q", client.ServerType())
	}

	sessions, err := client.GetSessions(context.Background())
	if err != nil {
		t.Fatalf("GetSessions failed: %v", err)
	}
	if len(sessions) != 1 {
		t.Fatalf("expected 1 session, got %d", len(sessions))
	}
	s := sessions[0]
	if s.Hash != "e5f6a7b8" {
		t.Errorf("expected hash 'e5f6a7b8', got %q", s.Hash)
	}
	if s.Title != "Better Call Saul" {
		t.Errorf("expected series title 'Better Call Saul', got %q", s.Title)
	}
	if s.VideoResolution != "4k" {
		t.Errorf("expected resolution '4k', got %q", s.VideoResolution)
	}
	if s.AudioCodec != "truehd" || s.AudioChannels != 8 {
		t.Errorf("expected audio truehd / 8 channels, got %s / %d", s.AudioCodec, s.AudioChannels)
	}
	if s.Poster != "/api/media-thumb?p=/Items/series-123/Images/Primary" {
		t.Errorf("expected Jellyfin series poster proxy, got %q", s.Poster)
	}

	body, ct, err := client.GetThumbnail(context.Background(), "/Items/series-123/Images/Primary")
	if err != nil {
		t.Fatalf("GetThumbnail failed: %v", err)
	}
	defer body.Close()
	if ct != "image/png" {
		t.Errorf("expected content-type image/png, got %q", ct)
	}
	data, _ := io.ReadAll(body)
	if string(data) != "fake-jellyfin-poster" {
		t.Errorf("unexpected image bytes: %s", string(data))
	}

	if err := client.RefreshLibrary(context.Background(), 0); err != nil {
		t.Errorf("RefreshLibrary failed: %v", err)
	}
}

func TestIdentify(t *testing.T) {
	mux := http.NewServeMux()

	mux.HandleFunc("/plex/identity", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		w.Write([]byte(`<?xml version="1.0"?><MediaContainer size="0" machineIdentifier="plex-server-12345" version="1.32"></MediaContainer>`))
	})

	mux.HandleFunc("/jellyfin/System/Info/Public", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"LocalAddress":"http://127.0.0.1:8096","ServerName":"MyJellyfin","Version":"10.8.13","ProductName":"Jellyfin Server"}`))
	})

	mux.HandleFunc("/unknown/identity", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	mux.HandleFunc("/unknown/System/Info/Public", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	ctx := context.Background()

	// 1. Identify Plex
	plexResult := Identify(ctx, srv.URL+"/plex", 2*time.Second)
	if plexResult != ProductPlex {
		t.Errorf("expected ProductPlex (%q), got %q", ProductPlex, plexResult)
	}

	// 2. Identify Jellyfin
	jfResult := Identify(ctx, srv.URL+"/jellyfin", 2*time.Second)
	if jfResult != ProductJellyfin {
		t.Errorf("expected ProductJellyfin (%q), got %q", ProductJellyfin, jfResult)
	}

	// 3. Unknown server
	unknownResult := Identify(ctx, srv.URL+"/unknown", 2*time.Second)
	if unknownResult != "" {
		t.Errorf("expected empty string for unknown server, got %q", unknownResult)
	}

	// 4. Empty URL
	emptyResult := Identify(ctx, "", 2*time.Second)
	if emptyResult != "" {
		t.Errorf("expected empty string for empty URL, got %q", emptyResult)
	}
}

func TestGetStatus(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/plex/identity", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		w.Write([]byte(`<MediaContainer machineIdentifier="plex-id" />`))
	})
	mux.HandleFunc("/jellyfin/System/Info/Public", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"ProductName": "Jellyfin Server"}`))
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	ctx := context.Background()

	// PlexClient: success
	plexClient := New("plex", srv.URL+"/plex", "token")
	stPlex, err := plexClient.GetStatus(ctx)
	if err != nil {
		t.Fatalf("Plex GetStatus failed: %v", err)
	}
	if !stPlex.OK || stPlex.Product != ProductPlex {
		t.Errorf("expected OK status for Plex, got: %+v", stPlex)
	}

	// PlexClient: empty URL
	plexEmpty := New("plex", "", "")
	stPlexEmpty, err := plexEmpty.GetStatus(ctx)
	if err != nil {
		t.Fatalf("Plex GetStatus empty failed: %v", err)
	}
	if stPlexEmpty.OK || stPlexEmpty.Message != "not configured" {
		t.Errorf("expected not configured for empty Plex URL, got: %+v", stPlexEmpty)
	}

	// JellyfinClient: success
	jfClient := New("jellyfin", srv.URL+"/jellyfin", "token")
	stJF, err := jfClient.GetStatus(ctx)
	if err != nil {
		t.Fatalf("Jellyfin GetStatus failed: %v", err)
	}
	if !stJF.OK || stJF.Product != ProductJellyfin {
		t.Errorf("expected OK status for Jellyfin, got: %+v", stJF)
	}

	// JellyfinClient: empty URL
	jfEmpty := New("jellyfin", "", "")
	stJFEmpty, err := jfEmpty.GetStatus(ctx)
	if err != nil {
		t.Fatalf("Jellyfin GetStatus empty failed: %v", err)
	}
	if stJFEmpty.OK || stJFEmpty.Message != "not configured" {
		t.Errorf("expected not configured for empty Jellyfin URL, got: %+v", stJFEmpty)
	}
}

func TestErrorHandling_500And401(t *testing.T) {
	mux := http.NewServeMux()

	mux.HandleFunc("/fail500/", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("internal error"))
	})
	mux.HandleFunc("/fail401/", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte("unauthorized"))
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	ctx := context.Background()
	retryPol := catalog.NewRetryPolicy(1, 0)

	// Plex tests
	t.Run("Plex HTTP errors", func(t *testing.T) {
		plex500 := NewFromConfig(Config{
			Type:  "plex",
			URL:   srv.URL + "/fail500",
			Token: "token",
			Retry: retryPol,
		})
		plex401 := NewFromConfig(Config{
			Type:  "plex",
			URL:   srv.URL + "/fail401",
			Token: "token",
			Retry: retryPol,
		})

		// RefreshLibrary
		if err := plex500.RefreshLibrary(ctx, 1); err == nil {
			t.Error("expected error on Plex RefreshLibrary 500")
		}
		if err := plex401.RefreshLibrary(ctx, 1); err == nil {
			t.Error("expected error on Plex RefreshLibrary 401")
		}

		// GetSessions
		if _, err := plex500.GetSessions(ctx); err == nil {
			t.Error("expected error on Plex GetSessions 500")
		}
		if _, err := plex401.GetSessions(ctx); err == nil {
			t.Error("expected error on Plex GetSessions 401")
		}

		// GetThumbnail
		if _, _, err := plex500.GetThumbnail(ctx, "/thumb"); err == nil {
			t.Error("expected error on Plex GetThumbnail 500")
		}
		if _, _, err := plex401.GetThumbnail(ctx, "/thumb"); err == nil {
			t.Error("expected error on Plex GetThumbnail 401")
		}
	})

	// Jellyfin tests
	t.Run("Jellyfin HTTP errors", func(t *testing.T) {
		jf500 := NewFromConfig(Config{
			Type:  "jellyfin",
			URL:   srv.URL + "/fail500",
			Token: "token",
			Retry: retryPol,
		})
		jf401 := NewFromConfig(Config{
			Type:  "jellyfin",
			URL:   srv.URL + "/fail401",
			Token: "token",
			Retry: retryPol,
		})

		// RefreshLibrary
		if err := jf500.RefreshLibrary(ctx, 1); err == nil {
			t.Error("expected error on Jellyfin RefreshLibrary 500")
		}
		if err := jf401.RefreshLibrary(ctx, 1); err == nil {
			t.Error("expected error on Jellyfin RefreshLibrary 401")
		}

		// GetSessions
		if _, err := jf500.GetSessions(ctx); err == nil {
			t.Error("expected error on Jellyfin GetSessions 500")
		}
		if _, err := jf401.GetSessions(ctx); err == nil {
			t.Error("expected error on Jellyfin GetSessions 401")
		}

		// GetThumbnail
		if _, _, err := jf500.GetThumbnail(ctx, "/thumb"); err == nil {
			t.Error("expected error on Jellyfin GetThumbnail 500")
		}
		if _, _, err := jf401.GetThumbnail(ctx, "/thumb"); err == nil {
			t.Error("expected error on Jellyfin GetThumbnail 401")
		}
	})
}
