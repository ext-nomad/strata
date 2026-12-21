package stream

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestExtractSxxExx(t *testing.T) {
	tests := []struct {
		filename    string
		wantSeason  int
		wantEpisode int
		wantOK      bool
	}{
		{"Silo_S03E02_ca0e1976.mkv", 3, 2, true},
		{"Show.Name.S01E05.720p.mkv", 1, 5, true},
		{"Show.Name.s02.e10.avi", 2, 10, true},
		{"Show - S01E01 - Pilot.mp4", 1, 1, true},
		{"s1e2.mkv", 1, 2, true},
		{"S01E02-E03.mkv", 1, 2, true},
		{"Fight.Club.1999.mkv", 0, 0, false},
		{"", 0, 0, false},
	}

	for _, tt := range tests {
		s, e, ok := extractSxxExx(tt.filename)
		if ok != tt.wantOK || s != tt.wantSeason || e != tt.wantEpisode {
			t.Errorf("extractSxxExx(%q) = (%d, %d, %v), want (%d, %d, %v)",
				tt.filename, s, e, ok, tt.wantSeason, tt.wantEpisode, tt.wantOK)
		}
	}
}

func TestWebhook_MatchesSeasonEpisodePattern(t *testing.T) {
	reg := NewRegistry()

	// Two episodes of Silo in registry with series-level IMDB ID tt3778644
	const ep1Path = "/mnt/mkv-real/tv/Silo (2023)/Season.03/Silo_S03E01_11111111.mkv"
	ps1 := reg.GetOrCreate(ep1Path)
	ps1.Hash = "1111111111111111111111111111111111111111"
	ps1.ImdbID = "tt3778644"
	ps1.SetHealthy(true)

	const ep2Path = "/mnt/mkv-real/tv/Silo (2023)/Season.03/Silo_S03E02_ca0e1976.mkv"
	ps2 := reg.GetOrCreate(ep2Path)
	ps2.Hash = "ca0e19763b4c8c2b776e6a40513bdb6b5d0a9051"
	ps2.ImdbID = "tt3778644"
	ps2.SetHealthy(true)

	startCalled := false
	var startedPath, startedHash string
	callbacks := WebhookCallbacks{
		OnStart: func(p, h string) {
			startCalled = true
			startedPath = p
			startedHash = h
		},
	}

	handler := NewWebhookHandler(reg, callbacks)

	// Webhook payload from Plex: episode-level IMDB ID tt40246848 (does NOT match series ID tt3778644),
	// but S03E02 pattern matches via parentIndex=3, index=2, grandparentTitle="Silo"
	plexPayload := `{
		"event": "media.play",
		"Metadata": {
			"title": "Всё хорошо",
			"grandparentTitle": "Silo",
			"parentIndex": 3,
			"index": 2,
			"year": 2023,
			"guid": "imdb://tt40246848"
		}
	}`

	req := httptest.NewRequest("POST", "/playback/webhook", bytes.NewBufferString(plexPayload))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200, got %d", rec.Code)
	}
	if !startCalled {
		t.Fatalf("expected OnStart callback to be called")
	}
	if startedPath != ep2Path {
		t.Fatalf("expected started path %s, got %s", ep2Path, startedPath)
	}
	if startedHash != ps2.Hash {
		t.Fatalf("expected started hash %s, got %s", ps2.Hash, startedHash)
	}

	// Reset callback state
	startCalled = false
	startedPath = ""
	startedHash = ""

	// Webhook payload from Jellyfin / Emby for episode 1: ParentIndexNumber=3, IndexNumber=1, SeriesName="Silo"
	jellyfinPayload := `{
		"NotificationType": "PlaybackStart",
		"ItemType": "Episode",
		"Name": "Episode 1",
		"SeriesName": "Silo",
		"ParentIndexNumber": 3,
		"IndexNumber": 1,
		"Item": {
			"Name": "Episode 1",
			"SeriesName": "Silo",
			"ParentIndexNumber": 3,
			"IndexNumber": 1
		}
	}`

	req2 := httptest.NewRequest("POST", "/playback/webhook", bytes.NewBufferString(jellyfinPayload))
	req2.Header.Set("Content-Type", "application/json")
	rec2 := httptest.NewRecorder()

	handler.ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200, got %d", rec2.Code)
	}
	if !startCalled {
		t.Fatalf("expected OnStart callback to be called for ep1")
	}
	if startedPath != ep1Path {
		t.Fatalf("expected started path %s, got %s", ep1Path, startedPath)
	}
	if startedHash != ps1.Hash {
		t.Fatalf("expected started hash %s, got %s", ps1.Hash, startedHash)
	}
}

func TestWebhook_MediaStopAfterTeardownUnhealthy(t *testing.T) {
	reg := NewRegistry()
	const path = "/mnt/mkv-real/tv/Silo (2023)/Season.03/Silo_S03E02_ca0e1976.mkv"
	ps := reg.GetOrCreate(path)
	ps.Hash = "ca0e19763b4c8c2b776e6a40513bdb6b5d0a9051"
	ps.ImdbID = "tt40246848"
	ps.ConfirmedAt = time.Now()
	ps.SetHealthy(false) // Teardown ran and set IsHealthy to false before media.stop

	stopCalled := false
	var stoppedPath, stoppedHash string
	callbacks := WebhookCallbacks{
		OnStop: func(p, h string) {
			stopCalled = true
			stoppedPath = p
			stoppedHash = h
		},
	}

	handler := NewWebhookHandler(reg, callbacks)

	payload := `{
		"event": "media.stop",
		"Metadata": {
			"title": "Всё хорошо",
			"grandparentTitle": "Silo",
			"year": 2023,
			"guid": "imdb://tt40246848"
		}
	}`

	req := httptest.NewRequest("POST", "/playback/webhook", bytes.NewBufferString(payload))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200, got %d", rec.Code)
	}
	if !stopCalled {
		t.Fatalf("expected OnStop callback to be called")
	}
	if stoppedPath != path {
		t.Fatalf("expected stopped path %s, got %s", path, stoppedPath)
	}
	if stoppedHash != ps.Hash {
		t.Fatalf("expected stopped hash %s, got %s", ps.Hash, stoppedHash)
	}
	if !ps.GetStopped() {
		t.Fatalf("expected PlaybackState.IsStopped to be true")
	}
}

func TestWebhook_SoleActivePlaybackIgnoresUnhealthyScanProbes(t *testing.T) {
	reg := NewRegistry()
	const activePath = "/mnt/mkv-real/movies/Fight Club (1999)/Fight.Club.1999.mkv"
	psActive := reg.GetOrCreate(activePath)
	psActive.Hash = "1111111111111111111111111111111111111111"
	psActive.Size = 4 * 1024 * 1024 * 1024
	psActive.SetHealthy(true)

	// An unhealthy unconfirmed scan probe remains in registry
	const probePath = "/mnt/mkv-real/movies/Matrix (1999)/Matrix.1999.mkv"
	psProbe := reg.GetOrCreate(probePath)
	psProbe.Hash = "2222222222222222222222222222222222222222"
	psProbe.Size = 2 * 1024 * 1024 * 1024
	psProbe.SetHealthy(false)

	stopCalled := false
	var stoppedPath, stoppedHash string
	callbacks := WebhookCallbacks{
		OnStop: func(p, h string) {
			stopCalled = true
			stoppedPath = p
			stoppedHash = h
		},
	}

	handler := NewWebhookHandler(reg, callbacks)

	// Payload with completely unrelated title that doesn't match activePath or probePath
	payload := `{
		"event": "media.stop",
		"Metadata": {
			"title": "Random Unrelated Title",
			"year": 2024
		}
	}`

	req := httptest.NewRequest("POST", "/playback/webhook", bytes.NewBufferString(payload))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200, got %d", rec.Code)
	}
	if !stopCalled {
		t.Fatalf("expected OnStop to be called via sole active playback fallback")
	}
	if stoppedPath != activePath {
		t.Fatalf("expected sole active fallback to bind to %s, got %s", activePath, stoppedPath)
	}
	if stoppedHash != psActive.Hash {
		t.Fatalf("expected hash %s, got %s", psActive.Hash, stoppedHash)
	}
}

func TestWebhook_ElevatesCandidateToConfirmedPlayback(t *testing.T) {
	reg := NewRegistry()

	// 1. Candidate registered upon Open (Task 1.1)
	const candidatePath = "/mnt/mkv-real/movies/Inception (2010)/Inception.2010.mkv"
	ps := reg.GetOrCreate(candidatePath)
	ps.Hash = "aabbccddeeff00112233445566778899aabbccdd"
	ps.Size = 8 * 1024 * 1024 * 1024
	ps.OpenedAt = time.Now()
	ps.SetHealthy(true)

	// Candidate is healthy because it is open, but NOT yet confirmed playback
	if ps.IsConfirmedPlayback() {
		t.Fatalf("expected open candidate not to be confirmed playback before webhook")
	}
	if !ps.ConfirmedAt.IsZero() {
		t.Fatalf("expected open candidate ConfirmedAt to be zero")
	}

	startCalled := false
	var startedPath, startedHash string
	callbacks := WebhookCallbacks{
		OnStart: func(p, h string) {
			startCalled = true
			startedPath = p
			startedHash = h
		},
	}

	handler := NewWebhookHandler(reg, callbacks)

	// 2. Authoritative media.play webhook arrives matching the candidate
	payload := `{
		"event": "media.play",
		"Metadata": {
			"title": "Inception",
			"year": 2010
		}
	}`
	req := httptest.NewRequest("POST", "/playback/webhook", bytes.NewBufferString(payload))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200, got %d", rec.Code)
	}
	if !startCalled {
		t.Fatalf("expected OnStart callback to be called")
	}
	if startedPath != candidatePath {
		t.Fatalf("expected started path %s, got %s", candidatePath, startedPath)
	}
	if startedHash != ps.Hash {
		t.Fatalf("expected started hash %s, got %s", ps.Hash, startedHash)
	}

	// 3. Candidate is elevated: ConfirmedAt is set, IsStopped is false, IsHealthy is true
	if ps.ConfirmedAt.IsZero() {
		t.Fatalf("expected ConfirmedAt to be set after media.play")
	}
	if ps.GetStopped() {
		t.Fatalf("expected candidate not to be stopped")
	}
	if !ps.GetStatus() {
		t.Fatalf("expected candidate to be healthy")
	}
	if !ps.IsConfirmedPlayback() {
		t.Fatalf("expected candidate to be elevated to confirmed playback")
	}

	// 4. Also verify sole-active playback fallback elevation for another candidate
	startCalled = false
	startedPath = ""
	startedHash = ""

	// Stop previous playback
	ps.SetStopped(true)

	const solePath = "/mnt/mkv-real/movies/Interstellar (2014)/Interstellar.2014.mkv"
	psSole := reg.GetOrCreate(solePath)
	psSole.Hash = "11223344556677889900aabbccddeeff00112233"
	psSole.Size = 10 * 1024 * 1024 * 1024
	psSole.OpenedAt = time.Now()
	psSole.SetHealthy(true)

	if psSole.IsConfirmedPlayback() {
		t.Fatalf("expected sole candidate not to be confirmed yet")
	}

	// Webhook with title that does not match filename or IMDB, triggering sole-active fallback
	solePayload := `{
		"event": "media.play",
		"Metadata": {
			"title": "Unmatched Title",
			"year": 2025
		}
	}`
	reqSole := httptest.NewRequest("POST", "/playback/webhook", bytes.NewBufferString(solePayload))
	reqSole.Header.Set("Content-Type", "application/json")
	recSole := httptest.NewRecorder()

	handler.ServeHTTP(recSole, reqSole)

	if recSole.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200, got %d", recSole.Code)
	}
	if !startCalled {
		t.Fatalf("expected OnStart callback to be called via sole active fallback")
	}
	if startedPath != solePath {
		t.Fatalf("expected started path %s via sole active fallback, got %s", solePath, startedPath)
	}
	if psSole.ConfirmedAt.IsZero() {
		t.Fatalf("expected ConfirmedAt to be set for sole candidate")
	}
	if !psSole.IsConfirmedPlayback() {
		t.Fatalf("expected sole candidate to be elevated to confirmed playback")
	}
}

func TestWebhook_MatchesLocalizedRussianTitleViaEpisodeAndImdb(t *testing.T) {
	// Scenario 1: Plex webhook with localized Russian title ("Всё хорошо"),
	// Russian grandparent title ("Укрытие"), and episode-level IMDB ID (tt40246848).
	// Registry contains multiple episodes of Silo with show-level IMDB ID (tt3778644).
	// Webhook must match episode 2 via S03E02 season/episode matching despite Russian strings.
	reg := NewRegistry()

	const ep1Path = "/mnt/mkv-real/tv/Silo (2023)/Season.03/Silo_S03E01_11111111.mkv"
	ps1 := reg.GetOrCreate(ep1Path)
	ps1.Hash = "1111111111111111111111111111111111111111"
	ps1.ImdbID = "tt3778644"
	ps1.SetHealthy(true)

	const ep2Path = "/mnt/mkv-real/tv/Silo (2023)/Season.03/Silo_S03E02_ca0e1976.mkv"
	ps2 := reg.GetOrCreate(ep2Path)
	ps2.Hash = "ca0e19763b4c8c2b776e6a40513bdb6b5d0a9051"
	ps2.ImdbID = "tt3778644"
	ps2.SetHealthy(true)

	startCalled := false
	var startedPath, startedHash string
	callbacks := WebhookCallbacks{
		OnStart: func(p, h string) {
			startCalled = true
			startedPath = p
			startedHash = h
		},
	}

	handler := NewWebhookHandler(reg, callbacks)

	plexPayload := `{
		"event": "media.play",
		"Metadata": {
			"title": "Всё хорошо",
			"grandparentTitle": "Silo",
			"parentIndex": 3,
			"index": 2,
			"year": 2023,
			"guid": "imdb://tt40246848"
		}
	}`

	req := httptest.NewRequest("POST", "/playback/webhook", bytes.NewBufferString(plexPayload))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200, got %d", rec.Code)
	}
	if !startCalled {
		t.Fatalf("expected OnStart callback to be called for ep2 with Russian titles")
	}
	if startedPath != ep2Path {
		t.Fatalf("expected started path %s, got %s", ep2Path, startedPath)
	}
	if startedHash != ps2.Hash {
		t.Fatalf("expected started hash %s, got %s", ps2.Hash, startedHash)
	}

	// Scenario 2: Jellyfin webhook with localized Russian name and series name for ep1
	startCalled = false
	startedPath = ""
	startedHash = ""

	jellyfinPayload := `{
		"NotificationType": "PlaybackStart",
		"ItemType": "Episode",
		"Name": "Первая серия",
		"SeriesName": "Укрытие",
		"ParentIndexNumber": 3,
		"IndexNumber": 1,
		"Provider_imdb": "tt40246849"
	}`

	req2 := httptest.NewRequest("POST", "/playback/webhook", bytes.NewBufferString(jellyfinPayload))
	req2.Header.Set("Content-Type", "application/json")
	rec2 := httptest.NewRecorder()

	handler.ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200, got %d", rec2.Code)
	}
	if !startCalled {
		t.Fatalf("expected OnStart callback to be called for Jellyfin Russian webhook ep1")
	}
	if startedPath != ep1Path {
		t.Fatalf("expected started path %s, got %s", ep1Path, startedPath)
	}
	if startedHash != ps1.Hash {
		t.Fatalf("expected started hash %s, got %s", ps1.Hash, startedHash)
	}

	// Scenario 3: Exact IMDB match when candidate has episode-specific IMDB ID in registry
	reg3 := NewRegistry()
	const ep3Path = "/mnt/virtual/tv/LocalizedShow/Season.02/Show_E04.mkv"
	ps3 := reg3.GetOrCreate(ep3Path)
	ps3.Hash = "3333333333333333333333333333333333333333"
	ps3.ImdbID = "tt9999999"
	ps3.SetHealthy(true)

	startCalled = false
	startedPath = ""
	startedHash = ""
	handler3 := NewWebhookHandler(reg3, callbacks)

	imdbPayload := `{
		"event": "media.play",
		"Metadata": {
			"title": "Локализованное название",
			"grandparentTitle": "Неизвестный сериал",
			"guid": "imdb://tt9999999"
		}
	}`

	req3 := httptest.NewRequest("POST", "/playback/webhook", bytes.NewBufferString(imdbPayload))
	req3.Header.Set("Content-Type", "application/json")
	rec3 := httptest.NewRecorder()

	handler3.ServeHTTP(rec3, req3)

	if rec3.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200, got %d", rec3.Code)
	}
	if !startCalled {
		t.Fatalf("expected OnStart callback to be called via exact IMDB match")
	}
	if startedPath != ep3Path {
		t.Fatalf("expected started path %s, got %s", ep3Path, startedPath)
	}

	// Scenario 4: Matching virtual filename containing Season.%02d/.*E%02d
	reg4 := NewRegistry()
	const ep4Path = "/mnt/virtual/tv/Show/Season.02/Episode_E05.mkv"
	ps4 := reg4.GetOrCreate(ep4Path)
	ps4.Hash = "4444444444444444444444444444444444444444"
	ps4.SetHealthy(true)

	startCalled = false
	startedPath = ""
	startedHash = ""
	handler4 := NewWebhookHandler(reg4, callbacks)

	seasonDirPayload := `{
		"event": "media.play",
		"Metadata": {
			"title": "Некая серия",
			"grandparentTitle": "Сериал",
			"parentIndex": 2,
			"index": 5
		}
	}`

	req4 := httptest.NewRequest("POST", "/playback/webhook", bytes.NewBufferString(seasonDirPayload))
	req4.Header.Set("Content-Type", "application/json")
	rec4 := httptest.NewRecorder()

	handler4.ServeHTTP(rec4, req4)

	if rec4.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200, got %d", rec4.Code)
	}
	if !startCalled {
		t.Fatalf("expected OnStart callback for Season.02/.*E05 pattern")
	}
	if startedPath != ep4Path {
		t.Fatalf("expected started path %s, got %s", ep4Path, startedPath)
	}

	// Scenario 5: Sole active playback fallback with single active entry
	reg5 := NewRegistry()
	const moviePath = "/mnt/mkv-real/movies/Unrelated Movie (2020)/movie.mkv"
	ps5 := reg5.GetOrCreate(moviePath)
	ps5.Hash = "5555555555555555555555555555555555555555"
	ps5.SetHealthy(true)

	startCalled = false
	startedPath = ""
	startedHash = ""
	handler5 := NewWebhookHandler(reg5, callbacks)

	solePayload := `{
		"event": "media.play",
		"Metadata": {
			"title": "Случайный заголовок на русском",
			"year": 2020
		}
	}`

	req5 := httptest.NewRequest("POST", "/playback/webhook", bytes.NewBufferString(solePayload))
	req5.Header.Set("Content-Type", "application/json")
	rec5 := httptest.NewRecorder()

	handler5.ServeHTTP(rec5, req5)

	if rec5.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200, got %d", rec5.Code)
	}
	if !startCalled {
		t.Fatalf("expected OnStart callback for sole active playback")
	}
	if startedPath != moviePath {
		t.Fatalf("expected started path %s, got %s", moviePath, startedPath)
	}
}

func TestWebhook_StopEngagesImmediateBackpressure(t *testing.T) {
	// Scenario A: Unconfirmed session (e.g. metadata scan / probe).
	// On media.stop, immediate backpressure engages and grace expiration is expedited if handlesOpen <= 0.
	t.Run("UnconfirmedSession_ExpeditesGrace", func(t *testing.T) {
		reg := NewRegistry()
		const path = "/mnt/mkv-real/movies/Fight Club (1999)/Fight.Club.1999.mkv"
		ps := reg.GetOrCreate(path)
		ps.Hash = "11223344556677889900aabbccddeeff00112233"
		ps.SetHealthy(true)
		// Unconfirmed session: ConfirmedAt is zero

		backpressureEngaged := false
		expediteCalled := false
		handlesOpen := 0

		callbacks := WebhookCallbacks{
			OnStop: func(p, h string) {
				// Simulates the contract executed by events.go OnStop:
				isConfirmed := ps.IsConfirmedPlayback()
				if !isConfirmed {
					backpressureEngaged = true
					if handlesOpen <= 0 {
						expediteCalled = true
					}
				}
			},
		}

		handler := NewWebhookHandler(reg, callbacks)

		payload := `{
			"event": "media.stop",
			"Metadata": {
				"title": "Fight Club",
				"year": 1999
			}
		}`

		req := httptest.NewRequest("POST", "/playback/webhook", bytes.NewBufferString(payload))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()

		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected HTTP 200, got %d", rec.Code)
		}
		if !backpressureEngaged {
			t.Fatalf("expected immediate backpressure to engage on stop for unconfirmed session")
		}
		if !expediteCalled {
			t.Fatalf("expected grace expiration to be expedited on stop for unconfirmed session")
		}
		if !ps.GetStopped() {
			t.Fatalf("expected PlaybackState.IsStopped to be true")
		}
	})

	// Scenario B: Confirmed session (e.g. playback confirmed by earlier media.play webhook).
	// During track switches or direct-play/transcode switching, handlesOpen drops to 0 and
	// media.stop fires. Confirmed playback sessions retain their 2-minute
	// sticky grace: ExpediteGrace must NEVER be called!
	t.Run("ConfirmedSession_PreservesStickyGrace", func(t *testing.T) {
		reg := NewRegistry()
		const path = "/mnt/mkv-real/movies/Fight Club (1999)/Fight.Club.1999.mkv"
		ps := reg.GetOrCreate(path)
		ps.Hash = "11223344556677889900aabbccddeeff00112233"
		ps.ConfirmedAt = time.Now() // Authoritatively confirmed session
		ps.SetHealthy(true)

		backpressureEngaged := false
		expediteCalled := false
		handlesOpen := 0 // Transient drop of open handles during audio track / transcode switch

		callbacks := WebhookCallbacks{
			OnStop: func(p, h string) {
				// Simulates the contract executed by events.go OnStop:
				isConfirmed := ps.IsConfirmedPlayback()
				if !isConfirmed {
					backpressureEngaged = true
					if handlesOpen <= 0 {
						expediteCalled = true
					}
				} else {
					// Confirmed playback: sticky grace is preserved (ExpediteGrace is never called).
					// Swarm backpressure is safely engaged without destroying session / cache.
					backpressureEngaged = true
				}
			},
		}

		handler := NewWebhookHandler(reg, callbacks)

		payload := `{
			"event": "media.stop",
			"Metadata": {
				"title": "Fight Club",
				"year": 1999
			}
		}`

		req := httptest.NewRequest("POST", "/playback/webhook", bytes.NewBufferString(payload))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()

		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected HTTP 200, got %d", rec.Code)
		}
		if !backpressureEngaged {
			t.Fatalf("expected backpressure to engage for confirmed session")
		}
		if expediteCalled {
			t.Fatalf("ExpediteGrace was called for a confirmed playback session (expected sticky grace)")
		}
		if !ps.GetStopped() {
			t.Fatalf("expected PlaybackState.IsStopped to be true")
		}
		if ps.GetStatus() {
			t.Fatalf("expected PlaybackState.IsHealthy to be false on stop")
		}
	})
}

func TestWebhook_PlayBindsToOpenVFSHandleCandidate(t *testing.T) {
	// Scenario A: Matching open candidate via ActiveCandidates callback when Registry is empty.
	t.Run("ActiveCandidates_ExactAndTitleMatch", func(t *testing.T) {
		reg := NewRegistry() // Registry is initially empty!

		const candidatePath = "/mnt/mkv-real/movies/Inception (2010)/Inception.2010.mkv"
		candidate := ExactMatchEntry{
			Path: candidatePath,
			State: &PlaybackState{
				Path:   candidatePath,
				Hash:   "aabbccddeeff00112233445566778899aabbccdd",
				Size:   8 * 1024 * 1024 * 1024,
				FileID: 3,
				ImdbID: "tt1375666",
			},
		}

		var startedPath, startedHash string
		startCalled := false

		callbacks := WebhookCallbacks{
			ActiveCandidates: func() []ExactMatchEntry {
				return []ExactMatchEntry{candidate}
			},
			OnStart: func(p, h string) {
				startCalled = true
				startedPath = p
				startedHash = h
			},
		}

		handler := NewWebhookHandler(reg, callbacks)

		payload := `{
			"event": "media.play",
			"Metadata": {
				"title": "Inception",
				"year": 2010,
				"guid": "imdb://tt1375666"
			}
		}`

		req := httptest.NewRequest("POST", "/playback/webhook", bytes.NewBufferString(payload))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()

		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected HTTP 200, got %d", rec.Code)
		}
		if !startCalled {
			t.Fatalf("expected OnStart callback to be invoked")
		}
		if startedPath != candidatePath {
			t.Fatalf("expected started path %s, got %s", candidatePath, startedPath)
		}
		if startedHash != candidate.State.Hash {
			t.Fatalf("expected started hash %s, got %s", candidate.State.Hash, startedHash)
		}

		// Verify candidate was registered in Registry and elevated to confirmed playback
		ps, exists := reg.Get(candidatePath)
		if !exists {
			t.Fatalf("expected candidate to be registered in registry")
		}
		if ps.Hash != candidate.State.Hash {
			t.Errorf("expected hash %s, got %s", candidate.State.Hash, ps.Hash)
		}
		if ps.Size != candidate.State.Size {
			t.Errorf("expected size %d, got %d", candidate.State.Size, ps.Size)
		}
		if ps.FileID != candidate.State.FileID {
			t.Errorf("expected fileID %d, got %d", candidate.State.FileID, ps.FileID)
		}
		if ps.ImdbID != candidate.State.ImdbID {
			t.Errorf("expected imdbID %s, got %s", candidate.State.ImdbID, ps.ImdbID)
		}
		if !ps.IsConfirmedPlayback() {
			t.Errorf("expected registered state to be confirmed playback")
		}
		if ps.GetStopped() {
			t.Errorf("expected registered state not to be stopped")
		}
		if !ps.GetStatus() {
			t.Errorf("expected registered state to be healthy")
		}
	})

	// Scenario B: Matching open candidate via GetActiveHandles callback with season/episode.
	t.Run("GetActiveHandles_SeasonEpisodeMatch", func(t *testing.T) {
		reg := NewRegistry() // Empty registry

		const epPath = "/mnt/mkv-real/tv/Silo (2023)/Season.03/Silo_S03E02_ca0e1976.mkv"
		handleInfo := ActiveHandleInfo{
			Path:   epPath,
			Hash:   "ca0e19763b4c8c2b776e6a40513bdb6b5d0a9051",
			Size:   4 * 1024 * 1024 * 1024,
			FileID: 2,
			ImdbID: "tt3778644",
		}

		var startedPath, startedHash string
		startCalled := false

		callbacks := WebhookCallbacks{
			GetActiveHandles: func() []ActiveHandleInfo {
				return []ActiveHandleInfo{handleInfo}
			},
			OnStart: func(p, h string) {
				startCalled = true
				startedPath = p
				startedHash = h
			},
		}

		handler := NewWebhookHandler(reg, callbacks)

		payload := `{
			"event": "media.play",
			"Metadata": {
				"title": "Some Russian Episode Title",
				"grandparentTitle": "Silo",
				"parentIndex": 3,
				"index": 2,
				"year": 2023
			}
		}`

		req := httptest.NewRequest("POST", "/playback/webhook", bytes.NewBufferString(payload))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()

		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected HTTP 200, got %d", rec.Code)
		}
		if !startCalled {
			t.Fatalf("expected OnStart callback to be invoked for Silo ep2")
		}
		if startedPath != epPath {
			t.Fatalf("expected started path %s, got %s", epPath, startedPath)
		}
		if startedHash != handleInfo.Hash {
			t.Fatalf("expected started hash %s, got %s", handleInfo.Hash, startedHash)
		}

		ps, ok := reg.Get(epPath)
		if !ok || !ps.IsConfirmedPlayback() {
			t.Fatalf("expected Silo ep2 to be registered and confirmed in registry")
		}
	})

	// Scenario C: Sole open candidate fallback when title does not match.
	t.Run("SoleCandidate_Fallback", func(t *testing.T) {
		reg := NewRegistry() // Empty registry

		const moviePath = "/mnt/mkv-real/movies/Interstellar (2014)/Interstellar.2014.mkv"
		callbacks := WebhookCallbacks{
			ActiveCandidates: func() []ExactMatchEntry {
				return []ExactMatchEntry{{
					Path: moviePath,
					State: &PlaybackState{
						Path:   moviePath,
						Hash:   "9999999999999999999999999999999999999999",
						Size:   12 * 1024 * 1024 * 1024,
						FileID: 0,
					},
				}}
			},
		}

		handler := NewWebhookHandler(reg, callbacks)

		payload := `{
			"event": "media.play",
			"Metadata": {
				"title": "Completely Unmatched Title",
				"year": 2025
			}
		}`

		req := httptest.NewRequest("POST", "/playback/webhook", bytes.NewBufferString(payload))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()

		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected HTTP 200, got %d", rec.Code)
		}

		ps, ok := reg.Get(moviePath)
		if !ok || !ps.IsConfirmedPlayback() {
			t.Fatalf("expected sole candidate to be bound, registered, and confirmed")
		}
	})
}

func TestSanitizeJSON_PreservesCommaOnEmptyNumber(t *testing.T) {
	input := `{"event":"media.play","Metadata":{"year": , "title":"Inception"}}`
	sanitized := sanitizeJSON(input)

	var payload struct {
		Event    string `json:"event"`
		Metadata struct {
			Year  int    `json:"year"`
			Title string `json:"title"`
		} `json:"Metadata"`
	}

	if err := json.Unmarshal([]byte(sanitized), &payload); err != nil {
		t.Fatalf("failed to unmarshal sanitized JSON %q: %v", sanitized, err)
	}

	if payload.Metadata.Year != 0 {
		t.Errorf("expected Year == 0, got %d", payload.Metadata.Year)
	}
	if payload.Metadata.Title != "Inception" {
		t.Errorf("expected Title == %q, got %q", "Inception", payload.Metadata.Title)
	}
}
