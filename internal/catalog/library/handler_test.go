package library

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func setupTestHandler(t *testing.T) (*Handler, *Manager, *fakeSwarmClient, string, string) {
	t.Helper()
	tmpDir := t.TempDir()
	moviesDir := filepath.Join(tmpDir, "movies")
	tvDir := filepath.Join(tmpDir, "tv")
	os.MkdirAll(moviesDir, 0755)
	os.MkdirAll(tvDir, 0755)

	fakeSC := newFakeSwarmClient()
	fakeReg := newFakeEpisodeRegistry()

	mgr := New(Config{
		MoviesDir:   moviesDir,
		TVDir:       tvDir,
		SwarmClient: fakeSC,
		Registry:    fakeReg,
		Gaps: func() ([]Gap, error) {
			return []Gap{
				{EpisodeKey: "show_s01e01", Show: "Show", Season: 1, DeadHash: "dead1"},
				{EpisodeKey: "show_s01e02", Show: "Show", Season: 1, DeadHash: "dead2"},
			}, nil
		},
	})
	handler := NewHandler(mgr)
	return handler, mgr, fakeSC, moviesDir, tvDir
}

func TestHandler_Add(t *testing.T) {
	h, _, fakeSC, _, _ := setupTestHandler(t)

	hash := "1111222233334444555566667777888899990001"
	fakeSC.infoStats[hash] = &TorrentStats{
		Hash:      hash,
		FileStats: []FileStat{{ID: 1, Path: "Movie.mkv", Length: 1000000}},
	}

	// 1. Valid request -> 201 Created
	reqBody, _ := json.Marshal(AddRequest{
		Type:         "movie",
		Title:        "Movie Test",
		Hash:         hash,
		MetadataWait: 1,
	})
	req := httptest.NewRequest(http.MethodPost, "/api/library/add", bytes.NewReader(reqBody))
	w := httptest.NewRecorder()
	h.Add(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected status 201 Created, got %d, body: %s", resp.StatusCode, w.Body.String())
	}

	var addResp AddResponse
	if err := json.Unmarshal(w.Body.Bytes(), &addResp); err != nil {
		t.Fatalf("failed to parse AddResponse JSON: %v", err)
	}
	if addResp.Hash != hash || addResp.AlreadyPresent || len(addResp.Files) != 1 {
		t.Errorf("unexpected AddResponse: %+v", addResp)
	}

	// 2. Duplicate add -> 200 OK (AlreadyPresent: true)
	req2 := httptest.NewRequest(http.MethodPost, "/api/library/add", bytes.NewReader(reqBody))
	w2 := httptest.NewRecorder()
	h.Add(w2, req2)

	resp2 := w2.Result()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200 OK for already present, got %d", resp2.StatusCode)
	}
	var addResp2 AddResponse
	json.Unmarshal(w2.Body.Bytes(), &addResp2)
	if !addResp2.AlreadyPresent {
		t.Errorf("expected AlreadyPresent = true")
	}

	// 3. Invalid JSON -> 400 Bad Request
	reqInvalidJSON := httptest.NewRequest(http.MethodPost, "/api/library/add", bytes.NewReader([]byte("{invalid-json")))
	wInvalidJSON := httptest.NewRecorder()
	h.Add(wInvalidJSON, reqInvalidJSON)
	if wInvalidJSON.Result().StatusCode != http.StatusBadRequest {
		t.Errorf("expected 400 Bad Request for malformed JSON, got %d", wInvalidJSON.Result().StatusCode)
	}

	// 4. Validation error (missing title) -> 400 Bad Request
	reqMissingTitle, _ := json.Marshal(AddRequest{Type: "movie", Hash: hash})
	reqValErr := httptest.NewRequest(http.MethodPost, "/api/library/add", bytes.NewReader(reqMissingTitle))
	wValErr := httptest.NewRecorder()
	h.Add(wValErr, reqValErr)
	if wValErr.Result().StatusCode != http.StatusBadRequest {
		t.Errorf("expected 400 Bad Request for missing title, got %d", wValErr.Result().StatusCode)
	}

	// 5. Wrong HTTP Method -> 405 Method Not Allowed
	reqMethod := httptest.NewRequest(http.MethodGet, "/api/library/add", nil)
	wMethod := httptest.NewRecorder()
	h.Add(wMethod, reqMethod)
	if wMethod.Result().StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("expected 405 Method Not Allowed, got %d", wMethod.Result().StatusCode)
	}
}

func TestHandler_List(t *testing.T) {
	h, _, _, moviesDir, tvDir := setupTestHandler(t)

	// Write movie stub
	mHash := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	WriteStub(filepath.Join(moviesDir, "Movie_aaaaaaaa.mkv"), "http://127.0.0.1/stream?link="+mHash+"&index=1&play", 500, "", "tt1234567")

	// Write tv stub
	tvShowDir := filepath.Join(tvDir, "Show", "Season.01")
	os.MkdirAll(tvShowDir, 0755)
	tHash := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	WriteStub(filepath.Join(tvShowDir, "Show.S01E03_bbbbbbbb.mkv"), "http://127.0.0.1/stream?link="+tHash+"&index=1&play", 600, "", "")

	// 1. GET /api/library/list?type=movies
	reqMovies := httptest.NewRequest(http.MethodGet, "/api/library/list?type=movies", nil)
	wMovies := httptest.NewRecorder()
	h.List(wMovies, reqMovies)

	if wMovies.Result().StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK for list movies, got %d", wMovies.Result().StatusCode)
	}
	var movieItems []Item
	if err := json.Unmarshal(wMovies.Body.Bytes(), &movieItems); err != nil {
		t.Fatalf("failed to decode movies JSON: %v", err)
	}
	if len(movieItems) != 1 || movieItems[0].Hash != mHash {
		t.Errorf("unexpected movies list: %+v", movieItems)
	}

	// 2. GET /api/library/list?type=tv
	reqTV := httptest.NewRequest(http.MethodGet, "/api/library/list?type=tv", nil)
	wTV := httptest.NewRecorder()
	h.List(wTV, reqTV)

	if wTV.Result().StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK for list tv, got %d", wTV.Result().StatusCode)
	}
	var tvItems []Item
	if err := json.Unmarshal(wTV.Body.Bytes(), &tvItems); err != nil {
		t.Fatalf("failed to decode tv JSON: %v", err)
	}
	if len(tvItems) != 1 || tvItems[0].Season != 1 || tvItems[0].Episode != 3 {
		t.Errorf("unexpected tv list: %+v", tvItems)
	}

	// 3. GET /api/library/list?type=gaps
	reqGaps := httptest.NewRequest(http.MethodGet, "/api/library/list?type=gaps", nil)
	wGaps := httptest.NewRecorder()
	h.List(wGaps, reqGaps)

	if wGaps.Result().StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK for list gaps, got %d", wGaps.Result().StatusCode)
	}
	if totalHeader := wGaps.Header().Get("X-Total-Count"); totalHeader != "2" {
		t.Errorf("expected X-Total-Count = 2, got %q", totalHeader)
	}
	var gaps []Gap
	if err := json.Unmarshal(wGaps.Body.Bytes(), &gaps); err != nil {
		t.Fatalf("failed to decode gaps JSON: %v", err)
	}
	if len(gaps) != 2 {
		t.Errorf("expected 2 gaps, got %d", len(gaps))
	}

	// 4. Method Not Allowed
	reqPost := httptest.NewRequest(http.MethodPost, "/api/library/list", nil)
	wPost := httptest.NewRecorder()
	h.List(wPost, reqPost)
	if wPost.Result().StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("expected 405 Method Not Allowed, got %d", wPost.Result().StatusCode)
	}
}

func TestHandler_Remove(t *testing.T) {
	h, _, _, moviesDir, _ := setupTestHandler(t)

	// Create a stub file
	hash := "1111222233334444555566667777888899990001"
	stubPath := filepath.Join(moviesDir, "Movie_99990001.mkv")
	WriteStub(stubPath, "http://127.0.0.1/stream?link="+hash+"&index=1&play", 1000, "", "")

	// 1. Remove existing stub by Path -> 200 OK
	bodyRemove, _ := json.Marshal(RemoveRequest{Path: stubPath})
	reqRemove := httptest.NewRequest(http.MethodPost, "/api/library/remove", bytes.NewReader(bodyRemove))
	wRemove := httptest.NewRecorder()
	h.Remove(wRemove, reqRemove)

	if wRemove.Result().StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK on remove, got %d, body: %s", wRemove.Result().StatusCode, wRemove.Body.String())
	}
	var remResp RemoveResponse
	if err := json.Unmarshal(wRemove.Body.Bytes(), &remResp); err != nil {
		t.Fatalf("failed to decode RemoveResponse: %v", err)
	}
	if len(remResp.Removed) != 1 || remResp.Removed[0] != stubPath {
		t.Errorf("unexpected remove response: %+v", remResp)
	}

	// 2. Non-existent hash -> 404 Not Found
	bodyNotFound, _ := json.Marshal(RemoveRequest{Hash: "9999999999999999999999999999999999999999"})
	reqNotFound := httptest.NewRequest(http.MethodPost, "/api/library/remove", bytes.NewReader(bodyNotFound))
	wNotFound := httptest.NewRecorder()
	h.Remove(wNotFound, reqNotFound)

	if wNotFound.Result().StatusCode != http.StatusNotFound {
		t.Errorf("expected 404 Not Found for missing hash, got %d", wNotFound.Result().StatusCode)
	}

	// 3. Empty request body -> 400 Bad Request
	reqEmpty := httptest.NewRequest(http.MethodPost, "/api/library/remove", bytes.NewReader([]byte("{}")))
	wEmpty := httptest.NewRecorder()
	h.Remove(wEmpty, reqEmpty)

	if wEmpty.Result().StatusCode != http.StatusBadRequest {
		t.Errorf("expected 400 Bad Request for empty remove request, got %d", wEmpty.Result().StatusCode)
	}

	// 4. Method Not Allowed
	reqGet := httptest.NewRequest(http.MethodGet, "/api/library/remove", nil)
	wGet := httptest.NewRecorder()
	h.Remove(wGet, reqGet)
	if wGet.Result().StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("expected 405 Method Not Allowed, got %d", wGet.Result().StatusCode)
	}
}
