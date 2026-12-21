package library

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"strata/internal/metadb"
)

// fakeSwarmClient implements SwarmEngine thread-safely.
type fakeSwarmClient struct {
	mu           sync.Mutex
	baseURL      string
	addTorrentFn func(ctx context.Context, magnet, title string) (string, error)
	addCalls     int
	infoStats    map[string]*TorrentStats
	infoErr      error
	removeCalls  []string
	listStats    []TorrentStats
	listErr      error
}

func newFakeSwarmClient() *fakeSwarmClient {
	return &fakeSwarmClient{
		baseURL:   "http://127.0.0.1:8090",
		infoStats: make(map[string]*TorrentStats),
	}
}

func (f *fakeSwarmClient) BaseURL() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.baseURL
}

func (f *fakeSwarmClient) AddTorrent(ctx context.Context, magnet, title string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.addCalls++
	if f.addTorrentFn != nil {
		return f.addTorrentFn(ctx, magnet, title)
	}
	hash := HashFromMagnet(magnet)
	if hash == "" {
		hash = "1111222233334444555566667777888899990000"
	}
	return hash, nil
}

func (f *fakeSwarmClient) GetTorrentInfo(ctx context.Context, hash string, maxWait int) (*TorrentStats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.infoErr != nil {
		return nil, f.infoErr
	}
	if stats, ok := f.infoStats[CanonicalHash(hash)]; ok {
		return stats, nil
	}
	return nil, fmt.Errorf("torrent info not found: %s", hash)
}

func (f *fakeSwarmClient) RemoveTorrent(ctx context.Context, hash string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removeCalls = append(f.removeCalls, CanonicalHash(hash))
	return nil
}

func (f *fakeSwarmClient) ListTorrents(ctx context.Context) ([]TorrentStats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.listStats, nil
}

func (f *fakeSwarmClient) getRemoveCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	copied := make([]string, len(f.removeCalls))
	copy(copied, f.removeCalls)
	return copied
}

func (f *fakeSwarmClient) getAddCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.addCalls
}

// fakeEpisodeRegistry implements EpisodeRegistry + ClearEpisodeGap + ClearMetadataFailure thread-safely.
type fakeEpisodeRegistry struct {
	mu           sync.Mutex
	episodes     map[string]metadb.EpisodeEntry
	upsertCalls  int
	failAtUpsert int
	clearedGaps  []string
	deletedKeys  []string
}

func newFakeEpisodeRegistry() *fakeEpisodeRegistry {
	return &fakeEpisodeRegistry{
		episodes: make(map[string]metadb.EpisodeEntry),
	}
}

func (r *fakeEpisodeRegistry) UpsertEpisode(key string, entry metadb.EpisodeEntry) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.upsertCalls++
	if r.failAtUpsert > 0 && r.upsertCalls == r.failAtUpsert {
		return errors.New("injected upsert episode error")
	}
	r.episodes[key] = entry
	return nil
}

func (r *fakeEpisodeRegistry) GetEpisode(key string) (*metadb.EpisodeEntry, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.episodes[key]
	if !ok {
		return nil, false, nil
	}
	cp := entry
	return &cp, true, nil
}

func (r *fakeEpisodeRegistry) DeleteEpisode(key string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deletedKeys = append(r.deletedKeys, key)
	delete(r.episodes, key)
	return nil
}

func (r *fakeEpisodeRegistry) EpisodesByFilePath(path string) ([]metadb.EpisodeEntry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []metadb.EpisodeEntry
	for _, entry := range r.episodes {
		if entry.FilePath == path {
			out = append(out, entry)
		}
	}
	return out, nil
}

func (r *fakeEpisodeRegistry) ClearEpisodeGap(key string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.clearedGaps = append(r.clearedGaps, key)
	return nil
}

func (r *fakeEpisodeRegistry) ClearMetadataFailure(hash string) error {
	return nil
}

func (r *fakeEpisodeRegistry) getClearedGaps() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	copied := make([]string, len(r.clearedGaps))
	copy(copied, r.clearedGaps)
	return copied
}

func (r *fakeEpisodeRegistry) getDeletedKeys() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	copied := make([]string, len(r.deletedKeys))
	copy(copied, r.deletedKeys)
	return copied
}

func (r *fakeEpisodeRegistry) getEpisode(key string) (metadb.EpisodeEntry, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.episodes[key]
	return e, ok
}

// fakeMediaServer implements MediaServer thread-safely with a signaling channel.
type fakeMediaServer struct {
	mu    sync.Mutex
	calls []int
	ch    chan int
}

func newFakeMediaServer() *fakeMediaServer {
	return &fakeMediaServer{
		ch: make(chan int, 20),
	}
}

func (m *fakeMediaServer) RefreshLibrary(ctx context.Context, sectionID int) error {
	m.mu.Lock()
	m.calls = append(m.calls, sectionID)
	m.mu.Unlock()
	select {
	case m.ch <- sectionID:
	default:
	}
	return nil
}

func (m *fakeMediaServer) getCalls() []int {
	m.mu.Lock()
	defer m.mu.Unlock()
	copied := make([]int, len(m.calls))
	copy(copied, m.calls)
	return copied
}

// 1. TestManager_AddMovie_SuccessAndIdempotent
func TestManager_AddMovie_SuccessAndIdempotent(t *testing.T) {
	tmpDir := t.TempDir()
	moviesDir := filepath.Join(tmpDir, "movies")
	if err := os.MkdirAll(moviesDir, 0755); err != nil {
		t.Fatalf("failed to create movies dir: %v", err)
	}

	hash := "1111222233334444555566667777888899990001"
	fakeSC := newFakeSwarmClient()
	fakeSC.infoStats[hash] = &TorrentStats{
		Hash:  hash,
		Title: "Inception 2010 1080p",
		FileStats: []FileStat{
			{ID: 1, Path: "Inception.nfo", Length: 500},
			{ID: 2, Path: "sample.mkv", Length: 50000000},
			{ID: 3, Path: "Inception.2010.mkv", Length: 4000000000}, // largest video file
			{ID: 4, Path: "Inception.srt", Length: 10000},
		},
	}

	mgr := New(Config{
		MoviesDir:   moviesDir,
		SwarmClient: fakeSC,
	})

	ctx := context.Background()
	req := AddRequest{
		Type:         "movie",
		Title:        "Inception",
		Year:         2010,
		Hash:         hash,
		IMDB:         "tt1375666",
		MetadataWait: 1,
	}

	// First Add
	resp, err := mgr.Add(ctx, req)
	if err != nil {
		t.Fatalf("mgr.Add failed: %v", err)
	}
	if resp.AlreadyPresent {
		t.Errorf("expected AlreadyPresent = false on first add")
	}
	if len(resp.Files) != 1 {
		t.Fatalf("expected 1 file, got %d", len(resp.Files))
	}

	added := resp.Files[0]
	if added.FileIndex != 3 {
		t.Errorf("expected FileIndex 3 (largest video), got %d", added.FileIndex)
	}
	if added.Size != 4000000000 {
		t.Errorf("expected Size 4000000000, got %d", added.Size)
	}
	if _, err := os.Stat(added.Path); err != nil {
		t.Fatalf("stub file does not exist at %s: %v", added.Path, err)
	}

	// Verify stub file content
	stubData, err := os.ReadFile(added.Path)
	if err != nil {
		t.Fatalf("failed to read stub: %v", err)
	}
	var stubObj struct {
		URL  string `json:"url"`
		Size int64  `json:"size"`
		IMDB string `json:"imdb"`
	}
	if err := json.Unmarshal(stubData, &stubObj); err != nil {
		t.Fatalf("stub file is not valid JSON: %v", err)
	}
	if stubObj.Size != 4000000000 || stubObj.IMDB != "tt1375666" {
		t.Errorf("stub JSON content mismatch: %+v", stubObj)
	}

	// Second Add of the same hash -> Idempotent, AlreadyPresent: true
	addCallsBefore := fakeSC.getAddCalls()
	resp2, err := mgr.Add(ctx, req)
	if err != nil {
		t.Fatalf("second mgr.Add failed: %v", err)
	}
	if !resp2.AlreadyPresent {
		t.Errorf("expected AlreadyPresent = true on duplicate add")
	}
	if fakeSC.getAddCalls() != addCallsBefore {
		t.Errorf("SwarmClient.AddTorrent called again on duplicate add: before=%d, after=%d",
			addCallsBefore, fakeSC.getAddCalls())
	}
}

// 2. TestManager_AddMovie_ValidationAndCleanup
func TestManager_AddMovie_ValidationAndCleanup(t *testing.T) {
	tmpDir := t.TempDir()
	moviesDir := filepath.Join(tmpDir, "movies")
	fakeSC := newFakeSwarmClient()
	mgr := New(Config{
		MoviesDir:   moviesDir,
		SwarmClient: fakeSC,
	})

	ctx := context.Background()
	validHash := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

	// Validation 1: empty title -> status 400
	_, err := mgr.Add(ctx, AddRequest{Type: "movie", Hash: validHash})
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusBadRequest {
		t.Errorf("empty title: expected *Error status 400, got %v", err)
	}

	// Validation 2: invalid hash -> status 400
	_, err = mgr.Add(ctx, AddRequest{Type: "movie", Title: "Movie", Hash: "invalid-hash"})
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusBadRequest {
		t.Errorf("invalid hash: expected *Error status 400, got %v", err)
	}

	// Validation 3: unknown type -> status 400
	_, err = mgr.Add(ctx, AddRequest{Type: "game", Title: "Movie", Hash: validHash})
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusBadRequest {
		t.Errorf("unknown type: expected *Error status 400, got %v", err)
	}

	// Cleanup on GetTorrentInfo failure
	hashTimeout := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	fakeSC.infoErr = errors.New("simulated metadata timeout")
	_, err = mgr.Add(ctx, AddRequest{
		Type:         "movie",
		Title:        "Movie Timeout",
		Hash:         hashTimeout,
		MetadataWait: 1,
	})
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusGatewayTimeout {
		t.Errorf("metadata error: expected status 504, got %v", err)
	}
	// Verify torrent was removed
	removes := fakeSC.getRemoveCalls()
	foundRemove := false
	for _, r := range removes {
		if r == hashTimeout {
			foundRemove = true
			break
		}
	}
	if !foundRemove {
		t.Errorf("expected RemoveTorrent(%s) to be called, got calls: %v", hashTimeout, removes)
	}
	// Verify no stub left on disk
	entries, _ := os.ReadDir(moviesDir)
	if len(entries) > 0 {
		t.Errorf("expected no stubs on disk after metadata failure, found %d entries", len(entries))
	}

	// Cleanup on AcceptFiles failure
	fakeSC.infoErr = nil
	hashAccept := "cccccccccccccccccccccccccccccccccccccccc"
	fakeSC.infoStats[hashAccept] = &TorrentStats{
		Hash: hashAccept,
		FileStats: []FileStat{
			{ID: 1, Path: "bad_release.mkv", Length: 1000},
		},
	}
	_, err = mgr.Add(ctx, AddRequest{
		Type:  "movie",
		Title: "Movie Reject",
		Hash:  hashAccept,
		AcceptFiles: func(paths []string) error {
			return errors.New("release rejected by policy")
		},
	})
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusUnprocessableEntity {
		t.Errorf("AcceptFiles rejection: expected status 422, got %v", err)
	}
	removes = fakeSC.getRemoveCalls()
	foundRemove = false
	for _, r := range removes {
		if r == hashAccept {
			foundRemove = true
			break
		}
	}
	if !foundRemove {
		t.Errorf("expected RemoveTorrent(%s) on AcceptFiles rejection, got: %v", hashAccept, removes)
	}
}

// 3. TestManager_AddTV_SingleAndPackWithReplacement
func TestManager_AddTV_SingleAndPackWithReplacement(t *testing.T) {
	tmpDir := t.TempDir()
	tvDir := filepath.Join(tmpDir, "tv")
	fakeSC := newFakeSwarmClient()
	fakeReg := newFakeEpisodeRegistry()

	mgr := New(Config{
		TVDir:       tvDir,
		SwarmClient: fakeSC,
		Registry:    fakeReg,
	})

	ctx := context.Background()

	// 1. Add single episode S01E01
	hash1 := "1111111111111111111111111111111111111111"
	fakeSC.infoStats[hash1] = &TorrentStats{
		Hash: hash1,
		FileStats: []FileStat{
			{ID: 1, Path: "Silo.S01E01.mkv", Length: 1500000000},
		},
	}

	resp1, err := mgr.Add(ctx, AddRequest{
		Type:         "tv",
		Title:        "Silo",
		Season:       1,
		Episode:      1,
		Hash:         hash1,
		MetadataWait: 1,
	})
	if err != nil {
		t.Fatalf("Add single episode failed: %v", err)
	}
	if len(resp1.Files) != 1 {
		t.Fatalf("expected 1 file added, got %d", len(resp1.Files))
	}
	oldStubPath := resp1.Files[0].Path
	if _, err := os.Stat(oldStubPath); err != nil {
		t.Fatalf("stub file for single episode missing at %s", oldStubPath)
	}

	// Verify registry entry and gap clearance
	epKey := EpisodeKey("Silo", 1, 1)
	entry1, ok := fakeReg.getEpisode(epKey)
	if !ok || entry1.Hash != hash1 {
		t.Errorf("expected registry entry for %s with hash %s, got: %+v", epKey, hash1, entry1)
	}
	cleared := fakeReg.getClearedGaps()
	gapCleared := false
	for _, g := range cleared {
		if g == epKey {
			gapCleared = true
			break
		}
	}
	if !gapCleared {
		t.Errorf("expected ClearEpisodeGap(%s) to be called, got %v", epKey, cleared)
	}

	// Simulate that the existing entry had ShowIMDB set
	entry1.ShowIMDB = "tt1463100"
	fakeReg.mu.Lock()
	fakeReg.episodes[epKey] = entry1
	fakeReg.mu.Unlock()

	// 2. Add season pack with different hash (S01E01 + S01E02)
	hash2 := "2222222222222222222222222222222222222222"
	fakeSC.infoStats[hash2] = &TorrentStats{
		Hash: hash2,
		FileStats: []FileStat{
			{ID: 1, Path: "Silo.S01E01.1080p.mkv", Length: 2000000000},
			{ID: 2, Path: "Silo.S01E02.1080p.mkv", Length: 2100000000},
		},
	}

	resp2, err := mgr.Add(ctx, AddRequest{
		Type:         "tv",
		Title:        "Silo",
		Season:       1,
		Episode:      0, // season pack
		Hash:         hash2,
		MetadataWait: 1,
	})
	if err != nil {
		t.Fatalf("Add season pack failed: %v", err)
	}
	if len(resp2.Files) != 2 {
		t.Fatalf("expected 2 files added in pack, got %d", len(resp2.Files))
	}

	// Verify old single episode stub was deleted
	if _, err := os.Stat(oldStubPath); !os.IsNotExist(err) {
		t.Errorf("expected old stub %s to be deleted, err=%v", oldStubPath, err)
	}

	// Verify S01E01 entry in registry updated hash to hash2 and preserved ShowIMDB
	updatedEntry, ok := fakeReg.getEpisode(epKey)
	if !ok {
		t.Fatalf("registry missing entry for %s after pack add", epKey)
	}
	if updatedEntry.Hash != hash2 {
		t.Errorf("expected updated hash %s, got %s", hash2, updatedEntry.Hash)
	}
	if updatedEntry.ShowIMDB != "tt1463100" {
		t.Errorf("expected ShowIMDB 'tt1463100' to be preserved, got %q", updatedEntry.ShowIMDB)
	}

	// Verify old unused torrent hash1 was removed
	removes := fakeSC.getRemoveCalls()
	foundOldRemove := false
	for _, r := range removes {
		if r == hash1 {
			foundOldRemove = true
			break
		}
	}
	if !foundOldRemove {
		t.Errorf("expected old unused torrent %s to be dropped, got removes: %v", hash1, removes)
	}
}

// 4. TestManager_AddTV_RollbackOnRegistryError
func TestManager_AddTV_RollbackOnRegistryError(t *testing.T) {
	tmpDir := t.TempDir()
	tvDir := filepath.Join(tmpDir, "tv")
	fakeSC := newFakeSwarmClient()
	fakeReg := newFakeEpisodeRegistry()
	fakeReg.failAtUpsert = 2 // inject failure on 2nd episode upsert

	mgr := New(Config{
		TVDir:       tvDir,
		SwarmClient: fakeSC,
		Registry:    fakeReg,
	})

	hash := "3333333333333333333333333333333333333333"
	fakeSC.infoStats[hash] = &TorrentStats{
		Hash: hash,
		FileStats: []FileStat{
			{ID: 1, Path: "Show.S01E01.mkv", Length: 1000000},
			{ID: 2, Path: "Show.S01E02.mkv", Length: 1000000},
		},
	}

	ctx := context.Background()
	req := AddRequest{
		Type:         "tv",
		Title:        "Show",
		Season:       1,
		Episode:      0,
		Hash:         hash,
		MetadataWait: 1,
	}

	_, err := mgr.Add(ctx, req)
	if err == nil {
		t.Fatalf("expected Add to fail due to registry upsert error, got nil")
	}

	// Verify 1st stub was rolled back / deleted from disk
	var remainingStubs []string
	filepath.Walk(tvDir, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && filepath.Ext(path) == ".mkv" {
			remainingStubs = append(remainingStubs, path)
		}
		return nil
	})
	if len(remainingStubs) > 0 {
		t.Errorf("expected no remaining stubs after rollback, found: %v", remainingStubs)
	}

	// Verify 1st episode was rolled back from registry (deletedKeys contains show_s01e01)
	deletedKeys := fakeReg.getDeletedKeys()
	ep1Key := EpisodeKey("Show", 1, 1)
	foundDeleted := false
	for _, k := range deletedKeys {
		if k == ep1Key {
			foundDeleted = true
			break
		}
	}
	if !foundDeleted {
		t.Errorf("expected %s to be deleted during rollback, got: %v", ep1Key, deletedKeys)
	}

	// Verify torrent hash was dropped
	removes := fakeSC.getRemoveCalls()
	foundRemove := false
	for _, r := range removes {
		if r == hash {
			foundRemove = true
			break
		}
	}
	if !foundRemove {
		t.Errorf("expected torrent %s to be dropped on failure, got: %v", hash, removes)
	}
}

// 5. TestManager_List_And_ListGaps
func TestManager_List_And_ListGaps(t *testing.T) {
	tmpDir := t.TempDir()
	moviesDir := filepath.Join(tmpDir, "movies")
	tvDir := filepath.Join(tmpDir, "tv")
	os.MkdirAll(moviesDir, 0755)
	os.MkdirAll(tvDir, 0755)

	// 1. Movies stubs: fresh JSON stub + legacy line-based stub
	hash1 := "1111222233334444555566667777888899990001"
	jsonStubPath := filepath.Join(moviesDir, "Movie1_99990001.mkv")
	err := WriteStub(jsonStubPath, "http://127.0.0.1/stream?link="+hash1+"&index=1&play", 1000000, "magnet:?xt=urn:btih:"+hash1, "tt1111111")
	if err != nil {
		t.Fatalf("WriteStub failed: %v", err)
	}

	hash2 := "2222333344445555666677778888999900000002"
	legacyStubPath := filepath.Join(moviesDir, "Movie2_00000002.mkv")
	legacyContent := fmt.Sprintf("http://127.0.0.1/stream?link=%s&index=2&play\n2000000\nmagnet:?xt=urn:btih:%s\ntt2222222\n", hash2, hash2)
	if err := os.WriteFile(legacyStubPath, []byte(legacyContent), 0644); err != nil {
		t.Fatalf("writing legacy stub failed: %v", err)
	}

	// 2. TV stub
	hashTV := "3333444455556666777788889999000011112222"
	tvShowDir := filepath.Join(tvDir, "MyShow", "Season.02")
	os.MkdirAll(tvShowDir, 0755)
	tvStubPath := filepath.Join(tvShowDir, "MyShow.S02E05.1080p_33334444.mkv")
	err = WriteStub(tvStubPath, "http://127.0.0.1/stream?link="+hashTV+"&index=1&play", 3000000, "", "")
	if err != nil {
		t.Fatalf("WriteStub for TV failed: %v", err)
	}

	mgr := New(Config{
		MoviesDir: moviesDir,
		TVDir:     tvDir,
	})

	// Test List("movies")
	movieItems, err := mgr.List("movies")
	if err != nil {
		t.Fatalf("List('movies') failed: %v", err)
	}
	if len(movieItems) != 2 {
		t.Fatalf("expected 2 movie items, got %d", len(movieItems))
	}
	itemsByHash := make(map[string]Item)
	for _, it := range movieItems {
		itemsByHash[it.Hash] = it
	}
	if it1, ok := itemsByHash[hash1]; !ok || it1.Size != 1000000 || it1.IMDB != "tt1111111" || it1.FileIndex != 1 {
		t.Errorf("movie item 1 mismatch: %+v", it1)
	}
	if it2, ok := itemsByHash[hash2]; !ok || it2.Size != 2000000 || it2.IMDB != "tt2222222" || it2.FileIndex != 2 {
		t.Errorf("legacy movie item 2 mismatch: %+v", it2)
	}

	// Test List("tv")
	tvItems, err := mgr.List("tv")
	if err != nil {
		t.Fatalf("List('tv') failed: %v", err)
	}
	if len(tvItems) != 1 {
		t.Fatalf("expected 1 tv item, got %d", len(tvItems))
	}
	if tvItems[0].Season != 2 || tvItems[0].Episode != 5 {
		t.Errorf("expected Season 2, Episode 5, got S%02dE%02d", tvItems[0].Season, tvItems[0].Episode)
	}

	// Test ListGaps
	// Case A: Gaps == nil
	gaps, total, err := mgr.ListGaps()
	if err != nil || len(gaps) != 0 || total != 0 {
		t.Errorf("ListGaps with nil Gaps returned: gaps=%d, total=%d, err=%v", len(gaps), total, err)
	}

	// Case B: Gaps returning > 500 items (truncated to maxGaps 500, total preserved)
	bigGaps := make([]Gap, 600)
	for i := range bigGaps {
		bigGaps[i] = Gap{EpisodeKey: fmt.Sprintf("show_s01e%03d", i+1)}
	}
	mgr.cfg.Gaps = func() ([]Gap, error) {
		return bigGaps, nil
	}
	gaps, total, err = mgr.ListGaps()
	if err != nil {
		t.Fatalf("ListGaps with 600 gaps failed: %v", err)
	}
	if total != 600 {
		t.Errorf("expected total = 600, got %d", total)
	}
	if len(gaps) != 500 {
		t.Errorf("expected capped length 500, got %d", len(gaps))
	}
}

// 6. TestManager_Remove_ByPathAndHash_And_TraversalGuard
func TestManager_Remove_ByPathAndHash_And_TraversalGuard(t *testing.T) {
	tmpDir := t.TempDir()
	moviesDir := filepath.Join(tmpDir, "movies")
	tvDir := filepath.Join(tmpDir, "tv")
	os.MkdirAll(moviesDir, 0755)
	os.MkdirAll(tvDir, 0755)

	fakeSC := newFakeSwarmClient()
	fakeReg := newFakeEpisodeRegistry()

	var invalidated []string
	var blacklisted []string
	var mu sync.Mutex

	mgr := New(Config{
		MoviesDir:   moviesDir,
		TVDir:       tvDir,
		SwarmClient: fakeSC,
		Registry:    fakeReg,
		InvalidatePath: func(p string) {
			mu.Lock()
			invalidated = append(invalidated, p)
			mu.Unlock()
		},
		Blacklist: func(path, hash string) error {
			mu.Lock()
			blacklisted = append(blacklisted, hash)
			mu.Unlock()
			return nil
		},
	})

	// Create 2 stubs for the SAME hash (e.g. 2 different cuts of a movie)
	hashShared := "11111111111111111111111111111111aaaaaaaa"
	suffixShared := HashSuffix(hashShared) // "aaaaaaaa"
	stub1Path := filepath.Join(moviesDir, "MovieA_Cut1_"+suffixShared+".mkv")
	stub2Path := filepath.Join(moviesDir, "MovieA_Cut2_"+suffixShared+".mkv")

	WriteStub(stub1Path, "http://127.0.0.1/stream?link="+hashShared+"&index=1&play", 1000, "", "")
	WriteStub(stub2Path, "http://127.0.0.1/stream?link="+hashShared+"&index=2&play", 1000, "", "")

	// Create 1 stub for TV
	hashTV := "22222222222222222222222222222222bbbbbbbb"
	prefixTV := HashPrefix(hashTV) // "22222222"
	tvShowDir := filepath.Join(tvDir, "Show", "Season.01")
	os.MkdirAll(tvShowDir, 0755)
	stubTVPath := filepath.Join(tvShowDir, "Show.S01E01_"+prefixTV+".mkv")
	WriteStub(stubTVPath, "http://127.0.0.1/stream?link="+hashTV+"&index=1&play", 1000, "", "")
	fakeReg.UpsertEpisode("show_s01e01", metadb.EpisodeEntry{
		EpisodeKey: "show_s01e01",
		FilePath:   stubTVPath,
		Hash:       hashTV,
	})

	ctx := context.Background()

	// 1. Remove by Path (stub1)
	resp, err := mgr.Remove(ctx, RemoveRequest{
		Path:      stub1Path,
		Blacklist: true,
	})
	if err != nil {
		t.Fatalf("Remove by Path failed: %v", err)
	}
	if len(resp.Removed) != 1 || resp.Removed[0] != stub1Path {
		t.Errorf("expected removed [%s], got %v", stub1Path, resp.Removed)
	}
	if _, err := os.Stat(stub1Path); !os.IsNotExist(err) {
		t.Errorf("expected stub1 to be deleted")
	}

	// Verify InvalidatePath and Blacklist called
	mu.Lock()
	if len(invalidated) == 0 || invalidated[0] != stub1Path {
		t.Errorf("InvalidatePath not called for %s, got: %v", stub1Path, invalidated)
	}
	if len(blacklisted) == 0 || blacklisted[0] != hashShared {
		t.Errorf("Blacklist not called for %s, got: %v", hashShared, blacklisted)
	}
	mu.Unlock()

	// But torrent hashShared should NOT be dropped yet, because stub2 still exists!
	for _, r := range fakeSC.getRemoveCalls() {
		if r == hashShared {
			t.Errorf("torrent %s dropped while stub2 still exists!", hashShared)
		}
	}

	// 2. Remove by Hash (hashTV)
	respTV, err := mgr.Remove(ctx, RemoveRequest{
		Hash: hashTV,
	})
	if err != nil {
		t.Fatalf("Remove by Hash failed: %v", err)
	}
	if len(respTV.Removed) != 1 || respTV.Removed[0] != stubTVPath {
		t.Errorf("expected removed [%s], got %v", stubTVPath, respTV.Removed)
	}
	if _, err := os.Stat(stubTVPath); !os.IsNotExist(err) {
		t.Errorf("expected stubTV to be deleted")
	}
	// Verify registry forgetEpisode was called
	deletedKeys := fakeReg.getDeletedKeys()
	foundEpDeleted := false
	for _, k := range deletedKeys {
		if k == "show_s01e01" {
			foundEpDeleted = true
			break
		}
	}
	if !foundEpDeleted {
		t.Errorf("expected show_s01e01 to be deleted from registry, got: %v", deletedKeys)
	}
	// Torrent hashTV should now be dropped because no stubs remain
	removes := fakeSC.getRemoveCalls()
	foundTVDrop := false
	for _, r := range removes {
		if r == hashTV {
			foundTVDrop = true
			break
		}
	}
	if !foundTVDrop {
		t.Errorf("expected torrent %s to be dropped, got: %v", hashTV, removes)
	}

	// 3. Traversal guard: reject path outside media dirs
	_, err = mgr.Remove(ctx, RemoveRequest{Path: "../../etc/passwd"})
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusBadRequest {
		t.Errorf("traversal guard: expected status 400, got %v", err)
	}
}

// 7. TestManager_HotReload_MediaServerAndSections
func TestManager_HotReload_MediaServerAndSections(t *testing.T) {
	tmpDir := t.TempDir()
	moviesDir := filepath.Join(tmpDir, "movies")
	os.MkdirAll(moviesDir, 0755)

	ms1 := newFakeMediaServer()
	ms2 := newFakeMediaServer()

	var curMS atomic.Pointer[fakeMediaServer]
	curMS.Store(ms1)

	var curSections atomic.Pointer[[2]int]
	sec1 := [2]int{10, 11}
	curSections.Store(&sec1)

	fakeSC := newFakeSwarmClient()

	mgr := New(Config{
		MoviesDir:    moviesDir,
		SwarmClient:  fakeSC,
		RefreshDelay: 10 * time.Millisecond,
		GetMediaServer: func() MediaServer {
			return curMS.Load()
		},
		GetSections: func() (int, int) {
			s := curSections.Load()
			return s[0], s[1]
		},
	})

	ctx := context.Background()

	// 1. First Add with provider ms1 and section 10
	hash1 := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	fakeSC.infoStats[hash1] = &TorrentStats{
		Hash:      hash1,
		FileStats: []FileStat{{ID: 1, Path: "Movie1.mkv", Length: 1000}},
	}
	_, err := mgr.Add(ctx, AddRequest{Type: "movie", Title: "Movie1", Hash: hash1, MetadataWait: 1})
	if err != nil {
		t.Fatalf("first Add failed: %v", err)
	}

	select {
	case s := <-ms1.ch:
		if s != 10 {
			t.Errorf("expected ms1 called with section 10, got %d", s)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for ms1 RefreshLibrary")
	}

	if len(ms2.getCalls()) != 0 {
		t.Errorf("ms2 received unexpected calls: %v", ms2.getCalls())
	}

	// 2. Switch provider to ms2 and sections to (20, 30) without recreating mgr
	curMS.Store(ms2)
	sec2 := [2]int{20, 30}
	curSections.Store(&sec2)

	hash2 := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	fakeSC.infoStats[hash2] = &TorrentStats{
		Hash:      hash2,
		FileStats: []FileStat{{ID: 1, Path: "Movie2.mkv", Length: 1000}},
	}
	_, err = mgr.Add(ctx, AddRequest{Type: "movie", Title: "Movie2", Hash: hash2, MetadataWait: 1})
	if err != nil {
		t.Fatalf("second Add failed: %v", err)
	}

	select {
	case s := <-ms2.ch:
		if s != 20 {
			t.Errorf("expected ms2 called with section 20, got %d", s)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for ms2 RefreshLibrary")
	}

	// Ensure ms1 received no additional calls
	if len(ms1.getCalls()) != 1 {
		t.Errorf("ms1 expected exactly 1 call, got %d: %v", len(ms1.getCalls()), ms1.getCalls())
	}
}
