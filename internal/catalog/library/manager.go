package library

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"strata/internal/metadb"
	"strata/pkg/logging"
)

const (
	defaultMetadataWait = 60
	maxMetadataWait     = 300
)

var reInfoHash = regexp.MustCompile(`^[a-f0-9]{40}$|^[a-z2-7]{32}$`)

// EpisodeRegistry is the subset of the state DB the manager writes to. A TV stub that
// is not registered is deleted by the next TV sync as orphaned, so this is required for
// TV adds.
type EpisodeRegistry interface {
	UpsertEpisode(key string, entry metadb.EpisodeEntry) error
	GetEpisode(key string) (*metadb.EpisodeEntry, bool, error)
	DeleteEpisode(key string) error
	EpisodesByFilePath(path string) ([]metadb.EpisodeEntry, error)
}

// Config wires the manager to the on-disk layout and the engine.
type Config struct {
	MoviesDir   string
	TVDir       string
	SwarmClient SwarmEngine
	Registry    EpisodeRegistry
	// InvalidatePath, when set, drops the FUSE layer's cached state for a removed stub.
	InvalidatePath func(string)
	// Blacklist, when set, records a removed release the way the FUSE unlink handler
	// does, so the sync engines do not add it back. Called only when the caller asks.
	Blacklist func(path, hash string) error
	// Gaps, when set, reports the episodes the reaper removed and has not been able to
	// replace. Read-only: what to do about a hole is a decision for the client, which
	// can ask the user; the engine only says which ones are open.
	Gaps   func() ([]Gap, error)
	Logger *log.Logger
	// MediaServer, when set, is asked to rescan the section a stub was added to or
	// removed from. MovieSection and TVSection are its library ids.
	MediaServer MediaServer
	// GetMediaServer, when set, resolves the live MediaServer on each refresh
	// (taking precedence over static MediaServer for hot-reload support).
	GetMediaServer func() MediaServer
	// GetSections, when set, resolves the live (movie, tv) library section IDs
	// (taking precedence over static MovieSection/TVSection).
	GetSections  func() (movies, tv int)
	MovieSection int
	TVSection    int
	// RefreshDelay is how long refreshes are coalesced for; 0 means the default.
	RefreshDelay time.Duration
}

// Manager adds and removes library entries on behalf of external clients: it does what
// the sync engines do for one title, without any of the discovery.
type Manager struct {
	cfg Config

	mu        sync.Mutex
	hashLocks *keyLocks // one lock per info hash
	showLocks *keyLocks // one per show: exclusive for packs, shared for single episodes

	refreshPending map[int]bool
	refreshDirty   map[int]bool
}

func New(cfg Config) *Manager {
	if cfg.Logger == nil {
		cfg.Logger = logging.NewStd("Library")
	}
	return &Manager{cfg: cfg, hashLocks: newKeyLocks(), showLocks: newKeyLocks()}
}

func (m *Manager) getMediaServer() MediaServer {
	if m.cfg.GetMediaServer != nil {
		return m.cfg.GetMediaServer()
	}
	return m.cfg.MediaServer
}

// Error carries the HTTP status the handler should answer with.
type Error struct {
	Status  int
	Message string
	// Err is an optional sentinel a caller can route on with errors.Is, while
	// Status stays what a client is told.
	Err error
}

func (e *Error) Error() string { return e.Message }

// Unwrap lets one value carry both an HTTP status and a sentinel, so a caller
// can route on errors.Is while a client still gets a status.
func (e *Error) Unwrap() error { return e.Err }

func errf(status int, format string, args ...interface{}) *Error {
	return &Error{Status: status, Message: fmt.Sprintf(format, args...)}
}

// AddRequest describes one title to file into the library. Either Hash or Magnet is
// required; everything else shapes the filename and the stub.
type AddRequest struct {
	Type         string `json:"type"` // "movie" (default) or "tv"
	Hash         string `json:"hash"`
	Magnet       string `json:"magnet"`
	Title        string `json:"title"`
	ReleaseTitle string `json:"release_title"`
	ReleaseDate  string `json:"release_date"`
	Year         int    `json:"year"`
	// IMDB is written into a movie stub. Episode stubs carry none: see addEpisodes.
	IMDB string `json:"imdb"`
	// Is4K overrides the resolution read out of ReleaseTitle.
	Is4K         *bool  `json:"is_4k"`
	Season       int    `json:"season"`
	Episode      int    `json:"episode"` // 0 with Season set means "season pack"
	FirstAirDate string `json:"first_air_date"`
	// FileIndex picks one file inside the torrent; 0 means the largest video file.
	FileIndex int `json:"file_index"`
	// TorrentFile is the release's .torrent (base64 in JSON), when the caller fetched
	// one: the engine gets the metadata at once and keeps the file's own trackers.
	TorrentFile []byte `json:"torrent_file,omitempty"`
	// QualityScore is stored in the TV registry. Left at 0, the next TV sync is free
	// to replace the episode with any release it scores above zero.
	QualityScore int `json:"quality_score"`
	MetadataWait int `json:"metadata_wait"`
	// AcceptFiles vets the torrent's file list once metadata arrives; an error drops
	// the torrent and becomes a 422. Not part of the HTTP contract.
	AcceptFiles func(paths []string) error `json:"-"`
}

// AddedFile is one stub written to disk.
type AddedFile struct {
	Path      string `json:"path"`
	FusePath  string `json:"fuse_path"`
	Size      int64  `json:"size"`
	FileIndex int    `json:"file_index"`
	Season    int    `json:"season,omitempty"`
	Episode   int    `json:"episode,omitempty"`
}

type AddResponse struct {
	Hash           string      `json:"hash"`
	Title          string      `json:"title"`
	Type           string      `json:"type"`
	Files          []AddedFile `json:"files"`
	AlreadyPresent bool        `json:"already_present"`
}

type RemoveRequest struct {
	Type      string `json:"type,omitempty"`
	Path      string `json:"path,omitempty"`
	Hash      string `json:"hash,omitempty"`
	Blacklist bool   `json:"blacklist"`
}

// Gap is an episode removed because its release died and nothing live replaced it.
type Gap struct {
	EpisodeKey string `json:"episode_key"`
	Show       string `json:"show"`
	Season     int    `json:"season"`
	ShowIMDB   string `json:"show_imdb,omitempty"`
	Path       string `json:"path"`
	DeadHash   string `json:"dead_hash"`
	RemovedAt  int64  `json:"removed_at"`
	// LastAttempt is when the engine last re-searched this hole, zero when it never
	// has. No omitempty: the client needs to tell "never tried" from "tried at 0".
	LastAttempt int64 `json:"last_attempt"`
}

type RemoveResponse struct {
	Removed []string `json:"removed"`
	// Warnings names removals asked for good whose release could not be blacklisted:
	// the sync may add those titles back.
	Warnings []string `json:"warnings,omitempty"`
}

// Item is one stub as reported by List.
type Item struct {
	Path      string `json:"path"`
	FusePath  string `json:"fuse_path"`
	Size      int64  `json:"size"`
	Hash      string `json:"hash"`
	IMDB      string `json:"imdb,omitempty"`
	FileIndex int    `json:"file_index,omitempty"`
	Season    int    `json:"season,omitempty"`
	Episode   int    `json:"episode,omitempty"`
}

// cleanupCtx is what the rollback paths use: the request context may already be
// cancelled (the client hung up during the metadata wait) and the cleanup still has to
// reach the engine, or the torrent stays hydrated with no stub pointing at it.
func cleanupCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
}

// dropTorrent reports whether the engine removed the torrent.
func (m *Manager) dropTorrent(ctx context.Context, hash string) bool {
	cctx, cancel := cleanupCtx(ctx)
	defer cancel()
	removeErr := m.cfg.SwarmClient.RemoveTorrent(cctx, hash)
	if removeErr != nil {
		m.cfg.Logger.Printf("[LibraryAPI] WARNING: cannot remove torrent %s: %v", hash, removeErr)
	}
	// The failure counter outlives the torrent otherwise: the same release added again
	// later would arrive already condemned, and the reaper would drop it on sight.
	if cf, ok := m.cfg.Registry.(interface{ ClearMetadataFailure(string) error }); ok {
		if err := cf.ClearMetadataFailure(hash); err != nil {
			m.cfg.Logger.Printf("[LibraryAPI] WARNING: cannot clear the failure counter for %s: %v", hash, err)
		}
	}
	return removeErr == nil
}

// lockHash serialises work on one info hash.
func (m *Manager) lockHash(hash string) func() { return m.hashLocks.Lock(hash) }

// deleteStub removes one stub and drops the FUSE layer's cached state for it.
func (m *Manager) deleteStub(_ context.Context, path string) error {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	if m.cfg.InvalidatePath != nil {
		m.cfg.InvalidatePath(path)
	}
	stopAt := m.cfg.MoviesDir
	if m.kindOf(path) == "tv" {
		stopAt = m.cfg.TVDir
	}
	if stopAt != "" {
		RemoveEmptyParents(filepath.Dir(path), stopAt, m.cfg.InvalidatePath)
	}
	return nil
}

// dropTorrentIfUnused removes a torrent only once no stub points at it any more: a
// season pack is one torrent behind many episodes, and removing one episode must not
// make the others unstreamable.
//
// It holds the hash lock while it looks and decides. Without it an Add of the same hash,
// which holds that lock across the whole metadata wait with its stub not yet written,
// would look absent here and end up registered against a torrent this call had just
// removed; two concurrent Removes would both see the last stub gone and drop twice.
// It reports whether the torrent was dropped.
func (m *Manager) dropTorrentIfUnused(ctx context.Context, hash string) bool {
	// A stub that carries no hash identifies no torrent: findByHash would match on a
	// bare "_.mkv" suffix and the engine would be asked to remove the empty hash.
	if hash == "" {
		return false
	}
	// Never wait: whoever holds this hash is adding that same release right now, so
	// either it needs the torrent or its own cleanup will drop it.
	unlock, ok := m.hashLocks.TryLock(hash)
	if !ok {
		return false
	}
	defer unlock()

	for _, kind := range []string{"movie", "tv"} {
		found, err := m.findByHash(kind, hash)
		if err != nil {
			m.cfg.Logger.Printf("[LibraryAPI] WARNING: keeping torrent %s, cannot check its stubs: %v", hash, err)
			return false
		}
		if len(found) > 0 {
			return false
		}
	}
	return m.dropTorrent(ctx, hash)
}

func (m *Manager) section(kind string) int {
	movieSec := m.cfg.MovieSection
	tvSec := m.cfg.TVSection
	if m.cfg.GetSections != nil {
		movieSec, tvSec = m.cfg.GetSections()
	}
	if kind == "tv" {
		return tvSec
	}
	return movieSec
}

// kindOf tells which media directory a path belongs to.
func (m *Manager) kindOf(path string) string {
	if m.cfg.TVDir != "" {
		if rel, err := filepath.Rel(filepath.Clean(m.cfg.TVDir), path); err == nil && !strings.HasPrefix(rel, "..") {
			return "tv"
		}
	}
	return "movie"
}

func (m *Manager) streamURL(hash string, fileID int) string {
	return fmt.Sprintf("http://127.0.0.1/stream?link=%s&index=%d&play", hash, fileID)
}

// fusePath is the stub's path as seen under the FUSE mount: the media directory's own
// name plus whatever is below it.
func (m *Manager) fusePath(path string) string {
	for _, dir := range m.mediaDirs() {
		if rel, err := filepath.Rel(dir, path); err == nil && !strings.HasPrefix(rel, "..") {
			return filepath.ToSlash(filepath.Join(filepath.Base(dir), rel))
		}
	}
	return filepath.ToSlash(path)
}

func (m *Manager) mediaDirs() []string {
	var dirs []string
	if m.cfg.MoviesDir != "" {
		dirs = append(dirs, filepath.Clean(m.cfg.MoviesDir))
	}
	if m.cfg.TVDir != "" {
		dirs = append(dirs, filepath.Clean(m.cfg.TVDir))
	}
	return dirs
}

// resolveInsideMediaDirs accepts an absolute path, a path relative to a media
// directory, or the fuse_path the add response returned ("movies/x.mkv"), and refuses
// anything that escapes the configured directories.
func (m *Manager) resolveInsideMediaDirs(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", errf(http.StatusBadRequest, "empty path")
	}
	candidates := []string{path}
	if !filepath.IsAbs(path) {
		for _, dir := range m.mediaDirs() {
			candidates = append(candidates,
				filepath.Join(filepath.Dir(dir), path),
				filepath.Join(dir, path))
		}
	}

	inBounds := ""
	for _, c := range candidates {
		clean := filepath.Clean(c)
		if !filepath.IsAbs(clean) || !m.insideMediaDirs(clean) {
			continue
		}
		if info, err := os.Stat(clean); err == nil {
			if info.IsDir() || !strings.HasSuffix(strings.ToLower(clean), ".mkv") {
				return "", errf(http.StatusBadRequest, "%s is not a stub file", path)
			}
			return clean, nil
		}
		if inBounds == "" {
			inBounds = clean
		}
	}
	if inBounds != "" {
		return "", errf(http.StatusNotFound, "no stub at %s", path)
	}
	return "", errf(http.StatusBadRequest, "%s is outside the media directories", path)
}

func (m *Manager) insideMediaDirs(clean string) bool {
	for _, dir := range m.mediaDirs() {
		if rel, err := filepath.Rel(dir, clean); err == nil &&
			rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return true
		}
	}
	return false
}
