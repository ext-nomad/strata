package library

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

// maxGaps caps one listing: the client pages through nothing, it acts on what it
// sees, and an unbounded backlog should not become an unbounded response.
const maxGaps = 500

// ListGaps returns the open holes, oldest first, along with how many there are in
// total: the response is capped, and a client cannot tell a full page from a
// truncated one by its length alone.
func (m *Manager) ListGaps() ([]Gap, int, error) {
	if m.cfg.Gaps == nil {
		return []Gap{}, 0, nil
	}
	gaps, err := m.cfg.Gaps()
	if err != nil {
		// The driver error names the database file: it is logged, not returned, since
		// this endpoint carries no authentication.
		m.cfg.Logger.Printf("[LibraryAPI] WARNING: cannot read the episode gaps: %v", err)
		return nil, 0, errf(http.StatusInternalServerError, "cannot read the episode gaps")
	}
	if gaps == nil {
		gaps = []Gap{}
	}
	total := len(gaps)
	if len(gaps) > maxGaps {
		gaps = gaps[:maxGaps]
	}
	return gaps, total, nil
}

// findByHash returns the stubs already on disk for this info hash. Movie stubs carry the
// last 8 hash chars, episode stubs the first 8: both conventions predate this API.
func (m *Manager) findByHash(kind, hash string) ([]AddedFile, error) {
	dir := m.cfg.MoviesDir
	suffix := HashSuffix(hash)
	if kind == "tv" {
		dir = m.cfg.TVDir
		suffix = HashPrefix(hash)
	}
	// Legacy stubs carry the hash in the case the tracker used, so match case-insensitively:
	// readStub lowercases the hash it returns, and a mismatch here would hide sibling stubs
	// and drop a torrent still in use.
	suffix = strings.ToLower(suffix)
	var out []AddedFile
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			// A directory we cannot read would silently shrink the answer, and a
			// missing stub here means a duplicate add.
			return err
		}
		if info.IsDir() || !strings.HasSuffix(strings.ToLower(path), "_"+suffix+".mkv") {
			return nil
		}
		st := readStub(path)
		season, episode := ParseSeasonEpisode(filepath.Base(path))
		out = append(out, AddedFile{
			Path: path, FusePath: m.fusePath(path), Size: st.Size,
			FileIndex: st.FileIndex, Season: season, Episode: episode,
		})
		return nil
	})
	if err != nil && !os.IsNotExist(err) {
		return nil, errf(http.StatusInternalServerError, "cannot read %s: %v", dir, err)
	}
	return out, nil
}

// List reports the stubs on disk. It is how a client with no filesystem access knows
// what the library already holds.
func (m *Manager) List(kind string) ([]Item, error) {
	dir := m.cfg.MoviesDir
	if strings.HasPrefix(strings.ToLower(kind), "tv") {
		dir = m.cfg.TVDir
	}
	items := []Item{}
	if dir == "" {
		return items, nil
	}
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() || !strings.HasSuffix(strings.ToLower(path), ".mkv") {
			return nil
		}
		st := readStub(path)
		season, episode := ParseSeasonEpisode(filepath.Base(path))
		items = append(items, Item{
			Path: path, FusePath: m.fusePath(path), Size: st.Size, Hash: st.Hash,
			IMDB: st.IMDB, FileIndex: st.FileIndex, Season: season, Episode: episode,
		})
		return nil
	})
	if err != nil && !os.IsNotExist(err) {
		return nil, errf(http.StatusInternalServerError, "cannot read %s: %v", dir, err)
	}
	return items, nil
}
