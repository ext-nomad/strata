package library

import (
	"context"
	"fmt"
	"net/http"
	"strings"
)

// Remove deletes the stubs for a title, the torrent behind them, and the registry
// entries pointing at them.
func (m *Manager) Remove(ctx context.Context, req RemoveRequest) (*RemoveResponse, error) {
	var targets []string

	switch {
	case req.Path != "":
		path, err := m.resolveInsideMediaDirs(req.Path)
		if err != nil {
			return nil, err
		}
		targets = []string{path}
	case req.Hash != "":
		hash := strings.ToLower(strings.TrimSpace(req.Hash))
		if !reInfoHash.MatchString(hash) {
			return nil, errf(http.StatusBadRequest, "malformed info hash %q", hash)
		}
		for _, kind := range []string{"movie", "tv"} {
			found, err := m.findByHash(kind, hash)
			if err != nil {
				return nil, err
			}
			for _, f := range found {
				targets = append(targets, f.Path)
			}
		}
		if len(targets) == 0 {
			return nil, errf(http.StatusNotFound, "no stub carries hash %s", hash)
		}
	default:
		return nil, errf(http.StatusBadRequest, "path or hash is required")
	}

	resp := &RemoveResponse{Removed: []string{}}
	var failed []string
	hashes := map[string]bool{}
	for _, path := range targets {
		hash := readStub(path).Hash
		if err := m.deleteStub(ctx, path); err != nil {
			m.cfg.Logger.Printf("[LibraryAPI] WARNING: cannot delete %s: %v", path, err)
			failed = append(failed, path)
			continue
		}
		if hash != "" {
			hashes[hash] = true
		}
		if req.Blacklist {
			if w := m.blacklist(path, hash); w != "" {
				m.cfg.Logger.Printf("[LibraryAPI] WARNING: %s", w)
				resp.Warnings = append(resp.Warnings, w)
			}
		}
		m.forgetEpisode(path)
		resp.Removed = append(resp.Removed, path)
	}

	// Only now, with the stubs gone, is it safe to decide which torrents nobody needs.
	for hash := range hashes {
		m.dropTorrentIfUnused(ctx, hash)
	}

	for _, path := range resp.Removed {
		m.scheduleRefresh(m.section(m.kindOf(path)))
	}
	m.cfg.Logger.Printf("[LibraryAPI] Removed %d stub(s)", len(resp.Removed))
	if len(failed) > 0 {
		return nil, errf(http.StatusInternalServerError,
			"removed %d stub(s), cannot delete: %s", len(resp.Removed), strings.Join(failed, ", "))
	}
	return resp, nil
}

// blacklist records a removal for good; a non-empty result says why it could not.
func (m *Manager) blacklist(path, hash string) string {
	switch {
	case m.cfg.Blacklist == nil:
		return fmt.Sprintf("%s removed but not blacklisted: no blacklist is configured", path)
	case hash == "":
		return fmt.Sprintf("%s removed but not blacklisted: its stub carries no info hash", path)
	}
	if err := m.cfg.Blacklist(path, hash); err != nil {
		return fmt.Sprintf("%s removed but not blacklisted: %v", path, err)
	}
	return ""
}

func (m *Manager) forgetEpisode(path string) {
	if m.cfg.Registry == nil {
		return
	}
	entries, err := m.cfg.Registry.EpisodesByFilePath(path)
	if err != nil {
		m.cfg.Logger.Printf("[LibraryAPI] WARNING: registry lookup for %s: %v", path, err)
		return
	}
	for _, e := range entries {
		if err := m.cfg.Registry.DeleteEpisode(e.EpisodeKey); err != nil {
			m.cfg.Logger.Printf("[LibraryAPI] WARNING: cannot unregister %s: %v", e.EpisodeKey, err)
		}
	}
}
