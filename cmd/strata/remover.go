package main

import (
	"fmt"
	"log"
	"path/filepath"
	"regexp"
	"strings"

	"strata/internal/fuse"
	"strata/internal/metadb"
	"strata/internal/swarm"
)

var yearPattern = regexp.MustCompile(`[\.\s\(](19\d{2}|20\d{2})[\.\s\)]`)

// torrentRemover handles automatic torrent removal from Swarm engine when a virtual file is unlinked.
type torrentRemover struct {
	swarm  *swarm.Engine
	db     *metadb.DB
	logger *log.Logger
}

// newTorrentRemover creates a new torrentRemover backed by SQLite and Swarm.
func newTorrentRemover(eng *swarm.Engine, db *metadb.DB, logger *log.Logger) *torrentRemover {
	return &torrentRemover{
		swarm:  eng,
		db:     db,
		logger: logger,
	}
}

// RemoveTorrentFromFile removes a torrent associated with a file and adds it to the blacklist.
// Signature matches fuse.Config.RemoveTorrent.
func (tr *torrentRemover) RemoveTorrentFromFile(filePath string) {
	_, _, _ = tr.removeTorrentFromFileWithResult(filePath)
}

// removeTorrentFromFileWithResult removes a torrent associated with a file and returns details.
func (tr *torrentRemover) removeTorrentFromFileWithResult(path string) (string, string, error) {
	if tr.swarm == nil {
		return "", "", fmt.Errorf("swarm engine unavailable")
	}

	meta, err := fuse.ReadMetadataFromFile(path)
	if err != nil {
		return "", "", fmt.Errorf("error reading metadata for %s: %w", path, err)
	}

	hash, _ := fuse.ExtractHashAndIndex(meta.URL)
	if hash == "" {
		return "", "", fmt.Errorf("could not extract hash from URL: %s", meta.URL)
	}

	title := tr.deriveTitleFromPath(path)

	// Add to blacklist first to ensure it's recorded even if removal fails
	if err := tr.addToBlacklist(hash, title); err != nil && tr.logger != nil {
		tr.logger.Printf("Failed to add %s to blacklist: %v", hash, err)
	}

	// Remove from engine
	removed, err := tr.removeTorrent(hash)
	if err != nil {
		return hash, title, fmt.Errorf("error removing torrent %s: %w", hash, err)
	}
	if !removed {
		return hash, title, nil
	}

	if tr.logger != nil {
		tr.logger.Printf("AutoRemove: removed torrent %s (%s) after virtual file deletion: %s", hash[:8], title, filepath.Base(path))
	}
	return hash, title, nil
}

func (tr *torrentRemover) deriveTitleFromPath(path string) string {
	base := filepath.Base(path)
	ext := filepath.Ext(base)
	title := strings.TrimSuffix(base, ext)

	if loc := yearPattern.FindStringIndex(title); loc != nil {
		year := strings.Trim(title[loc[0]:loc[1]], ". ()")
		name := strings.Trim(title[:loc[0]], ". ")
		name = strings.ReplaceAll(name, ".", " ")
		return fmt.Sprintf("%s (%s)", name, year)
	}

	title = strings.ReplaceAll(title, ".", " ")
	title = strings.ReplaceAll(title, "_", " ")
	return strings.TrimSpace(title)
}

func (tr *torrentRemover) addToBlacklist(hash, title string) error {
	if tr.db == nil {
		return nil
	}
	return tr.db.AddRemovedTorrent(hash, title)
}

func (tr *torrentRemover) removeTorrent(hash string) (bool, error) {
	if tr.swarm == nil {
		return false, fmt.Errorf("swarm engine unavailable")
	}
	if err := tr.swarm.RemoveTorrent(hash); err != nil {
		return false, err
	}
	if tr.db != nil {
		_ = tr.db.RemoveNegative(hash)
	}
	return true, nil
}
