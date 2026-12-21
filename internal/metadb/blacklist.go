package metadb

import (
	"strings"
	"time"
)

// AddRemovedTorrent adds a torrent infohash to removed_torrents, lowercasing the hash,
// and truncates the table to the latest 1000 entries.
func (d *DB) AddRemovedTorrent(hash, title string) error {
	if d == nil || d.db == nil {
		return nil
	}
	now := time.Now().Unix()
	lowered := strings.ToLower(hash)
	tx, err := d.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.Exec(`INSERT OR REPLACE INTO removed_torrents (hash, title, removed_at) VALUES (?, ?, ?)`,
		lowered, title, now); err != nil {
		return err
	}

	if _, err := tx.Exec(`DELETE FROM removed_torrents WHERE hash NOT IN (SELECT hash FROM removed_torrents ORDER BY removed_at DESC LIMIT 1000)`); err != nil {
		return err
	}

	return tx.Commit()
}

// IsTorrentRemoved checks if a torrent hash exists in removed_torrents.
func (d *DB) IsTorrentRemoved(hash string) (bool, error) {
	if d == nil || d.db == nil {
		return false, nil
	}
	var exists bool
	err := d.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM removed_torrents WHERE hash = LOWER(?))`, hash).Scan(&exists)
	return exists, err
}

// LoadBlacklist reads all entries from blacklist, separating into hashes map and titles slice.
func (d *DB) LoadBlacklist() (hashes map[string]string, titles []string, err error) {
	if d == nil || d.db == nil {
		return make(map[string]string), make([]string, 0), nil
	}
	rows, err := d.db.Query(`SELECT kind, value, reason FROM blacklist`)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	hashes = make(map[string]string)
	titles = make([]string, 0)
	for rows.Next() {
		var kind, value, reason string
		if err := rows.Scan(&kind, &value, &reason); err != nil {
			return nil, nil, err
		}
		switch kind {
		case "hash":
			hashes[strings.ToLower(value)] = reason
		case "title":
			titles = append(titles, value)
		}
	}
	return hashes, titles, rows.Err()
}

// UpsertBlacklistEntry adds or updates an entry in the blacklist.
func (d *DB) UpsertBlacklistEntry(kind, value, reason string) error {
	if d == nil || d.db == nil {
		return nil
	}
	now := time.Now().Unix()
	if kind == "hash" {
		value = strings.ToLower(value)
	}
	_, err := d.db.Exec(`INSERT OR REPLACE INTO blacklist (kind, value, reason, created_at) VALUES (?, ?, ?, ?)`,
		kind, value, reason, now)
	return err
}
