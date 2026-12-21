package metadb

import (
	"time"
)

// NegativeCacheEntry represents a hash that should be skipped (no MKV).
type NegativeCacheEntry struct {
	Hash      string
	Reason    string // why it was skipped: diagnostic only, never read by the sync
	Timestamp string // ISO 8601
}

// MovieCacheRow represents a cached movie status entry (no_streams, recheck, add_fail).
type MovieCacheRow struct {
	Kind      string
	IMDBID    string
	Reason    string
	Title     string
	UpdatedAt int64
}

// IMDBCacheRow caches TMDB ID to IMDB ID mapping.
type IMDBCacheRow struct {
	TMDBID    int
	IMDBID    string
	Title     string
	UpdatedAt int64
}

// UpsertNegative inserts or updates a negative cache entry.
func (d *DB) UpsertNegative(hash, reason string, timestamp time.Time) error {
	if d == nil || d.db == nil {
		return nil
	}
	_, err := d.db.Exec(
		"INSERT OR REPLACE INTO sync_caches (hash, cache_type, title, timestamp) VALUES (?, 'negative', ?, ?)",
		hash, reason, timestamp.UTC().Format(time.RFC3339),
	)
	return err
}

// RemoveNegative deletes a negative cache entry.
func (d *DB) RemoveNegative(hash string) error {
	if d == nil || d.db == nil {
		return nil
	}
	_, err := d.db.Exec(
		"DELETE FROM sync_caches WHERE hash = ? AND cache_type = 'negative'",
		hash,
	)
	return err
}

// CleanupStale deletes negative entries past the TTL and returns how many went.
func (d *DB) CleanupStale(negativeTTL time.Duration) (int, error) {
	if d == nil || d.db == nil {
		return 0, nil
	}
	cutoff := time.Now().UTC().Add(-negativeTTL).Format(time.RFC3339)
	res, err := d.db.Exec(
		"DELETE FROM sync_caches WHERE cache_type = 'negative' AND timestamp < ?",
		cutoff,
	)
	if err != nil {
		return 0, err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(rows), nil
}

// CountNegatives returns the total count of negative cache entries.
func (d *DB) CountNegatives() (int, error) {
	if d == nil || d.db == nil {
		return 0, nil
	}
	var count int
	err := d.db.QueryRow(`SELECT COUNT(*) FROM sync_caches WHERE cache_type = 'negative'`).Scan(&count)
	return count, err
}

// LoadNegatives reads the hashes to skip.
func (d *DB) LoadNegatives() (map[string]NegativeCacheEntry, error) {
	if d == nil || d.db == nil {
		return make(map[string]NegativeCacheEntry), nil
	}
	neg := make(map[string]NegativeCacheEntry)

	rows, err := d.db.Query(
		"SELECT hash, title, timestamp FROM sync_caches WHERE cache_type = 'negative'",
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var hash, title, timestamp string
		if err := rows.Scan(&hash, &title, &timestamp); err != nil {
			return nil, err
		}
		neg[hash] = NegativeCacheEntry{Hash: hash, Reason: title, Timestamp: timestamp}
	}

	return neg, rows.Err()
}

// LoadMovieCaches loads cached movie rows by kind, pruning expired ones if ttl > 0.
func (d *DB) LoadMovieCaches(kind string, ttl time.Duration) (map[string]MovieCacheRow, error) {
	if d == nil || d.db == nil {
		return make(map[string]MovieCacheRow), nil
	}
	if ttl > 0 {
		cutoff := time.Now().Unix() - int64(ttl.Seconds())
		_, _ = d.db.Exec(`DELETE FROM movie_caches WHERE kind = ? AND updated_at < ?`, kind, cutoff)
	}

	rows, err := d.db.Query(`SELECT kind, imdb_id, reason, title, updated_at FROM movie_caches WHERE kind = ?`, kind)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]MovieCacheRow)
	for rows.Next() {
		var r MovieCacheRow
		if err := rows.Scan(&r.Kind, &r.IMDBID, &r.Reason, &r.Title, &r.UpdatedAt); err != nil {
			return nil, err
		}
		out[r.IMDBID] = r
	}
	return out, rows.Err()
}

// UpsertMovieCache inserts or updates a movie cache entry.
func (d *DB) UpsertMovieCache(kind, imdbID, reason, title string, ts int64) error {
	if d == nil || d.db == nil {
		return nil
	}
	_, err := d.db.Exec(`INSERT OR REPLACE INTO movie_caches (kind, imdb_id, reason, title, updated_at) VALUES (?, ?, ?, ?, ?)`,
		kind, imdbID, reason, title, ts)
	return err
}

// DeleteMovieCache deletes a specific movie cache entry.
func (d *DB) DeleteMovieCache(kind, imdbID string) error {
	if d == nil || d.db == nil {
		return nil
	}
	_, err := d.db.Exec(`DELETE FROM movie_caches WHERE kind = ? AND imdb_id = ?`, kind, imdbID)
	return err
}

// ClearMovieCachesForIMDB deletes all movie cache entries for an IMDB ID across all kinds.
func (d *DB) ClearMovieCachesForIMDB(imdbID string) error {
	if d == nil || d.db == nil {
		return nil
	}
	_, err := d.db.Exec(`DELETE FROM movie_caches WHERE imdb_id = ?`, imdbID)
	return err
}

// LoadIMDBCache loads the TMDB ID -> IMDB ID cache.
func (d *DB) LoadIMDBCache() (map[int]IMDBCacheRow, error) {
	if d == nil || d.db == nil {
		return make(map[int]IMDBCacheRow), nil
	}
	rows, err := d.db.Query(`SELECT tmdb_id, imdb_id, title, updated_at FROM imdb_cache`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[int]IMDBCacheRow)
	for rows.Next() {
		var r IMDBCacheRow
		if err := rows.Scan(&r.TMDBID, &r.IMDBID, &r.Title, &r.UpdatedAt); err != nil {
			return nil, err
		}
		out[r.TMDBID] = r
	}
	return out, rows.Err()
}

// UpsertIMDBCache inserts or updates a TMDB -> IMDB mapping.
func (d *DB) UpsertIMDBCache(tmdbID int, imdbID, title string, ts int64) error {
	if d == nil || d.db == nil {
		return nil
	}
	_, err := d.db.Exec(`INSERT OR REPLACE INTO imdb_cache (tmdb_id, imdb_id, title, updated_at) VALUES (?, ?, ?, ?)`,
		tmdbID, imdbID, title, ts)
	return err
}
