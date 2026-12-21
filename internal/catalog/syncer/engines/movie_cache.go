package engines

import (
	"time"
)

// CacheEntry is a generic cache entry with timestamp.
type CacheEntry struct {
	Reason string
	Title  string
	TS     int64
}

func (w *MovieWorker) initCaches() {
	if w.noMKVCache == nil {
		w.noMKVCache = make(map[string]CacheEntry)
	}
	if w.noStreamsCache == nil {
		w.noStreamsCache = make(map[string]CacheEntry)
	}
	if w.recheckCache == nil {
		w.recheckCache = make(map[string]CacheEntry)
	}
	if w.addFailCache == nil {
		w.addFailCache = make(map[string]CacheEntry)
	}
	if w.blacklist.Hashes == nil {
		w.blacklist.Hashes = make(map[string]string)
	}
}

func (w *MovieWorker) refreshCachesFromDB() {
	db := w.getDB()
	if db == nil {
		return
	}
	if neg, err := db.LoadNegatives(); err == nil {
		w.noMKVCache = make(map[string]CacheEntry, len(neg))
		for hash, entry := range neg {
			ts, err := time.Parse(time.RFC3339, entry.Timestamp)
			if err != nil {
				continue
			}
			w.noMKVCache[hash] = CacheEntry{Reason: entry.Reason, TS: ts.Unix()}
		}
	} else {
		w.logger.Printf("WARNING: could not reload negative cache from DB: %v", err)
	}

	if ns, err := db.LoadMovieCaches("no_streams", noStreamsCacheTTL); err == nil {
		w.noStreamsCache = make(map[string]CacheEntry, len(ns))
		for imdbID, row := range ns {
			w.noStreamsCache[imdbID] = CacheEntry{Reason: row.Reason, Title: row.Title, TS: row.UpdatedAt}
		}
	}

	if rc, err := db.LoadMovieCaches("recheck", recheckCacheTTL); err == nil {
		w.recheckCache = make(map[string]CacheEntry, len(rc))
		for imdbID, row := range rc {
			w.recheckCache[imdbID] = CacheEntry{Reason: row.Reason, Title: row.Title, TS: row.UpdatedAt}
		}
	}

	if af, err := db.LoadMovieCaches("add_fail", addFailCacheTTL); err == nil {
		w.addFailCache = make(map[string]CacheEntry, len(af))
		for imdbID, row := range af {
			w.addFailCache[imdbID] = CacheEntry{Reason: row.Reason, Title: row.Title, TS: row.UpdatedAt}
		}
	}

	w.loadIMDBCache()

	if hashes, titles, err := db.LoadBlacklist(); err == nil {
		w.blacklist = BlacklistData{Hashes: hashes, Titles: titles}
	}

	w.pruneExpiredCaches()
}

// SetNegativeCache adds an entry to the negative cache and persists it to DB.
func (w *MovieWorker) SetNegativeCache(hash string, entry CacheEntry) {
	w.noMKVCache[hash] = entry
	if db := w.getDB(); db != nil {
		_ = db.UpsertNegative(hash, entry.Reason, time.Unix(entry.TS, 0))
	}
}

// ClearNegativeCachesForIMDB clears all negative cache entries for an IMDB ID.
func (w *MovieWorker) ClearNegativeCachesForIMDB(imdbID string) {
	delete(w.recheckCache, imdbID)
	delete(w.noStreamsCache, imdbID)
	delete(w.addFailCache, imdbID)
	if db := w.getDB(); db != nil {
		_ = db.ClearMovieCachesForIMDB(imdbID)
	}
}

func (w *MovieWorker) setRecheckCache(imdbID string, entry CacheEntry) {
	w.recheckCache[imdbID] = entry
	if db := w.getDB(); db != nil {
		_ = db.UpsertMovieCache("recheck", imdbID, entry.Reason, entry.Title, entry.TS)
	}
}

func (w *MovieWorker) setNoStreamsCache(imdbID string, entry CacheEntry) {
	w.noStreamsCache[imdbID] = entry
	if db := w.getDB(); db != nil {
		_ = db.UpsertMovieCache("no_streams", imdbID, entry.Reason, entry.Title, entry.TS)
	}
}

func (w *MovieWorker) setAddFailCache(imdbID string, entry CacheEntry) {
	w.addFailCache[imdbID] = entry
	if db := w.getDB(); db != nil {
		_ = db.UpsertMovieCache("add_fail", imdbID, entry.Reason, entry.Title, entry.TS)
	}
}

func (w *MovieWorker) deleteNoStreamsCache(imdbID string) {
	delete(w.noStreamsCache, imdbID)
	if db := w.getDB(); db != nil {
		_ = db.DeleteMovieCache("no_streams", imdbID)
	}
}

func (w *MovieWorker) deleteAddFailCache(imdbID string) {
	delete(w.addFailCache, imdbID)
	if db := w.getDB(); db != nil {
		_ = db.DeleteMovieCache("add_fail", imdbID)
	}
}

func (w *MovieWorker) isInCache(cache map[string]CacheEntry, key string, ttl time.Duration) bool {
	entry, ok := cache[key]
	if !ok {
		return false
	}
	if time.Since(time.Unix(entry.TS, 0)) > ttl {
		delete(cache, key)
		return false
	}
	return true
}

func (w *MovieWorker) pruneExpiredCaches() {
	now := time.Now()

	for k, v := range w.noMKVCache {
		if now.Sub(time.Unix(v.TS, 0)) > noMKVCacheTTL {
			delete(w.noMKVCache, k)
		}
	}
	for k, v := range w.noStreamsCache {
		if now.Sub(time.Unix(v.TS, 0)) > noStreamsCacheTTL {
			delete(w.noStreamsCache, k)
		}
	}
	for k, v := range w.recheckCache {
		if now.Sub(time.Unix(v.TS, 0)) > recheckCacheTTL {
			delete(w.recheckCache, k)
		}
	}
	for k, v := range w.addFailCache {
		if now.Sub(time.Unix(v.TS, 0)) > addFailCacheTTL {
			delete(w.addFailCache, k)
		}
	}
}
