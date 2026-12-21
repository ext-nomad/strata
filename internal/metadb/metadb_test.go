package metadb_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"strata/internal/metadb"
)

func openTestDB(t *testing.T) *metadb.DB {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "test.db")
	db, err := metadb.New(dbPath, nil)
	if err != nil {
		t.Fatalf("failed to open test db: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})
	return db
}

func TestSchemaAndIdempotency(t *testing.T) {
	db := openTestDB(t)

	// Idempotency: ExecSchema called again must succeed without error
	for i := 0; i < 3; i++ {
		if err := db.ExecSchema(); err != nil {
			t.Fatalf("ExecSchema call %d failed: %v", i+1, err)
		}
	}

	expectedTables := []string{
		"schema_version",
		"inodes",
		"sync_caches",
		"tv_episodes",
		"playback_states",
		"peer_bans",
		"metadata_failures",
		"episode_gaps",
		"movie_caches",
		"imdb_cache",
		"removed_torrents",
		"scheduler_state",
		"blacklist",
		"torrents",
	}

	for _, tbl := range expectedTables {
		var count int
		err := db.SQL().QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?`, tbl).Scan(&count)
		if err != nil {
			t.Fatalf("query table %s error: %v", tbl, err)
		}
		if count != 1 {
			t.Errorf("expected table %s to exist, count=%d", tbl, count)
		}
	}

	// Verify key indexes exist
	expectedIndexes := []string{
		"idx_tv_file_path",
		"idx_torrents_timestamp",
		"idx_gaps_season",
	}
	for _, idx := range expectedIndexes {
		var count int
		err := db.SQL().QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name=?`, idx).Scan(&count)
		if err != nil || count != 1 {
			t.Errorf("expected index %s to exist, count=%d, err=%v", idx, count, err)
		}
	}

	// Verify columns that were previously added via migrations exist in baseline
	checkColumnExists := func(table, col string) {
		t.Helper()
		var n int
		err := db.SQL().QueryRow(`SELECT COUNT(*) FROM pragma_table_info(?) WHERE name = ?`, table, col).Scan(&n)
		if err != nil || n != 1 {
			t.Errorf("expected column %s.%s to exist, count=%d, err=%v", table, col, n, err)
		}
	}

	checkColumnExists("tv_episodes", "show_imdb")
	checkColumnExists("playback_states", "external_id")
	checkColumnExists("playback_states", "external_id_ns")
	checkColumnExists("episode_gaps", "last_attempt")
	checkColumnExists("torrents", "info_bytes")

	// Verify schema_version has version 17 recorded
	var v17Count int
	err := db.SQL().QueryRow(`SELECT COUNT(*) FROM schema_version WHERE version = 17`).Scan(&v17Count)
	if err != nil || v17Count != 1 {
		t.Errorf("expected schema_version 17 to be registered, count=%d, err=%v", v17Count, err)
	}

	var totalVersions int
	err = db.SQL().QueryRow(`SELECT COUNT(*) FROM schema_version`).Scan(&totalVersions)
	if err != nil || totalVersions != 1 {
		t.Errorf("expected exactly 1 schema_version row (version 17), count=%d, err=%v", totalVersions, err)
	}
}

func TestDeleteFileInodes(t *testing.T) {
	db := openTestDB(t)

	tx, err := db.SQL().Begin()
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}

	// Insert 1200 file inodes to test batching (> 500)
	var pathsToDelete []string
	for i := 0; i < 1200; i++ {
		fullPath := fmt.Sprintf("/media/movies/movie_%04d.mkv", i)
		if i < 600 {
			pathsToDelete = append(pathsToDelete, fullPath)
		}
		_, err := tx.Exec(`INSERT INTO inodes (type, infohash, file_idx, full_path, basename, inode_value)
			VALUES ('file', ?, ?, ?, ?, ?)`,
			fmt.Sprintf("hash_%04d", i), i, fullPath, filepath.Base(fullPath), int64(10000+i))
		if err != nil {
			tx.Rollback()
			t.Fatalf("insert inode %d: %v", i, err)
		}
	}

	// Also insert 5 dir inodes
	for i := 0; i < 5; i++ {
		relPath := fmt.Sprintf("/dir_%d", i)
		_, err := tx.Exec(`INSERT INTO inodes (type, full_path, rel_path, basename, inode_value)
			VALUES ('dir', ?, ?, ?, ?)`, relPath, relPath, fmt.Sprintf("dir_%d", i), int64(20000+i))
		if err != nil {
			tx.Rollback()
			t.Fatalf("insert dir inode %d: %v", i, err)
		}
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// Test nil and empty slice
	deleted, err := db.DeleteFileInodes(nil)
	if err != nil || deleted != 0 {
		t.Errorf("DeleteFileInodes(nil) = (%d, %v), want (0, nil)", deleted, err)
	}
	deleted, err = db.DeleteFileInodes([]string{})
	if err != nil || deleted != 0 {
		t.Errorf("DeleteFileInodes([]) = (%d, %v), want (0, nil)", deleted, err)
	}

	// Delete 600 files (exceeds single batch of 500)
	deleted, err = db.DeleteFileInodes(pathsToDelete)
	if err != nil {
		t.Fatalf("DeleteFileInodes error: %v", err)
	}
	if deleted != 600 {
		t.Errorf("expected 600 deleted inodes, got %d", deleted)
	}

	// Verify remaining file count is 600
	var remainingFiles int
	_ = db.SQL().QueryRow(`SELECT COUNT(*) FROM inodes WHERE type='file'`).Scan(&remainingFiles)
	if remainingFiles != 600 {
		t.Errorf("expected 600 remaining file inodes, got %d", remainingFiles)
	}

	// Verify dir inodes are untouched
	var remainingDirs int
	_ = db.SQL().QueryRow(`SELECT COUNT(*) FROM inodes WHERE type='dir'`).Scan(&remainingDirs)
	if remainingDirs != 5 {
		t.Errorf("expected 5 remaining dir inodes, got %d", remainingDirs)
	}
}

func TestCachesAndResolversRoundTrip(t *testing.T) {
	db := openTestDB(t)
	now := time.Now().UTC()

	// 1. Negative cache
	if err := db.UpsertNegative("hash_neg_1", "no mkv streams", now); err != nil {
		t.Fatalf("UpsertNegative: %v", err)
	}
	cnt, err := db.CountNegatives()
	if err != nil || cnt != 1 {
		t.Fatalf("CountNegatives = (%d, %v), want (1, nil)", cnt, err)
	}
	negs, err := db.LoadNegatives()
	if err != nil || len(negs) != 1 {
		t.Fatalf("LoadNegatives = (%v, %v), want 1 entry", negs, err)
	}
	if negs["hash_neg_1"].Reason != "no mkv streams" {
		t.Errorf("unexpected reason: %s", negs["hash_neg_1"].Reason)
	}
	if err := db.RemoveNegative("hash_neg_1"); err != nil {
		t.Fatalf("RemoveNegative: %v", err)
	}
	cnt, _ = db.CountNegatives()
	if cnt != 0 {
		t.Errorf("expected 0 negatives after removal, got %d", cnt)
	}

	// 2. Movie Caches
	ts := now.Unix()
	if err := db.UpsertMovieCache("no_streams", "tt001", "no valid streams", "Movie 1", ts); err != nil {
		t.Fatalf("UpsertMovieCache: %v", err)
	}
	if err := db.UpsertMovieCache("recheck", "tt002", "need recheck", "Movie 2", ts); err != nil {
		t.Fatalf("UpsertMovieCache: %v", err)
	}
	loadedMC, err := db.LoadMovieCaches("no_streams", 24*time.Hour)
	if err != nil || len(loadedMC) != 1 {
		t.Fatalf("LoadMovieCaches('no_streams') = (%v, %v), want 1", loadedMC, err)
	}
	if loadedMC["tt001"].Title != "Movie 1" {
		t.Errorf("unexpected title: %s", loadedMC["tt001"].Title)
	}
	if err := db.DeleteMovieCache("no_streams", "tt001"); err != nil {
		t.Fatalf("DeleteMovieCache: %v", err)
	}
	loadedMC, _ = db.LoadMovieCaches("no_streams", 0)
	if len(loadedMC) != 0 {
		t.Errorf("expected 0 entries after delete, got %d", len(loadedMC))
	}
	if err := db.ClearMovieCachesForIMDB("tt002"); err != nil {
		t.Fatalf("ClearMovieCachesForIMDB: %v", err)
	}
	loadedRecheck, _ := db.LoadMovieCaches("recheck", 0)
	if len(loadedRecheck) != 0 {
		t.Errorf("expected 0 recheck entries after clear, got %d", len(loadedRecheck))
	}

	// 3. IMDB Cache
	if err := db.UpsertIMDBCache(999, "tt0000999", "Cache Movie", ts); err != nil {
		t.Fatalf("UpsertIMDBCache: %v", err)
	}
	imdbMap, err := db.LoadIMDBCache()
	if err != nil || len(imdbMap) != 1 {
		t.Fatalf("LoadIMDBCache = (%v, %v), want 1", imdbMap, err)
	}
	if imdbMap[999].IMDBID != "tt0000999" {
		t.Errorf("unexpected IMDB ID: %s", imdbMap[999].IMDBID)
	}

	// 4. Blacklist
	if err := db.UpsertBlacklistEntry("hash", "AABBCCDD", "broken torrent"); err != nil {
		t.Fatalf("UpsertBlacklistEntry hash: %v", err)
	}
	if err := db.UpsertBlacklistEntry("title", "Bad Movie CamRip", "poor quality"); err != nil {
		t.Fatalf("UpsertBlacklistEntry title: %v", err)
	}
	blHashes, blTitles, err := db.LoadBlacklist()
	if err != nil {
		t.Fatalf("LoadBlacklist: %v", err)
	}
	if blHashes["aabbccdd"] != "broken torrent" {
		t.Errorf("expected lowercased hash in blacklist, got %v", blHashes)
	}
	if len(blTitles) != 1 || blTitles[0] != "Bad Movie CamRip" {
		t.Errorf("unexpected blacklist titles: %v", blTitles)
	}

	// 5. Removed Torrents (including 1000 record cap)
	tx, err := db.SQL().Begin()
	if err != nil {
		t.Fatalf("Begin tx: %v", err)
	}
	baseTS := now.Unix() - 2000
	for i := 0; i < 995; i++ {
		h := fmt.Sprintf("hash_%04d", i)
		title := fmt.Sprintf("Torrent %04d", i)
		if _, err := tx.Exec(`INSERT INTO removed_torrents (hash, title, removed_at) VALUES (?, ?, ?)`,
			h, title, baseTS+int64(i)); err != nil {
			_ = tx.Rollback()
			t.Fatalf("insert removed torrent %d: %v", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit tx: %v", err)
	}

	for i := 995; i < 1010; i++ {
		h := fmt.Sprintf("hash_%04d", i)
		title := fmt.Sprintf("Torrent %04d", i)
		if err := db.AddRemovedTorrent(h, title); err != nil {
			t.Fatalf("AddRemovedTorrent %d: %v", i, err)
		}
	}

	var countRemoved int
	_ = db.SQL().QueryRow(`SELECT COUNT(*) FROM removed_torrents`).Scan(&countRemoved)
	if countRemoved != 1000 {
		t.Errorf("expected exactly 1000 removed torrents due to cap, got %d", countRemoved)
	}

	isRemoved, err := db.IsTorrentRemoved("hash_0000")
	if err != nil || isRemoved {
		t.Errorf("expected hash_0000 to be evicted, isRemoved=%v, err=%v", isRemoved, err)
	}
	isRemoved, err = db.IsTorrentRemoved("hash_0009")
	if err != nil || isRemoved {
		t.Errorf("expected hash_0009 to be evicted, isRemoved=%v, err=%v", isRemoved, err)
	}
	isRemoved, err = db.IsTorrentRemoved("hash_0010")
	if err != nil || !isRemoved {
		t.Errorf("expected hash_0010 to exist, isRemoved=%v, err=%v", isRemoved, err)
	}
	isRemoved, err = db.IsTorrentRemoved("hash_1009")
	if err != nil || !isRemoved {
		t.Errorf("expected hash_1009 to exist, isRemoved=%v, err=%v", isRemoved, err)
	}

	// 6. Scheduler State
	jobRec := metadb.SchedulerJobRecord{
		JobName:    "library_sync",
		LastRun:    1000,
		NextRun:    2000,
		LastStatus: "success",
		LastError:  "",
	}
	if err := db.SaveSchedulerState(jobRec); err != nil {
		t.Fatalf("SaveSchedulerState: %v", err)
	}
	scheds, err := db.LoadSchedulerStates()
	if err != nil || len(scheds) != 1 {
		t.Fatalf("LoadSchedulerStates = (%v, %v), want 1", scheds, err)
	}
	if scheds["library_sync"] != jobRec {
		t.Errorf("scheduler state mismatch: got %+v, want %+v", scheds["library_sync"], jobRec)
	}
}

func TestRunMaintenance(t *testing.T) {
	db := openTestDB(t)
	now := time.Now().Unix()

	// Insert metadata_failures: one older than 30 days, one recent
	_, err := db.SQL().Exec(`INSERT INTO metadata_failures (hash, fail_count, first_fail, last_fail) VALUES
		('old_fail', 1, ?, ?),
		('recent_fail', 1, ?, ?)`,
		now-35*86400, now-35*86400,
		now-10*86400, now-10*86400)
	if err != nil {
		t.Fatalf("insert metadata_failures: %v", err)
	}

	// Insert episode_gaps: one older than 90 days, one recent
	_, err = db.SQL().Exec(`INSERT INTO episode_gaps (episode_key, season, file_path, dead_hash, removed_at) VALUES
		('old_gap', 1, '/path/1', 'hash1', ?),
		('recent_gap', 1, '/path/2', 'hash2', ?)`,
		now-95*86400,
		now-10*86400)
	if err != nil {
		t.Fatalf("insert episode_gaps: %v", err)
	}

	if err := db.RunMaintenance(context.Background()); err != nil {
		t.Fatalf("RunMaintenance: %v", err)
	}

	var failCount int
	_ = db.SQL().QueryRow(`SELECT COUNT(*) FROM metadata_failures WHERE hash='old_fail'`).Scan(&failCount)
	if failCount != 0 {
		t.Errorf("expected old_fail to be deleted, count=%d", failCount)
	}
	_ = db.SQL().QueryRow(`SELECT COUNT(*) FROM metadata_failures WHERE hash='recent_fail'`).Scan(&failCount)
	if failCount != 1 {
		t.Errorf("expected recent_fail to be retained, count=%d", failCount)
	}

	var gapCount int
	_ = db.SQL().QueryRow(`SELECT COUNT(*) FROM episode_gaps WHERE episode_key='old_gap'`).Scan(&gapCount)
	if gapCount != 0 {
		t.Errorf("expected old_gap to be deleted, count=%d", gapCount)
	}
	_ = db.SQL().QueryRow(`SELECT COUNT(*) FROM episode_gaps WHERE episode_key='recent_gap'`).Scan(&gapCount)
	if gapCount != 1 {
		t.Errorf("expected recent_gap to be retained, count=%d", gapCount)
	}
}
