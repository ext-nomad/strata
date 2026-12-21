package metadb

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// Logger interface for optional logging.
type Logger interface {
	Printf(format string, v ...interface{})
}

const currentSchemaVersion = 17

// DB wraps a SQLite database connection for strata state persistence.
type DB struct {
	db     *sql.DB
	path   string
	logger Logger
}

func isMemoryOrURI(path string) bool {
	return path == ":memory:" || strings.HasPrefix(path, "file:") || strings.Contains(path, "mode=memory")
}

// buildSQLiteDSN appends connection-level pragmas and immediate transaction lock mode
// for modernc.org/sqlite so every pooled connection inherits busy_timeout and WAL settings.
func buildSQLiteDSN(dbPath string) string {
	if isMemoryOrURI(dbPath) && !strings.HasPrefix(dbPath, "file:") {
		return dbPath
	}
	sep := "?"
	if strings.Contains(dbPath, "?") {
		sep = "&"
	}
	return dbPath + sep + strings.Join([]string{
		"_txlock=immediate",
		"_pragma=busy_timeout(5000)",
		"_pragma=journal_mode(WAL)",
		"_pragma=synchronous(NORMAL)",
		"_pragma=journal_size_limit(67108864)",
	}, "&")
}

// New opens or creates a SQLite database at dbPath, applies pragmas,
// creates tables, and returns a ready-to-use DB instance.
func New(dbPath string, logger Logger) (*DB, error) {
	if !isMemoryOrURI(dbPath) {
		if err := os.MkdirAll(filepath.Dir(dbPath), 0755); err != nil {
			return nil, fmt.Errorf("metadb: create dir: %w", err)
		}
	}

	d, err := sql.Open("sqlite", buildSQLiteDSN(dbPath))
	if err != nil {
		return nil, fmt.Errorf("metadb: open: %w", err)
	}

	d.SetMaxOpenConns(4)
	d.SetMaxIdleConns(4)

	db := &DB{
		db:     d,
		path:   dbPath,
		logger: logger,
	}

	if err := db.applyPragmas(); err != nil {
		_ = d.Close()
		return nil, fmt.Errorf("metadb: pragmas: %w", err)
	}

	if err := db.ExecSchema(); err != nil {
		_ = d.Close()
		return nil, fmt.Errorf("metadb: schema: %w", err)
	}

	return db, nil
}

// Close performs a WAL checkpoint and closes the database connection.
func (d *DB) Close() error {
	_, _ = d.db.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
	return d.db.Close()
}

// RunMaintenance performs periodic TTL pruning of unbounded tables and truncates the WAL.
func (d *DB) RunMaintenance(ctx context.Context) error {
	now := time.Now().Unix()
	// D1: Prune metadata_failures older than 30 days since last_fail
	_, _ = d.db.ExecContext(ctx, `DELETE FROM metadata_failures WHERE last_fail < ?`, now-30*86400)
	// D2: Prune episode_gaps older than 90 days since removed_at
	_, _ = d.db.ExecContext(ctx, `DELETE FROM episode_gaps WHERE removed_at < ?`, now-90*86400)
	// D3: Passive WAL checkpoint
	_, err := d.db.ExecContext(ctx, `PRAGMA wal_checkpoint(PASSIVE)`)
	return err
}

// TorrentRepository returns a TorrentRepository backed by this database.
// SQL returns the underlying *sql.DB for direct access (e.g. transactions).
func (d *DB) SQL() *sql.DB {
	return d.db
}

func (d *DB) TorrentRepository() TorrentRepository {
	return NewSQLiteTorrentRepository(d.db)
}

func (d *DB) applyPragmas() error {
	pragmas := []string{
		"PRAGMA journal_mode=WAL",
		"PRAGMA synchronous=NORMAL",
		"PRAGMA busy_timeout=5000",
		"PRAGMA journal_size_limit=67108864",
	}
	for _, p := range pragmas {
		if _, err := d.db.Exec(p); err != nil {
			if isMemoryOrURI(d.path) {
				continue
			}
			return fmt.Errorf("%s: %w", p, err)
		}
	}
	return nil
}

// ExecSchema creates all tables if they do not exist. Idempotent.
func (d *DB) ExecSchema() error {
	schema := `
CREATE TABLE IF NOT EXISTS schema_version (
    version INTEGER PRIMARY KEY,
    applied_at TEXT DEFAULT (datetime('now')),
    description TEXT
);

CREATE TABLE IF NOT EXISTS inodes (
    type        TEXT NOT NULL CHECK(type IN ('file','dir')),
    infohash    TEXT,
    file_idx    INTEGER,
    full_path   TEXT UNIQUE,
    rel_path    TEXT UNIQUE,
    basename    TEXT,
    inode_value INTEGER NOT NULL,
    PRIMARY KEY (type, full_path)
);
CREATE INDEX IF NOT EXISTS idx_inodes_infohash ON inodes(infohash, file_idx);
CREATE INDEX IF NOT EXISTS idx_inodes_basename ON inodes(basename);

CREATE TABLE IF NOT EXISTS sync_caches (
    hash        TEXT NOT NULL,
    cache_type  TEXT NOT NULL CHECK(cache_type IN ('negative')),
    title       TEXT,
    timestamp   TEXT NOT NULL,
    PRIMARY KEY (hash, cache_type)
);
CREATE INDEX IF NOT EXISTS idx_sync_type ON sync_caches(cache_type);

CREATE TABLE IF NOT EXISTS tv_episodes (
    episode_key   TEXT PRIMARY KEY,
    quality_score INTEGER NOT NULL,
    hash          TEXT NOT NULL,
    file_path     TEXT NOT NULL,
    source        TEXT NOT NULL,
    created       INTEGER NOT NULL,
    updated_at    TEXT DEFAULT (datetime('now')),
    show_imdb     TEXT DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_tv_hash ON tv_episodes(hash);
CREATE INDEX IF NOT EXISTS idx_tv_file_path ON tv_episodes(file_path);

CREATE TABLE IF NOT EXISTS playback_states (
    path           TEXT PRIMARY KEY,
    hash           TEXT,
    imdb_id        TEXT,
    opened_at      TEXT,
    confirmed_at   TEXT,
    is_healthy     INTEGER DEFAULT 0,
    is_stopped     INTEGER DEFAULT 0,
    last_read_at   TEXT,
    read_count     INTEGER DEFAULT 0,
    last_seek_off  INTEGER DEFAULT 0,
    external_id    TEXT DEFAULT '',
    external_id_ns TEXT DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_playback_hash ON playback_states(hash);
CREATE INDEX IF NOT EXISTS idx_playback_healthy ON playback_states(is_healthy);

CREATE TABLE IF NOT EXISTS peer_bans (
    ip        TEXT PRIMARY KEY,
    banned_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS metadata_failures (
    hash       TEXT PRIMARY KEY,
    fail_count INTEGER NOT NULL DEFAULT 0,
    first_fail INTEGER NOT NULL,
    last_fail  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS episode_gaps (
    episode_key  TEXT PRIMARY KEY,
    show_imdb    TEXT DEFAULT '',
    season       INTEGER NOT NULL,
    file_path    TEXT NOT NULL,
    dead_hash    TEXT NOT NULL,
    removed_at   INTEGER NOT NULL,
    last_attempt INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_gaps_season ON episode_gaps(show_imdb, season);

CREATE TABLE IF NOT EXISTS movie_caches (
    kind       TEXT NOT NULL CHECK(kind IN ('no_streams', 'recheck', 'add_fail')),
    imdb_id    TEXT NOT NULL,
    reason     TEXT NOT NULL DEFAULT '',
    title      TEXT NOT NULL DEFAULT '',
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (kind, imdb_id)
);
CREATE INDEX IF NOT EXISTS idx_movie_caches_kind_ts ON movie_caches(kind, updated_at);

CREATE TABLE IF NOT EXISTS imdb_cache (
    tmdb_id    INTEGER PRIMARY KEY,
    imdb_id    TEXT NOT NULL,
    title      TEXT NOT NULL DEFAULT '',
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS removed_torrents (
    hash       TEXT PRIMARY KEY,
    title      TEXT NOT NULL DEFAULT '',
    removed_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_removed_torrents_ts ON removed_torrents(removed_at);

CREATE TABLE IF NOT EXISTS scheduler_state (
    job_name    TEXT PRIMARY KEY,
    last_run    INTEGER NOT NULL DEFAULT 0,
    next_run    INTEGER NOT NULL DEFAULT 0,
    last_status TEXT NOT NULL DEFAULT '',
    last_error  TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS blacklist (
    kind       TEXT NOT NULL CHECK(kind IN ('hash', 'title')),
    value      TEXT NOT NULL,
    reason     TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    PRIMARY KEY (kind, value)
);
`
	if _, err := d.db.Exec(schema); err != nil {
		return err
	}

	if err := ExecTorrentsSchema(d.db); err != nil {
		return fmt.Errorf("metadb: torrents schema: %w", err)
	}

	if _, err := d.db.Exec(`INSERT OR IGNORE INTO schema_version (version, description) VALUES (?, 'baseline schema')`, currentSchemaVersion); err != nil {
		return fmt.Errorf("metadb: schema version: %w", err)
	}

	return nil
}
