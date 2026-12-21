package metadb

import (
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	_ "modernc.org/sqlite"
)

type TorrentDB struct {
	*torrent.TorrentSpec

	Title    string `json:"title,omitempty"`
	Category string `json:"category,omitempty"`
	Poster   string `json:"poster,omitempty"`
	Data     string `json:"data,omitempty"`

	Timestamp int64 `json:"timestamp,omitempty"`
	Size      int64 `json:"size,omitempty"`
}

// TorrentRepository defines persistence operations for engine torrents.
type TorrentRepository interface {
	SaveTorrent(torrent *TorrentDB) error
	GetTorrent(hash metainfo.Hash) (*TorrentDB, error)
	DeleteTorrent(hash metainfo.Hash) error
	// ListTorrents returns summary metadata (TorrentSpec contains InfoHash only; use GetTorrent for full spec).
	ListTorrents() ([]*TorrentDB, error)
}

// SQLiteTorrentRepository implements TorrentRepository using a SQLite database.
type SQLiteTorrentRepository struct {
	db *sql.DB
	mu sync.RWMutex
}

// NewSQLiteTorrentRepository creates a new TorrentRepository backed by db.
func NewSQLiteTorrentRepository(db *sql.DB) *SQLiteTorrentRepository {
	return &SQLiteTorrentRepository{db: db}
}

func (r *SQLiteTorrentRepository) SaveTorrent(t *TorrentDB) error {
	if r == nil || r.db == nil {
		return fmt.Errorf("metadb: torrent repository not initialized")
	}
	if t == nil || t.TorrentSpec == nil {
		return fmt.Errorf("metadb: invalid torrent spec")
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	infoBytes := t.TorrentSpec.InfoBytes
	specCopy := *t.TorrentSpec
	specCopy.InfoBytes = nil
	dbCopy := *t
	dbCopy.TorrentSpec = &specCopy

	buf, err := json.Marshal(&dbCopy)
	if err != nil {
		return fmt.Errorf("metadb: marshal torrent: %w", err)
	}

	infoHash := t.InfoHash.HexString()
	query := `INSERT INTO torrents (info_hash, title, category, poster, data, timestamp, size, raw_json, info_bytes)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(info_hash) DO UPDATE SET
    title=excluded.title,
    category=excluded.category,
    poster=excluded.poster,
    data=excluded.data,
    timestamp=excluded.timestamp,
    size=excluded.size,
    raw_json=excluded.raw_json,
    info_bytes=COALESCE(NULLIF(excluded.info_bytes, X''), torrents.info_bytes)`

	if _, err := r.db.Exec(query, infoHash, t.Title, t.Category, t.Poster, t.Data, t.Timestamp, t.Size, string(buf), infoBytes); err != nil {
		return fmt.Errorf("metadb: insert/update torrent %s: %w", infoHash, err)
	}
	return nil
}

func (r *SQLiteTorrentRepository) GetTorrent(hash metainfo.Hash) (*TorrentDB, error) {
	if r == nil || r.db == nil {
		return nil, fmt.Errorf("metadb: torrent repository not initialized")
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	var (
		rawJSON   string
		infoBytes []byte
	)
	err := r.db.QueryRow(`SELECT raw_json, info_bytes FROM torrents WHERE info_hash = ?`, hash.HexString()).Scan(&rawJSON, &infoBytes)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("metadb: query torrent %s: %w", hash.HexString(), err)
	}

	var torrent *TorrentDB
	if err := json.Unmarshal([]byte(rawJSON), &torrent); err != nil {
		return nil, fmt.Errorf("metadb: unmarshal torrent %s: %w", hash.HexString(), err)
	}
	if len(infoBytes) > 0 && torrent != nil && torrent.TorrentSpec != nil {
		torrent.TorrentSpec.InfoBytes = infoBytes
	}
	return torrent, nil
}

func (r *SQLiteTorrentRepository) DeleteTorrent(hash metainfo.Hash) error {
	if r == nil || r.db == nil {
		return fmt.Errorf("metadb: torrent repository not initialized")
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, err := r.db.Exec(`DELETE FROM torrents WHERE info_hash = ?`, hash.HexString()); err != nil {
		return fmt.Errorf("metadb: delete torrent %s: %w", hash.HexString(), err)
	}
	return nil
}

func (r *SQLiteTorrentRepository) ListTorrents() ([]*TorrentDB, error) {
	if r == nil || r.db == nil {
		return nil, fmt.Errorf("metadb: torrent repository not initialized")
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	rows, err := r.db.Query(`SELECT info_hash, title, category, poster, data, timestamp, size FROM torrents ORDER BY timestamp DESC`)
	if err != nil {
		return nil, fmt.Errorf("metadb: list torrents: %w", err)
	}
	defer rows.Close()

	var list []*TorrentDB
	for rows.Next() {
		var (
			infoHashHex string
			title       string
			category    string
			poster      string
			data        string
			timestamp   int64
			size        int64
		)
		if err := rows.Scan(&infoHashHex, &title, &category, &poster, &data, &timestamp, &size); err != nil {
			continue
		}
		decoded, err := hex.DecodeString(infoHashHex)
		var h metainfo.Hash
		if err != nil || len(decoded) != len(h) {
			continue
		}
		copy(h[:], decoded)

		spec := &torrent.TorrentSpec{}
		spec.InfoHash = h

		list = append(list, &TorrentDB{
			TorrentSpec: spec,
			Title:       title,
			Category:    category,
			Poster:      poster,
			Data:        data,
			Timestamp:   timestamp,
			Size:        size,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("metadb: iterate torrents: %w", err)
	}
	return list, nil
}

func ExecTorrentsSchema(db *sql.DB) error {
	schema := `
CREATE TABLE IF NOT EXISTS torrents (
    info_hash  TEXT PRIMARY KEY,
    title      TEXT DEFAULT '',
    category   TEXT DEFAULT '',
    poster     TEXT DEFAULT '',
    data       TEXT DEFAULT '',
    timestamp  INTEGER NOT NULL DEFAULT 0,
    size       INTEGER NOT NULL DEFAULT 0,
    raw_json   TEXT NOT NULL,
    info_bytes BLOB
);
CREATE INDEX IF NOT EXISTS idx_torrents_timestamp ON torrents(timestamp DESC);
`
	if _, err := db.Exec(schema); err != nil {
		return err
	}

	hasInfoBytes, err := torrentsHasColumn(db, "info_bytes")
	if err != nil {
		return err
	}
	if !hasInfoBytes {
		if _, err := db.Exec(`ALTER TABLE torrents ADD COLUMN info_bytes BLOB`); err != nil {
			return err
		}
	}
	return nil
}

func torrentsHasColumn(db *sql.DB, column string) (bool, error) {
	rows, err := db.Query(`PRAGMA table_info(torrents)`)
	if err != nil {
		return false, err
	}
	defer rows.Close()

	for rows.Next() {
		var (
			cid       int
			name      string
			colType   string
			notNull   int
			dfltValue sql.NullString
			pk        int
		)
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dfltValue, &pk); err != nil {
			return false, err
		}
		if name == column {
			return true, nil
		}
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	return false, nil
}
