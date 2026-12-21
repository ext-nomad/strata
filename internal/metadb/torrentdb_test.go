package metadb_test

import (
	"bytes"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	_ "modernc.org/sqlite"

	"strata/internal/metadb"
)

func TestTorrentsSchemaMigrationIdempotentAndLegacyFallback(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}

	legacySchema := `
CREATE TABLE schema_version (
    version INTEGER PRIMARY KEY,
    applied_at TEXT DEFAULT (datetime('now')),
    description TEXT
);
INSERT INTO schema_version (version, description) VALUES (16, 'baseline schema');

CREATE TABLE torrents (
    info_hash TEXT PRIMARY KEY,
    title     TEXT DEFAULT '',
    category  TEXT DEFAULT '',
    poster    TEXT DEFAULT '',
    data      TEXT DEFAULT '',
    timestamp INTEGER NOT NULL DEFAULT 0,
    size      INTEGER NOT NULL DEFAULT 0,
    raw_json  TEXT NOT NULL
);
CREATE INDEX idx_torrents_timestamp ON torrents(timestamp DESC);
`
	if _, err := rawDB.Exec(legacySchema); err != nil {
		_ = rawDB.Close()
		t.Fatalf("create legacy schema: %v", err)
	}

	legacyHash := metainfo.Hash{0xaa, 0xbb, 0xcc, 0xdd}
	legacyInfoBytes := []byte("legacy-bencoded-info-bytes")
	legacyRec := &metadb.TorrentDB{
		TorrentSpec: &torrent.TorrentSpec{
			AddTorrentOpts: torrent.AddTorrentOpts{
				InfoHash:  legacyHash,
				InfoBytes: legacyInfoBytes,
			},
			DisplayName: "Legacy Torrent",
		},
		Title:     "Legacy Torrent",
		Timestamp: 1700000123,
		Size:      4096,
	}
	legacyJSON, err := json.Marshal(legacyRec)
	if err != nil {
		_ = rawDB.Close()
		t.Fatalf("marshal legacy record: %v", err)
	}
	if _, err := rawDB.Exec(
		`INSERT INTO torrents (info_hash, title, timestamp, size, raw_json) VALUES (?, ?, ?, ?, ?)`,
		legacyHash.HexString(), legacyRec.Title, legacyRec.Timestamp, legacyRec.Size, string(legacyJSON),
	); err != nil {
		_ = rawDB.Close()
		t.Fatalf("insert legacy row: %v", err)
	}
	_ = rawDB.Close()

	// Re-open via metadb.New (runs ExecSchema + ExecTorrentsSchema migration).
	db, err := metadb.New(dbPath, nil)
	if err != nil {
		t.Fatalf("metadb.New on legacy db: %v", err)
	}
	defer db.Close()

	// Idempotent re-execution of schema and torrents migration.
	for i := 0; i < 2; i++ {
		if err := db.ExecSchema(); err != nil {
			t.Fatalf("ExecSchema iteration %d failed: %v", i+1, err)
		}
		if err := metadb.ExecTorrentsSchema(db.SQL()); err != nil {
			t.Fatalf("ExecTorrentsSchema iteration %d failed: %v", i+1, err)
		}
	}

	var colCount int
	if err := db.SQL().QueryRow(`SELECT COUNT(*) FROM pragma_table_info('torrents') WHERE name = 'info_bytes'`).Scan(&colCount); err != nil {
		t.Fatalf("query info_bytes column: %v", err)
	}
	if colCount != 1 {
		t.Fatalf("expected info_bytes column to exist after migration, got count=%d", colCount)
	}

	var v17Count int
	if err := db.SQL().QueryRow(`SELECT COUNT(*) FROM schema_version WHERE version = 17`).Scan(&v17Count); err != nil {
		t.Fatalf("query schema_version 17: %v", err)
	}
	if v17Count != 1 {
		t.Fatalf("expected schema_version 17 to be recorded, got count=%d", v17Count)
	}

	// Legacy row with NULL info_bytes should still return InfoBytes from raw_json.
	got, err := db.TorrentRepository().GetTorrent(legacyHash)
	if err != nil {
		t.Fatalf("GetTorrent legacy row: %v", err)
	}
	if got == nil || got.TorrentSpec == nil {
		t.Fatalf("expected non-nil legacy torrent record")
	}
	if !bytes.Equal(got.TorrentSpec.InfoBytes, legacyInfoBytes) {
		t.Fatalf("legacy InfoBytes mismatch: got %q, want %q", got.TorrentSpec.InfoBytes, legacyInfoBytes)
	}
}

func TestTorrentDB_InfoBytesBlobRoundTripAndPreserve(t *testing.T) {
	db := openTestDB(t)
	repo := db.TorrentRepository()

	hash := metainfo.Hash{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}
	infoBytes := []byte{0x00, 0x01, 0x02, 'd', '4', ':', 'n', 'a', 'm', 'e', 0xfe, 0xff}

	origSpec := &torrent.TorrentSpec{
		AddTorrentOpts: torrent.AddTorrentOpts{
			InfoHash:  hash,
			InfoBytes: append([]byte(nil), infoBytes...),
		},
		DisplayName: "Magnet Show",
		Trackers:    [][]string{{"udp://tracker.example.com:1337"}},
	}
	origRec := &metadb.TorrentDB{
		TorrentSpec: origSpec,
		Title:       "Magnet Show",
		Category:    "tv",
		Timestamp:   1700000500,
		Size:        987654,
	}

	if err := repo.SaveTorrent(origRec); err != nil {
		t.Fatalf("SaveTorrent failed: %v", err)
	}

	// Input structs must not be mutated.
	if origRec.TorrentSpec != origSpec {
		t.Fatalf("SaveTorrent mutated origRec.TorrentSpec pointer")
	}
	if !bytes.Equal(origSpec.InfoBytes, infoBytes) {
		t.Fatalf("SaveTorrent mutated origSpec.InfoBytes: got %v, want %v", origSpec.InfoBytes, infoBytes)
	}

	// Verify raw_json does not contain base64-encoded InfoBytes and info_bytes column holds the BLOB.
	var (
		rawJSON string
		colBlob []byte
	)
	if err := db.SQL().QueryRow(`SELECT raw_json, info_bytes FROM torrents WHERE info_hash = ?`, hash.HexString()).Scan(&rawJSON, &colBlob); err != nil {
		t.Fatalf("query raw_json and info_bytes: %v", err)
	}
	encodedB64 := base64.StdEncoding.EncodeToString(infoBytes)
	if strings.Contains(rawJSON, encodedB64) {
		t.Fatalf("raw_json unexpectedly contains base64 InfoBytes: %s", rawJSON)
	}
	var parsedRaw metadb.TorrentDB
	if err := json.Unmarshal([]byte(rawJSON), &parsedRaw); err != nil {
		t.Fatalf("unmarshal raw_json: %v", err)
	}
	if parsedRaw.TorrentSpec == nil || len(parsedRaw.TorrentSpec.InfoBytes) != 0 {
		t.Fatalf("expected raw_json TorrentSpec.InfoBytes to be empty, got %v", parsedRaw.TorrentSpec)
	}
	if !bytes.Equal(colBlob, infoBytes) {
		t.Fatalf("info_bytes column mismatch: got %x, want %x", colBlob, infoBytes)
	}

	// Round-trip GetTorrent restores InfoBytes from BLOB.
	got, err := repo.GetTorrent(hash)
	if err != nil {
		t.Fatalf("GetTorrent failed: %v", err)
	}
	if got == nil || got.TorrentSpec == nil {
		t.Fatalf("expected non-nil torrent from GetTorrent")
	}
	if !bytes.Equal(got.TorrentSpec.InfoBytes, infoBytes) {
		t.Fatalf("GetTorrent InfoBytes mismatch: got %x, want %x", got.TorrentSpec.InfoBytes, infoBytes)
	}
	if got.Title != "Magnet Show" || got.Timestamp != 1700000500 || got.Size != 987654 {
		t.Fatalf("GetTorrent metadata mismatch: %+v", got)
	}

	// Subsequent SaveTorrent with nil InfoBytes must preserve existing BLOB.
	if err := repo.SaveTorrent(&metadb.TorrentDB{
		TorrentSpec: &torrent.TorrentSpec{
			AddTorrentOpts: torrent.AddTorrentOpts{
				InfoHash:  hash,
				InfoBytes: nil,
			},
			DisplayName: "Magnet Show Updated",
		},
		Title:     "Magnet Show Updated",
		Timestamp: 1700000600,
		Size:      987654,
	}); err != nil {
		t.Fatalf("SaveTorrent with nil InfoBytes failed: %v", err)
	}

	gotAfterNil, err := repo.GetTorrent(hash)
	if err != nil {
		t.Fatalf("GetTorrent after nil save failed: %v", err)
	}
	if gotAfterNil.Title != "Magnet Show Updated" {
		t.Fatalf("expected updated title, got %q", gotAfterNil.Title)
	}
	if !bytes.Equal(gotAfterNil.TorrentSpec.InfoBytes, infoBytes) {
		t.Fatalf("SaveTorrent with nil InfoBytes overwrote existing BLOB: got %x, want %x", gotAfterNil.TorrentSpec.InfoBytes, infoBytes)
	}

	// Subsequent SaveTorrent with empty non-nil []byte{} must also preserve existing BLOB.
	if err := repo.SaveTorrent(&metadb.TorrentDB{
		TorrentSpec: &torrent.TorrentSpec{
			AddTorrentOpts: torrent.AddTorrentOpts{
				InfoHash:  hash,
				InfoBytes: []byte{},
			},
			DisplayName: "Magnet Show Updated 2",
		},
		Title:     "Magnet Show Updated 2",
		Timestamp: 1700000700,
		Size:      987654,
	}); err != nil {
		t.Fatalf("SaveTorrent with empty slice InfoBytes failed: %v", err)
	}

	gotAfterEmpty, err := repo.GetTorrent(hash)
	if err != nil {
		t.Fatalf("GetTorrent after empty slice save failed: %v", err)
	}
	if gotAfterEmpty.Title != "Magnet Show Updated 2" {
		t.Fatalf("expected updated title 2, got %q", gotAfterEmpty.Title)
	}
	if !bytes.Equal(gotAfterEmpty.TorrentSpec.InfoBytes, infoBytes) {
		t.Fatalf("SaveTorrent with empty slice InfoBytes overwrote existing BLOB: got %x, want %x", gotAfterEmpty.TorrentSpec.InfoBytes, infoBytes)
	}
}
