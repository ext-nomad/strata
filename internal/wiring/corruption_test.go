package wiring

import (
	"testing"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"

	"strata/internal/cache"
	"strata/internal/config"
	"strata/internal/stream"
	"strata/internal/swarm"
)

func TestPieceCorruptionHandler_MultiFileCoordinateConversion(t *testing.T) {
	acceptFalse := false
	eng := swarm.NewEngine(swarm.EngineOptions{
		Config: config.SwarmConfig{
			DisableDHT: true,
			DisablePEX: true,
			DisableTCP: true,
			DisableUTP: true,
		},
		CacheSizeBytes: 8 << 20,
		Transport: swarm.TransportOptions{
			DisableTrackers:       true,
			DisableWebtorrent:     true,
			DisableWebseeds:       true,
			DisableOSBlocklist:    true,
			AcceptPeerConnections: &acceptFalse,
		},
	})
	if err := eng.Start(); err != nil {
		t.Fatalf("swarm engine Start failed: %v", err)
	}
	defer eng.Close()

	const pieceLen = int64(4096)
	// Multi-file layout (sorted alphabetically by Path -> 1-based FileIDs 1, 2, 3):
	//   ID 1: a_first.mkv   6144 bytes  -> torrent [0, 6144)
	//   ID 2: b_second.mkv  8192 bytes  -> torrent [6144, 14336)
	//   ID 3: c_third.mkv   4096 bytes  -> torrent [14336, 18432)
	// Piece 1 spans torrent [4096, 8192) -> File 1 [4096, 6143] & File 2 [0, 2047].
	// Piece 2 spans torrent [8192, 12288) -> File 2 [2048, 6143] only.
	info := metainfo.Info{
		Name:        "multi-file-corrupt",
		PieceLength: pieceLen,
		Pieces:      make([]byte, 5*20),
		Files: []metainfo.FileInfo{
			{Length: 6144, Path: []string{"a_first.mkv"}},
			{Length: 8192, Path: []string{"b_second.mkv"}},
			{Length: 4096, Path: []string{"c_third.mkv"}},
		},
	}
	infoBytes, err := bencode.Marshal(&info)
	if err != nil {
		t.Fatalf("bencode.Marshal failed: %v", err)
	}
	spec := &torrent.TorrentSpec{
		AddTorrentOpts: torrent.AddTorrentOpts{
			InfoHash:                 metainfo.HashBytes(infoBytes),
			InfoBytes:                infoBytes,
			DisableInitialPieceCheck: true,
		},
	}
	if _, err := eng.AddTorrent(spec, "multi"); err != nil {
		t.Fatalf("AddTorrent failed: %v", err)
	}
	hashHex := spec.InfoHash.HexString()

	ram := cache.NewRAM(1024, 1024*1024, nil)
	store := cache.NewStore(ram, nil)
	defer store.Close()

	mgr := stream.NewManager(stream.ManagerConfig{
		Cache: store,
		Swarm: eng,
	})
	defer mgr.Close()

	const (
		path1 = "/v/a_first.mkv"
		path2 = "/v/b_second.mkv"
		path3 = "/v/c_third.mkv"
	)

	s1 := mgr.Open(stream.SessionConfig{Path: path1, Hash: hashHex, FileID: 1, Size: 6144, LazyPump: true})
	defer s1.Close()
	s2 := mgr.Open(stream.SessionConfig{Path: path2, Hash: hashHex, FileID: 2, Size: 8192, LazyPump: true})
	defer s2.Close()
	s3 := mgr.Open(stream.SessionConfig{Path: path3, Hash: hashHex, FileID: 3, Size: 4096, LazyPump: true})
	defer s3.Close()

	ram.Put(path1, 0, 6143, make([]byte, 6144))
	ram.Put(path2, 0, 8191, make([]byte, 8192))
	ram.Put(path3, 0, 4095, make([]byte, 4096))

	handler := NewPieceCorruptionHandler(nil, store, nil, mgr, eng, nil)

	// 1. Corrupt piece 1: crosses boundary between File 1 and File 2.
	handler(hashHex, 1, pieceLen)

	// File 1: head [0..4095] preserved; tail [4096..6143] evicted.
	for off := int64(0); off < 4096; off += 1024 {
		if !ram.Exists(path1, off) {
			t.Fatalf("file 1 offset %d should NOT be evicted by piece 1", off)
		}
	}
	for off := int64(4096); off < 6144; off += 1024 {
		if ram.Exists(path1, off) {
			t.Fatalf("file 1 offset %d MUST be evicted by piece 1", off)
		}
	}

	// File 2: head [0..2047] evicted; remainder [2048..8191] preserved.
	for off := int64(0); off < 2048; off += 1024 {
		if ram.Exists(path2, off) {
			t.Fatalf("file 2 offset %d MUST be evicted by piece 1", off)
		}
	}
	for off := int64(2048); off < 8192; off += 1024 {
		if !ram.Exists(path2, off) {
			t.Fatalf("file 2 offset %d should NOT be evicted by piece 1", off)
		}
	}

	// File 3: completely untouched.
	for off := int64(0); off < 4096; off += 1024 {
		if !ram.Exists(path3, off) {
			t.Fatalf("file 3 offset %d should NOT be evicted by piece 1", off)
		}
	}

	// 2. Corrupt piece 2: strictly inside File 2 [2048..6143].
	handler(hashHex, 2, pieceLen)

	for off := int64(2048); off < 6144; off += 1024 {
		if ram.Exists(path2, off) {
			t.Fatalf("file 2 offset %d MUST be evicted by piece 2", off)
		}
	}
	for off := int64(6144); off < 8192; off += 1024 {
		if !ram.Exists(path2, off) {
			t.Fatalf("file 2 offset %d should NOT be evicted by piece 2", off)
		}
	}
	for off := int64(0); off < 4096; off += 1024 {
		if !ram.Exists(path1, off) {
			t.Fatalf("file 1 offset %d should remain cached after piece 2", off)
		}
		if !ram.Exists(path3, off) {
			t.Fatalf("file 3 offset %d should remain cached after piece 2", off)
		}
	}
}
