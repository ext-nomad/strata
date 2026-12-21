package swarm

import (
	"testing"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

func TestTorrent_FileCompletionSorted1Based(t *testing.T) {
	cfg := torrent.NewDefaultClientConfig()
	cfg.DisableTCP = true
	cfg.DisableUTP = true
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisableWebtorrent = true
	cfg.DisableWebseeds = true
	cfg.DisableIPv6 = true
	cfg.AcceptPeerConnections = false
	cfg.DefaultStorage = newL2Storage(1<<20, nil)

	cl, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer cl.Close()

	t.Run("MultiFileSorted", func(t *testing.T) {
		info := metainfo.Info{
			Name:        "multi",
			PieceLength: 4096,
			Pieces:      make([]byte, 3*20),
			Files: []metainfo.FileInfo{
				{Length: 8192, Path: []string{"z_second.mkv"}},
				{Length: 4096, Path: []string{"a_first.mkv"}},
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
		tor, _, err := cl.AddTorrentSpec(spec)
		if err != nil {
			t.Fatalf("AddTorrentSpec failed: %v", err)
		}
		tr := &Torrent{tor: tor}

		_, len1, ok1 := tr.FileCompletion(1)
		if !ok1 || len1 != 4096 {
			t.Fatalf("FileCompletion(1) = (_, %d, %v), want (_, 4096, true)", len1, ok1)
		}

		_, len2, ok2 := tr.FileCompletion(2)
		if !ok2 || len2 != 8192 {
			t.Fatalf("FileCompletion(2) = (_, %d, %v), want (_, 8192, true)", len2, ok2)
		}

		if _, _, ok3 := tr.FileCompletion(3); ok3 {
			t.Fatal("FileCompletion(3) = true, want false")
		}
		if _, _, ok0 := tr.FileCompletion(0); ok0 {
			t.Fatal("FileCompletion(0) = true on multi-file torrent, want false")
		}
	})

	t.Run("SingleFileFallback", func(t *testing.T) {
		info := metainfo.Info{
			Name:        "movie.mkv",
			Length:      8192,
			PieceLength: 4096,
			Pieces:      make([]byte, 2*20),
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
		tor, _, err := cl.AddTorrentSpec(spec)
		if err != nil {
			t.Fatalf("AddTorrentSpec failed: %v", err)
		}
		tr := &Torrent{tor: tor}

		if _, len1, ok1 := tr.FileCompletion(1); !ok1 || len1 != 8192 {
			t.Fatalf("FileCompletion(1) = (_, %d, %v), want (_, 8192, true)", len1, ok1)
		}
		if _, len0, ok0 := tr.FileCompletion(0); !ok0 || len0 != 8192 {
			t.Fatalf("FileCompletion(0) = (_, %d, %v), want (_, 8192, true)", len0, ok0)
		}
	})
}
