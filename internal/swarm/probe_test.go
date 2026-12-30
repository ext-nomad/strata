package swarm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"

	"strata/internal/config"
)

func buildTestTorrentSpec(t *testing.T, payload []byte, name string) (*torrent.TorrentSpec, metainfo.MetaInfo) {
	t.Helper()
	dir := t.TempDir()
	fpath := filepath.Join(dir, name)
	if err := os.WriteFile(fpath, payload, 0o644); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	info := metainfo.Info{
		PieceLength: 64 << 10,
	}
	if err := info.BuildFromFilePath(fpath); err != nil {
		t.Fatalf("build info: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("marshal info: %v", err)
	}
	mi := metainfo.MetaInfo{InfoBytes: infoBytes}
	spec := torrent.TorrentSpecFromMetaInfo(&mi)
	return spec, mi
}

func startLocalTestEngine(t *testing.T) *Engine {
	t.Helper()
	eng := NewEngine(EngineOptions{
		Config: config.SwarmConfig{
			DisableDHT:       true,
			DisableUTP:       true,
			DisablePEX:       true,
			DisableUpload:    true,
			EnableIPv6:       false,
			ConnectionsLimit: 10,
			ResponsiveMode:   true,
			RetrackersMode:   2,
		},
		Transport: TransportOptions{
			DisableTrackers:    true,
			DisableWebtorrent:  true,
			DisableWebseeds:    true,
			DisableOSBlocklist: true,
		},
	})
	if err := eng.Start(); err != nil {
		t.Fatalf("engine start: %v", err)
	}
	t.Cleanup(func() {
		_ = eng.Close()
	})
	return eng
}

func TestProbeLiveness_MissingTorrent(t *testing.T) {
	eng := startLocalTestEngine(t)
	_, err := eng.ProbeLiveness(context.Background(), makeTestHash(0xaa).HexString(), 1, 64<<10, 200*time.Millisecond)
	if !errors.Is(err, ErrTorrentGone) {
		t.Fatalf("err = %v, want ErrTorrentGone", err)
	}
}

func TestProbeLiveness_DeadZeroPeerTorrentTimesOut(t *testing.T) {
	eng := startLocalTestEngine(t)
	payload := make([]byte, 256<<10)
	spec, _ := buildTestTorrentSpec(t, payload, "dead.mkv")
	tr, err := eng.AddTorrent(spec, "dead")
	if err != nil {
		t.Fatalf("AddTorrent: %v", err)
	}
	if !tr.GotInfo() {
		t.Fatal("expected GotInfo() == true for torrent with InfoBytes")
	}

	start := time.Now()
	_, err = eng.ProbeLiveness(context.Background(), tr.Hash().HexString(), 1, 64<<10, 200*time.Millisecond)
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("probe took %v, expected near 200ms timeout", elapsed)
	}
}

func TestProbeLiveness_LiveSeederSucceeds(t *testing.T) {
	seedDir := t.TempDir()
	payload := make([]byte, 512<<10)
	for i := range payload {
		payload[i] = byte(i%251 + 1)
	}
	const fileName = "live.mkv"
	if err := os.WriteFile(filepath.Join(seedDir, fileName), payload, 0o644); err != nil {
		t.Fatalf("write seed file: %v", err)
	}

	info := metainfo.Info{PieceLength: 64 << 10}
	if err := info.BuildFromFilePath(filepath.Join(seedDir, fileName)); err != nil {
		t.Fatalf("build info: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("marshal info: %v", err)
	}
	mi := metainfo.MetaInfo{InfoBytes: infoBytes}

	seederCfg := torrent.NewDefaultClientConfig()
	seederCfg.DataDir = seedDir
	seederCfg.DefaultStorage = storage.NewFile(seedDir)
	seederCfg.Seed = true
	seederCfg.NoDHT = true
	seederCfg.DisableUTP = true
	seederCfg.DisableIPv6 = true
	seederCfg.DisablePEX = true
	seederCfg.DisableTrackers = true
	seederCfg.DisableWebtorrent = true
	seederCfg.DisableWebseeds = true
	seederCfg.ListenHost = func(string) string { return "127.0.0.1" }
	seederCfg.ListenPort = 0

	seeder, err := torrent.NewClient(seederCfg)
	if err != nil {
		t.Fatalf("new seeder client: %v", err)
	}
	defer seeder.Close()

	seedTor, err := seeder.AddTorrent(&mi)
	if err != nil {
		t.Fatalf("seeder AddTorrent: %v", err)
	}
	<-seedTor.GotInfo()
	seedTor.DownloadAll()

	deadline := time.Now().Add(5 * time.Second)
	for seedTor.BytesCompleted() < int64(len(payload)) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if seedTor.BytesCompleted() != int64(len(payload)) {
		t.Fatalf("seeder bytes completed = %d, want %d", seedTor.BytesCompleted(), len(payload))
	}

	eng := startLocalTestEngine(t)
	spec := torrent.TorrentSpecFromMetaInfo(&mi)
	spec.PeerAddrs = []string{fmt.Sprintf("127.0.0.1:%d", seeder.LocalPort())}
	tr, err := eng.AddTorrent(spec, "live")
	if err != nil {
		t.Fatalf("leecher AddTorrent: %v", err)
	}

	res, err := eng.ProbeLiveness(context.Background(), tr.Hash().HexString(), 1, 64<<10, 5*time.Second)
	if err != nil {
		t.Fatalf("ProbeLiveness failed: %v", err)
	}
	if res.BytesRead != 64<<10 {
		t.Errorf("BytesRead = %d, want %d", res.BytesRead, 64<<10)
	}
	if res.ActivePeers < 1 {
		t.Errorf("ActivePeers = %d, want >= 1", res.ActivePeers)
	}
}
