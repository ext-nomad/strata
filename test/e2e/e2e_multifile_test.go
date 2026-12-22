package e2e_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"strata/test/e2e"
)

func TestE2E_MultiFile_SharedHashProtection(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		media1 := e2e.NewMedia("shared_hash", 64*1024*1024, 1024*1024)
		media2 := media1.WithFileID(2)

		env := e2e.NewEnv(t, e2e.Config{TotalMemoryMB: 256})
		defer env.Close()

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{media1},
		})
		_ = seeder
		env.RegisterMedia(media1)

		ctx := context.Background()

		h1 := mustOpenFile(t, ctx, env, media1, 1)
		defer h1.Close()

		h2 := mustOpenFile(t, ctx, env, media2, 2)
		defer h2.Close()

		// Read probe on fileID=1
		mustRead(t, ctx, h1, media1, 0, 256*1024)

		// Spin up player on fileID=2
		sendPlay(t, env, h2.Path())
		mustRead(t, ctx, h2, media2, 0, 4*1024*1024)

		snap := env.Snapshot(media1.Hash)
		if snap.ActivePumps < 1 {
			t.Fatalf("expected ActivePumps >= 1 on media2, got %d", snap.ActivePumps)
		}

		// Send media.stop for fileID=1 before closing h1
		sendStop(t, env, h1.Path())
		if err := h1.Close(); err != nil {
			t.Fatalf("h1.Close failed: %v", err)
		}

		// Wait 15 virtual seconds
		time.Sleep(15 * time.Second)

		// Torrent must NOT be dropped because h2 is still actively playing
		snap = env.Snapshot(media1.Hash)
		if snap.ActiveTorrents != 1 {
			t.Fatalf("expected ActiveTorrents == 1 (shared hash protection), got %d", snap.ActiveTorrents)
		}

		// h2 continues to read validly
		mustRead(t, ctx, h2, media2, 4*1024*1024, 2*1024*1024)

		// Close h2 and wait for zero-leak teardown
		stopAndWaitZeroLeak(t, env, media1.Hash, h2)
	})
}

func TestE2E_MultiFile_SharedHashPriorityHandoff(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		media1 := e2e.NewMedia("shared_hash_handoff", 64*1024*1024, 1024*1024)
		media2 := media1.WithFileID(2)
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB: 256,
			DisableWarmup: true,
		})
		defer env.Close()

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{media1},
		})
		_ = seeder
		env.RegisterMedia(media1)

		ctx := context.Background()
		h1 := mustOpenFile(t, ctx, env, media1, 1)
		defer h1.Close()

		h2 := mustOpenFile(t, ctx, env, media2, 2)
		defer h2.Close()

		sendPlay(t, env, h1.Path())
		mustRead(t, ctx, h1, media1, 0, 4*1024*1024)

		if snap := env.Snapshot(media1.Hash); snap.ActivePumps != 1 {
			t.Fatalf("expected ActivePumps == 1, got %d", snap.ActivePumps)
		}

		time.Sleep(40 * time.Second)

		if err := h1.Close(); err != nil {
			t.Fatalf("h1.Close failed: %v", err)
		}

		time.Sleep(130 * time.Second)

		if snap := env.Snapshot(media1.Hash); snap.ActivePumps != 0 || snap.ActiveTorrents != 1 {
			t.Fatalf("expected ActivePumps == 0 and ActiveTorrents == 1 while h2 holds hash, got ActivePumps=%d, ActiveTorrents=%d",
				snap.ActivePumps, snap.ActiveTorrents)
		}

		buf2, err := h2.ReadRange(ctx, 0, 4*1024*1024)
		if err != nil {
			snap := env.Snapshot(media1.Hash)
			t.Fatalf("h2 ReadRange failed: %v (ActiveTorrents=%d, ActivePeers=%d, PendingPeers=%d, BackpressureActive=%v, DownloadRateLimitKB=%d)",
				err, snap.ActiveTorrents, snap.ActivePeers, snap.PendingPeers, snap.BackpressureActive, snap.DownloadRateLimitKB)
		}
		if badOff, ok := media2.VerifyRange(buf2, 0); !ok {
			t.Fatalf("h2 VerifyRange failed at offset %d", badOff)
		}

		if err := h2.Close(); err != nil {
			t.Fatalf("h2.Close failed: %v", err)
		}

		waitForZeroLeak(t, env, media1.Hash)
	})
}

func TestE2E_MultiFile_ActiveBeatsPausedDeadlines(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const (
			fileSize = 128 * 1024 * 1024
			pieceLen = 2 * 1024 * 1024
		)
		media1 := e2e.NewMedia("shared_hash_deadline_prio", fileSize, pieceLen)
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB: 256,
			MaxPumpSlots:  2,
			DisableWarmup: true,
		})
		defer env.Close()

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media:                 []*e2e.Media{media1},
			UploadRateBytesPerSec: 4 * 1024 * 1024,
		})
		env.RegisterMedia(media1)
		media2 := media1.WithFileID(2)

		countPieceReqs := func(startPiece, endPiece int) int64 {
			var total int64
			for p := startPiece; p < endPiece; p++ {
				total += seeder.PieceRequestCount(p)
			}
			return total
		}

		ctx := context.Background()

		// 1. Open ep1 (FileID=1), promote via webhook, read 2 MB, then pause while L1 lead is still far from full.
		h1 := mustOpenFile(t, ctx, env, media1, 1)
		defer h1.Close()

		sendPlay(t, env, h1.Path())
		mustRead(t, ctx, h1, media1, 0, pieceLen)
		sendPause(t, env, h1.Path())

		// Wait > deadlineUpdateInterval (2s) so ep1 pushes +10m paused deadlines while still actively wanting pieces.
		time.Sleep(2500 * time.Millisecond)

		if snap := env.Snapshot(media1.Hash); snap.BackpressureActive {
			t.Fatalf("ep1 hit backpressure too early before ep2 started; cannot test deadline preemption")
		}

		// 2. Open ep2 (FileID=2) on the same torrent, promote via webhook, and warm up first 4 MB (pieces 64..65).
		h2 := mustOpenFile(t, ctx, env, media2, 2)
		defer h2.Close()

		sendPlay(t, env, h2.Path())
		mustRead(t, ctx, h2, media2, 0, 2*pieceLen)

		ep1Pieces := media1.PieceCount()
		totalPieces := media1.TorrentPieceCount()

		// 3. Measure ep2 sustained 16 MB read (pieces 66..73) competing against paused ep1 on the 4 MB/s seeder.
		ep1ReqsBefore := countPieceReqs(0, ep1Pieces)
		ep2ReqsBefore := countPieceReqs(ep1Pieces, totalPieces)
		readStart := time.Now()

		const measuredStart = 2 * pieceLen
		const measuredBytes = 8 * pieceLen // 16 MB -> 4.0s wire time at 4 MB/s
		mustReadSeq(t, ctx, h2, media2, measuredStart, measuredStart+measuredBytes, pieceLen, 0)

		elapsed := time.Since(readStart)
		ep1ReqsDelta := countPieceReqs(0, ep1Pieces) - ep1ReqsBefore
		ep2ReqsDelta := countPieceReqs(ep1Pieces, totalPieces) - ep2ReqsBefore

		if ep2ReqsDelta <= 0 {
			t.Fatalf("expected ep2 requests > 0 during measured read, got %d", ep2ReqsDelta)
		}
		if elapsed >= 6500*time.Millisecond {
			t.Fatalf("active ep2 starved by paused ep1: 16MB at 4MB/s took %v (want < 6.5s; ep1ReqsDelta=%d, ep2ReqsDelta=%d)",
				elapsed, ep1ReqsDelta, ep2ReqsDelta)
		}
		if ep1ReqsDelta*4 > ep2ReqsDelta {
			t.Fatalf("paused ep1 stole too many requests from active ep2: ep1ReqsDelta=%d, ep2ReqsDelta=%d (elapsed=%v)",
				ep1ReqsDelta, ep2ReqsDelta, elapsed)
		}

		// 4. Resume ep1 and verify it still reads cleanly, then tear down both handles with zero leaks.
		sendResume(t, env, h1.Path())
		mustRead(t, ctx, h1, media1, pieceLen, 2*pieceLen)

		stopAndWaitZeroLeak(t, env, media1.Hash, h2, h1)
	})
}
