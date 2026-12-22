package e2e_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"strata/test/e2e"
)

// TestE2E_Seek_InstantL1AndGrayZone verifies instant seeks within the L1 protected window
// (rewind guard and pump lead produce 0 swarm requests) and behavior in the gray zones
// (seek back past rewind but < FuseBudget, and seek fwd beyond PumpOffset but < FuseBudget).
func TestE2E_Seek_InstantL1AndGrayZone(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		media := e2e.NewMedia("diag_seek", 256*1024*1024, 2*1024*1024)
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB: 256,
			RewindPct:     15,
			DisableWarmup: true,
		})
		defer env.Close()

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{media},
		})
		env.RegisterMedia(media)

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		sendPlay(t, env, handle.Path())

		// Phase A: Steady state playback and eviction of file head
		stepA := int64(2 * 1024 * 1024)
		mustReadSeq(t, ctx, handle, media, 0, 72*stepA, stepA, 500*time.Millisecond)

		var snapA e2e.Snapshot
		for i := 0; i < 30; i++ {
			snapA = env.Snapshot(media.Hash)
			if snapA.PumpOffset >= 184*1024*1024 {
				break
			}
			time.Sleep(500 * time.Millisecond)
		}

		t.Logf("[Seek-Diag] Phase A: pump=%dMB player=%dMB L1Used=%dMB L1Evicted=%dMB rateKB=%d bp=%v",
			snapA.PumpOffset/(1024*1024), snapA.PlayerOffset/(1024*1024),
			snapA.L1UsedBytes/(1024*1024), snapA.L1EvictedBytes/(1024*1024),
			snapA.DownloadRateLimitKB, snapA.BackpressureActive)

		if snapA.PumpOffset < 184*1024*1024 {
			t.Fatalf("Phase A: expected PumpOffset >= 184MB, got %dMB", snapA.PumpOffset/(1024*1024))
		}

		// Phase B: Instant seeks inside L1 window
		backInOff := int64(128 * 1024 * 1024) // piece 64 inside rewind
		fwdInOff := int64(168 * 1024 * 1024)  // piece 84 inside pump lead

		reqBackBefore := seeder.PieceRequestCount(64)
		pumpBeforeBack := env.Snapshot(media.Hash).PumpOffset

		mustRead(t, ctx, handle, media, backInOff, 2*1024*1024)

		if req := seeder.PieceRequestCount(64); req != reqBackBefore {
			t.Errorf("Phase B: expected 0 new swarm requests for piece 64, before=%d, after=%d", reqBackBefore, req)
		}
		if pumpAfterBack := env.Snapshot(media.Hash).PumpOffset; pumpAfterBack < pumpBeforeBack {
			t.Errorf("Phase B: pump rewound unexpectedly: before=%d, after=%d", pumpBeforeBack, pumpAfterBack)
		}

		reqFwdBefore := seeder.PieceRequestCount(84)

		mustRead(t, ctx, handle, media, fwdInOff, 2*1024*1024)

		if req := seeder.PieceRequestCount(84); req != reqFwdBefore {
			t.Errorf("Phase B: expected 0 new swarm requests for piece 84, before=%d, after=%d", reqFwdBefore, req)
		}

		// Phase C: Seek backward into gray zone (evicted from L1, delta 96 MB < 112 MB FuseBudget)
		grayBackStart := time.Now()
		reqCachedBefore := seeder.PieceRequestCount(56)
		grayBackOff := int64(72 * 1024 * 1024)
		mustReadSeq(t, ctx, handle, media, grayBackOff, grayBackOff+12*1024*1024, 4*1024*1024, 250*time.Millisecond)
		grayBackDur := time.Since(grayBackStart)

		snapC := env.Snapshot(media.Hash)
		t.Logf("[Seek-Diag] GrayBack (%v): pump=%dMB player=%dMB bp=%v rateKB=%d",
			grayBackDur,
			snapC.PumpOffset/(1024*1024), snapC.PlayerOffset/(1024*1024),
			snapC.BackpressureActive, snapC.DownloadRateLimitKB)

		if grayBackDur >= 3*time.Second {
			t.Errorf("Phase C: gray-zone backward seek took %v, want < 3s", grayBackDur)
		}
		if req := seeder.PieceRequestCount(56); req != reqCachedBefore {
			t.Errorf("Phase C: already-cached piece 56 was re-requested: before=%d after=%d", reqCachedBefore, req)
		}

		// Phase D: Seek forward into gray zone (past PumpOffset, but < FuseBudget)
		mustReadSeq(t, ctx, handle, media, 84*1024*1024, 96*1024*1024, 2*1024*1024, 500*time.Millisecond)

		for i := 0; i < 20; i++ {
			if env.Snapshot(media.Hash).PumpOffset >= 120*1024*1024 {
				break
			}
			time.Sleep(500 * time.Millisecond)
		}

		snapPreFwd := env.Snapshot(media.Hash)
		grayFwdOff := snapPreFwd.PumpOffset + 24*1024*1024
		if grayFwdOff > 240*1024*1024 {
			grayFwdOff = 240 * 1024 * 1024
		}

		fwdStart := time.Now()
		bufD, err := handle.ReadRange(ctx, grayFwdOff, 4*1024*1024)
		if fwdDur := time.Since(fwdStart); fwdDur >= 3*time.Second {
			t.Errorf("Phase D: gray-zone forward seek took %v, want < 3s", fwdDur)
		}
		if err != nil {
			t.Fatalf("Phase D fwd read failed at offset %d: %v", grayFwdOff, err)
		}
		if badOff, ok := media.VerifyRange(bufD, grayFwdOff); !ok {
			t.Fatalf("Phase D fwd verify failed at offset %d", badOff)
		}

		snapD := env.Snapshot(media.Hash)
		t.Logf("[Seek-Diag] GrayFwd: prePump=%dMB target=%dMB curPump=%dMB bp=%v rateKB=%d",
			snapPreFwd.PumpOffset/(1024*1024), grayFwdOff/(1024*1024), snapD.PumpOffset/(1024*1024),
			snapD.BackpressureActive, snapD.DownloadRateLimitKB)

		if snapD.BackpressureActive {
			t.Errorf("Phase D: expected BackpressureActive == false, got true")
		}
		if snapD.DownloadRateLimitKB != 0 {
			t.Errorf("Phase D: expected DownloadRateLimitKB == 0, got %d", snapD.DownloadRateLimitKB)
		}

		pumpCaughtUp := false
		for i := 0; i < 30; i++ {
			if env.Snapshot(media.Hash).PumpOffset >= grayFwdOff {
				pumpCaughtUp = true
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if !pumpCaughtUp {
			t.Errorf("Phase D: PumpOffset (%dMB) did not catch up to target (%dMB) within 3s",
				env.Snapshot(media.Hash).PumpOffset/(1024*1024), grayFwdOff/(1024*1024))
		}

		stopAndWaitZeroLeak(t, env, media.Hash, handle)
	})
}

// TestE2E_Seek_RapidSeriesCancelsOrphanedFetchAhead verifies that a rapid series of seeks
// cancels orphaned background fetchAheadFromReader goroutines before they download tail pieces
// of abandoned 16 MB readahead windows and burn L2 budget.
func TestE2E_Seek_RapidSeriesCancelsOrphanedFetchAhead(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		media := e2e.NewMedia("rapid_seek_orphan", 256*1024*1024, 4*1024*1024)
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB: 256,
			DisableWarmup: true,
		})
		defer env.Close()

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media:                 []*e2e.Media{media},
			UploadRateBytesPerSec: 4 * 1024 * 1024,
		})
		env.RegisterMedia(media)

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		sendPlay(t, env, handle.Path())

		seekOffsets := []int64{
			32 * 1024 * 1024,  // pieces 8..11
			64 * 1024 * 1024,  // pieces 16..19
			96 * 1024 * 1024,  // pieces 24..27
			128 * 1024 * 1024, // pieces 32..35
			160 * 1024 * 1024, // pieces 40..43
		}

		for _, off := range seekOffsets {
			mustRead(t, ctx, handle, media, off, 256*1024)
			time.Sleep(50 * time.Millisecond)
		}

		time.Sleep(2 * time.Second)

		mustRead(t, ctx, handle, media, 160*1024*1024, 8*1024*1024)

		if req := seeder.PieceRequestCount(11); req != 0 {
			t.Errorf("expected 0 requests for abandoned piece 11, got %d", req)
		}
		if req := seeder.PieceRequestCount(19); req != 0 {
			t.Errorf("expected 0 requests for abandoned piece 19, got %d", req)
		}
		if req := seeder.PieceRequestCount(27); req != 0 {
			t.Errorf("expected 0 requests for abandoned piece 27, got %d", req)
		}

		snap := env.Snapshot(media.Hash)
		if snap.L2FilledBytes > env.L2BudgetBytes() {
			t.Errorf("L2 budget exceeded: L2FilledBytes (%d) > L2BudgetBytes (%d)", snap.L2FilledBytes, env.L2BudgetBytes())
		}

		stopAndWaitZeroLeak(t, env, media.Hash, handle)
	})
}

// TestE2E_Seek_TwoReadersNoReanchorPingPong reproduces the prod storm
// where two concurrent TierConfirmed handles on the same file (e.g. transcoder + SubtitleEncoder)
// separated by more than ReadAheadBudget cause deterministic forward/backward re-anchor ping-pong.
func TestE2E_Seek_TwoReadersNoReanchorPingPong(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// FuseBudgetMB = 160 MB (TotalMemoryMB = 256).
		// File = 384 MB -> TailProbeZone starts at 320 MB (384 - 64 MB).
		// Leader reads 36..60 MB, secondary reads 276..300 MB (gap ~240 MB > 160 MB budget, < 320 MB tail).
		media := e2e.NewMedia("incident_two_confirmed", 384*1024*1024, 2*1024*1024)
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB: 256,
			DisableWarmup: true,
		})
		defer env.Close()

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media:                 []*e2e.Media{media},
			UploadRateBytesPerSec: 4 * 1024 * 1024,
		})
		_ = seeder
		env.RegisterMedia(media)

		ctx := context.Background()

		// 1. Open leader handle and confirm playback via webhook.
		hLeader := mustOpen(t, ctx, env, media)
		defer hLeader.Close()

		sendPlay(t, env, hLeader.Path())

		// Promote hLeader (> PlayerMinOffset = 2 MB) and anchor pump around 32 MB.
		mustRead(t, ctx, hLeader, media, 0, 4*1024*1024)
		mustRead(t, ctx, hLeader, media, 32*1024*1024, 4*1024*1024)

		for i := 0; i < 40; i++ {
			snap := env.Snapshot(media.Hash)
			if snap.ActivePumps == 1 && snap.PumpOffset >= 32*1024*1024 {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}

		// 2. Open secondary reader on the same file far ahead (> ReadAheadBudget).
		hSecondary := mustOpen(t, ctx, env, media)
		defer hSecondary.Close()

		// Initial read at 272 MB (4 MB) promotes hSecondary under active webhook.
		mustRead(t, ctx, hSecondary, media, 272*1024*1024, 4*1024*1024)

		snapBefore := env.Snapshot(media.Hash)
		t.Logf("[TwoReaders] before concurrent loop: pump=%dMB player=%dMB players=%d reanchor(fwd=%d,bwd=%d) evicted=%dMB",
			snapBefore.PumpOffset>>20, snapBefore.PlayerOffset>>20, snapBefore.PumpPlayers,
			snapBefore.ReanchorForward, snapBefore.ReanchorBackward, snapBefore.L1EvictedBytes>>20)

		// 3. Concurrent streaming by both handles across 10 steps (20 MB each).
		const (
			steps    = 10
			stepSize = int64(2 * 1024 * 1024)
		)
		var wg sync.WaitGroup
		errCh := make(chan error, 2)

		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < steps; i++ {
				off := int64(36*1024*1024) + int64(i)*stepSize
				buf, err := hLeader.ReadRange(ctx, off, stepSize)
				if err != nil {
					errCh <- fmt.Errorf("hLeader read at %dMB failed: %w", off>>20, err)
					return
				}
				if badOff, ok := media.VerifyRange(buf, off); !ok {
					errCh <- fmt.Errorf("hLeader verify failed at %d", badOff)
					return
				}
				time.Sleep(250 * time.Millisecond)
			}
		}()

		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < steps; i++ {
				off := int64(276*1024*1024) + int64(i)*stepSize
				buf, err := hSecondary.ReadRange(ctx, off, stepSize)
				if err != nil {
					errCh <- fmt.Errorf("hSecondary read at %dMB failed: %w", off>>20, err)
					return
				}
				if badOff, ok := media.VerifyRange(buf, off); !ok {
					errCh <- fmt.Errorf("hSecondary verify failed at %d", badOff)
					return
				}
				time.Sleep(250 * time.Millisecond)
			}
		}()

		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("%v", err)
		}

		snapAfter := env.Snapshot(media.Hash)
		deltaFwd := snapAfter.ReanchorForward - snapBefore.ReanchorForward
		deltaBwd := snapAfter.ReanchorBackward - snapBefore.ReanchorBackward
		deltaEvictMB := (snapAfter.L1EvictedBytes - snapBefore.L1EvictedBytes) >> 20

		t.Logf("[TwoReaders] after concurrent loop: pump=%dMB player=%dMB players=%d deltaReanchor(fwd=%d,bwd=%d) deltaEvict=%dMB",
			snapAfter.PumpOffset>>20, snapAfter.PlayerOffset>>20, snapAfter.PumpPlayers,
			deltaFwd, deltaBwd, deltaEvictMB)

		if deltaFwd+deltaBwd > 1 {
			t.Errorf("re-anchor ping-pong detected: deltaForward=%d, deltaBackward=%d (want total <= 1)",
				deltaFwd, deltaBwd)
		}
		if snapAfter.PumpOffset >= 200*1024*1024 {
			t.Errorf("pump drifted away from leader to secondary window: PumpOffset=%dMB (want < 200MB)",
				snapAfter.PumpOffset>>20)
		}

		_ = hSecondary.Close()
		stopAndWaitZeroLeak(t, env, media.Hash, hLeader)
	})
}

// TestE2E_Seek_CacheHitProbeNoReanchor reproduces the prod issue where restarting ffmpeg
// reads a cached head prefix (0..16 MB from SSD WarmStore or L1 RAM) and still triggers
// InterruptAndSeek / stranded-ahead re-anchor of a pump parked far ahead in the file.
func TestE2E_Seek_CacheHitProbeNoReanchor(t *testing.T) {
	t.Parallel()
	t.Run("WarmStoreHit", func(t *testing.T) {
		t.Parallel()
		warmupDir := t.TempDir()
		media := e2e.NewMedia("incident_warm_probe", 384*1024*1024, 2*1024*1024)

		// Phase 1: Populate the 64 MB SSD .warmup head and tear down cleanly.
		synctest.Test(t, func(t *testing.T) {
			env1 := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB: 256,
				WarmupDir:     warmupDir,
			})
			defer env1.Close()

			env1.Swarm().SpawnPeer(e2e.PeerOptions{Media: []*e2e.Media{media}})
			env1.RegisterMedia(media)

			ctx := context.Background()
			h := mustOpen(t, ctx, env1, media)
			sendPlay(t, env1, h.Path())

			// Read 0..72 MB sequentially so WarmStore flushes full 64 MB head.
			mustReadSeq(t, ctx, h, media, 0, 72*1024*1024, 2*1024*1024, 0)

			stopAndWaitZeroLeak(t, env1, media.Hash, h)

			entries, err := os.ReadDir(warmupDir)
			if err != nil {
				t.Fatalf("ReadDir warmupDir failed: %v", err)
			}
			var warmReady bool
			for _, e := range entries {
				if strings.HasSuffix(e.Name(), ".warmup") {
					if info, err := e.Info(); err == nil && info.Size() == 64*1024*1024 {
						warmReady = true
					}
				}
			}
			if !warmReady {
				t.Fatalf("expected 64MB .warmup file in %s", warmupDir)
			}
		})

		// Phase 2: Fresh env with warm SSD head; park pump at 224+ MB, then simulate ffmpeg restart probing 0..16 MB.
		synctest.Test(t, func(t *testing.T) {
			env2 := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB: 256,
				WarmupDir:     warmupDir,
			})
			defer env2.Close()

			seeder := env2.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:                 []*e2e.Media{media},
				UploadRateBytesPerSec: 8 * 1024 * 1024,
			})
			env2.RegisterMedia(media)

			ctx := context.Background()
			h1 := mustOpen(t, ctx, env2, media)
			sendPlay(t, env2, h1.Path())

			// Park playback and pump at 224..240 MB (gap > 160 MB FuseBudget from 0..16 MB, < 320 MB tail).
			mustReadSeq(t, ctx, h1, media, 224*1024*1024, 240*1024*1024, 2*1024*1024, 150*time.Millisecond)

			for i := 0; i < 40; i++ {
				if snap := env2.Snapshot(media.Hash); snap.ActivePumps == 1 && snap.PumpOffset >= 240*1024*1024 {
					break
				}
				time.Sleep(100 * time.Millisecond)
			}

			snapBefore := env2.Snapshot(media.Hash)
			if snapBefore.PumpOffset < 240*1024*1024 {
				t.Fatalf("expected PumpOffset >= 240MB before restart, got %dMB", snapBefore.PumpOffset>>20)
			}
			headReqsBefore := seeder.PieceRequestCount(0) + seeder.PieceRequestCount(1) + seeder.PieceRequestCount(2) + seeder.PieceRequestCount(3)

			// Simulate ffmpeg restart: close old handle (stays in grace, webhook still active),
			// open new handle, probe 0..16 MB (100% WarmStore hit), then resume at 240 MB.
			if err := h1.Close(); err != nil {
				t.Fatalf("h1.Close failed: %v", err)
			}

			h2 := mustOpen(t, ctx, env2, media)
			defer h2.Close()

			minPumpDuringProbe := snapBefore.PumpOffset
			for off := int64(0); off < 16*1024*1024; off += 2 * 1024 * 1024 {
				mustRead(t, ctx, h2, media, off, 2*1024*1024)
				time.Sleep(50 * time.Millisecond)
				if cur := env2.Snapshot(media.Hash).PumpOffset; cur >= 0 && cur < minPumpDuringProbe {
					minPumpDuringProbe = cur
				}
			}

			// Resume playback at 240 MB.
			mustRead(t, ctx, h2, media, 240*1024*1024, 4*1024*1024)

			snapAfter := env2.Snapshot(media.Hash)
			deltaFwd := snapAfter.ReanchorForward - snapBefore.ReanchorForward
			deltaBwd := snapAfter.ReanchorBackward - snapBefore.ReanchorBackward
			headReqsAfter := seeder.PieceRequestCount(0) + seeder.PieceRequestCount(1) + seeder.PieceRequestCount(2) + seeder.PieceRequestCount(3)

			t.Logf("[WarmProbe] beforePump=%dMB minPump=%dMB afterPump=%dMB deltaReanchor(fwd=%d,bwd=%d) headReqs=%d->%d",
				snapBefore.PumpOffset>>20, minPumpDuringProbe>>20, snapAfter.PumpOffset>>20,
				deltaFwd, deltaBwd, headReqsBefore, headReqsAfter)

			if headReqsAfter != headReqsBefore {
				t.Errorf("expected 0 swarm requests for cached head 0..8MB, got %d -> %d", headReqsBefore, headReqsAfter)
			}
			if deltaBwd != 0 || deltaFwd != 0 {
				t.Errorf("cache-hit probe re-anchored pump: deltaForward=%d, deltaBackward=%d (want 0, 0)",
					deltaFwd, deltaBwd)
			}
			if minPumpDuringProbe < 240*1024*1024 {
				t.Errorf("pump dropped backward during warm cache-hit probe: minPump=%dMB (want >= 240MB)",
					minPumpDuringProbe>>20)
			}

			stopAndWaitZeroLeak(t, env2, media.Hash, h2)
		})
	})

	t.Run("RAMHit", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			media := e2e.NewMedia("incident_ram_probe", 384*1024*1024, 2*1024*1024)
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB: 256,
				DisableWarmup: true, // L1 pins head edge (up to 16 MB) in RAM
			})
			defer env.Close()

			seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:                 []*e2e.Media{media},
				UploadRateBytesPerSec: 8 * 1024 * 1024,
			})
			env.RegisterMedia(media)

			ctx := context.Background()
			h1 := mustOpen(t, ctx, env, media)
			sendPlay(t, env, h1.Path())

			// Read 0..8 MB into L1 RAM (stays pinned in head edge), then seek and park pump at 224..240 MB.
			mustRead(t, ctx, h1, media, 0, 8*1024*1024)
			mustReadSeq(t, ctx, h1, media, 224*1024*1024, 240*1024*1024, 2*1024*1024, 150*time.Millisecond)

			for i := 0; i < 40; i++ {
				if snap := env.Snapshot(media.Hash); snap.ActivePumps == 1 && snap.PumpOffset >= 240*1024*1024 {
					break
				}
				time.Sleep(100 * time.Millisecond)
			}

			snapBefore := env.Snapshot(media.Hash)
			if snapBefore.PumpOffset < 240*1024*1024 {
				t.Fatalf("expected PumpOffset >= 240MB before restart, got %dMB", snapBefore.PumpOffset>>20)
			}
			headReqsBefore := seeder.PieceRequestCount(0) + seeder.PieceRequestCount(1) + seeder.PieceRequestCount(2) + seeder.PieceRequestCount(3)

			// Restart handle and probe 0..8 MB directly from L1 RAM.
			if err := h1.Close(); err != nil {
				t.Fatalf("h1.Close failed: %v", err)
			}

			h2 := mustOpen(t, ctx, env, media)
			defer h2.Close()

			minPumpDuringProbe := snapBefore.PumpOffset
			for off := int64(0); off < 8*1024*1024; off += 2 * 1024 * 1024 {
				mustRead(t, ctx, h2, media, off, 2*1024*1024)
				time.Sleep(50 * time.Millisecond)
				if cur := env.Snapshot(media.Hash).PumpOffset; cur >= 0 && cur < minPumpDuringProbe {
					minPumpDuringProbe = cur
				}
			}

			mustRead(t, ctx, h2, media, 240*1024*1024, 4*1024*1024)

			snapAfter := env.Snapshot(media.Hash)
			deltaFwd := snapAfter.ReanchorForward - snapBefore.ReanchorForward
			deltaBwd := snapAfter.ReanchorBackward - snapBefore.ReanchorBackward
			headReqsAfter := seeder.PieceRequestCount(0) + seeder.PieceRequestCount(1) + seeder.PieceRequestCount(2) + seeder.PieceRequestCount(3)

			t.Logf("[RAMProbe] beforePump=%dMB minPump=%dMB afterPump=%dMB deltaReanchor(fwd=%d,bwd=%d) headReqs=%d->%d",
				snapBefore.PumpOffset>>20, minPumpDuringProbe>>20, snapAfter.PumpOffset>>20,
				deltaFwd, deltaBwd, headReqsBefore, headReqsAfter)

			if headReqsAfter != headReqsBefore {
				t.Errorf("expected 0 swarm requests for RAM-pinned head 0..8MB, got %d -> %d", headReqsBefore, headReqsAfter)
			}
			if deltaBwd != 0 || deltaFwd != 0 {
				t.Errorf("RAM cache-hit probe re-anchored pump: deltaForward=%d, deltaBackward=%d (want 0, 0)",
					deltaFwd, deltaBwd)
			}
			if minPumpDuringProbe < 240*1024*1024 {
				t.Errorf("pump dropped backward during RAM cache-hit probe: minPump=%dMB (want >= 240MB)",
					minPumpDuringProbe>>20)
			}

			stopAndWaitZeroLeak(t, env, media.Hash, h2)
		})
	})
}

// TestE2E_Seek_TailPlaybackConfirmed verifies that isolated reads in the tail probe zone
// remain stateless without moving the pump, whereas confirmed sequential reads in the tail zone
// or sequential entry across the tail boundary move the pump and populate L1 cache.
func TestE2E_Seek_TailPlaybackConfirmed(t *testing.T) {
	t.Parallel()
	t.Run("IsolatedProbeStateless_ConfirmedSeekMovesPump", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			media := e2e.NewMedia("seek_tail_confirmed", 256*1024*1024, 2*1024*1024)
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB: 256,
				DisableWarmup: true,
			})
			defer env.Close()

			seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:                 []*e2e.Media{media},
				UploadRateBytesPerSec: 8 * 1024 * 1024,
			})
			env.RegisterMedia(media)

			ctx := context.Background()
			h := mustOpen(t, ctx, env, media)
			defer h.Close()

			sendPlay(t, env, h.Path())
			mustRead(t, ctx, h, media, 0, 4*1024*1024)

			waitUntil(t, 5*time.Second, 50*time.Millisecond, func() bool {
				return env.Snapshot(media.Hash).ActivePumps == 1
			}, func() string {
				return fmt.Sprintf("expected ActivePumps == 1, got %d", env.Snapshot(media.Hash).ActivePumps)
			})

			snapBefore := env.Snapshot(media.Hash)

			// Isolated tail-probe at 250 MB (64 KiB): pump must NOT jump to tail.
			mustRead(t, ctx, h, media, 250*1024*1024, 64*1024)
			time.Sleep(200 * time.Millisecond)

			snapProbe := env.Snapshot(media.Hash)
			if snapProbe.PumpOffset >= 200*1024*1024 {
				t.Fatalf("isolated tail probe unexpectedly moved pump: PumpOffset=%dMB", snapProbe.PumpOffset>>20)
			}
			if snapProbe.ReanchorForward != snapBefore.ReanchorForward {
				t.Fatalf("isolated tail probe triggered ReanchorForward: before=%d after=%d",
					snapBefore.ReanchorForward, snapProbe.ReanchorForward)
			}

			// Confirmed seek into tail: 3 sequential 256 KiB blocks starting at 240 MB (768 KiB >= 512 KiB).
			const seekOff = int64(240 * 1024 * 1024)
			const blockLen = int64(256 * 1024)
			for i := 0; i < 3; i++ {
				mustRead(t, ctx, h, media, seekOff+int64(i)*blockLen, blockLen)
			}

			waitUntil(t, 5*time.Second, 50*time.Millisecond, func() bool {
				return env.Snapshot(media.Hash).PumpOffset >= seekOff
			}, func() string {
				return fmt.Sprintf("expected PumpOffset >= %dMB, got %dMB",
					seekOff>>20, env.Snapshot(media.Hash).PumpOffset>>20)
			})

			// Wait until piece 120 (240..242 MB) has completed before sampling seeder requests.
			waitUntil(t, 5*time.Second, 50*time.Millisecond, func() bool {
				return env.Snapshot(media.Hash).PumpOffset >= seekOff+2*1024*1024
			}, func() string {
				return fmt.Sprintf("expected PumpOffset >= %dMB, got %dMB",
					(seekOff+2*1024*1024)>>20, env.Snapshot(media.Hash).PumpOffset>>20)
			})

			piece120 := media.PieceIndex(seekOff)
			reqBefore := seeder.PieceRequestCount(piece120)
			mustRead(t, ctx, h, media, seekOff+blockLen, blockLen)
			if reqAfter := seeder.PieceRequestCount(piece120); reqAfter != reqBefore {
				t.Fatalf("expected 0 new swarm requests for piece %d on L1 re-read, got %d -> %d",
					piece120, reqBefore, reqAfter)
			}

			stopAndWaitZeroLeak(t, env, media.Hash, h)
		})
	})

	t.Run("SequentialEntryIntoTailZone", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			media := e2e.NewMedia("seek_tail_seq_entry", 256*1024*1024, 2*1024*1024)
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB: 256,
				DisableWarmup: true,
			})
			defer env.Close()

			seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:                 []*e2e.Media{media},
				UploadRateBytesPerSec: 8 * 1024 * 1024,
			})
			env.RegisterMedia(media)

			ctx := context.Background()
			h := mustOpen(t, ctx, env, media)
			defer h.Close()

			sendPlay(t, env, h.Path())

			// DefaultTailProbeConfig.Zone(256 MiB) = 32 MiB -> tailStart = 224 MiB.
			const tailStart = int64(224 * 1024 * 1024)
			const stepLen = int64(128 * 1024)

			// Read 2 MB right before tailStart, then cross sequentially with 128 KiB (< 512 KiB).
			mustRead(t, ctx, h, media, tailStart-2*1024*1024, 2*1024*1024)
			mustRead(t, ctx, h, media, tailStart, stepLen)

			waitUntil(t, 5*time.Second, 50*time.Millisecond, func() bool {
				return env.Snapshot(media.Hash).PumpOffset >= tailStart
			}, func() string {
				return fmt.Sprintf("expected PumpOffset >= %dMB, got %dMB",
					tailStart>>20, env.Snapshot(media.Hash).PumpOffset>>20)
			})

			// Wait until piece containing tailStart (224..226 MB) finishes so L1/L2 is settled.
			waitUntil(t, 5*time.Second, 50*time.Millisecond, func() bool {
				return env.Snapshot(media.Hash).PumpOffset >= tailStart+2*1024*1024
			}, func() string {
				return fmt.Sprintf("expected PumpOffset >= %dMB, got %dMB",
					(tailStart+2*1024*1024)>>20, env.Snapshot(media.Hash).PumpOffset>>20)
			})

			tailPiece := media.PieceIndex(tailStart)
			reqBefore := seeder.PieceRequestCount(tailPiece)
			mustRead(t, ctx, h, media, tailStart, stepLen)
			if reqAfter := seeder.PieceRequestCount(tailPiece); reqAfter != reqBefore {
				t.Fatalf("expected 0 new swarm requests for piece %d on L1 re-read, got %d -> %d",
					tailPiece, reqBefore, reqAfter)
			}

			stopAndWaitZeroLeak(t, env, media.Hash, h)
		})
	})
}

func TestE2E_Seek_ColdStartExtendedTailProbeAndTTFFColdFlag(t *testing.T) {
	t.Parallel()
	warmupDir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		// For 384 MiB: steady Zone is 32 MiB ([352 MiB, 384 MiB)),
		// startup Zone is 64 MiB ([320 MiB, 384 MiB)).
		const (
			fileSize = int64(384 * 1024 * 1024)
			pieceLen = int64(2 * 1024 * 1024)
			probeOff = int64(336 * 1024 * 1024)
		)
		media := e2e.NewMedia("cold_ext_tail_probe", fileSize, pieceLen)
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB: 256,
			WarmupDir:     warmupDir,
		})
		defer env.Close()

		env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media:                 []*e2e.Media{media},
			UploadRateBytesPerSec: 8 * 1024 * 1024,
		})
		env.RegisterMedia(media)

		ctx := context.Background()
		h1 := mustOpen(t, ctx, env, media)
		defer h1.Close()

		sendPlay(t, env, h1.Path())

		// Initial header reads (< 2 MiB) promote h1 under active webhook without establishing playback offset.
		mustReadSeq(t, ctx, h1, media, 0, 512*1024, 128*1024, 0)

		// Isolated 64 KiB tail probe 48 MiB from EOF (outside steady 32 MiB zone, inside 64 MiB startup zone)
		// must not yank the pump forward to 336 MiB.
		mustRead(t, ctx, h1, media, probeOff, 64*1024)
		mustReadSeq(t, ctx, h1, media, 512*1024, 4*1024*1024, 512*1024, 0)
		time.Sleep(200 * time.Millisecond)

		snapAfterProbe := env.Snapshot(media.Hash)
		if snapAfterProbe.ReanchorForward != 0 {
			t.Fatalf("extended startup tail probe triggered ReanchorForward=%d, want 0", snapAfterProbe.ReanchorForward)
		}
		if snapAfterProbe.PumpOffset >= 192*1024*1024 {
			t.Fatalf("extended startup tail probe moved pump to %dMB, want < 192MB", snapAfterProbe.PumpOffset>>20)
		}

		// Wait until WarmStore writes >= 2 MiB of head so a reopened handle observes headReady=true.
		waitUntil(t, 10*time.Second, 100*time.Millisecond, func() bool {
			entries, err := os.ReadDir(warmupDir)
			if err != nil {
				return false
			}
			for _, e := range entries {
				if strings.HasSuffix(e.Name(), ".warmup") {
					if info, err := e.Info(); err == nil && info.Size() >= 2*1024*1024 {
						return true
					}
				}
			}
			return false
		}, func() string {
			return fmt.Sprintf("expected .warmup file >= 2MB in %s", warmupDir)
		})

		h2 := mustOpen(t, ctx, env, media)
		if err := h2.Close(); err != nil {
			t.Fatalf("h2.Close failed: %v", err)
		}

		// Once playback is established (>= 2 MiB read at head), a genuine user seek to 336 MiB
		// must re-anchor the pump forward immediately.
		mustRead(t, ctx, h1, media, probeOff, 256*1024)
		waitUntil(t, 5*time.Second, 50*time.Millisecond, func() bool {
			return env.Snapshot(media.Hash).PumpOffset >= probeOff
		}, func() string {
			return fmt.Sprintf("expected PumpOffset >= %dMB after established seek, got %dMB",
				probeOff>>20, env.Snapshot(media.Hash).PumpOffset>>20)
		})

		path := h1.Path()
		stopAndWaitZeroLeak(t, env, media.Hash, h1)
		env.CloseTTFFSession(path)

		logs := env.Logs()
		want := fmt.Sprintf("path=%s head=0 ", path)
		if !strings.Contains(logs, "[TTFF") || !strings.Contains(logs, want) {
			t.Fatalf("expected cold-start TTFF line containing %q in logs:\n%s", want, logs)
		}
	})
}
