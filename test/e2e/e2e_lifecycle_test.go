package e2e_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"strata/test/e2e"
)

func TestE2E_Lifecycle_SmokeFullChainAndWebhook(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// 1. Initialize environment with 1 seeder (32 MB media, PieceLen = 512 KiB)
		media := e2e.NewMedia("smoke", 32*1024*1024, 512*1024)
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB: 256,
		})
		defer env.Close()

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{media},
		})
		_ = seeder
		env.RegisterMedia(media)

		// 2. Open file and read 4 MB sequentially with deterministic byte verification
		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		mustRead(t, ctx, handle, media, 0, 4*1024*1024)

		// 3. Send real HTTP webhook media.play (expect HTTP 200), read 4 MB, pause, wait 5s, resume, read 2 MB, stop
		sendPlay(t, env, handle.Path())
		mustRead(t, ctx, handle, media, 4*1024*1024, 4*1024*1024)

		if snap := env.Snapshot(media.Hash); snap.ActivePumps < 1 {
			t.Fatalf("expected ActivePumps >= 1 after media.play, got %d", snap.ActivePumps)
		}

		sendPause(t, env, handle.Path())
		time.Sleep(5 * time.Second)
		sendResume(t, env, handle.Path())

		mustRead(t, ctx, handle, media, 8*1024*1024, 2*1024*1024)

		// 4. Close handle, send media.stop, wait for teardown completion in virtual time, verify zero-leak via Snapshot
		stopAndWaitZeroLeak(t, env, media.Hash, handle)

		// 5. Close env and exit synctest.Test (confirming 0 leaked goroutines)
		env.Close()
	})
}

func TestE2E_Lifecycle_FullRunEvictionAndWarmRestart(t *testing.T) {
	t.Parallel()
	warmupDir := t.TempDir()
	media := e2e.NewMedia("evict_restart", 192*1024*1024, 2*1024*1024)

	// -------------------------------------------------------------
	// Run 1: Cold SSD
	// -------------------------------------------------------------
	t.Run("Run1_ColdSSDEvictionAndWarmupCreation", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env1 := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB: 256,
				WarmupDir:     warmupDir,
			})
			defer env1.Close()

			seeder1 := env1.Swarm().SpawnPeer(e2e.PeerOptions{
				Media: []*e2e.Media{media},
			})
			_ = seeder1
			env1.RegisterMedia(media)

			ctx := context.Background()
			handle1 := mustOpen(t, ctx, env1, media)
			defer handle1.Close()

			// 1. Head probe 256 KiB
			mustRead(t, ctx, handle1, media, 0, 256*1024)

			// 2. Tail probe 256 KiB
			mustRead(t, ctx, handle1, media, media.FileSize-256*1024, 256*1024)

			// 3. Sequential playback ~5 MB/s to reach steady playback (ActivePumps == 1)
			promoteOrganic(t, ctx, handle1, media, 0, true)

			snap := env1.Snapshot(media.Hash)
			if snap.ActivePumps != 1 {
				t.Fatalf("expected ActivePumps == 1 after steady playback promotion, got %d", snap.ActivePumps)
			}

			// 4. Hard seek forward
			mustRead(t, ctx, handle1, media, 100*1024*1024, 2*1024*1024)

			// 5. Seek backward
			mustRead(t, ctx, handle1, media, 40*1024*1024, 2*1024*1024)

			// 6. Sequential run through the whole file (192 MB)
			mustReadSeq(t, ctx, handle1, media, 0, media.FileSize, 2*1024*1024, 0)

			snap = env1.Snapshot(media.Hash)
			if snap.L1UsedBytes > env1.FuseBudgetBytes() {
				t.Fatalf("L1UsedBytes (%d) exceeded FuseBudgetBytes (%d)", snap.L1UsedBytes, env1.FuseBudgetBytes())
			}
			if snap.L1EvictedBytes <= 0 {
				t.Fatalf("expected L1EvictedBytes > 0 after full run, got %d", snap.L1EvictedBytes)
			}
			if snap.L2FilledBytes > env1.L2BudgetBytes() {
				t.Fatalf("L2FilledBytes (%d) exceeded L2BudgetBytes (%d)", snap.L2FilledBytes, env1.L2BudgetBytes())
			}

			// 7. Close and zero-leak teardown
			if err := handle1.Close(); err != nil {
				t.Fatalf("handle1.Close failed: %v", err)
			}
			waitForZeroLeak(t, env1, media.Hash)

			// 8. Verify .warmup (size 64 MB) in warmupDir without requiring .warmup-tail
			entries, err := os.ReadDir(warmupDir)
			if err != nil {
				t.Fatalf("ReadDir warmupDir failed: %v", err)
			}
			var hasWarmup bool
			for _, e := range entries {
				if strings.HasSuffix(e.Name(), ".warmup") {
					info, err := e.Info()
					if err != nil {
						t.Fatalf("failed to stat %s: %v", e.Name(), err)
					}
					if info.Size() != 64*1024*1024 {
						t.Fatalf("expected .warmup size == 64MB, got %d", info.Size())
					}
					hasWarmup = true
				}
			}
			if !hasWarmup {
				t.Fatalf("expected .warmup file (64MB) in warmupDir, found: %v", entries)
			}
		})
	})

	// -------------------------------------------------------------
	// Run 2: Warm SSD restart with the same warmupDir
	// -------------------------------------------------------------
	t.Run("Run2_WarmSSDRestart", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			env2 := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB: 256,
				WarmupDir:     warmupDir,
			})
			defer env2.Close()

			seeder2 := env2.Swarm().SpawnPeer(e2e.PeerOptions{
				Media: []*e2e.Media{media},
			})
			env2.RegisterMedia(media)

			ctx := context.Background()
			handle2 := mustOpen(t, ctx, env2, media)
			defer handle2.Close()

			mustRead(t, ctx, handle2, media, 0, 4*1024*1024)

			if count := seeder2.PieceRequestCount(0); count != 0 {
				t.Fatalf("expected PieceRequestCount(0) == 0 (served from SSD cache), got %d", count)
			}
		})
	})
}

func TestE2E_Lifecycle_LateReopenDuringGrace(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		media := e2e.NewMedia("late_reopen", 64*1024*1024, 1024*1024)
		env := e2e.NewEnv(t, e2e.Config{TotalMemoryMB: 256})
		defer env.Close()

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{media},
		})
		_ = seeder
		env.RegisterMedia(media)

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		// Spin up player via webhook and reading
		sendPlay(t, env, handle.Path())
		mustRead(t, ctx, handle, media, 0, 4*1024*1024)

		snap := env.Snapshot(media.Hash)
		if snap.ActivePumps != 1 || snap.L1UsedBytes == 0 {
			t.Fatalf("expected ActivePumps == 1 and L1UsedBytes > 0, got ActivePumps=%d, L1Used=%d",
				snap.ActivePumps, snap.L1UsedBytes)
		}

		// Close handle and wait half of grace (30s)
		if err := handle.Close(); err != nil {
			t.Fatalf("handle.Close failed: %v", err)
		}
		time.Sleep(30 * time.Second)

		snap = env.Snapshot(media.Hash)
		if snap.ActiveTorrents == 0 || snap.L1UsedBytes == 0 {
			t.Fatalf("expected ActiveTorrents > 0 and L1UsedBytes > 0 during grace, got Torrents=%d, L1Used=%d",
				snap.ActiveTorrents, snap.L1UsedBytes)
		}

		// Reopen same file
		handle2 := mustOpen(t, ctx, env, media)
		defer handle2.Close()

		snap = env.Snapshot(media.Hash)
		if snap.L1UsedBytes == 0 {
			t.Fatalf("expected L1UsedBytes > 0 preserved after reopen, got 0")
		}

		mustRead(t, ctx, handle2, media, 4*1024*1024, 2*1024*1024)

		// Final close and zero-leak teardown
		stopAndWaitZeroLeak(t, env, media.Hash, handle2)
	})
}

func TestE2E_Lifecycle_SlowMetadataWakeAndEarlyWebhook(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		media := e2e.NewMedia("slow_wake_early_wh", 64*1024*1024, 1024*1024)
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB: 256,
			DisableWarmup: true,
		})
		defer env.Close()

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		sendPlay(t, env, handle.Path())

		type readResult struct {
			buf []byte
			err error
		}
		resCh := make(chan readResult, 1)
		go func() {
			buf, err := handle.ReadRange(ctx, 0, 256*1024)
			resCh <- readResult{buf: buf, err: err}
		}()

		time.Sleep(35 * time.Second)
		if snap := env.Snapshot(media.Hash); snap.ActiveTorrents != 1 {
			t.Fatalf("expected ActiveTorrents == 1 during slow metadata wake, got %d", snap.ActiveTorrents)
		}

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{media},
		})
		env.AnnouncePeers(media.Hash, seeder)

		res := <-resCh
		if res.err != nil {
			t.Fatalf("initial ReadRange failed: %v", res.err)
		}
		if badOff, ok := media.VerifyRange(res.buf, 0); !ok {
			t.Fatalf("VerifyRange failed at offset %d", badOff)
		}

		mustRead(t, ctx, handle, media, 256*1024, 4*1024*1024)

		waitUntil(t, 2*time.Second, 100*time.Millisecond, func() bool {
			return env.Snapshot(media.Hash).ActivePumps == 1
		}, func() string {
			return fmt.Sprintf("expected ActivePumps == 1, got %d", env.Snapshot(media.Hash).ActivePumps)
		})

		stopAndWaitZeroLeak(t, env, media.Hash, handle)
	})
}

func TestE2E_Lifecycle_SharedPathMixedPumpAndLazyHandle(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		media := e2e.NewMedia("shared_path_mixed", 64*1024*1024, 1024*1024)
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB: 256,
			DisableWarmup: true,
		})
		defer env.Close()

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{media},
		})
		_ = seeder
		env.RegisterMedia(media)

		ctx := context.Background()
		hPlayer := mustOpen(t, ctx, env, media)
		defer hPlayer.Close()

		// Read 12 chunks of 512 KiB with time.Sleep(250ms) -> organic promotion to TierInferredWarm
		curOff := promoteOrganic(t, ctx, hPlayer, media, 0, false)
		mustReadSeq(t, ctx, hPlayer, media, curOff, 12*512*1024, 512*1024, 250*time.Millisecond)

		if snap := env.Snapshot(media.Hash); snap.ActivePumps != 1 {
			t.Fatalf("expected ActivePumps == 1, got %d", snap.ActivePumps)
		}

		hLazy := mustOpen(t, ctx, env, media)
		defer hLazy.Close()

		mustRead(t, ctx, hLazy, media, 0, 64*1024)

		if err := hPlayer.Close(); err != nil {
			t.Fatalf("hPlayer.Close failed: %v", err)
		}

		time.Sleep(25 * time.Second)

		if snap := env.Snapshot(media.Hash); snap.ActivePumps != 1 || snap.ActiveTorrents != 1 {
			t.Fatalf("expected ActivePumps == 1 and ActiveTorrents == 1 while hLazy still open, got ActivePumps=%d, ActiveTorrents=%d",
				snap.ActivePumps, snap.ActiveTorrents)
		}

		mustRead(t, ctx, hLazy, media, 16*1024*1024, 1024*1024)

		if err := hLazy.Close(); err != nil {
			t.Fatalf("hLazy.Close failed: %v", err)
		}

		waitForZeroLeak(t, env, media.Hash)
	})
}

func TestE2E_Lifecycle_JellyfinEmbyWebhooks(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		media := e2e.NewMedia("jellyfin_test", 64*1024*1024, 1024*1024)
		env := e2e.NewEnv(t, e2e.Config{TotalMemoryMB: 256})
		defer env.Close()

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{media},
		})
		_ = seeder
		env.RegisterMedia(media)

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		// PlaybackStart
		sendWebhook(t, env, fmt.Sprintf(`{"NotificationType":"PlaybackStart","ItemPath":%q}`, handle.Path()))

		// Read head to allow pump activation
		mustRead(t, ctx, handle, media, 0, 1024*1024)

		if snap := env.Snapshot(media.Hash); snap.ActivePumps < 1 {
			t.Fatalf("expected ActivePumps >= 1 after PlaybackStart, got %d", snap.ActivePumps)
		}

		// PlaybackPause
		sendWebhook(t, env, fmt.Sprintf(`{"NotificationType":"PlaybackPause","ItemPath":%q}`, handle.Path()))

		// PlaybackUnpause
		sendWebhook(t, env, fmt.Sprintf(`{"NotificationType":"PlaybackUnpause","ItemPath":%q}`, handle.Path()))

		// PlaybackProgress with isPaused: true
		sendWebhook(t, env, fmt.Sprintf(`{"NotificationType":"PlaybackProgress","ItemPath":%q,"isPaused":true}`, handle.Path()))

		// PlaybackProgress with isPaused: false
		sendWebhook(t, env, fmt.Sprintf(`{"NotificationType":"PlaybackProgress","ItemPath":%q,"isPaused":false}`, handle.Path()))

		// Read another 1 MB
		mustRead(t, ctx, handle, media, 1024*1024, 1024*1024)

		// PlaybackStop
		sendWebhook(t, env, fmt.Sprintf(`{"NotificationType":"PlaybackStop","ItemPath":%q}`, handle.Path()))

		// Close handle and verify zero-leak
		if err := handle.Close(); err != nil {
			t.Fatalf("handle.Close failed: %v", err)
		}
		waitForZeroLeak(t, env, media.Hash)
	})
}

func TestE2E_Lifecycle_StoppedMovieSkipsGraceWhenOtherActive(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB: 256,
			MaxPumpSlots:  4,
			DisableWarmup: true,
		})
		defer env.Close()

		const (
			fileSize = int64(64 * 1024 * 1024)
			pieceLen = int64(2 * 1024 * 1024)
		)
		mediaA := e2e.NewMedia("lifecycle_expedite_a", fileSize, pieceLen)
		mediaC := e2e.NewMedia("lifecycle_expedite_c", fileSize, pieceLen)
		mediaB := e2e.NewMedia("lifecycle_expedite_b", fileSize, pieceLen)
		mediaA2 := e2e.NewMedia("lifecycle_expedite_a2", fileSize, pieceLen)

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{mediaA, mediaC, mediaB, mediaA2},
		})
		_ = seeder
		env.RegisterMedia(mediaA)
		env.RegisterMedia(mediaC)
		env.RegisterMedia(mediaB)
		env.RegisterMedia(mediaA2)

		ctx := context.Background()

		// Part 1: ExpediteStoppedExcept when another movie starts.
		hA := mustOpen(t, ctx, env, mediaA)
		defer hA.Close()
		sendPlay(t, env, hA.Path())
		mustRead(t, ctx, hA, mediaA, 0, 4*1024*1024)
		waitUntil(t, 5*time.Second, 50*time.Millisecond, func() bool {
			return env.Snapshot(mediaA.Hash).PumpOffset >= 0
		}, func() string {
			return fmt.Sprintf("expected mediaA PumpOffset >= 0, got %d", env.Snapshot(mediaA.Hash).PumpOffset)
		})
		sendStop(t, env, hA.Path())
		if err := hA.Close(); err != nil {
			t.Fatalf("hA.Close failed: %v", err)
		}
		if snapA := env.Snapshot(mediaA.Hash); snapA.PumpOffset < 0 {
			t.Fatalf("expected mediaA to enter grace after stop+close with no other active playback, got PumpOffset=%d", snapA.PumpOffset)
		}

		// hC closes without media.stop so it stays in reopenable grace.
		hC := mustOpen(t, ctx, env, mediaC)
		defer hC.Close()
		sendPlay(t, env, hC.Path())
		mustRead(t, ctx, hC, mediaC, 0, 4*1024*1024)
		waitUntil(t, 5*time.Second, 50*time.Millisecond, func() bool {
			return env.Snapshot(mediaC.Hash).PumpOffset >= 0
		}, func() string {
			return fmt.Sprintf("expected mediaC PumpOffset >= 0, got %d", env.Snapshot(mediaC.Hash).PumpOffset)
		})
		if err := hC.Close(); err != nil {
			t.Fatalf("hC.Close failed: %v", err)
		}

		// hB starts playing.
		hB := mustOpen(t, ctx, env, mediaB)
		defer hB.Close()
		sendPlay(t, env, hB.Path())
		mustRead(t, ctx, hB, mediaB, 0, 4*1024*1024)

		// mediaA must be immediately torn down while mediaC (not stopped) and mediaB remain active.
		waitUntil(t, 10*time.Second, 100*time.Millisecond, func() bool {
			return env.Snapshot(mediaA.Hash).PumpOffset == -1 &&
				env.Snapshot(mediaC.Hash).PumpOffset >= 0 &&
				env.Snapshot(mediaB.Hash).PumpOffset >= 0
		}, func() string {
			return fmt.Sprintf("expected mediaA torn down (-1) and mediaC/mediaB active (>=0), got A=%d C=%d B=%d",
				env.Snapshot(mediaA.Hash).PumpOffset,
				env.Snapshot(mediaC.Hash).PumpOffset,
				env.Snapshot(mediaB.Hash).PumpOffset)
		})

		// Part 2: Reverse race — closing a stopped movie while another is active skips 2m grace.
		hA2 := mustOpen(t, ctx, env, mediaA2)
		defer hA2.Close()
		sendPlay(t, env, hA2.Path())
		mustRead(t, ctx, hA2, mediaA2, 0, 4*1024*1024)
		waitUntil(t, 5*time.Second, 50*time.Millisecond, func() bool {
			return env.Snapshot(mediaA2.Hash).PumpOffset >= 0
		}, func() string {
			return fmt.Sprintf("expected mediaA2 PumpOffset >= 0, got %d", env.Snapshot(mediaA2.Hash).PumpOffset)
		})
		sendStop(t, env, hA2.Path())
		if err := hA2.Close(); err != nil {
			t.Fatalf("hA2.Close failed: %v", err)
		}

		waitUntil(t, 10*time.Second, 100*time.Millisecond, func() bool {
			return env.Snapshot(mediaA2.Hash).PumpOffset == -1
		}, func() string {
			return fmt.Sprintf("expected mediaA2 to skip grace and tear down immediately, got PumpOffset=%d",
				env.Snapshot(mediaA2.Hash).PumpOffset)
		})
		mustRead(t, ctx, hB, mediaB, 4*1024*1024, 2*1024*1024)

		if err := hB.Close(); err != nil {
			t.Fatalf("hB.Close failed: %v", err)
		}
		sendStop(t, env, hB.Path())
		sendStop(t, env, hC.Path())
		waitForZeroLeak(t, env, mediaB.Hash)
	})
}

func TestE2E_Lifecycle_EOFPlaybackPreservesGraceAndSilencesWatchdog(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const (
			fileSize = int64(64 * 1024 * 1024)
			pieceLen = int64(1 * 1024 * 1024)
		)
		media := e2e.NewMedia("eof_grace_watchdog", fileSize, pieceLen)
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB: 256,
			DisableWarmup: true,
		})
		defer env.Close()

		env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{media},
		})
		env.RegisterMedia(media)

		ctx := context.Background()
		h1 := mustOpen(t, ctx, env, media)
		defer h1.Close()

		sendPlay(t, env, h1.Path())
		mustReadSeq(t, ctx, h1, media, 0, 44*1024*1024, 4*1024*1024, 0)

		waitUntil(t, 10*time.Second, 100*time.Millisecond, func() bool {
			return env.Snapshot(media.Hash).PumpOffset >= fileSize
		}, func() string {
			return fmt.Sprintf("expected pump to reach EOF (%dMB), got %dMB",
				fileSize>>20, env.Snapshot(media.Hash).PumpOffset>>20)
		})

		// Close h1 briefly (4s of 2m grace), reopen h2, and advance through the tail zone
		// up to 63 MB (< 4 MB from EOF) over 2m10s of active playback.
		if err := h1.Close(); err != nil {
			t.Fatalf("h1.Close failed: %v", err)
		}
		time.Sleep(4 * time.Second)

		h2 := mustOpen(t, ctx, env, media)
		defer h2.Close()
		sendResume(t, env, h2.Path())

		mustReadSeq(t, ctx, h2, media, 44*1024*1024, 63*1024*1024, 1*1024*1024, 7*time.Second)
		mustRead(t, ctx, h2, media, 63*1024*1024, 512*1024)

		// Closing h2 after advancing in the tail zone must re-arm grace instead of dropping immediately.
		if err := h2.Close(); err != nil {
			t.Fatalf("h2.Close failed: %v", err)
		}
		if snap := env.Snapshot(media.Hash); snap.ActiveTorrents == 0 || snap.L1UsedBytes == 0 {
			t.Fatalf("expected torrent and L1 cache retained after tail close, got torrents=%d L1Used=%d",
				snap.ActiveTorrents, snap.L1UsedBytes)
		}
		time.Sleep(30 * time.Second)
		if snap := env.Snapshot(media.Hash); snap.ActiveTorrents == 0 || snap.L1UsedBytes == 0 {
			t.Fatalf("expected torrent and L1 cache retained 30s into re-armed grace, got torrents=%d L1Used=%d",
				snap.ActiveTorrents, snap.L1UsedBytes)
		}

		// Reopen h3 at 63 MB without further forward progress, hold open past full 2m grace,
		// then close: frozen remaining grace (~1m30s) must prevent instant teardown.
		h3 := mustOpen(t, ctx, env, media)
		defer h3.Close()
		mustRead(t, ctx, h3, media, 63*1024*1024, 512*1024)
		time.Sleep(2*time.Minute + 15*time.Second)
		if err := h3.Close(); err != nil {
			t.Fatalf("h3.Close failed: %v", err)
		}
		synctest.Wait()
		if snap := env.Snapshot(media.Hash); snap.ActiveTorrents == 0 || snap.L1UsedBytes == 0 {
			t.Fatalf("expected frozen grace to retain torrent and L1 cache after active session >2m, got torrents=%d L1Used=%d",
				snap.ActiveTorrents, snap.L1UsedBytes)
		}
		time.Sleep(30 * time.Second)
		if snap := env.Snapshot(media.Hash); snap.ActiveTorrents == 0 || snap.L1UsedBytes == 0 {
			t.Fatalf("expected frozen grace still active 30s after closing h3, got torrents=%d L1Used=%d",
				snap.ActiveTorrents, snap.L1UsedBytes)
		}

		if logs := env.Logs(); strings.Contains(logs, "[StarvationWatchdog] Revival") {
			t.Fatalf("unexpected StarvationWatchdog revival after EOF:\n%s", logs)
		}

		stopAndWaitZeroLeak(t, env, media.Hash, h3)
	})
}
