package e2e_test

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"strata/test/e2e"
)

func TestE2E_Rate_InferredPauseBackpressureAndResume(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		media := e2e.NewMedia("rate_inferred_pause", 256*1024*1024, 2*1024*1024)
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

		// Read sequentially at ~4 MB/s to reach steady state (ActivePumps == 1)
		chunkSize := int64(400 * 1024)

		// Step A: reach TierInferredWarm (10 * 400KB = 4MB, sleep 250ms -> 2.5s > 2s)
		mustReadSeq(t, ctx, handle, media, 0, 10*chunkSize, chunkSize, 250*time.Millisecond)

		// Step B: reach TierInferredSteady (20 * 400KB = 8MB, sleep 700ms -> 14s > 12s, 3 buckets)
		curOff := 10 * chunkSize
		mustReadSeq(t, ctx, handle, media, curOff, curOff+20*chunkSize, chunkSize, 700*time.Millisecond)
		curOff += 20 * chunkSize

		snap := env.Snapshot(media.Hash)
		if snap.ActivePumps != 1 {
			t.Fatalf("expected ActivePumps == 1 after steady playback promotion, got %d", snap.ActivePumps)
		}
		prevPauseCount := snap.InferredPauseCount

		// Stop reading (WITHOUT webhook) and wait in virtual time (~30-60 virtual seconds)
		// for buffer to reach lead limit and engage SwarmBackpressure, and inferred pause to increment.
		waitUntil(t, 60*time.Second, time.Second, func() bool {
			s := env.Snapshot(media.Hash)
			return s.BackpressureActive && s.InferredPauseCount > prevPauseCount
		}, func() string {
			s := env.Snapshot(media.Hash)
			return fmt.Sprintf("expected BackpressureActive==true and InferredPauseCount>%d, got BP=%v, InferredPauseCount=%d",
				prevPauseCount, s.BackpressureActive, s.InferredPauseCount)
		})

		// Resume reading: valid data must be returned
		mustRead(t, ctx, handle, media, curOff, 2*1024*1024)
		curOff += 2 * 1024 * 1024

		// Hard seek forward +128 MB
		seekOff := curOff + 128*1024*1024
		mustRead(t, ctx, handle, media, seekOff, 2*1024*1024)

		// Immediately after hard seek: BackpressureActive == false and DownloadRateLimitKB == 0
		snap = env.Snapshot(media.Hash)
		if snap.BackpressureActive {
			t.Fatalf("expected BackpressureActive == false immediately after hard seek")
		}
		if snap.DownloadRateLimitKB != 0 {
			t.Fatalf("expected DownloadRateLimitKB == 0 immediately after hard seek, got %d", snap.DownloadRateLimitKB)
		}

		// Teardown
		if err := handle.Close(); err != nil {
			t.Fatalf("handle.Close failed: %v", err)
		}
		waitForZeroLeak(t, env, media.Hash)
	})
}

func TestE2E_Rate_StarvationRecovery(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		media := e2e.NewMedia("starvation_rec", 128*1024*1024, 2*1024*1024)
		env := e2e.NewEnv(t, e2e.Config{TotalMemoryMB: 256})
		defer env.Close()

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media:                 []*e2e.Media{media},
			UploadRateBytesPerSec: 6 * 1024 * 1024,
		})
		env.RegisterMedia(media)

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		// Start playback
		sendPlay(t, env, handle.Path())

		// Read 4 MB (pieces 0 and 1)
		mustRead(t, ctx, handle, media, 0, 4*1024*1024)

		snap := env.Snapshot(media.Hash)
		if snap.ActivePumps != 1 {
			t.Fatalf("expected ActivePumps == 1, got %d", snap.ActivePumps)
		}

		// Inject sharp latency on upcoming pieces (pieces 2..31)
		for p := 2; p < 32; p++ {
			seeder.SetPieceLatency(p, 15*time.Second)
		}

		// Read sequentially in player tempo (512 KiB every 100ms) until buffer drains / latency hits
		curOff := int64(4 * 1024 * 1024)
		chunkSize := int64(512 * 1024)
		for i := 0; i < 4; i++ {
			time.Sleep(100 * time.Millisecond)
			b, err := handle.ReadRange(ctx, curOff, chunkSize)
			if err != nil {
				break
			}
			if badOff, ok := media.VerifyRange(b, curOff); !ok {
				t.Fatalf("verify during starvation read failed at %d", badOff)
			}
			curOff += chunkSize
		}

		// Wait in virtual time for buffer exhaustion
		time.Sleep(5 * time.Second)

		// Clear faults to recover from starvation
		seeder.ClearAllFaults()

		// Read continues and succeeds
		mustRead(t, ctx, handle, media, curOff, 4*1024*1024)

		snap = env.Snapshot(media.Hash)
		if snap.BackpressureActive {
			t.Fatalf("expected BackpressureActive == false after starvation recovery")
		}

		// Teardown
		stopAndWaitZeroLeak(t, env, media.Hash, handle)
	})
}

func TestE2E_Rate_PerTorrentIsolationAndGlobalCapPreserved(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB:       256,
			MaxPumpSlots:        4,
			DownloadRateLimitKB: 50000,
		})
		defer env.Close()

		mediaA := e2e.NewMedia("rate_iso_media_a", 256*1024*1024, 4*1024*1024)
		mediaB := e2e.NewMedia("rate_iso_media_b", 256*1024*1024, 4*1024*1024)

		seederA := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{mediaA},
		})
		_ = seederA

		seederB := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{mediaB},
		})
		_ = seederB

		env.RegisterMedia(mediaA)
		env.RegisterMedia(mediaB)

		ctx := context.Background()
		handleA := mustOpen(t, ctx, env, mediaA)
		defer handleA.Close()

		// Send PlaybackStart webhook for mediaA
		sendPlay(t, env, handleA.Path())

		// Read mediaA in steady tempo (~2 MB/s) until SwarmThrottle engages (snapA.DownloadRateLimitKB > 0)
		var snapA e2e.Snapshot
		curOffA := int64(0)
		chunkA := int64(1024 * 1024)
		for i := 0; i < 60; i++ {
			mustRead(t, ctx, handleA, mediaA, curOffA, chunkA)
			curOffA += chunkA
			time.Sleep(500 * time.Millisecond)

			snapA = env.Snapshot(mediaA.Hash)
			if snapA.DownloadRateLimitKB > 0 {
				break
			}
		}

		if snapA.DownloadRateLimitKB <= 0 {
			waitUntil(t, 15*time.Second, 500*time.Millisecond, func() bool {
				snapA = env.Snapshot(mediaA.Hash)
				return snapA.DownloadRateLimitKB > 0
			}, func() string {
				return fmt.Sprintf("expected SwarmThrottle to engage on mediaA (DownloadRateLimitKB > 0), got %d", env.Snapshot(mediaA.Hash).DownloadRateLimitKB)
			})
		}

		// Verify snapA.DownloadRateLimitKB > 0 and snapA.GlobalDownloadRateLimitKB == 50000
		if snapA.DownloadRateLimitKB <= 0 {
			t.Fatalf("expected SwarmThrottle to engage on mediaA (DownloadRateLimitKB > 0), got %d", snapA.DownloadRateLimitKB)
		}
		if snapA.GlobalDownloadRateLimitKB != 50000 {
			t.Fatalf("expected snapA.GlobalDownloadRateLimitKB == 50000, got %d", snapA.GlobalDownloadRateLimitKB)
		}

		// While mediaA is throttled, open mediaB and read 32 MB with VerifyRange
		handleB := mustOpen(t, ctx, env, mediaB)
		defer handleB.Close()

		mustReadSeq(t, ctx, handleB, mediaB, 0, 32*1024*1024, 2*1024*1024, 0)

		// Verify snapB.DownloadRateLimitKB == 0 during mediaB load
		snapB := env.Snapshot(mediaB.Hash)
		if snapB.DownloadRateLimitKB != 0 {
			t.Fatalf("expected snapB.DownloadRateLimitKB == 0 during mediaB load, got %d", snapB.DownloadRateLimitKB)
		}

		// Forward seek on mediaB to 128 MB and read 8 MB with VerifyRange
		seekOffB := int64(128 * 1024 * 1024)
		mustReadSeq(t, ctx, handleB, mediaB, seekOffB, seekOffB+8*1024*1024, 2*1024*1024, 0)

		// Verify snapB.DownloadRateLimitKB == 0, snapA.DownloadRateLimitKB > 0, GlobalDownloadRateLimitKB == 50000
		snapB = env.Snapshot(mediaB.Hash)
		if snapB.DownloadRateLimitKB != 0 {
			t.Fatalf("expected snapB.DownloadRateLimitKB == 0 after forward seek on mediaB, got %d", snapB.DownloadRateLimitKB)
		}

		snapA = env.Snapshot(mediaA.Hash)
		if snapA.DownloadRateLimitKB <= 0 {
			t.Fatalf("expected snapA.DownloadRateLimitKB > 0 preserved on mediaA, got %d", snapA.DownloadRateLimitKB)
		}
		if snapA.GlobalDownloadRateLimitKB != 50000 {
			t.Fatalf("expected GlobalDownloadRateLimitKB == 50000, got %d", snapA.GlobalDownloadRateLimitKB)
		}

		// Forward hard seek on mediaA to 160 MB and read 4 MB with VerifyRange
		mustRead(t, ctx, handleA, mediaA, 160*1024*1024, 4*1024*1024)

		// Verify snapA.DownloadRateLimitKB == 0 and snapA.GlobalDownloadRateLimitKB == 50000
		snapA = env.Snapshot(mediaA.Hash)
		if snapA.DownloadRateLimitKB != 0 {
			t.Fatalf("expected snapA.DownloadRateLimitKB == 0 after hard seek on mediaA, got %d", snapA.DownloadRateLimitKB)
		}
		if snapA.GlobalDownloadRateLimitKB != 50000 {
			t.Fatalf("expected snapA.GlobalDownloadRateLimitKB == 50000 after hard seek on mediaA, got %d", snapA.GlobalDownloadRateLimitKB)
		}

		// Teardown
		if err := handleB.Close(); err != nil {
			t.Fatalf("handleB.Close failed: %v", err)
		}
		if err := handleA.Close(); err != nil {
			t.Fatalf("handleA.Close failed: %v", err)
		}
		sendStop(t, env, handleA.Path())

		waitForZeroLeak(t, env, mediaA.Hash)
		waitForZeroLeak(t, env, mediaB.Hash)
	})
}

func TestE2E_Rate_HighBitrateRemuxAdaptation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB: 512,
			DisableWarmup: true,
		})
		defer env.Close()

		media := e2e.NewMedia("rate_4k_remux", 384*1024*1024, 4*1024*1024)
		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{media},
		})
		_ = seeder
		env.RegisterMedia(media)

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		sendPlay(t, env, handle.Path())

		stepSize := int64(4 * 1024 * 1024)
		steps := 60
		curOff := int64(0)
		maxSecondHalfCapKB := 0

		start := time.Now()
		for i := 0; i < steps; i++ {
			mustRead(t, ctx, handle, media, curOff, stepSize)
			curOff += stepSize
			time.Sleep(400 * time.Millisecond)

			if i >= 35 {
				snap := env.Snapshot(media.Hash)
				if snap.DownloadRateLimitKB > maxSecondHalfCapKB {
					maxSecondHalfCapKB = snap.DownloadRateLimitKB
				}
			}
		}
		elapsed := time.Since(start)

		t.Logf("Rate 4K Remux read elapsed: %v, maxSecondHalfCapKB: %d", elapsed, maxSecondHalfCapKB)

		if elapsed >= 27*time.Second {
			t.Fatalf("expected elapsed < 27s, got %v", elapsed)
		}
		if maxSecondHalfCapKB < 7000 {
			t.Fatalf("expected maxSecondHalfCapKB >= 7000, got %d", maxSecondHalfCapKB)
		}

		stopAndWaitZeroLeak(t, env, media.Hash, handle)
	})
}
