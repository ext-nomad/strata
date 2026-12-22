package e2e_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"strata/test/e2e"
)

// TestE2E_USMA_L2LargePiecesBudgetAndEviction verifies L2 cache behavior on large 8 MB pieces
// when reading beyond L2 capacity (ensuring budget enforcement and eviction below the 80% throttle threshold).
func TestE2E_USMA_L2LargePiecesBudgetAndEviction(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		media := e2e.NewMedia("diag_l2_large", 320*1024*1024, 8*1024*1024)
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB: 384,
			DisableWarmup: true,
		})
		defer env.Close()

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{media},
		})
		_ = seeder
		env.RegisterMedia(media)

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		sendPlay(t, env, handle.Path())

		step := int64(4 * 1024 * 1024)
		totalBytes := int64(288 * 1024 * 1024)
		steps := int(totalBytes / step) // 72 steps

		var maxL2Filled int64
		for i := 0; i < steps; i++ {
			off := int64(i) * step
			mustRead(t, ctx, handle, media, off, step)
			time.Sleep(200 * time.Millisecond)

			if i%8 == 7 {
				snap := env.Snapshot(media.Hash)
				if snap.L2FilledBytes > maxL2Filled {
					maxL2Filled = snap.L2FilledBytes
				}
				pct := float64(0)
				if l2Budget := env.L2BudgetBytes(); l2Budget > 0 {
					pct = float64(snap.L2FilledBytes) * 100 / float64(l2Budget)
				}
				t.Logf("[L2-Diag] off=%dMB L2=%dMB/%dMB (%.1f%%) pieces=%d L1=%dMB pump=%dMB",
					off/(1024*1024), snap.L2FilledBytes/(1024*1024), env.L2BudgetBytes()/(1024*1024),
					pct, snap.L2CachedPieces, snap.L1UsedBytes/(1024*1024), snap.PumpOffset/(1024*1024))
			}
		}

		time.Sleep(1 * time.Second)
		postSnap := env.Snapshot(media.Hash)
		postPct := float64(0)
		if l2Budget := env.L2BudgetBytes(); l2Budget > 0 {
			postPct = float64(postSnap.L2FilledBytes) * 100 / float64(l2Budget)
		}
		t.Logf("[L2-Diag] postSnap: L2=%dMB/%dMB (%.1f%%) pieces=%d L1=%dMB pump=%dMB",
			postSnap.L2FilledBytes/(1024*1024), env.L2BudgetBytes()/(1024*1024),
			postPct, postSnap.L2CachedPieces, postSnap.L1UsedBytes/(1024*1024), postSnap.PumpOffset/(1024*1024))

		if maxL2Filled > env.L2BudgetBytes() {
			t.Errorf("L2 budget exceeded: maxL2Filled (%d) > L2BudgetBytes (%d)", maxL2Filled, env.L2BudgetBytes())
		}
		if postSnap.L2FilledBytes > env.L2BudgetBytes()*80/100 {
			t.Errorf("L2 stuck above 80%% threshold: postSnap.L2FilledBytes (%d) > 80%% limit (%d)",
				postSnap.L2FilledBytes, env.L2BudgetBytes()*80/100)
		}

		stopAndWaitZeroLeak(t, env, media.Hash, handle)
	})
}

// TestE2E_USMA_MultiTorrentL2GlobalBudgetCap verifies global L2 budget enforcement across multiple active torrents.
func TestE2E_USMA_MultiTorrentL2GlobalBudgetCap(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB: 256,
			MaxPumpSlots:  4,
			DisableWarmup: true,
		})
		defer env.Close()

		mediaA := e2e.NewMedia("multi_l2_a", 128*1024*1024, 4*1024*1024)
		mediaB := e2e.NewMedia("multi_l2_b", 128*1024*1024, 4*1024*1024)
		mediaC := e2e.NewMedia("multi_l2_c", 128*1024*1024, 4*1024*1024)

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{mediaA, mediaB, mediaC},
		})
		_ = seeder

		env.RegisterMedia(mediaA)
		env.RegisterMedia(mediaB)
		env.RegisterMedia(mediaC)

		ctx := context.Background()

		handleA := mustOpen(t, ctx, env, mediaA)
		defer handleA.Close()
		handleB := mustOpen(t, ctx, env, mediaB)
		defer handleB.Close()
		handleC := mustOpen(t, ctx, env, mediaC)
		defer handleC.Close()

		for _, h := range []*e2e.Handle{handleA, handleB, handleC} {
			sendPlay(t, env, h.Path())
		}

		step := int64(4 * 1024 * 1024)
		steps := 24 // 24 * 4 MB = 96 MB

		var maxL2Filled atomic.Int64
		var wg sync.WaitGroup

		type workerTarget struct {
			handle *e2e.Handle
			media  *e2e.Media
		}
		targets := []workerTarget{
			{handle: handleA, media: mediaA},
			{handle: handleB, media: mediaB},
			{handle: handleC, media: mediaC},
		}

		errCh := make(chan error, len(targets))
		for idx, target := range targets {
			wg.Add(1)
			go func(i int, tgt workerTarget) {
				defer wg.Done()
				for s := 0; s < steps; s++ {
					off := int64(s) * step
					buf, err := tgt.handle.ReadRange(ctx, off, step)
					if err != nil {
						errCh <- fmt.Errorf("worker %d read failed at %d: %w", i, off, err)
						return
					}
					if badOff, ok := tgt.media.VerifyRange(buf, off); !ok {
						errCh <- fmt.Errorf("worker %d verify failed at %d", i, badOff)
						return
					}
					time.Sleep(250 * time.Millisecond)

					snap := env.Snapshot("")
					for {
						cur := maxL2Filled.Load()
						if snap.L2FilledBytes <= cur {
							break
						}
						if maxL2Filled.CompareAndSwap(cur, snap.L2FilledBytes) {
							break
						}
					}
				}
			}(idx, target)
		}

		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("%v", err)
		}

		time.Sleep(1 * time.Second)
		postSnap := env.Snapshot("")
		t.Logf("[Multi-L2-Diag] maxL2Filled=%dMB postL2Filled=%dMB budget=%dMB",
			maxL2Filled.Load()/(1024*1024), postSnap.L2FilledBytes/(1024*1024), env.L2BudgetBytes()/(1024*1024))

		allowedMax := env.L2BudgetBytes() + 3*4*1024*1024
		if maxL2Filled.Load() > allowedMax {
			t.Errorf("maxL2Filled (%d) > allowedMax (%d)", maxL2Filled.Load(), allowedMax)
		}
		allowedPost := env.L2BudgetBytes() * 85 / 100
		if postSnap.L2FilledBytes > allowedPost {
			t.Errorf("postSnap.L2FilledBytes (%d) > 85%% budget (%d)", postSnap.L2FilledBytes, allowedPost)
		}

		if err := handleA.Close(); err != nil {
			t.Errorf("handleA.Close failed: %v", err)
		}
		if err := handleB.Close(); err != nil {
			t.Errorf("handleB.Close failed: %v", err)
		}
		if err := handleC.Close(); err != nil {
			t.Errorf("handleC.Close failed: %v", err)
		}

		for _, h := range []*e2e.Handle{handleA, handleB, handleC} {
			sendStop(t, env, h.Path())
		}

		waitForZeroLeak(t, env, mediaA.Hash)
		waitForZeroLeak(t, env, mediaB.Hash)
		waitForZeroLeak(t, env, mediaC.Hash)
	})
}

// TestE2E_USMA_ConcurrentSlowSwarmReadaheadNoSelfCancel verifies that parallel out-of-order
// FUSE readaheads on a slow swarm do not self-cancel each other while waiting for head.
func TestE2E_USMA_ConcurrentSlowSwarmReadaheadNoSelfCancel(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		media := e2e.NewMedia("slow_swarm_concurrent", 128*1024*1024, 8*1024*1024)
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB: 256,
			DisableWarmup: true,
		})
		defer env.Close()

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media:                 []*e2e.Media{media},
			UploadRateBytesPerSec: 1500 * 1024,
		})
		_ = seeder
		env.RegisterMedia(media)

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		sendPlay(t, env, handle.Path())

		offsets := []int64{
			32<<20 + 1280<<10,
			32<<20 + 1024<<10,
			32<<20 + 768<<10,
			32<<20 + 512<<10,
			32<<20 + 256<<10,
			32 << 20,
		}

		const readSize = int64(256 * 1024)
		errs := make([]error, len(offsets))
		var wg sync.WaitGroup
		for i, off := range offsets {
			if i > 0 {
				time.Sleep(20 * time.Millisecond)
			}
			wg.Add(1)
			go func(idx int, offset int64) {
				defer wg.Done()
				buf, err := handle.ReadRange(ctx, offset, readSize)
				if err != nil {
					errs[idx] = fmt.Errorf("read at off=%d failed: %w", offset, err)
					return
				}
				if badOff, ok := media.VerifyRange(buf, offset); !ok {
					errs[idx] = fmt.Errorf("verify at off=%d failed at byte %d", offset, badOff)
					return
				}
			}(i, off)
		}
		wg.Wait()

		for _, err := range errs {
			if err != nil {
				t.Fatalf("%v", err)
			}
		}

		stopAndWaitZeroLeak(t, env, media.Hash, handle)
	})
}

func TestE2E_USMA_ColdStartLargePiece(t *testing.T) {
	t.Parallel()
	// ParallelProbeNoWebhook verifies that a cold start without webhook (TierProbe)
	// on a large-piece torrent (16 MB pieces) opens >= 2 pieces in parallel and deduplicates parallel FUSE reads.
	t.Run("ParallelProbeNoWebhook", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			media := e2e.NewMedia("cold_large_probe", 128*1024*1024, 16*1024*1024)
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB: 256,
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

			// Parallel FUSE cold-start reads without media.play webhook (TierProbe).
			offsets := []int64{0, 128 << 10, 1 << 20, 2 << 20, 3 << 20}
			const readLen = int64(128 * 1024)
			errs := make([]error, len(offsets))
			var wg sync.WaitGroup
			for i, off := range offsets {
				wg.Add(1)
				go func(idx int, offset int64) {
					defer wg.Done()
					buf, err := handle.ReadRange(ctx, offset, readLen)
					if err != nil {
						errs[idx] = fmt.Errorf("read at off=%d failed: %w", offset, err)
						return
					}
					if badOff, ok := media.VerifyRange(buf, offset); !ok {
						errs[idx] = fmt.Errorf("verify at off=%d failed at %d", offset, badOff)
						return
					}
				}(i, off)
			}
			wg.Wait()
			for _, err := range errs {
				if err != nil {
					t.Fatalf("%v", err)
				}
			}

			// Wait briefly for bounded readahead window across pieces 0 and 1 to schedule requests.
			time.Sleep(150 * time.Millisecond)

			if req0 := seeder.PieceRequestCount(0); req0 == 0 {
				t.Fatalf("expected requests for piece 0 on cold start, got 0")
			}
			if req1 := seeder.PieceRequestCount(1); req1 == 0 {
				t.Fatalf("expected >= 2 pieces active on 16MB cold start (piece 1 requested), got 0")
			}

			if err := handle.Close(); err != nil {
				t.Fatalf("handle.Close failed: %v", err)
			}
			waitForZeroLeak(t, env, media.Hash)
		})
	})

	// MovieSwitchDuringGrace verifies that when switching from Movie A
	// (still holding its L2 StreamReader in 2m grace) to Movie B (16 MB pieces, cold start without webhook),
	// Movie B still activates >= 2 pieces while global L2 budget remains respected.
	t.Run("MovieSwitchDuringGrace", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			mediaA := e2e.NewMedia("switch_movie_a", 128*1024*1024, 8*1024*1024)
			mediaB := e2e.NewMedia("switch_movie_b", 128*1024*1024, 16*1024*1024)
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB: 256,
				DisableWarmup: true,
			})
			defer env.Close()

			seederA := env.Swarm().SpawnPeer(e2e.PeerOptions{Media: []*e2e.Media{mediaA}})
			seederB := env.Swarm().SpawnPeer(e2e.PeerOptions{Media: []*e2e.Media{mediaB}})
			_ = seederA
			env.RegisterMedia(mediaA)
			env.RegisterMedia(mediaB)

			ctx := context.Background()

			// 1. Start Movie A with media.play (StreamReader active), read 4MB, then close handle -> enters 2m grace.
			handleA := mustOpen(t, ctx, env, mediaA)
			sendPlay(t, env, handleA.Path())
			mustRead(t, ctx, handleA, mediaA, 0, 4*1024*1024)
			if err := handleA.Close(); err != nil {
				t.Fatalf("handleA.Close failed: %v", err)
			}

			// 2. While Movie A is in 2m grace with active StreamReader, cold-start Movie B (TierProbe, 16MB pieces).
			handleB := mustOpen(t, ctx, env, mediaB)
			defer handleB.Close()

			mustRead(t, ctx, handleB, mediaB, 0, 4*1024*1024)

			time.Sleep(150 * time.Millisecond)

			if req0 := seederB.PieceRequestCount(0); req0 == 0 {
				t.Fatalf("expected piece 0 requested for cold-starting mediaB, got 0")
			}
			if req1 := seederB.PieceRequestCount(1); req1 == 0 {
				t.Fatalf("expected >= 2 pieces active on cold-starting mediaB during mediaA grace, got piece 1 req=0")
			}

			snap := env.Snapshot("")
			if allowed := env.L2BudgetBytes() + 16*1024*1024; snap.L2FilledBytes > allowed {
				t.Errorf("L2FilledBytes (%d) exceeded allowed budget (%d)", snap.L2FilledBytes, allowed)
			}

			if err := handleB.Close(); err != nil {
				t.Fatalf("handleB.Close failed: %v", err)
			}
			sendStop(t, env, handleA.Path())

			waitForZeroLeak(t, env, mediaA.Hash)
			waitForZeroLeak(t, env, mediaB.Hash)
		})
	})
}

func TestE2E_USMA_PauseAtLeadLimitAndLinearResumeNoBackwardReanchor(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const (
			fileSize  = int64(224 * 1024 * 1024)
			pieceLen  = int64(4 * 1024 * 1024)
			l1Budget  = int64(160 * 1024 * 1024) // TotalMemoryMB=256 -> FuseBudgetMB=160MB
			pauseAt   = int64(32 * 1024 * 1024)
			stepBytes = int64(4 * 1024 * 1024)
		)
		media := e2e.NewMedia("pause_lead_no_hole", fileSize, pieceLen)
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
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		sendPlay(t, env, handle.Path())

		// Advance playhead so both rewind and forward L1 windows are populated.
		mustReadSeq(t, ctx, handle, media, 0, pauseAt, stepBytes, 0)

		sendPause(t, env, handle.Path())
		waitUntil(t, 60*time.Second, 100*time.Millisecond, func() bool {
			return env.Snapshot(media.Hash).BackpressureActive
		}, func() string {
			snap := env.Snapshot(media.Hash)
			return fmt.Sprintf("expected BackpressureActive while paused, got BP=%v L1=%dMB pump=%dMB",
				snap.BackpressureActive, snap.L1UsedBytes>>20, snap.PumpOffset>>20)
		})

		snapPaused := env.Snapshot(media.Hash)
		if snapPaused.L1UsedBytes > l1Budget {
			t.Fatalf("L1UsedBytes while paused (%dMB) exceeded FuseBudgetMB (%dMB)", snapPaused.L1UsedBytes>>20, l1Budget>>20)
		}
		bwdBefore := snapPaused.ReanchorBackward

		sendResume(t, env, handle.Path())
		mustReadSeq(t, ctx, handle, media, pauseAt, fileSize, stepBytes, 100*time.Millisecond)

		snapAfter := env.Snapshot(media.Hash)
		if snapAfter.ReanchorBackward != bwdBefore {
			t.Fatalf("unexpected backward re-anchor during linear resume: before=%d after=%d", bwdBefore, snapAfter.ReanchorBackward)
		}

		stopAndWaitZeroLeak(t, env, media.Hash, handle)
	})
}
