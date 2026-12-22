package e2e_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"strata/test/e2e"
)

func TestE2E_Cache_TailProofGate(t *testing.T) {
	t.Parallel()
	t.Run("UnverifiedBlocked", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			trueVal := true
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB:  256,
				ResponsiveMode: &trueVal,
			})
			defer env.Close()

			media := e2e.NewMedia("tail_gate_unverified", 64*1024*1024, 2*1024*1024)
			env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media: []*e2e.Media{media},
			})
			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			// Read tail [48MB..62MB)
			mustRead(t, ctx, handle, media, 48*1024*1024, 14*1024*1024)

			// Switch env.SetResponsiveMode(false)
			env.SetResponsiveMode(false)

			// Finish reading [62MB..64MB)
			mustRead(t, ctx, handle, media, 62*1024*1024, 2*1024*1024)

			// Check via os.Stat in env.WarmupDir(), that file <hash>-1.warmup-tail.cov does NOT exist (os.IsNotExist)
			covPath := filepath.Join(env.WarmupDir(), fmt.Sprintf("%s-1.warmup-tail.cov", media.Hash))
			if _, err := os.Stat(covPath); !os.IsNotExist(err) {
				t.Fatalf("expected proof %s to NOT exist, got err=%v", covPath, err)
			}

			if err := handle.Close(); err != nil {
				t.Fatalf("handle.Close failed: %v", err)
			}
			waitForZeroLeak(t, env, media.Hash)
		})
	})

	t.Run("VerifiedIdempotent", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			falseVal := false
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB:  256,
				ResponsiveMode: &falseVal,
			})
			defer env.Close()

			media := e2e.NewMedia("tail_gate_verified", 64*1024*1024, 2*1024*1024)
			env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media: []*e2e.Media{media},
			})
			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			// Read entire tail [48MB..64MB)
			tailOff := int64(48 * 1024 * 1024)
			tailLen := int64(16 * 1024 * 1024)
			mustRead(t, ctx, handle, media, tailOff, tailLen)

			// Check in env.WarmupDir(), that both files exist:
			// <hash>-1.warmup-tail (size 16*1024*1024) and <hash>-1.warmup-tail.cov (Size > 0)
			tailPath := filepath.Join(env.WarmupDir(), fmt.Sprintf("%s-1.warmup-tail", media.Hash))
			covPath := filepath.Join(env.WarmupDir(), fmt.Sprintf("%s-1.warmup-tail.cov", media.Hash))

			tailInfo, err := os.Stat(tailPath)
			if err != nil {
				t.Fatalf("expected tail %s to exist: %v", tailPath, err)
			}
			if tailInfo.Size() != 16*1024*1024 {
				t.Fatalf("expected tail size == 16MB, got %d", tailInfo.Size())
			}

			covInfo, err := os.Stat(covPath)
			if err != nil {
				t.Fatalf("expected cov proof %s to exist: %v", covPath, err)
			}
			if covInfo.Size() == 0 {
				t.Fatalf("expected cov proof size > 0, got %d", covInfo.Size())
			}

			// Record their ModTime, re-read tail -> ModTime not changed
			tailModTime := tailInfo.ModTime()
			covModTime := covInfo.ModTime()

			mustRead(t, ctx, handle, media, tailOff, tailLen)

			tailInfo2, err := os.Stat(tailPath)
			if err != nil {
				t.Fatalf("stat tail after re-read failed: %v", err)
			}
			covInfo2, err := os.Stat(covPath)
			if err != nil {
				t.Fatalf("stat cov after re-read failed: %v", err)
			}

			if !tailInfo2.ModTime().Equal(tailModTime) {
				t.Fatalf("expected tail ModTime unchanged, was %v, now %v", tailModTime, tailInfo2.ModTime())
			}
			if !covInfo2.ModTime().Equal(covModTime) {
				t.Fatalf("expected cov ModTime unchanged, was %v, now %v", covModTime, covInfo2.ModTime())
			}

			if err := handle.Close(); err != nil {
				t.Fatalf("handle.Close failed: %v", err)
			}
			waitForZeroLeak(t, env, media.Hash)
		})
	})

	t.Run("StaleOverwritten", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			warmupDir := t.TempDir()
			media := e2e.NewMedia("stale_tail_overwrite", 64*1024*1024, 2*1024*1024)

			// Pre-record garbage file <hash>-1.warmup-tail (16 MB zeroes, without .cov)
			staleTailPath := filepath.Join(warmupDir, fmt.Sprintf("%s-1.warmup-tail", media.Hash))
			garbage := make([]byte, 16*1024*1024)
			if err := os.WriteFile(staleTailPath, garbage, 0644); err != nil {
				t.Fatalf("failed to write stale tail file: %v", err)
			}

			falseVal := false
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB:  256,
				WarmupDir:      warmupDir,
				ResponsiveMode: &falseVal,
			})
			defer env.Close()

			env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media: []*e2e.Media{media},
			})
			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			// Read tail [48MB..64MB) -> VerifyRange passes (garbage from disk not returned!)
			tailOff := int64(48 * 1024 * 1024)
			tailLen := int64(16 * 1024 * 1024)
			mustRead(t, ctx, handle, media, tailOff, tailLen)

			// Check disk: .cov appeared and <hash>-1.warmup-tail overwritten with valid media bytes
			covPath := filepath.Join(warmupDir, fmt.Sprintf("%s-1.warmup-tail.cov", media.Hash))
			covInfo, err := os.Stat(covPath)
			if err != nil {
				t.Fatalf("expected .cov to exist: %v", err)
			}
			if covInfo.Size() == 0 {
				t.Fatalf("expected .cov size > 0")
			}

			tailBytes, err := os.ReadFile(staleTailPath)
			if err != nil {
				t.Fatalf("reading tail file failed: %v", err)
			}
			if int64(len(tailBytes)) != 16*1024*1024 {
				t.Fatalf("expected tail file size 16MB, got %d", len(tailBytes))
			}

			// Verify first 4 KiB and last 4 KiB
			if badOff, ok := media.VerifyRange(tailBytes[:4096], tailOff); !ok {
				t.Fatalf("first 4 KiB of tail file corrupted at %d", badOff)
			}
			last4KOff := int64(len(tailBytes) - 4096)
			if badOff, ok := media.VerifyRange(tailBytes[last4KOff:], tailOff+last4KOff); !ok {
				t.Fatalf("last 4 KiB of tail file corrupted at %d", badOff)
			}

			if err := handle.Close(); err != nil {
				t.Fatalf("handle.Close failed: %v", err)
			}
			waitForZeroLeak(t, env, media.Hash)
		})
	})
}

func TestE2E_Cache_PrematureEOFResilience(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		media := e2e.NewMedia("premature_eof_resil", 64*1024*1024, 2*1024*1024)
		env := e2e.NewEnv(t, e2e.Config{TotalMemoryMB: 256})
		defer env.Close()

		peerFlaky := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{media},
		})
		peerFlaky.SetPiecePrematureEOF(2, 2, 64*1024)

		peerGood := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{media},
		})
		_ = peerGood

		env.RegisterMedia(media)

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		// Read 0..16 MB sequentially -> 0 errors, VerifyRange passes
		mustReadSeq(t, ctx, handle, media, 0, 16*1024*1024, 1024*1024, 0)

		if err := handle.Close(); err != nil {
			t.Fatalf("handle.Close failed: %v", err)
		}
		waitForZeroLeak(t, env, media.Hash)
	})
}

func TestE2E_Cache_AbandonedPartialPieceRecovery(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		media := e2e.NewMedia("abandoned_partial_piece", 128*1024*1024, 2*1024*1024)
		trueVal := true
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB:  256,
			ResponsiveMode: &trueVal,
		})
		defer env.Close()

		_ = env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media:       []*e2e.Media{media},
			PieceFilter: func(i int) bool { return i != 34 },
		})

		peerPartial := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media:     []*e2e.Media{media},
			Untrusted: true,
		})
		peerPartial.SetPiecePrematureEOF(34, 1, 32*1024)

		env.RegisterMedia(media)

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		// Attempt to read piece 34 (68 MB) with short context timeout (2 * time.Second), leaving incomplete piece in L2
		piece34Off := int64(34 * 2 * 1024 * 1024)
		pieceLen := int64(2 * 1024 * 1024)
		ctxShort, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, _ = handle.ReadRange(ctxShort, piece34Off, pieceLen)
		cancel()

		peerPartial.Close()

		// Read sequentially 84..108 MB
		mustReadSeq(t, ctx, handle, media, 84*1024*1024, 108*1024*1024, 1024*1024, 0)

		// Wait 5 virtual seconds (> AbandonedPieceTTL = 3s)
		time.Sleep(5 * time.Second)

		env.SetResponsiveMode(false)

		recoveryPeer := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{media},
		})
		env.AnnouncePeers(media.Hash, recoveryPeer)

		mustRead(t, ctx, handle, media, piece34Off, pieceLen)

		snap := env.Snapshot(media.Hash)
		if snap.BannedCount != 0 {
			t.Fatalf("expected BannedCount == 0, got %d", snap.BannedCount)
		}

		if err := handle.Close(); err != nil {
			t.Fatalf("handle.Close failed: %v", err)
		}
		waitForZeroLeak(t, env, media.Hash)
	})
}

func TestE2E_Cache_WarmStoreHeadToRAMSeamNoBackwardReanchor(t *testing.T) {
	t.Parallel()
	warmupDir := t.TempDir()
	media := e2e.NewMedia("warm_head_ram_seam", 192*1024*1024, 2*1024*1024)

	// Phase 1: Populate the full 64 MiB SSD warmup head and shut down cleanly.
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

	// Phase 2: Fresh env with cold L1 RAM and warm 64 MiB SSD head; verify reads crossing 64 MiB stitch without re-anchor.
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
		h2 := mustOpen(t, ctx, env2, media)
		defer h2.Close()

		sendPlay(t, env2, h2.Path())
		mustRead(t, ctx, h2, media, 0, 256*1024)

		waitUntil(t, 40*time.Second, 100*time.Millisecond, func() bool {
			snap := env2.Snapshot(media.Hash)
			return snap.ActivePumps == 1 && snap.PumpOffset >= 96*1024*1024
		}, func() string {
			snap := env2.Snapshot(media.Hash)
			return fmt.Sprintf("expected pump >= 96MB after SSD head skip, got ActivePumps=%d PumpOffset=%dMB",
				snap.ActivePumps, snap.PumpOffset>>20)
		})

		snapBefore := env2.Snapshot(media.Hash)
		piece31ReqsBefore := seeder.PieceRequestCount(31) // covers [62 MiB, 64 MiB)

		// Read across the 64 MiB WarmStore/RAM boundary.
		mustRead(t, ctx, h2, media, 64*1024*1024-4096, 8192)
		mustRead(t, ctx, h2, media, 64*1024*1024-64*1024, 128*1024)

		snapAfter := env2.Snapshot(media.Hash)
		piece31ReqsAfter := seeder.PieceRequestCount(31)

		if piece31ReqsAfter != piece31ReqsBefore {
			t.Fatalf("expected 0 network re-fetches for piece 31 across 64MB seam, got %d -> %d",
				piece31ReqsBefore, piece31ReqsAfter)
		}
		if snapAfter.ReanchorBackward != snapBefore.ReanchorBackward {
			t.Fatalf("unexpected backward re-anchor across 64MB seam: before=%d after=%d",
				snapBefore.ReanchorBackward, snapAfter.ReanchorBackward)
		}
		if snapAfter.PumpOffset < snapBefore.PumpOffset {
			t.Fatalf("pump rolled back across 64MB seam: before=%dMB after=%dMB",
				snapBefore.PumpOffset>>20, snapAfter.PumpOffset>>20)
		}

		stopAndWaitZeroLeak(t, env2, media.Hash, h2)
	})
}
