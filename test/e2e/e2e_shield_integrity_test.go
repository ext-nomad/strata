package e2e_test

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"strata/test/e2e"
)

func TestE2E_Shield_SoleDirtierBanAndCacheRecovery(t *testing.T) {
	t.Parallel()
	t.Run("StrictMode", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			media := e2e.NewMedia("corrupted_sole_dirtier", 64*1024*1024, 2*1024*1024)
			falseVal := false
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB:  256,
				ResponsiveMode: &falseVal,
			})
			defer env.Close()

			goodPeer := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media: []*e2e.Media{media},
			})
			goodPeer.SetPieceDrop(0)

			badPeer := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:     []*e2e.Media{media},
				Untrusted: true,
			})
			badPeer.SetPieceCorrupted(0, 1)

			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			type readResult struct {
				buf []byte
				err error
			}
			resCh := make(chan readResult, 1)
			go func() {
				buf, err := handle.ReadRange(ctx, 0, 2*1024*1024)
				resCh <- readResult{buf: buf, err: err}
			}()

			// Wait for BannedCount to increase (>= 1)
			waitUntil(t, 5*time.Second, 50*time.Millisecond, func() bool {
				return env.Snapshot(media.Hash).BannedCount >= 1
			}, func() string {
				return fmt.Sprintf("expected BannedCount >= 1, got %d", env.Snapshot(media.Hash).BannedCount)
			})

			goodPeer.ClearAllFaults()
			env.AnnouncePeers(media.Hash, goodPeer)

			res := <-resCh
			buf := res.buf
			if res.err != nil || len(buf) != 2*1024*1024 {
				mustRead(t, ctx, handle, media, 0, 2*1024*1024)
			} else if badOff, ok := media.VerifyRange(buf, 0); !ok {
				t.Fatalf("verify piece 0 failed at %d", badOff)
			}

			if err := handle.Close(); err != nil {
				t.Fatalf("handle.Close failed: %v", err)
			}
			waitForZeroLeak(t, env, media.Hash)
		})
	})

	t.Run("FastModeInvalidation", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			media := e2e.NewMedia("sha1_corruption_recov", 64*1024*1024, 2*1024*1024)
			trueVal := true
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB:  256,
				ResponsiveMode: &trueVal,
			})
			defer env.Close()

			goodPeer := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media: []*e2e.Media{media},
			})
			goodPeer.SetPieceDrop(0)

			badPeer := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:     []*e2e.Media{media},
				Untrusted: true,
			})
			badPeer.SetPieceCorrupted(0, 1)

			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			type readResult struct {
				buf []byte
				err error
			}
			resCh := make(chan readResult, 1)
			go func() {
				buf, err := handle.ReadRange(ctx, 0, 128*1024)
				resCh <- readResult{buf: buf, err: err}
			}()

			// Wait for env.Snapshot(media.Hash).BannedCount >= 1 in virtual time
			waitUntil(t, 5*time.Second, 50*time.Millisecond, func() bool {
				return env.Snapshot(media.Hash).BannedCount >= 1
			}, func() string {
				return fmt.Sprintf("expected BannedCount >= 1, got %d", env.Snapshot(media.Hash).BannedCount)
			})

			<-resCh

			// Clear faults on goodPeer
			goodPeer.ClearAllFaults()
			env.AnnouncePeers(media.Hash, goodPeer)
			env.SetResponsiveMode(false)

			time.Sleep(500 * time.Millisecond)

			mustRead(t, ctx, handle, media, 0, 2*1024*1024)
			if goodPeer.PieceRequestCount(0) <= 0 {
				t.Fatalf("expected goodPeer.PieceRequestCount(0) > 0, got %d", goodPeer.PieceRequestCount(0))
			}

			if err := handle.Close(); err != nil {
				t.Fatalf("handle.Close failed: %v", err)
			}
			waitForZeroLeak(t, env, media.Hash)
		})
	})
}

func TestE2E_Shield_LargePieceMultiDirtierPoisonerBan(t *testing.T) {
	t.Parallel()
	const pieceLen = 8 * 1024 * 1024
	const fileSize = 48 * 1024 * 1024 // 6 pieces of 8 MB (512 chunks each)
	const poisonerIP = "10.10.4.10"
	dbPath := filepath.Join(t.TempDir(), "state.db")
	media := e2e.NewMedia("large_piece_multi_dirtier_poisoner", fileSize, pieceLen)

	t.Run("Run1_DetectBanPersistAndFullIntegrity", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			trueVal := true
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB:  256,
				ResponsiveMode: &trueVal,
				DisableWarmup:  true,
				UntrustedSwarm: true,
				StateDBPath:    dbPath,
			})
			defer env.Close()

			for i := 1; i <= 3; i++ {
				env.Swarm().SpawnPeer(e2e.PeerOptions{
					IP:                    fmt.Sprintf("10.10.4.%d", i+1),
					Media:                 []*e2e.Media{media},
					UploadRateBytesPerSec: 4 * 1024 * 1024,
				})
			}

			poisoner := env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:                    poisonerIP,
				Media:                 []*e2e.Media{media},
				UploadRateBytesPerSec: 8 * 1024 * 1024,
			})
			for idx := 0; idx < media.TorrentPieceCount(); idx++ {
				poisoner.SetPieceCorrupted(idx, -1)
			}

			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			sendPlay(t, env, handle.Path())

			if _, err := handle.ReadRange(ctx, 0, pieceLen); err != nil {
				t.Fatalf("initial read piece 0 failed: %v", err)
			}

			// Wait until the poisoner is banned AND persisted to SQLite peer_bans.
			for i := 0; i < 300; i++ {
				snap := env.Snapshot(media.Hash)
				if snap.BannedCount >= 1 && slices.Contains(env.PersistedBans(), poisonerIP) {
					break
				}
				time.Sleep(100 * time.Millisecond)
			}

			snap := env.Snapshot(media.Hash)
			persisted := env.PersistedBans()
			if snap.BannedCount != 1 {
				t.Fatalf("expected exactly 1 banned peer (poisoner only), got BannedCount=%d (ActivePeers=%d)",
					snap.BannedCount, snap.ActivePeers)
			}
			if !slices.Contains(persisted, poisonerIP) {
				t.Fatalf("expected poisoner %s in SQLite peer_bans, got %v", poisonerIP, persisted)
			}
			if snap.ActivePeers < 3 {
				t.Fatalf("expected all 3 honest peers to remain active, got ActivePeers=%d", snap.ActivePeers)
			}

			// Entire file (including piece 0 and piece 1 after STRICT escalation/purge) must be 100% intact.
			mustReadSeq(t, ctx, handle, media, 0, fileSize, pieceLen, 0)

			if env.Snapshot(media.Hash).BannedCount != 1 {
				t.Fatalf("expected BannedCount to stay 1 (zero false bans), got %d", env.Snapshot(media.Hash).BannedCount)
			}

			stopAndWaitZeroLeak(t, env, media.Hash, handle)
		})
	})

	t.Run("Run2_PersistedBanBlocksPoisonerAcrossRestart", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			trueVal := true
			// NewEnv creates a fresh torrent.Client with empty in-memory bans; the ban must be restored solely from SQLite.
			env2 := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB:  256,
				ResponsiveMode: &trueVal,
				DisableWarmup:  true,
				UntrustedSwarm: true,
				StateDBPath:    dbPath,
			})
			defer env2.Close()

			initSnap := env2.Snapshot(media.Hash)
			initPersisted := env2.PersistedBans()
			if initSnap.BannedCount != 1 || !slices.Contains(initPersisted, poisonerIP) {
				t.Fatalf("expected persisted ban for %s loaded on startup, got BannedCount=%d PersistedBans=%v",
					poisonerIP, initSnap.BannedCount, initPersisted)
			}

			for i := 1; i <= 3; i++ {
				env2.Swarm().SpawnPeer(e2e.PeerOptions{
					IP:                    fmt.Sprintf("10.10.4.%d", i+1),
					Media:                 []*e2e.Media{media},
					UploadRateBytesPerSec: 4 * 1024 * 1024,
				})
			}

			poisoner := env2.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:                    poisonerIP,
				Media:                 []*e2e.Media{media},
				UploadRateBytesPerSec: 8 * 1024 * 1024,
			})
			for idx := 0; idx < media.TorrentPieceCount(); idx++ {
				poisoner.SetPieceCorrupted(idx, -1)
			}

			env2.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env2, media)
			defer handle.Close()

			sendPlay(t, env2, handle.Path())
			mustReadSeq(t, ctx, handle, media, 0, fileSize, pieceLen, 0)

			for idx := 0; idx < media.PieceCount(); idx++ {
				if reqs := poisoner.PieceRequestCount(idx); reqs != 0 {
					t.Fatalf("expected persisted-banned poisoner to receive 0 requests for piece %d, got %d", idx, reqs)
				}
			}
			finalSnap := env2.Snapshot(media.Hash)
			if !finalSnap.ResponsiveActive {
				t.Fatalf("expected FAST mode preserved when poisoner is pre-banned from DB")
			}
			if finalSnap.BannedCount != 1 {
				t.Fatalf("expected BannedCount == 1, got %d", finalSnap.BannedCount)
			}

			stopAndWaitZeroLeak(t, env2, media.Hash, handle)
		})
	})
}

func TestE2E_Shield_HoldsUnderPauseAndBackpressure(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const pieceLen = 8 * 1024 * 1024
		const fileSize = 192 * 1024 * 1024 // 24 pieces of 8 MB
		// For TotalMemoryMB=256 (FuseBudgetMB=160MB, RewindWindow=40MB, slack=32MB, leadLimit=88MB) -> SwarmBackpressure trips at 80MB (pieces 0..9).
		const cutoffPiece = 10
		const firstBadPiece = 8 // pieces 8 and 9 (64..80MB)

		media := e2e.NewMedia("shield_holds_under_bp", fileSize, pieceLen)
		trueVal := true
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB:  256,
			ResponsiveMode: &trueVal,
			DisableWarmup:  true,
			UntrustedSwarm: true,
		})
		defer env.Close()

		onlyBeforeBP := func(i int) bool { return i < cutoffPiece }
		for i := 1; i <= 3; i++ {
			env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:                    fmt.Sprintf("10.10.5.%d", i+1),
				Media:                 []*e2e.Media{media},
				UploadRateBytesPerSec: 4 * 1024 * 1024,
				PieceFilter:           onlyBeforeBP,
			})
		}

		poisoner := env.Swarm().SpawnPeer(e2e.PeerOptions{
			IP:                    "10.10.5.10",
			Media:                 []*e2e.Media{media},
			UploadRateBytesPerSec: 8 * 1024 * 1024,
			PieceFilter:           onlyBeforeBP,
		})
		poisoner.SetPieceCorrupted(firstBadPiece, -1)
		poisoner.SetPieceCorrupted(firstBadPiece+1, -1)

		env.RegisterMedia(media)

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		sendPlay(t, env, handle.Path())

		// Read initial 256 KiB and immediately pause so the pump fills [0..80MB),
		// hits corruption on pieces 8-9, activates STRICT, bans poisoner, and stops at SwarmBackpressure
		// with at most 2 verified pieces (< minCleanVerifiedPieces=4).
		if _, err := handle.ReadRange(ctx, 0, 256*1024); err != nil {
			t.Fatalf("initial read failed: %v", err)
		}
		sendPause(t, env, handle.Path())

		waitUntil(t, 40*time.Second, 100*time.Millisecond, func() bool {
			snap := env.Snapshot(media.Hash)
			return !snap.ResponsiveActive && snap.BackpressureActive && snap.BannedCount >= 1
		}, func() string {
			snap := env.Snapshot(media.Hash)
			return fmt.Sprintf("expected STRICT + BackpressureActive + BannedCount>=1, got Responsive=%v BP=%v Banned=%d PumpOff=%dMB",
				snap.ResponsiveActive, snap.BackpressureActive, snap.BannedCount, snap.PumpOffset>>20)
		})

		// Hold under pause + backpressure for 45 virtual seconds (>30s clean window).
		// Without >=4 verified pieces, the shield MUST NOT drop back to FAST.
		time.Sleep(45 * time.Second)

		snapAfterPause := env.Snapshot(media.Hash)
		if !snapAfterPause.BackpressureActive {
			t.Fatalf("expected BackpressureActive to stay true during pause")
		}
		if snapAfterPause.ResponsiveActive {
			t.Fatalf("shield dropped to FAST mode during pause/backpressure without verified pieces")
		}

		// Introduce full seeders for pieces >= 16 and resume playback so >=4 new pieces verify cleanly.
		fullPeers := make([]*e2e.Peer, 0, 2)
		for i := 1; i <= 2; i++ {
			fullPeers = append(fullPeers, env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:                    fmt.Sprintf("10.10.5.%d", 20+i),
				Media:                 []*e2e.Media{media},
				UploadRateBytesPerSec: 6 * 1024 * 1024,
			}))
		}
		env.AnnouncePeers(media.Hash, fullPeers...)

		sendResume(t, env, handle.Path())

		// Read through piece 19 (0..160MB): verifies pieces 16, 17, 18, 19 cleanly.
		mustReadSeq(t, ctx, handle, media, 0, int64(cutoffPiece+4)*pieceLen, pieceLen, 0)

		// Wait up to 35s clean after verified pieces -> shield must restore FAST mode.
		waitUntil(t, 35*time.Second, 100*time.Millisecond, func() bool {
			return env.Snapshot(media.Hash).ResponsiveActive
		}, func() string {
			return "expected AdaptiveShield to restore FAST mode after >=4 verified pieces and 30s clean"
		})

		stopAndWaitZeroLeak(t, env, media.Hash, handle)
	})
}

func TestE2E_Shield_StrictModeIntegrityAndBoundedLead(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const pieceLen = 8 * 1024 * 1024
		const fileSize = 160 * 1024 * 1024 // 20 pieces of 8 MB
		media := e2e.NewMedia("strict_integrity_bounded_lead", fileSize, pieceLen)
		trueVal := true
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB:  256,
			ResponsiveMode: &trueVal,
			DisableWarmup:  true,
			UntrustedSwarm: true,
		})
		defer env.Close()

		honest := make([]*e2e.Peer, 0, 2)
		for i := 1; i <= 2; i++ {
			p := env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:                    fmt.Sprintf("10.10.6.%d", i+1),
				Media:                 []*e2e.Media{media},
				UploadRateBytesPerSec: 4 * 1024 * 1024,
			})
			// Hold piece 0 on honest peers initially so both poisoners trigger repeated multi-dirtier failures on piece 0.
			p.SetPieceStall(0, true)
			honest = append(honest, p)
		}

		poisoner1 := env.Swarm().SpawnPeer(e2e.PeerOptions{
			IP:                    "10.10.6.10",
			Media:                 []*e2e.Media{media},
			UploadRateBytesPerSec: 8 * 1024 * 1024,
		})
		poisoner2 := env.Swarm().SpawnPeer(e2e.PeerOptions{
			IP:                    "10.10.6.11",
			Media:                 []*e2e.Media{media},
			UploadRateBytesPerSec: 8 * 1024 * 1024,
		})
		for idx := 0; idx < 4; idx++ {
			poisoner1.SetPieceCorrupted(idx, -1)
			poisoner2.SetPieceCorrupted(idx, -1)
		}

		env.RegisterMedia(media)

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		sendPlay(t, env, handle.Path())

		// Start reading piece 0 asynchronously while piece 0 is failing SHA-1.
		readDone := make(chan error, 1)
		go func() {
			_, err := handle.ReadRange(ctx, 0, pieceLen)
			readDone <- err
		}()

		// Monitor pump offset and backpressure while poisoners corrupt piece 0 and get evicted.
		var sawStrict bool
		var maxPumpOff int64
		for i := 0; i < 300; i++ {
			snap := env.Snapshot(media.Hash)
			if !snap.ResponsiveActive {
				sawStrict = true
			}
			if snap.PumpOffset > maxPumpOff {
				maxPumpOff = snap.PumpOffset
			}
			if snap.BackpressureActive {
				t.Fatalf("false SwarmBackpressure engaged while piece 0 was corrupted (PumpOff=%dMB, PlayerOff=%dMB)",
					snap.PumpOffset>>20, snap.PlayerOffset>>20)
			}
			if sawStrict && snap.PumpOffset > 16*1024*1024 {
				t.Fatalf("pump ran ahead past corrupted chunk 0 in STRICT mode: PumpOff=%dMB", snap.PumpOffset>>20)
			}
			if snap.BannedCount >= 2 {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if !sawStrict {
			t.Fatalf("expected STRICT mode to activate during repeated piece 0 corruption")
		}
		if env.Snapshot(media.Hash).BannedCount < 2 {
			t.Fatalf("expected both poisoners banned, got BannedCount=%d", env.Snapshot(media.Hash).BannedCount)
		}

		// Unblock honest peers on piece 0.
		for _, p := range honest {
			p.ClearAllFaults()
		}

		if err := <-readDone; err != nil {
			t.Fatalf("initial read piece 0 failed after honest peers unblocked: %v", err)
		}

		// Spawn a 3rd poisoner while STRICT mode is ALREADY active and corrupt piece 4 (32..40MB).
		latePoisoner := env.Swarm().SpawnPeer(e2e.PeerOptions{
			IP:                    "10.10.6.12",
			Media:                 []*e2e.Media{media},
			UploadRateBytesPerSec: 8 * 1024 * 1024,
		})
		latePoisoner.SetPieceCorrupted(4, -1)
		latePoisoner.SetPieceCorrupted(5, -1)
		env.AnnouncePeers(media.Hash, latePoisoner)

		if env.Snapshot(media.Hash).ResponsiveActive {
			t.Fatalf("expected STRICT mode to remain active before reading pieces 4-5")
		}

		// Read pieces 0..5 (0..48MB): under STRICT mode, EVERY single read (including first read of piece 4 & 5
		// under active poisoning) must return 100% valid data — zero dirty bytes delivered to player or L1.
		for off := int64(0); off < 6*pieceLen; off += pieceLen {
			buf, err := handle.ReadRange(ctx, off, pieceLen)
			if err != nil {
				t.Fatalf("STRICT read at %dMB failed: %v", off>>20, err)
			}
			if badOff, ok := media.VerifyRange(buf, off); !ok {
				t.Fatalf("dirty data delivered to player in STRICT mode at %dMB (bad offset %d)", off>>20, badOff)
			}
		}

		// Late poisoner must also be banned, leaving both honest peers untouched.
		waitUntil(t, 10*time.Second, 100*time.Millisecond, func() bool {
			return env.Snapshot(media.Hash).BannedCount >= 3
		}, func() string {
			snap := env.Snapshot(media.Hash)
			return fmt.Sprintf("expected exactly 3 banned peers (all poisoners), got %d (ActivePeers=%d)",
				snap.BannedCount, snap.ActivePeers)
		})
		finalSnap := env.Snapshot(media.Hash)
		if finalSnap.BannedCount != 3 {
			t.Fatalf("expected exactly 3 banned peers (all poisoners), got %d (ActivePeers=%d)",
				finalSnap.BannedCount, finalSnap.ActivePeers)
		}
		if finalSnap.ActivePeers < 2 {
			t.Fatalf("expected both honest peers to remain active, got %d", finalSnap.ActivePeers)
		}

		stopAndWaitZeroLeak(t, env, media.Hash, handle)
	})
}

func TestE2E_Shield_PerTorrentIsolation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const pieceLen = 4 * 1024 * 1024
		const fileSize = 48 * 1024 * 1024
		mediaA := e2e.NewMedia("shield_iso_a", fileSize, pieceLen)
		mediaB := e2e.NewMedia("shield_iso_b", fileSize, pieceLen)
		trueVal := true
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB:  512,
			ResponsiveMode: &trueVal,
			DisableWarmup:  true,
			UntrustedSwarm: true,
		})
		defer env.Close()

		honestA := make([]*e2e.Peer, 0, 2)
		for _, ip := range []string{"10.10.7.2", "10.10.7.3"} {
			p := env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:                    ip,
				Media:                 []*e2e.Media{mediaA},
				UploadRateBytesPerSec: 4 * 1024 * 1024,
				PieceFilter:           func(i int) bool { return i < 2 },
			})
			p.SetPieceStall(0, true)
			honestA = append(honestA, p)
		}

		poisonerA := env.Swarm().SpawnPeer(e2e.PeerOptions{
			IP:                    "10.10.7.10",
			Media:                 []*e2e.Media{mediaA},
			UploadRateBytesPerSec: 8 * 1024 * 1024,
			PieceFilter:           func(i int) bool { return i < 2 },
		})
		poisonerA.SetPieceCorrupted(0, -1)
		poisonerA.SetPieceCorrupted(1, -1)

		for _, ip := range []string{"10.10.7.20", "10.10.7.21"} {
			env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:                    ip,
				Media:                 []*e2e.Media{mediaB},
				UploadRateBytesPerSec: 4 * 1024 * 1024,
			})
		}

		ctx := context.Background()
		handleB := mustOpen(t, ctx, env, mediaB)
		defer handleB.Close()

		handleA := mustOpen(t, ctx, env, mediaA)
		defer handleA.Close()

		sendPlay(t, env, handleB.Path())
		sendPlay(t, env, handleA.Path())

		mustRead(t, ctx, handleB, mediaB, 0, pieceLen)
		if !env.Snapshot(mediaB.Hash).ResponsiveActive {
			t.Fatalf("expected mediaB ResponsiveActive == true")
		}

		type readResult struct {
			buf []byte
			err error
		}
		resACh := make(chan readResult, 1)
		go func() {
			buf, err := handleA.ReadRange(ctx, 0, pieceLen)
			resACh <- readResult{buf: buf, err: err}
		}()

		waitUntil(t, 20*time.Second, 100*time.Millisecond, func() bool {
			snapA := env.Snapshot(mediaA.Hash)
			return !snapA.ResponsiveActive && snapA.BannedCount >= 1
		}, func() string {
			snapA := env.Snapshot(mediaA.Hash)
			return fmt.Sprintf("expected mediaA STRICT and BannedCount >= 1 within 20s, got ResponsiveActive=%v BannedCount=%d",
				snapA.ResponsiveActive, snapA.BannedCount)
		})

		// Isolation check #1: escalation on A must not affect B.
		if !env.Snapshot(mediaB.Hash).ResponsiveActive {
			t.Fatalf("expected mediaB ResponsiveActive == true after mediaA escalated to STRICT")
		}
		mustRead(t, ctx, handleB, mediaB, pieceLen, pieceLen)

		for _, p := range honestA {
			p.ClearAllFaults()
		}

		resA := <-resACh
		if resA.err != nil {
			t.Fatalf("read piece 0 from handleA failed: %v", resA.err)
		}

		mustRead(t, ctx, handleA, mediaA, 0, pieceLen)
		sendPause(t, env, handleA.Path())

		// Isolation check #2: STOP/reset on B must not reset A's shield.
		time.Sleep(65 * time.Second)
		if env.Snapshot(mediaA.Hash).ResponsiveActive {
			t.Fatalf("expected mediaA to stay in STRICT mode after 65s with < 4 verified pieces")
		}

		if err := handleB.Close(); err != nil {
			t.Fatalf("handleB.Close failed: %v", err)
		}
		sendStop(t, env, handleB.Path())

		time.Sleep(1 * time.Second)
		if env.Snapshot(mediaA.Hash).ResponsiveActive {
			t.Fatalf("expected mediaA shield to remain in STRICT mode after stopping mediaB")
		}

		if err := handleA.Close(); err != nil {
			t.Fatalf("handleA.Close failed: %v", err)
		}
		sendStop(t, env, handleA.Path())

		waitForZeroLeak(t, env, mediaB.Hash)
		waitForZeroLeak(t, env, mediaA.Hash)
	})
}
