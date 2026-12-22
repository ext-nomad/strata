package e2e_test

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"strata/test/e2e"
)

func TestE2E_Swarm_RequestStealing(t *testing.T) {
	t.Parallel()
	t.Run("AdaptiveGrace", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			media := e2e.NewMedia("req_stealing", 64*1024*1024, 2*1024*1024)
			env := e2e.NewEnv(t, e2e.Config{TotalMemoryMB: 256})
			defer env.Close()

			peerStall := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media: []*e2e.Media{media},
			})
			peerStall.SetPieceStall(1, true)

			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			before := env.Snapshot(media.Hash).RequestsStolen

			mustRead(t, ctx, handle, media, 0, 2*1024*1024)

			type readResult struct {
				buf []byte
				err error
			}
			resCh := make(chan readResult, 1)
			go func() {
				buf, err := handle.ReadRange(ctx, 2*1024*1024, 2*1024*1024)
				resCh <- readResult{buf: buf, err: err}
			}()

			time.Sleep(time.Second)

			peerGood := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media: []*e2e.Media{media},
			})
			env.AnnouncePeers(media.Hash, peerGood)

			res := <-resCh
			if res.err != nil {
				t.Fatalf("ReadRange piece 1 failed: %v", res.err)
			}
			if badOff, ok := media.VerifyRange(res.buf, 2*1024*1024); !ok {
				t.Fatalf("VerifyRange piece 1 failed at %d", badOff)
			}

			after := env.Snapshot(media.Hash).RequestsStolen
			if after <= before {
				t.Fatalf("expected RequestsStolen > %d, got %d", before, after)
			}

			if err := handle.Close(); err != nil {
				t.Fatalf("handle.Close failed: %v", err)
			}
			waitForZeroLeak(t, env, media.Hash)
		})
	})

	t.Run("TimerWakeup", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			media := e2e.NewMedia("peer_wakes_steal_grace", 64*1024*1024, 2*1024*1024)
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB:     256,
				StealRequestGrace: 500 * time.Millisecond,
				DisableWarmup:     true,
			})
			defer env.Close()

			peerHead := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:       []*e2e.Media{media},
				PieceFilter: func(i int) bool { return i == 0 },
			})
			_ = peerHead

			peerStall := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:       []*e2e.Media{media},
				PieceFilter: func(i int) bool { return i == 1 },
			})
			peerStall.SetPieceStall(1, true)

			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			sendPlay(t, env, handle.Path())
			mustRead(t, ctx, handle, media, 0, 2*1024*1024)

			stolenBefore := env.Snapshot(media.Hash).RequestsStolen

			type readResult struct {
				buf []byte
				err error
			}
			resCh := make(chan readResult, 1)
			go func() {
				buf, err := handle.ReadRange(ctx, 2*1024*1024, 2*1024*1024)
				resCh <- readResult{buf: buf, err: err}
			}()

			waitUntil(t, 5*time.Second, 10*time.Millisecond, func() bool {
				return peerStall.PieceRequestCount(1) >= 2
			}, func() string {
				return fmt.Sprintf("expected peerStall.PieceRequestCount(1) >= 2, got %d", peerStall.PieceRequestCount(1))
			})

			time.Sleep(50 * time.Millisecond)

			peerGood := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:       []*e2e.Media{media},
				PieceFilter: func(i int) bool { return i == 1 },
			})
			announceAt := time.Now()
			env.AnnouncePeers(media.Hash, peerGood)

			res := <-resCh
			dur := time.Since(announceAt)
			if res.err != nil {
				t.Fatalf("read piece 1 failed: %v", res.err)
			}
			if badOff, ok := media.VerifyRange(res.buf, 2*1024*1024); !ok {
				t.Fatalf("verify piece 1 failed at %d", badOff)
			}

			snap := env.Snapshot(media.Hash)
			if dur >= 2*time.Second {
				t.Fatalf("expected dur < 2s (woke via stealGraceTimer), got %v", dur)
			}
			if snap.RequestsStolen <= stolenBefore {
				t.Fatalf("expected RequestsStolen > %d, got %d", stolenBefore, snap.RequestsStolen)
			}
			if snap.HedgeTriggers != 0 {
				t.Fatalf("expected HedgeTriggers == 0, got %d", snap.HedgeTriggers)
			}

			stopAndWaitZeroLeak(t, env, media.Hash, handle)
		})
	})
}

func TestE2E_Swarm_TailHedging(t *testing.T) {
	t.Parallel()
	t.Run("Fires", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			media := e2e.NewMedia("tail_hedge_fires", 64*1024*1024, 2*1024*1024)
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB:     256,
				StealRequestGrace: 15 * time.Second,
				DisableWarmup:     true,
			})
			defer env.Close()

			_ = env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:       []*e2e.Media{media},
				PieceFilter: func(i int) bool { return i == 0 },
			})

			peerStall := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:       []*e2e.Media{media},
				PieceFilter: func(i int) bool { return i >= 1 },
			})
			peerStall.SetPieceStall(1, true)

			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			sendPlay(t, env, handle.Path())

			// Read piece 0 (0..2MB)
			mustRead(t, ctx, handle, media, 0, 2*1024*1024)

			type readResult struct {
				buf []byte
				err error
			}
			resCh := make(chan readResult, 1)
			go func() {
				buf, err := handle.ReadRange(ctx, 2*1024*1024, 2*1024*1024)
				resCh <- readResult{buf: buf, err: err}
			}()

			for i := 0; i < 100; i++ {
				if peerStall.PieceRequestCount(1) > 0 {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			time.Sleep(200 * time.Millisecond)

			peerGood := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media: []*e2e.Media{media},
			})
			env.AnnouncePeers(media.Hash, peerGood)

			res := <-resCh
			if res.err != nil {
				t.Fatalf("read piece 1 failed: %v", res.err)
			}
			if badOff, ok := media.VerifyRange(res.buf, 2*1024*1024); !ok {
				t.Fatalf("verify piece 1 failed at %d", badOff)
			}

			snap := env.Snapshot(media.Hash)
			if snap.HedgeTriggers < 1 {
				t.Fatalf("expected HedgeTriggers >= 1, got %d", snap.HedgeTriggers)
			}
			if snap.HedgeCircuitOpen {
				t.Fatalf("expected HedgeCircuitOpen == false")
			}

			if err := handle.Close(); err != nil {
				t.Fatalf("handle.Close failed: %v", err)
			}
			waitForZeroLeak(t, env, media.Hash)
		})
	})

	t.Run("CircuitBreakerTrips", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			media := e2e.NewMedia("circuit_breaker_trips", 64*1024*1024, 2*1024*1024)
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB:     256,
				StealRequestGrace: 15 * time.Second,
				DisableWarmup:     true,
			})
			defer env.Close()

			_ = env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:       []*e2e.Media{media},
				PieceFilter: func(i int) bool { return i == 0 },
			})

			peerStalls := make([]*e2e.Peer, 8)
			for i := range peerStalls {
				peerStalls[i] = env.Swarm().SpawnPeer(e2e.PeerOptions{
					Media:       []*e2e.Media{media},
					PieceFilter: func(i int) bool { return i >= 1 },
				})
				for p := 1; p <= 6; p++ {
					peerStalls[i].SetPieceStall(p, true)
				}
			}

			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			sendPlay(t, env, handle.Path())

			// Read piece 0
			mustRead(t, ctx, handle, media, 0, 2*1024*1024)

			// Wait for ActivePeers >= 8 (up to 5s)
			for i := 0; i < 50; i++ {
				if env.Snapshot(media.Hash).ActivePeers >= 8 {
					break
				}
				time.Sleep(100 * time.Millisecond)
			}

			// Launch reading piece 1 in goroutine
			type readResult struct {
				buf []byte
				err error
			}
			resCh := make(chan readResult, 1)
			go func() {
				buf, err := handle.ReadRange(ctx, 2*1024*1024, 2*1024*1024)
				resCh <- readResult{buf: buf, err: err}
			}()

			// Wait in virtual time up to 30s until HedgeCircuitOpen == true
			waitUntil(t, 30*time.Second, 100*time.Millisecond, func() bool {
				return env.Snapshot(media.Hash).HedgeCircuitOpen
			}, func() string {
				snap := env.Snapshot(media.Hash)
				return fmt.Sprintf("expected HedgeCircuitOpen == true within 30s (HedgeTriggers=%d, ActivePeers=%d, BP=%v)",
					snap.HedgeTriggers, snap.ActivePeers, snap.BackpressureActive)
			})

			// Clear stall on peerStalls[0] and ensure reading finishes validly
			peerStalls[0].ClearAllFaults()

			res := <-resCh
			if res.err != nil {
				t.Fatalf("read after clearing fault failed: %v", res.err)
			}
			if badOff, ok := media.VerifyRange(res.buf, 2*1024*1024); !ok {
				t.Fatalf("verify read failed at %d", badOff)
			}

			if err := handle.Close(); err != nil {
				t.Fatalf("handle.Close failed: %v", err)
			}
			waitForZeroLeak(t, env, media.Hash)
		})
	})

	t.Run("ClearedOnRetry", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			media := e2e.NewMedia("hedged_req_cleared_retry", 64*1024*1024, 2*1024*1024)
			falseVal := false
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB:     256,
				ResponsiveMode:    &falseVal,
				StealRequestGrace: 15 * time.Second,
				DisableWarmup:     true,
				UntrustedSwarm:    true,
			})
			defer env.Close()

			peerHead := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:       []*e2e.Media{media},
				Trusted:     true,
				PieceFilter: func(i int) bool { return i == 0 },
			})
			_ = peerHead

			peerBad := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:       []*e2e.Media{media},
				Untrusted:   true,
				PieceFilter: func(i int) bool { return i == 1 },
			})
			peerBad.SetPieceStall(1, true)

			peerCandidate := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:       []*e2e.Media{media},
				Trusted:     true,
				PieceFilter: func(i int) bool { return i == 1 },
			})
			peerCandidate.SetPieceStall(1, true)

			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			sendPlay(t, env, handle.Path())
			mustRead(t, ctx, handle, media, 0, 2*1024*1024)

			type readResult struct {
				buf []byte
				err error
			}
			resCh := make(chan readResult, 1)
			go func() {
				buf, err := handle.ReadRange(ctx, 2*1024*1024, 2*1024*1024)
				resCh <- readResult{buf: buf, err: err}
			}()

			// Wait in virtual time up to 15s until HedgeTriggers >= 2
			waitUntil(t, 15*time.Second, 100*time.Millisecond, func() bool {
				return env.Snapshot(media.Hash).HedgeTriggers >= 2
			}, func() string {
				return fmt.Sprintf("expected HedgeTriggers >= 2, got %d", env.Snapshot(media.Hash).HedgeTriggers)
			})

			// Clear stall on peerBad and corrupt piece 1
			peerBad.ClearAllFaults()
			peerBad.SetPieceCorrupted(1, 1)

			// Wait up to 10s for BannedCount >= 1
			waitUntil(t, 10*time.Second, 100*time.Millisecond, func() bool {
				return env.Snapshot(media.Hash).BannedCount >= 1
			}, func() string {
				return fmt.Sprintf("expected BannedCount >= 1, got %d", env.Snapshot(media.Hash).BannedCount)
			})

			// Clear stall on peerCandidate: now sole source for piece 1
			peerCandidate.ClearAllFaults()

			res := <-resCh
			if res.err != nil {
				t.Fatalf("read piece 1 failed: %v", res.err)
			}
			if badOff, ok := media.VerifyRange(res.buf, 2*1024*1024); !ok {
				t.Fatalf("verify piece 1 failed at %d", badOff)
			}

			stopAndWaitZeroLeak(t, env, media.Hash, handle)
		})
	})

	t.Run("PauseLargeLeadNoFalseTrip", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			const pieceLen = 8 * 1024 * 1024
			const fileSize = 256 * 1024 * 1024
			media := e2e.NewMedia("pause_large_lead_no_false_hedge", fileSize, pieceLen)
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB:     512,
				StealRequestGrace: 15 * time.Second,
				DisableWarmup:     true,
			})
			defer env.Close()

			peerHead := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:       []*e2e.Media{media},
				PieceFilter: func(i int) bool { return i < 12 },
			})
			_ = peerHead

			peerStalls := make([]*e2e.Peer, 6)
			for i := range peerStalls {
				peerStalls[i] = env.Swarm().SpawnPeer(e2e.PeerOptions{
					Media:       []*e2e.Media{media},
					PieceFilter: func(i int) bool { return i >= 12 && i <= 17 },
				})
				for p := 12; p <= 17; p++ {
					peerStalls[i].SetPieceStall(p, true)
				}
			}
			_ = peerStalls

			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			sendPlay(t, env, handle.Path())
			mustReadSeq(t, ctx, handle, media, 0, 16*1024*1024, 1024*1024, 500*time.Millisecond)

			waitUntil(t, 15*time.Second, 100*time.Millisecond, func() bool {
				return env.Snapshot(media.Hash).PumpOffset >= 96*1024*1024
			}, func() string {
				return fmt.Sprintf("expected PumpOffset >= 96MB, got %d", env.Snapshot(media.Hash).PumpOffset)
			})

			// Phase 1: active playback with large L1 lead
			mustReadSeq(t, ctx, handle, media, 16*1024*1024, 32*1024*1024, 1024*1024, 500*time.Millisecond)

			snap := env.Snapshot(media.Hash)
			if snap.HedgeTriggers != 0 {
				t.Fatalf("expected HedgeTriggers == 0, got %d", snap.HedgeTriggers)
			}
			if snap.HedgeCircuitOpen {
				t.Fatalf("expected !snap.HedgeCircuitOpen")
			}

			// Phase 2: PAUSE with large L1 lead
			sendPause(t, env, handle.Path())
			time.Sleep(15 * time.Second)

			snap = env.Snapshot(media.Hash)
			if snap.HedgeTriggers != 0 {
				t.Fatalf("expected HedgeTriggers == 0, got %d", snap.HedgeTriggers)
			}
			if snap.HedgeCircuitOpen {
				t.Fatalf("expected !snap.HedgeCircuitOpen")
			}

			// Phase 3: RESUME + seek to lead == 0
			sendResume(t, env, handle.Path())

			peerBad20 := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:       []*e2e.Media{media},
				PieceFilter: func(i int) bool { return i == 20 },
			})
			peerBad20.SetPieceStall(20, true)
			env.AnnouncePeers(media.Hash, peerBad20)

			type readResult struct {
				buf []byte
				err error
			}
			resCh := make(chan readResult, 1)
			go func() {
				buf, err := handle.ReadRange(ctx, 20*pieceLen, pieceLen)
				resCh <- readResult{buf: buf, err: err}
			}()

			waitUntil(t, 5*time.Second, 50*time.Millisecond, func() bool {
				return peerBad20.PieceRequestCount(20) > 0
			}, func() string {
				return fmt.Sprintf("expected peerBad20.PieceRequestCount(20) > 0, got %d", peerBad20.PieceRequestCount(20))
			})
			time.Sleep(200 * time.Millisecond)

			peerGood20 := env.Swarm().SpawnPeer(e2e.PeerOptions{
				Media:       []*e2e.Media{media},
				PieceFilter: func(i int) bool { return i == 20 },
			})
			env.AnnouncePeers(media.Hash, peerGood20)

			res := <-resCh
			if res.err != nil {
				t.Fatalf("read piece 20 failed: %v", res.err)
			}
			if badOff, ok := media.VerifyRange(res.buf, 20*pieceLen); !ok {
				t.Fatalf("verify piece 20 failed at %d", badOff)
			}

			snap = env.Snapshot(media.Hash)
			if snap.HedgeTriggers < 1 {
				t.Fatalf("expected HedgeTriggers >= 1, got %d", snap.HedgeTriggers)
			}
			if snap.HedgeCircuitOpen {
				t.Fatalf("expected !snap.HedgeCircuitOpen")
			}

			stopAndWaitZeroLeak(t, env, media.Hash, handle)
		})
	})

	t.Run("PostSeekNoFalseCircuitTrip", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			const pieceLen = 2 * 1024 * 1024
			media := e2e.NewMedia("post_seek_no_false_cb", 256*1024*1024, pieceLen)
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB:     256,
				StealRequestGrace: 15 * time.Second,
				DisableWarmup:     true,
			})
			defer env.Close()

			for i := 1; i <= 3; i++ {
				env.Swarm().SpawnPeer(e2e.PeerOptions{
					IP:    fmt.Sprintf("10.10.20.%d", i),
					Media: []*e2e.Media{media},
				})
			}
			peerStall := env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:    "10.10.20.99",
				Media: []*e2e.Media{media},
			})
			for p := 80; p <= 95; p++ {
				peerStall.SetPieceStall(p, true)
			}

			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			sendPlay(t, env, handle.Path())

			// Read 0..32 MB over 17.6s so hedgeColdSwarmGracePeriod (15s) elapses and chunkP95 warms up.
			mustReadSeq(t, ctx, handle, media, 0, 32*1024*1024, 1024*1024, 550*time.Millisecond)

			// Hard forward seek to 160 MB (piece 80) and read 16 pieces while peerStall stalls pieces 80..95.
			mustReadSeq(t, ctx, handle, media, 160*1024*1024, 192*1024*1024, pieceLen, 0)

			snap := env.Snapshot(media.Hash)
			if snap.HedgeCircuitOpen {
				t.Fatalf("expected HedgeCircuitOpen == false after post-seek hedge burst (HedgeTriggers=%d)", snap.HedgeTriggers)
			}

			stopAndWaitZeroLeak(t, env, media.Hash, handle)
		})
	})
}

func TestE2E_Swarm_StuckNowChunkRescuedAndDeadPeerEjectedUnderBraking(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const pieceLen = 4 * 1024 * 1024
		media := e2e.NewMedia("stuck_now_braking", 256*1024*1024, pieceLen)
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB:     256,
			StealRequestGrace: 15 * time.Second,
			DisableWarmup:     true,
		})
		defer env.Close()

		for i := 1; i <= 2; i++ {
			env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:          fmt.Sprintf("10.10.30.%d", i),
				Media:       []*e2e.Media{media},
				PieceFilter: func(idx int) bool { return idx != 24 },
			})
		}
		peerZombie := env.Swarm().SpawnPeer(e2e.PeerOptions{
			IP:          "10.10.30.99",
			Media:       []*e2e.Media{media},
			PieceFilter: func(idx int) bool { return idx >= 24 },
		})
		for p := 24; p < 64; p++ {
			peerZombie.SetPieceStall(p, true)
		}

		env.RegisterMedia(media)

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		sendPlay(t, env, handle.Path())

		// Read 0..32 MB at ~2 MB/s so demandRate stabilizes and pump fills to piece 24 (96 MB)
		// with braking active and diff+chunkSize <= leadLimit (88 MB).
		mustReadSeq(t, ctx, handle, media, 0, 32*1024*1024, 1024*1024, 500*time.Millisecond)

		waitUntil(t, 30*time.Second, 100*time.Millisecond, func() bool {
			snap := env.Snapshot(media.Hash)
			return snap.PumpOffset >= 24*pieceLen && peerZombie.PieceRequestCount(24) >= 1 && snap.SwarmBraking
		}, func() string {
			snap := env.Snapshot(media.Hash)
			return fmt.Sprintf("expected PumpOffset>=%dMB, zombie reqs>=1, SwarmBraking=true; got PumpOff=%dMB reqs=%d Braking=%v BP=%v",
				(24*pieceLen)>>20, snap.PumpOffset>>20, peerZombie.PieceRequestCount(24), snap.SwarmBraking, snap.BackpressureActive)
		})

		snap := env.Snapshot(media.Hash)
		if !snap.SwarmBraking {
			t.Fatalf("expected SwarmBraking == true")
		}
		if snap.BackpressureActive {
			t.Fatalf("expected BackpressureActive == false")
		}
		stolenBefore := snap.RequestsStolen

		peerGood3 := env.Swarm().SpawnPeer(e2e.PeerOptions{
			IP:    "10.10.30.3",
			Media: []*e2e.Media{media},
		})
		env.AnnouncePeers(media.Hash, peerGood3)

		// Piece 24 must be rescued and completed well below the 60s StreamReader timeout.
		waitUntil(t, 25*time.Second, 100*time.Millisecond, func() bool {
			return env.Snapshot(media.Hash).PumpOffset >= 25*pieceLen
		}, func() string {
			s := env.Snapshot(media.Hash)
			return fmt.Sprintf("expected PumpOffset >= %dMB within 25s, got %dMB (Braking=%v BP=%v Stolen=%d Hedges=%d Eject=%d)",
				(25*pieceLen)>>20, s.PumpOffset>>20, s.SwarmBraking, s.BackpressureActive, s.RequestsStolen, s.HedgeTriggers, s.EjectTotal)
		})

		snap = env.Snapshot(media.Hash)
		if snap.RequestsStolen <= stolenBefore {
			t.Fatalf("expected RequestsStolen > %d, got %d", stolenBefore, snap.RequestsStolen)
		}
		if snap.HedgeTriggers != 0 {
			t.Fatalf("expected HedgeTriggers == 0 while braking, got %d", snap.HedgeTriggers)
		}

		// Dead zombie peer must be ejected even with < maxEstablishedConns-2 peers and while braking.
		waitUntil(t, 35*time.Second, 200*time.Millisecond, func() bool {
			return env.Snapshot(media.Hash).EjectTotal >= 1
		}, func() string {
			s := env.Snapshot(media.Hash)
			return fmt.Sprintf("expected EjectTotal >= 1 within 35s, got %d (ActivePeers=%d Braking=%v Stolen=%d)",
				s.EjectTotal, s.ActivePeers, s.SwarmBraking, s.RequestsStolen)
		})

		mustRead(t, ctx, handle, media, 24*pieceLen, pieceLen)

		stopAndWaitZeroLeak(t, env, media.Hash, handle)
	})
}
