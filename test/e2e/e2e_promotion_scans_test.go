package e2e_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"strata/test/e2e"
)

func TestE2E_Promotion_ProbesVsSteadyPlayer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// Size must exceed WarmMaxLeadBytes (64 MB) and steady leadLimit (88 MB) so the pump
		// stays active rather than reaching EOF during organic promotion.
		media := e2e.NewMedia("promo_probe", 128*1024*1024, 1024*1024)
		env := e2e.NewEnv(t, e2e.Config{TotalMemoryMB: 256})
		defer env.Close()

		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media: []*e2e.Media{media},
		})
		seeder.SetRegistrationDelay(100 * time.Millisecond)
		env.RegisterMedia(media)

		ctx := context.Background()

		// 1. 4 concurrent Open calls on cold media
		var wg sync.WaitGroup
		handles := make([]*e2e.Handle, 4)
		errs := make([]error, 4)
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				h, err := env.Open(ctx, media)
				handles[idx] = h
				errs[idx] = err
			}(i)
		}
		wg.Wait()

		for i, err := range errs {
			if err != nil {
				t.Fatalf("concurrent Open %d failed: %v", i, err)
			}
			defer handles[i].Close()
		}

		// All 4 read head (64 KiB) concurrently without errors
		for _, h := range handles {
			mustRead(t, ctx, h, media, 0, 64*1024)
		}

		// 2. Head probe (256 KiB) + Tail probe (256 KiB) + 1.5 MB read -> LazyPump keeps ActivePumps == 0
		hProbe := handles[0]
		mustRead(t, ctx, hProbe, media, 0, 256*1024)
		mustRead(t, ctx, hProbe, media, media.FileSize-256*1024, 256*1024)
		mustRead(t, ctx, hProbe, media, 256*1024, 1536*1024)

		snap := env.Snapshot(media.Hash)
		if snap.ActivePumps != 0 {
			t.Fatalf("LazyPump violation: expected ActivePumps == 0, got %d", snap.ActivePumps)
		}

		// 3. Separate player handle reads sequentially at realistic tempo (~4–5 MB/s)
		playerHandle := mustOpen(t, ctx, env, media)
		defer playerHandle.Close()

		curOff := promoteOrganic(t, ctx, playerHandle, media, 0, true)

		snap = env.Snapshot(media.Hash)
		if snap.ActivePumps != 1 || snap.SlotsUsed != 1 {
			t.Fatalf("expected promotion to player (ActivePumps=1, SlotsUsed=1), got Pumps=%d, Slots=%d",
				snap.ActivePumps, snap.SlotsUsed)
		}

		// 4. Closing probes must not trigger teardown of the active stream
		for _, h := range handles {
			_ = h.Close()
		}
		time.Sleep(2 * time.Second)

		snap = env.Snapshot(media.Hash)
		if snap.ActivePumps != 1 || snap.SlotsUsed != 1 || snap.ActiveTorrents != 1 {
			t.Fatalf("closing probes interrupted active stream: Pumps=%d, Slots=%d, Torrents=%d",
				snap.ActivePumps, snap.SlotsUsed, snap.ActiveTorrents)
		}

		mustRead(t, ctx, playerHandle, media, curOff, 512*1024)
	})
}

func TestE2E_Promotion_BulkRateGuardBlocksFfmpeg(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// BulkRateThreshold for 256 MB is 5 MB/s (BulkRateMinBytesPerSec).
		// We read 120 MB in 30 chunks of 4 MB with time.Sleep(100ms):
		// Total virtual time: 30 * 100ms = 3.0s (> WarmMinDuration = 2.0s).
		// Speed: 120 MB / 3.0s = 40 MB/s, which is 8x higher than BulkRateThreshold (5 MB/s)
		// and 2x higher than BulkRateMaxBytesPerSec (20 MB/s).
		media := e2e.NewMedia("bulk_guard", 256*1024*1024, 2*1024*1024)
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

		mustReadSeq(t, ctx, handle, media, 0, 40*4*1024*1024, 4*1024*1024, 400*time.Millisecond)

		if err := handle.Close(); err != nil {
			t.Fatalf("handle.Close failed: %v", err)
		}

		// Verify rapid teardown without 2-minute grace (<= 30 virtual seconds)
		// with full zero-leak (ActivePumps == 0, L1UsedBytes == 0, ActiveTorrents == 0)
		waitUntil(t, 30*time.Second, time.Second, func() bool {
			snap := env.Snapshot(media.Hash)
			return snap.ActivePumps == 0 && snap.L1UsedBytes == 0 && snap.ActiveTorrents == 0
		}, func() string {
			snap := env.Snapshot(media.Hash)
			return fmt.Sprintf("Bulk rate teardown zero-leak failed after 30s: Pumps=%d, L1UsedBytes=%d, Torrents=%d",
				snap.ActivePumps, snap.L1UsedBytes, snap.ActiveTorrents)
		})
	})
}

func TestE2E_Promotion_ProbeFailFastOnDeadSwarm(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		media := e2e.NewMedia("dead_swarm", 64*1024*1024, 1024*1024)
		env := e2e.NewEnv(t, e2e.Config{TotalMemoryMB: 256})
		defer env.Close()

		// 1 peer with only last piece of file 2 (provides metadata on Open, but 0% pieces of file 1)
		seeder := env.Swarm().SpawnPeer(e2e.PeerOptions{
			Media:       []*e2e.Media{media},
			PieceFilter: func(i int) bool { return i == media.TorrentPieceCount()-1 },
		})
		_ = seeder
		env.RegisterMedia(media)

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		buf := make([]byte, 64*1024)

		// Read 1: offset 0 (prod timeout ~10s, verify <= 15s)
		t1 := time.Now()
		_, err1 := handle.ReadAt(ctx, buf, 0)
		d1 := time.Since(t1)
		if err1 == nil {
			t.Fatalf("Read 1 expected error on dead swarm, got nil")
		}
		if d1 > 15*time.Second {
			t.Fatalf("Read 1 took %v, expected <= 15s", d1)
		}

		// Read 2: offset 128 KiB (progressive timeout ~5s, verify <= 8s)
		t2 := time.Now()
		_, err2 := handle.ReadAt(ctx, buf, 128*1024)
		d2 := time.Since(t2)
		if err2 == nil {
			t.Fatalf("Read 2 expected error on dead swarm, got nil")
		}
		if d2 > 8*time.Second {
			t.Fatalf("Read 2 took %v, expected <= 8s", d2)
		}

		// Read 3: offset 256 KiB (fail-fast 0ms, verify <= 1s)
		t3 := time.Now()
		_, err3 := handle.ReadAt(ctx, buf, 256*1024)
		d3 := time.Since(t3)
		if err3 == nil {
			t.Fatalf("Read 3 expected error on dead swarm, got nil")
		}
		if d3 > 1*time.Second {
			t.Fatalf("Read 3 took %v, expected <= 1s (fail-fast)", d3)
		}

		if err := handle.Close(); err != nil {
			t.Fatalf("handle.Close failed: %v", err)
		}

		waitForZeroLeak(t, env, media.Hash)
	})
}

// TestE2E_Scans_ParallelIsolationAndL2Footprint verifies that concurrent background scans
// (from different torrents, another file in the same torrent, and a deep offset on the live file)
// do not burn L2 cache budget, do not spin up extra pumps, and do not request middle pieces during head/tail probes.
func TestE2E_Scans_ParallelIsolationAndL2Footprint(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := e2e.NewEnv(t, e2e.Config{
			TotalMemoryMB: 256,
			DisableWarmup: true,
		})
		defer env.Close()

		live := e2e.NewMedia("diag_live", 256*1024*1024, 2*1024*1024)
		scan0 := e2e.NewMedia("diag_scan0", 128*1024*1024, 2*1024*1024)
		scan1 := e2e.NewMedia("diag_scan1", 128*1024*1024, 2*1024*1024)
		scan2 := e2e.NewMedia("diag_scan2", 128*1024*1024, 2*1024*1024)
		scan3 := e2e.NewMedia("diag_scan3", 128*1024*1024, 2*1024*1024)

		seederLive := env.Swarm().SpawnPeer(e2e.PeerOptions{Media: []*e2e.Media{live}})
		_ = seederLive
		seederScan0 := env.Swarm().SpawnPeer(e2e.PeerOptions{Media: []*e2e.Media{scan0}})
		seederScans := env.Swarm().SpawnPeer(e2e.PeerOptions{Media: []*e2e.Media{scan1, scan2, scan3}})
		_ = seederScans

		ctx := context.Background()
		liveHandle := mustOpen(t, ctx, env, live)
		defer liveHandle.Close()

		sendPlay(t, env, liveHandle.Path())
		mustReadSeq(t, ctx, liveHandle, live, 0, 8*1024*1024, 2*1024*1024, 250*time.Millisecond)

		snapBefore := env.Snapshot("")
		t.Logf("[Scan-Diag] snapBefore: L2=%dMB/%dMB pieces=%d slots=%d activeTorrents=%d",
			snapBefore.L2FilledBytes/(1024*1024), env.L2BudgetBytes()/(1024*1024),
			snapBefore.L2CachedPieces, snapBefore.SlotsUsed, snapBefore.ActiveTorrents)

		hScan0 := mustOpen(t, ctx, env, scan0)
		defer hScan0.Close()
		hScan1 := mustOpen(t, ctx, env, scan1)
		defer hScan1.Close()
		hScan2 := mustOpen(t, ctx, env, scan2)
		defer hScan2.Close()
		hScan3 := mustOpen(t, ctx, env, scan3)
		defer hScan3.Close()
		hLiveEp2 := mustOpenFile(t, ctx, env, live, 2)
		defer hLiveEp2.Close()
		hScanLiveDeep := mustOpen(t, ctx, env, live)
		defer hScanLiveDeep.Close()

		type scannerTarget struct {
			handle *e2e.Handle
			media  *e2e.Media
		}
		scannerHandles := []scannerTarget{
			{hScan0, scan0},
			{hScan1, scan1},
			{hScan2, scan2},
			{hScan3, scan3},
			{hLiveEp2, live},
		}

		scanErrs := make([]error, len(scannerHandles)+1)
		var wg sync.WaitGroup
		for i, sh := range scannerHandles {
			wg.Add(1)
			go func(i int, sh scannerTarget) {
				defer wg.Done()
				headBuf, err := sh.handle.ReadRange(ctx, 0, 256*1024)
				if err != nil {
					scanErrs[i] = fmt.Errorf("scanner %d head read failed: %w", i, err)
					return
				}
				if badOff, ok := sh.media.VerifyRange(headBuf, 0); !ok {
					scanErrs[i] = fmt.Errorf("scanner %d head verify failed at offset %d", i, badOff)
					return
				}

				tailOff := sh.media.FileSize - 256*1024
				tailBuf, err := sh.handle.ReadRange(ctx, tailOff, 256*1024)
				if err != nil {
					scanErrs[i] = fmt.Errorf("scanner %d tail read failed: %w", i, err)
					return
				}
				if badOff, ok := sh.media.VerifyRange(tailBuf, tailOff); !ok {
					scanErrs[i] = fmt.Errorf("scanner %d tail verify failed at offset %d", i, badOff)
					return
				}
			}(i, sh)
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			const deepOff = int64(160 * 1024 * 1024)
			deepBuf, err := hScanLiveDeep.ReadRange(ctx, deepOff, 1024*1024)
			if err != nil {
				scanErrs[len(scannerHandles)] = fmt.Errorf("hScanLiveDeep 160MB read failed: %w", err)
				return
			}
			if badOff, ok := live.VerifyRange(deepBuf, deepOff); !ok {
				scanErrs[len(scannerHandles)] = fmt.Errorf("hScanLiveDeep 160MB verify failed at offset %d", badOff)
				return
			}
		}()

		wg.Wait()
		for _, err := range scanErrs {
			if err != nil {
				t.Fatalf("%v", err)
			}
		}

		time.Sleep(1 * time.Second)
		snapDuring := env.Snapshot("")
		t.Logf("[Scan-Diag] L2=%dMB/%dMB pieces=%d slots=%d activeTorrents=%d scan0Req(p0=%d,p1=%d,p5=%d,p10=%d,p63=%d)",
			snapDuring.L2FilledBytes/(1024*1024), env.L2BudgetBytes()/(1024*1024),
			snapDuring.L2CachedPieces, snapDuring.SlotsUsed, snapDuring.ActiveTorrents,
			seederScan0.PieceRequestCount(0), seederScan0.PieceRequestCount(1),
			seederScan0.PieceRequestCount(5), seederScan0.PieceRequestCount(10),
			seederScan0.PieceRequestCount(63))

		if snapDuring.SlotsUsed != 1 {
			t.Errorf("expected SlotsUsed == 1, got %d", snapDuring.SlotsUsed)
		}
		if req5 := seederScan0.PieceRequestCount(5); req5 != 0 {
			t.Errorf("expected 0 requests for scan0 piece 5, got %d", req5)
		}
		if req10 := seederScan0.PieceRequestCount(10); req10 != 0 {
			t.Errorf("expected 0 requests for scan0 piece 10, got %d", req10)
		}
		if snapDuring.L2FilledBytes > env.L2BudgetBytes() {
			t.Errorf("L2FilledBytes (%d) exceeded L2BudgetBytes (%d)", snapDuring.L2FilledBytes, env.L2BudgetBytes())
		}

		mustRead(t, ctx, liveHandle, live, 8*1024*1024, 4*1024*1024)

		_ = hScan0.Close()
		_ = hScan1.Close()
		_ = hScan2.Close()
		_ = hScan3.Close()
		_ = hLiveEp2.Close()
		_ = hScanLiveDeep.Close()

		stopAndWaitZeroLeak(t, env, live.Hash, liveHandle)
	})
}
