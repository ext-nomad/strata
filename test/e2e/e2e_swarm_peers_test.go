package e2e_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"strata/test/e2e"
)

func TestE2E_Swarm_PEXChurnAndIncomingCooldown(t *testing.T) {
	t.Parallel()
	t.Run("NoChurnWithoutSlotPressure", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			media := e2e.NewMedia("pex_no_churn_pressure", 64*1024*1024, 2*1024*1024)
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB: 256,
				DisableWarmup: true,
			})
			defer env.Close()

			peerGood := env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:                    "10.10.0.2",
				Media:                 []*e2e.Media{media},
				UploadRateBytesPerSec: 4 * 1024 * 1024,
			})
			_ = peerGood

			peerUseless := env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:          "10.10.0.10",
				Media:       []*e2e.Media{media},
				PieceFilter: func(i int) bool { return i == media.TorrentPieceCount()-1 },
			})
			_ = peerUseless

			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			sendPlay(t, env, handle.Path())
			mustRead(t, ctx, handle, media, 0, 4*1024*1024)

			time.Sleep(5 * time.Second)

			snap := env.Snapshot(media.Hash)
			if snap.ChurnTotal != 0 {
				t.Fatalf("expected ChurnTotal == 0 without slot pressure, got %d", snap.ChurnTotal)
			}
			if snap.ActivePeers < 2 {
				t.Fatalf("expected ActivePeers >= 2, got %d", snap.ActivePeers)
			}

			stopAndWaitZeroLeak(t, env, media.Hash, handle)
		})
	})

	t.Run("ChurnUnderSlotPressureAndCooldown", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			media := e2e.NewMedia("pex_churn_cooldown", 64*1024*1024, 2*1024*1024)
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB:         256,
				ConnectionsLimit:      2,
				AcceptPeerConnections: true,
				DisableWarmup:         true,
			})
			defer env.Close()

			peerGood := env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:                    "10.10.0.2",
				Media:                 []*e2e.Media{media},
				UploadRateBytesPerSec: 4 * 1024 * 1024,
			})
			_ = peerGood

			peerUseless := env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:          "10.10.0.10",
				Media:       []*e2e.Media{media},
				PieceFilter: func(i int) bool { return i == media.TorrentPieceCount()-1 },
			})

			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			sendPlay(t, env, handle.Path())

			waitUntil(t, 2*time.Second, 100*time.Millisecond, func() bool {
				return env.Snapshot(media.Hash).ActivePeers >= 2
			}, func() string {
				return fmt.Sprintf("expected ActivePeers >= 2 within 2s, got %d", env.Snapshot(media.Hash).ActivePeers)
			})

			media.SetPeerAddrs(nil)
			peerSpare1 := env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:                    "10.10.0.11",
				Media:                 []*e2e.Media{media},
				UploadRateBytesPerSec: 4 * 1024 * 1024,
			})
			peerSpare2 := env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:                    "10.10.0.12",
				Media:                 []*e2e.Media{media},
				UploadRateBytesPerSec: 4 * 1024 * 1024,
			})
			env.AnnouncePeers(media.Hash, peerSpare1, peerSpare2)

			// Read 4 MB (activates urgent pieces, CONFIRMED handle, and churn probe)
			mustRead(t, ctx, handle, media, 0, 4*1024*1024)

			// Wait up to 15 virtual seconds for ChurnTotal >= 1
			waitUntil(t, 15*time.Second, 100*time.Millisecond, func() bool {
				return env.Snapshot(media.Hash).ChurnTotal >= 1
			}, func() string {
				snap := env.Snapshot(media.Hash)
				return fmt.Sprintf("expected ChurnTotal >= 1 within 15s, got %d (ActivePeers=%d PendingPeers=%d HalfOpenPeers=%d BP=%v Eject=%d PumpOff=%dMB)",
					snap.ChurnTotal, snap.ActivePeers, snap.PendingPeers, snap.HalfOpenPeers, snap.BackpressureActive, snap.EjectTotal, snap.PumpOffset>>20)
			})

			// Initiate incoming connection from peerUseless to client
			_ = peerUseless.Dial(env.ClientAddr())
			time.Sleep(3 * time.Second)

			// peerGood continues to serve valid data
			mustRead(t, ctx, handle, media, 4*1024*1024, 2*1024*1024)

			stopAndWaitZeroLeak(t, env, media.Hash, handle)
		})
	})
}

func TestE2E_Swarm_OutlierEjectAndSoleSourceGuard(t *testing.T) {
	t.Parallel()
	t.Run("SoleSourceGuard", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			media := e2e.NewMedia("outlier_sole_source", 256*1024*1024, 2*1024*1024)
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB:    256,
				ConnectionsLimit: 8,
				DisableWarmup:    true,
			})
			defer env.Close()

			// 7 fast peers (500 KB/s, PieceFilter: func(i int) bool { return i != 20 })
			for i := 1; i <= 7; i++ {
				env.Swarm().SpawnPeer(e2e.PeerOptions{
					IP:                    fmt.Sprintf("10.10.1.%d", i+1),
					Media:                 []*e2e.Media{media},
					UploadRateBytesPerSec: 500 * 1024,
					PieceFilter:           func(i int) bool { return i != 20 },
				})
			}

			// 1 slow outlier (1024 B/s, PieceFilter: func(i int) bool { return i <= 30 }, sole source of piece 20)
			outlierPeer := env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:                    "10.10.1.20",
				Media:                 []*e2e.Media{media},
				UploadRateBytesPerSec: 1024,
				PieceFilter:           func(i int) bool { return i <= 30 },
			})
			_ = outlierPeer

			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			sendPlay(t, env, handle.Path())

			// Read 4 MB at start (0..4MB) so all 8 peers connect and PEXChurn doesn't trigger on fast peers
			mustRead(t, ctx, handle, media, 0, 4*1024*1024)

			// Wait for ActivePeers >= 8 at start
			waitUntil(t, 5*time.Second, 100*time.Millisecond, func() bool {
				return env.Snapshot(media.Hash).ActivePeers >= 8
			}, func() string {
				snap := env.Snapshot(media.Hash)
				return fmt.Sprintf("expected ActivePeers >= 8 at start, got %d (PendingPeers=%d, HalfOpenPeers=%d, Churn=%d, Eject=%d, Banned=%d, BP=%v, Hedges=%d)",
					snap.ActivePeers, snap.PendingPeers, snap.HalfOpenPeers, snap.ChurnTotal, snap.EjectTotal, snap.BannedCount, snap.BackpressureActive, snap.HedgeTriggers)
			})

			// Add 1 spare peer with PieceFilter: func(i int) bool { return i != 20 }
			sparePeer := env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:                    "10.10.1.30",
				Media:                 []*e2e.Media{media},
				UploadRateBytesPerSec: 500 * 1024,
				PieceFilter:           func(i int) bool { return i != 20 },
			})
			env.AnnouncePeers(media.Hash, sparePeer)

			// Read sequentially 4 MB .. 36 MB in 2 MB chunks
			mustReadSeq(t, ctx, handle, media, 4*1024*1024, 36*1024*1024, 2*1024*1024, 0)

			time.Sleep(45 * time.Second)

			snap := env.Snapshot(media.Hash)
			if snap.EjectTotal != 0 {
				t.Fatalf("expected EjectTotal == 0 under sole source guard, got %d", snap.EjectTotal)
			}

			if err := handle.Close(); err != nil {
				t.Fatalf("handle.Close failed: %v", err)
			}
			waitForZeroLeak(t, env, media.Hash)
		})
	})

	t.Run("OutlierEjected", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			media := e2e.NewMedia("outlier_ejected", 512*1024*1024, 2*1024*1024)
			env := e2e.NewEnv(t, e2e.Config{
				TotalMemoryMB:    256,
				ConnectionsLimit: 8,
				DisableWarmup:    true,
			})
			defer env.Close()

			outlierPeer := env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:                    "10.10.2.20",
				Media:                 []*e2e.Media{media},
				UploadRateBytesPerSec: 256,
			})

			env.RegisterMedia(media)

			ctx := context.Background()
			handle := mustOpen(t, ctx, env, media)
			defer handle.Close()

			sendPlay(t, env, handle.Path())

			type readResult struct {
				buf []byte
				err error
			}
			startCh := make(chan readResult, 1)
			go func() {
				buf, err := handle.ReadRange(ctx, 0, 4*1024*1024)
				startCh <- readResult{buf: buf, err: err}
			}()

			waitUntil(t, 5*time.Second, 50*time.Millisecond, func() bool {
				return outlierPeer.PieceRequestCount(0) > 0
			}, func() string {
				return fmt.Sprintf("expected outlierPeer.PieceRequestCount(0) > 0, got %d", outlierPeer.PieceRequestCount(0))
			})
			time.Sleep(50 * time.Millisecond)

			fastPeers := make([]*e2e.Peer, 0, 7)
			for i := 1; i <= 7; i++ {
				fastPeers = append(fastPeers, env.Swarm().SpawnPeer(e2e.PeerOptions{
					IP:                    fmt.Sprintf("10.10.2.%d", i+1),
					Media:                 []*e2e.Media{media},
					UploadRateBytesPerSec: 200 * 1024,
				}))
			}
			env.AnnouncePeers(media.Hash, fastPeers...)

			res := <-startCh
			if res.err != nil {
				t.Fatalf("read 4 MB start failed: %v", res.err)
			}
			if badOff, ok := media.VerifyRange(res.buf, 0); !ok {
				t.Fatalf("verify 4 MB start failed at %d", badOff)
			}

			waitUntil(t, 5*time.Second, 100*time.Millisecond, func() bool {
				return env.Snapshot(media.Hash).ActivePeers >= 8
			}, func() string {
				return fmt.Sprintf("expected ActivePeers >= 8 at start, got %d", env.Snapshot(media.Hash).ActivePeers)
			})

			sparePeers := make([]*e2e.Peer, 0, 4)
			for i := 30; i <= 33; i++ {
				sparePeers = append(sparePeers, env.Swarm().SpawnPeer(e2e.PeerOptions{
					IP:                    fmt.Sprintf("10.10.2.%d", i),
					Media:                 []*e2e.Media{media},
					UploadRateBytesPerSec: 200 * 1024,
				}))
			}
			env.AnnouncePeers(media.Hash, sparePeers...)

			// Read sequentially from off = 4 MB in 1 MiB chunks
			// checking EjectTotal >= 1 within 65 virtual seconds (up to 120 MB).
			chunkSize := int64(1024 * 1024)
			curOff := int64(4 * 1024 * 1024)
			maxOff := int64(120 * 1024 * 1024)
			ejected := false
			for step := 0; step < 850; step++ {
				if curOff+chunkSize > maxOff || curOff+chunkSize > media.FileSize {
					break
				}
				mustRead(t, ctx, handle, media, curOff, chunkSize)
				curOff += chunkSize

				if env.Snapshot(media.Hash).EjectTotal >= 1 {
					ejected = true
					break
				}
			}
			if !ejected && env.Snapshot(media.Hash).EjectTotal >= 1 {
				ejected = true
			}
			if !ejected {
				snap := env.Snapshot(media.Hash)
				t.Fatalf("expected EjectTotal >= 1 within 65s, got %d (ActivePeers=%d, PendingPeers=%d, HalfOpenPeers=%d, Churn=%d, BP=%v, Hedges=%d)",
					snap.EjectTotal, snap.ActivePeers, snap.PendingPeers, snap.HalfOpenPeers, snap.ChurnTotal, snap.BackpressureActive, snap.HedgeTriggers)
			}

			if err := handle.Close(); err != nil {
				t.Fatalf("handle.Close failed: %v", err)
			}
			waitForZeroLeak(t, env, media.Hash)
		})
	})
}

var blocklistSubnetSeq atomic.Int32

func TestE2E_Swarm_SwappableIPBlocklist(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		octet := 100 + int(blocklistSubnetSeq.Add(1))%150
		media := e2e.NewMedia("swappable_blocklist", 64*1024*1024, 2*1024*1024)
		env := e2e.NewEnv(t, e2e.Config{TotalMemoryMB: 256})
		defer env.Close()

		goodPeer := env.Swarm().SpawnPeer(e2e.PeerOptions{
			IP:    "10.10.0.2",
			Media: []*e2e.Media{media},
		})
		_ = goodPeer

		env.RegisterMedia(media)

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		// Read 2 MB
		mustRead(t, ctx, handle, media, 0, 2*1024*1024)

		// Install IP blocklist
		rangeDesc := fmt.Sprintf("e2e-blocked-subnet-%d", octet)
		env.SetIPBlocklist([]e2e.BlocklistRange{
			{StartIP: fmt.Sprintf("10.10.%d.1", octet), EndIP: fmt.Sprintf("10.10.%d.254", octet), Description: rangeDesc},
		})

		snapBefore := env.Snapshot(media.Hash)
		beforeRej := snapBefore.BlocklistRejections
		beforeDist := snapBefore.BlocklistDistinctIPs

		// Spawn blocked1 and blocked2
		blocked1 := env.Swarm().SpawnPeer(e2e.PeerOptions{
			IP:    fmt.Sprintf("10.10.%d.10", octet),
			Media: []*e2e.Media{media},
		})
		blocked2 := env.Swarm().SpawnPeer(e2e.PeerOptions{
			IP:    fmt.Sprintf("10.10.%d.20", octet),
			Media: []*e2e.Media{media},
		})

		env.AnnouncePeers(media.Hash, blocked1, blocked2)
		time.Sleep(2 * time.Second)

		snapAfter := env.Snapshot(media.Hash)
		if snapAfter.BlocklistRejections < beforeRej+2 {
			t.Fatalf("expected BlocklistRejections >= %d, got %d", beforeRej+2, snapAfter.BlocklistRejections)
		}
		if snapAfter.BlocklistDistinctIPs < beforeDist+2 {
			t.Fatalf("expected BlocklistDistinctIPs >= %d, got %d", beforeDist+2, snapAfter.BlocklistDistinctIPs)
		}

		var foundRange bool
		for _, r := range snapAfter.BlocklistTopRanges {
			if strings.Contains(r, rangeDesc) {
				foundRange = true
				break
			}
		}
		if !foundRange {
			t.Fatalf("expected BlocklistTopRanges to contain %s, got %v", rangeDesc, snapAfter.BlocklistTopRanges)
		}

		// goodPeer continues to serve valid data
		mustRead(t, ctx, handle, media, 2*1024*1024, 2*1024*1024)

		if err := handle.Close(); err != nil {
			t.Fatalf("handle.Close failed: %v", err)
		}
		waitForZeroLeak(t, env, media.Hash)
	})
}

func TestE2E_Swarm_BackpressureNoFalseDrops(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		media := e2e.NewMedia("backpressure_no_false_drops", 256*1024*1024, 2*1024*1024)
		env := e2e.NewEnv(t, e2e.Config{TotalMemoryMB: 256})
		defer env.Close()

		for i := 1; i <= 8; i++ {
			env.Swarm().SpawnPeer(e2e.PeerOptions{
				IP:    fmt.Sprintf("10.10.3.%d", i),
				Media: []*e2e.Media{media},
			})
		}

		env.RegisterMedia(media)

		ctx := context.Background()
		handle := mustOpen(t, ctx, env, media)
		defer handle.Close()

		sendPlay(t, env, handle.Path())

		// Read 4 MB
		mustRead(t, ctx, handle, media, 0, 4*1024*1024)

		sendPause(t, env, handle.Path())

		// Wait for BackpressureActive == true and ActivePeers >= 8 up to 60s
		waitUntil(t, 60*time.Second, time.Second, func() bool {
			snap := env.Snapshot(media.Hash)
			return snap.BackpressureActive && snap.ActivePeers >= 8
		}, func() string {
			snap := env.Snapshot(media.Hash)
			return fmt.Sprintf("expected BackpressureActive == true and ActivePeers >= 8, got BP=%v, Peers=%d",
				snap.BackpressureActive, snap.ActivePeers)
		})

		// Sleep 45 virtual seconds in backpressure state
		time.Sleep(45 * time.Second)

		snap := env.Snapshot(media.Hash)
		if snap.ChurnTotal != 0 {
			t.Fatalf("expected ChurnTotal == 0, got %d", snap.ChurnTotal)
		}
		if snap.EjectTotal != 0 {
			t.Fatalf("expected EjectTotal == 0, got %d", snap.EjectTotal)
		}
		if snap.HedgeCircuitOpen {
			t.Fatalf("expected HedgeCircuitOpen == false")
		}
		if snap.ActivePeers < 8 {
			t.Fatalf("expected ActivePeers >= 8, got %d", snap.ActivePeers)
		}

		stopAndWaitZeroLeak(t, env, media.Hash, handle)

		if env.Snapshot(media.Hash).BackpressureActive {
			t.Fatalf("expected BackpressureActive == false after teardown, got true")
		}
	})
}
