package main

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"strata/internal/fuse"
	"strata/internal/stream"
	"strata/internal/telemetry"
)

func TestBuildHandleGCChecker_LongPauseResumeAndNoDoubleCount(t *testing.T) {
	t.Run("ResumeAfterLongPauseNotFlaggedAsLeaked", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const (
				path = "/movies/long-pause.mkv"
				hash = "0123456789abcdef0123456789abcdef01234567"
			)
			reg := stream.NewRegistry()
			fsys := fuse.New(fuse.Config{
				SourcePath: "/movies",
				Playback:   reg,
				Telemetry:  telemetry.New(telemetry.Options{}),
			})
			defer fsys.Close()

			node := fsys.NewFileNode(&fuse.Metadata{
				Path: path,
				URL:  "http://127.0.0.1/stream?link=" + hash + "&index=1",
				Size: 100 << 20,
			}, nil)
			if _, _, errno := node.Open(context.Background(), 0); errno != 0 {
				t.Fatalf("Open failed: errno=%v", errno)
			}

			openedAt := time.Now()
			ps := &stream.PlaybackState{
				Path:        path,
				Hash:        hash,
				OpenedAt:    openedAt,
				ConfirmedAt: openedAt,
				IsHealthy:   true,
				IsPaused:    true,
			}
			reg.Store(path, ps)

			check := buildHandleGCChecker(fsys, reg)

			time.Sleep(18 * time.Minute)
			ps.SetPaused(false)
			time.Sleep(2 * time.Second)

			counts := check()
			if counts.Leaked() != 0 {
				t.Fatalf("expected 0 leaked handles right after resume following 18m pause, got %d (%+v)", counts.Leaked(), counts)
			}

			time.Sleep(fuse.HandleIdleWindow + time.Second)
			countsAfter := check()
			if countsAfter.Leaked() != 1 {
				t.Fatalf("expected 1 leaked handle once post-resume idle window expires, got %d (%+v)", countsAfter.Leaked(), countsAfter)
			}
		})
	})

	t.Run("ConfirmedPausedDoesNotMaskOtherLeakedHandle", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const (
				pausedPath = "/movies/paused.mkv"
				pausedHash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
				leakedPath = "/movies/leaked.mkv"
				leakedHash = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
			)
			reg := stream.NewRegistry()
			fsys := fuse.New(fuse.Config{
				SourcePath: "/movies",
				Playback:   reg,
				Telemetry:  telemetry.New(telemetry.Options{}),
			})
			defer fsys.Close()

			pausedNode := fsys.NewFileNode(&fuse.Metadata{
				Path: pausedPath,
				URL:  "http://127.0.0.1/stream?link=" + pausedHash + "&index=1",
				Size: 100 << 20,
			}, nil)
			if _, _, errno := pausedNode.Open(context.Background(), 0); errno != 0 {
				t.Fatalf("Open pausedNode failed: errno=%v", errno)
			}

			leakedNode := fsys.NewFileNode(&fuse.Metadata{
				Path: leakedPath,
				URL:  "http://127.0.0.1/stream?link=" + leakedHash + "&index=1",
				Size: 100 << 20,
			}, nil)
			if _, _, errno := leakedNode.Open(context.Background(), 0); errno != 0 {
				t.Fatalf("Open leakedNode failed: errno=%v", errno)
			}

			openedAt := time.Now()
			reg.Store(pausedPath, &stream.PlaybackState{
				Path:        pausedPath,
				Hash:        pausedHash,
				OpenedAt:    openedAt,
				ConfirmedAt: openedAt,
				IsHealthy:   true,
				IsPaused:    true,
			})

			check := buildHandleGCChecker(fsys, reg)

			time.Sleep(10 * time.Minute)

			counts := check()
			if counts.Live != 2 || counts.InUse != 1 || counts.Paused != 0 || counts.Leaked() != 1 {
				t.Fatalf("unexpected HandleCounts = %+v (leaked=%d), want Live=2 InUse=1 Paused=0 Leaked=1", counts, counts.Leaked())
			}
		})
	})
}
