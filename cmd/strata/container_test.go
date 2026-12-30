package main

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"syscall"
	"testing"
)

func TestProbeHealthcheck(t *testing.T) {
	okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer okSrv.Close()

	if err := probeHealthcheck(okSrv.URL); err != nil {
		t.Fatalf("expected 200 OK to succeed, got %v", err)
	}

	failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer failSrv.Close()

	if err := probeHealthcheck(failSrv.URL); err == nil {
		t.Fatal("expected 500 response to fail")
	}

	deadURL := okSrv.URL
	okSrv.Close()
	if err := probeHealthcheck(deadURL); err == nil {
		t.Fatal("expected unreachable server to fail")
	}
}

func TestPathIsPersistent(t *testing.T) {
	sample := strings.Join([]string{
		"overlay / overlay rw 0 0",
		"/dev/sda1 /state ext4 rw 0 0",
		"/dev/sdb1 /mnt/my\\040media ext4 rw 0 0",
	}, "\n")
	mounts := parseProcMounts(strings.NewReader(sample))

	if pathIsPersistent("/unmounted/dir", mounts) {
		t.Fatal("expected /unmounted/dir not to be persistent")
	}
	if pathIsPersistent("/", mounts) {
		t.Fatal("expected / not to be treated as persistent")
	}
	if !pathIsPersistent("/state", mounts) {
		t.Fatal("expected /state to be persistent")
	}
	if !pathIsPersistent("/state/logs/strata.log", mounts) {
		t.Fatal("expected nested path under /state to be persistent")
	}
	if !pathIsPersistent("/mnt/my media/sub", mounts) {
		t.Fatal("expected mount point with escaped space to match")
	}
}

func TestCleanupStaleFUSEMount(t *testing.T) {
	t.Run("ReadableStaleFUSE", func(t *testing.T) {
		var buf bytes.Buffer
		unmounted := false
		mounts := []procMount{{mountPoint: "/mnt/mkv-virtual", fsType: "fuse.strata"}}
		err := cleanupStaleFUSEMount(
			"/mnt/mkv-virtual",
			"/host/mkv-virtual",
			mounts,
			func(p string) error {
				unmounted = true
				return nil
			},
			func(string) (os.FileInfo, error) { return nil, nil },
			&buf,
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !unmounted {
			t.Fatal("expected unmount to be called for stale FUSE mount")
		}
		if !strings.Contains(buf.String(), "Stale FUSE mount detected") {
			t.Fatalf("unexpected output: %q", buf.String())
		}
	})

	t.Run("UnreadableRecoversAfterUnmount", func(t *testing.T) {
		var buf bytes.Buffer
		unmounted := false
		statCalls := 0
		mounts := []procMount{{mountPoint: "/mnt/mkv-virtual", fsType: "fuse.strata"}}
		err := cleanupStaleFUSEMount(
			"/mnt/mkv-virtual",
			"/host/mkv-virtual",
			mounts,
			func(string) error {
				unmounted = true
				return nil
			},
			func(string) (os.FileInfo, error) {
				statCalls++
				if statCalls == 1 {
					return nil, errors.New("transport endpoint is not connected")
				}
				return nil, nil
			},
			&buf,
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !unmounted {
			t.Fatal("expected unmount to be called")
		}
		if !strings.Contains(buf.String(), "sudo umount -l /host/mkv-virtual") {
			t.Fatalf("expected host mount hint in output, got %q", buf.String())
		}
	})

	t.Run("UnreadableFailsAfterUnmount", func(t *testing.T) {
		var buf bytes.Buffer
		mounts := []procMount{{mountPoint: "/mnt/mkv-virtual", fsType: "fuse3"}}
		err := cleanupStaleFUSEMount(
			"/mnt/mkv-virtual",
			"/host/mkv-virtual",
			mounts,
			func(string) error { return nil },
			func(string) (os.FileInfo, error) { return nil, errors.New("stale") },
			&buf,
		)
		if err == nil {
			t.Fatal("expected error when mount stays unreadable after unmount")
		}
		if !strings.Contains(buf.String(), "sudo umount -l /host/mkv-virtual") {
			t.Fatalf("expected lazy unmount hint in output, got %q", buf.String())
		}
	})

	t.Run("NonFUSEBindMountLeftIntact", func(t *testing.T) {
		var buf bytes.Buffer
		unmounted := false
		mounts := []procMount{{mountPoint: "/mnt/mkv-virtual", fsType: "ext4"}}
		err := cleanupStaleFUSEMount(
			"/mnt/mkv-virtual",
			"",
			mounts,
			func(string) error {
				unmounted = true
				return nil
			},
			func(string) (os.FileInfo, error) { return nil, nil },
			&buf,
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if unmounted {
			t.Fatal("must not unmount non-FUSE Docker bind mount")
		}
		if !strings.Contains(buf.String(), "leaving intact") {
			t.Fatalf("unexpected output: %q", buf.String())
		}
	})
}

func TestSuperviseLoop(t *testing.T) {
	t.Run("RestartsOnExit75ThenExitsZero", func(t *testing.T) {
		var buf bytes.Buffer
		sigCh := make(chan os.Signal, 2)
		runs := 0
		unmounts := 0
		code := supervise(
			sigCh,
			func(<-chan os.Signal) (int, bool) {
				runs++
				if runs == 1 {
					return restartExitCode, false
				}
				return 0, false
			},
			func() error {
				unmounts++
				return nil
			},
			&buf,
		)
		if code != 0 || runs != 2 || unmounts != 2 {
			t.Fatalf("got code=%d runs=%d unmounts=%d, want 0, 2, 2", code, runs, unmounts)
		}
		if !strings.Contains(buf.String(), "Restart requested") {
			t.Fatalf("expected restart log message, got %q", buf.String())
		}
	})

	t.Run("StopsOnNonRestartExitCode", func(t *testing.T) {
		var buf bytes.Buffer
		sigCh := make(chan os.Signal, 2)
		runs := 0
		code := supervise(
			sigCh,
			func(<-chan os.Signal) (int, bool) {
				runs++
				return 2, false
			},
			nil,
			&buf,
		)
		if code != 2 || runs != 1 {
			t.Fatalf("got code=%d runs=%d, want 2, 1", code, runs)
		}
	})

	t.Run("SignalPreventsRestartOnExit75", func(t *testing.T) {
		var buf bytes.Buffer
		sigCh := make(chan os.Signal, 2)
		runs := 0
		code := supervise(
			sigCh,
			func(<-chan os.Signal) (int, bool) {
				runs++
				return restartExitCode, true
			},
			nil,
			&buf,
		)
		if code != restartExitCode || runs != 1 {
			t.Fatalf("got code=%d runs=%d, want %d, 1", code, runs, restartExitCode)
		}

		sigCh <- syscall.SIGTERM
		runs = 0
		code = supervise(
			sigCh,
			func(<-chan os.Signal) (int, bool) {
				runs++
				return restartExitCode, false
			},
			nil,
			&buf,
		)
		if code != restartExitCode || runs != 1 {
			t.Fatalf("queued signal: got code=%d runs=%d, want %d, 1", code, runs, restartExitCode)
		}
	})
}
