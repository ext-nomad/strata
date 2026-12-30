package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"strata/internal/config"
	"strata/internal/fuse"
)

const (
	restartExitCode    = 75
	healthcheckTimeout = 4 * time.Second
	defaultMetricsPort = 9080
	defaultConfigPath  = "/config/config.json"
	defaultRootPath    = "/state"
	defaultSourcePath  = "/mnt/mkv-real"
	defaultMountPath   = "/mnt/mkv-virtual"
	procMountsPath     = "/proc/mounts"
	containerDirPerm   = 0755
)

type procMount struct {
	mountPoint string
	fsType     string
}

var procMountUnescaper = strings.NewReplacer(
	`\040`, " ",
	`\011`, "\t",
	`\012`, "\n",
	`\134`, `\`,
)

func parseProcMounts(r io.Reader) []procMount {
	var mounts []procMount
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 3 {
			continue
		}
		mounts = append(mounts, procMount{
			mountPoint: filepath.Clean(procMountUnescaper.Replace(fields[1])),
			fsType:     fields[2],
		})
	}
	return mounts
}

func readProcMounts(path string) ([]procMount, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return parseProcMounts(f), nil
}

func pathIsPersistent(path string, mounts []procMount) bool {
	if path == "" {
		return false
	}
	p := filepath.Clean(path)
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		p = filepath.Clean(resolved)
	}
	mountSet := make(map[string]struct{}, len(mounts))
	for _, m := range mounts {
		mountSet[m.mountPoint] = struct{}{}
	}
	for p != "/" && p != "." && p != "" {
		if _, ok := mountSet[p]; ok {
			return true
		}
		parent := filepath.Dir(p)
		if parent == p {
			break
		}
		p = parent
	}
	return false
}

func findMount(path string, mounts []procMount) (procMount, bool) {
	target := filepath.Clean(path)
	var found procMount
	ok := false
	for _, m := range mounts {
		if m.mountPoint == target {
			found = m
			ok = true
		}
	}
	return found, ok
}

func emitLazyUnmountHint(mountPath, hostMountHint string, stderr io.Writer) {
	hintPath := mountPath
	if hostMountHint != "" {
		hintPath = hostMountHint
	}
	_, _ = fmt.Fprintf(stderr, "Mount at %s is stale or unreadable.\n", mountPath)
	_, _ = fmt.Fprintln(stderr, "If Docker restart/start still fails, lazily unmount the host bind source and retry:")
	_, _ = fmt.Fprintf(stderr, "  sudo umount -l %s\n", hintPath)
}

func cleanupStaleFUSEMount(
	mountPath, hostMountHint string,
	mounts []procMount,
	unmount func(string) error,
	stat func(string) (os.FileInfo, error),
	stderr io.Writer,
) error {
	m, mounted := findMount(mountPath, mounts)
	if !mounted {
		return nil
	}
	if !strings.HasPrefix(m.fsType, "fuse") {
		_, _ = fmt.Fprintf(stderr, "Non-FUSE mountpoint at %s (Docker bind), leaving intact.\n", mountPath)
		return nil
	}
	if _, err := stat(mountPath); err == nil {
		_, _ = fmt.Fprintf(stderr, "Stale FUSE mount detected at %s, cleaning up...\n", mountPath)
	} else {
		_, _ = fmt.Fprintf(stderr, "Unreadable stale FUSE mount detected at %s, cleaning up...\n", mountPath)
		emitLazyUnmountHint(mountPath, hostMountHint, stderr)
	}
	if unmount != nil {
		_ = unmount(mountPath)
	}
	if _, err := stat(mountPath); err != nil {
		emitLazyUnmountHint(mountPath, hostMountHint, stderr)
		return fmt.Errorf("stale mount at %s remains unreadable: %w", mountPath, err)
	}
	return nil
}

func probeHealthcheck(rawURL string) error {
	client := &http.Client{
		Timeout:   healthcheckTimeout,
		Transport: &http.Transport{Proxy: nil},
	}
	resp, err := client.Get(rawURL)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return nil
}

func resolveMetricsPort() int {
	prevOut := log.Writer()
	log.SetOutput(io.Discard)
	cfg := config.LoadConfig()
	log.SetOutput(prevOut)
	if cfg.Network.MetricsPort > 0 {
		return cfg.Network.MetricsPort
	}
	return defaultMetricsPort
}

func executeHealthcheck() int {
	port := resolveMetricsPort()
	url := fmt.Sprintf("http://127.0.0.1:%d/metrics", port)
	if err := probeHealthcheck(url); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "healthcheck failed: %v\n", err)
		return 1
	}
	return 0
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func emitPersistenceWarning(dir, rootPath string, stderr io.Writer) {
	_, _ = fmt.Fprintln(stderr, "===============================================================")
	_, _ = fmt.Fprintf(stderr, "WARNING: %s is NOT on a mounted volume.\n", dir)
	_, _ = fmt.Fprintln(stderr)
	_, _ = fmt.Fprintln(stderr, "  Torrents, the peer port and every other setting stored there")
	_, _ = fmt.Fprintln(stderr, "  are DISCARDED when this container is removed. A later")
	_, _ = fmt.Fprintln(stderr, "  'docker rm' + 'docker run' comes back with the defaults.")
	_, _ = fmt.Fprintln(stderr)
	_, _ = fmt.Fprintf(stderr, "  Fix it by mounting a host directory on %s:\n", rootPath)
	_, _ = fmt.Fprintf(stderr, "    -v /opt/strata/state:%s\n", rootPath)
	_, _ = fmt.Fprintln(stderr, "===============================================================")
}

func supervise(
	sigCh <-chan os.Signal,
	runChild func(sigCh <-chan os.Signal) (exitCode int, stopped bool),
	unmount func() error,
	stderr io.Writer,
) int {
	for {
		exitCode, stopped := runChild(sigCh)
		if unmount != nil {
			_ = unmount()
		}
		if !stopped {
			select {
			case <-sigCh:
				stopped = true
			default:
			}
		}
		if stopped || exitCode != restartExitCode {
			return exitCode
		}
		_, _ = fmt.Fprintln(stderr, "Restart requested from the Control Panel")
	}
}

func runStrataChild(exe, rootPath, sourcePath, mountPath string, sigCh <-chan os.Signal) (int, bool) {
	cmd := exec.Command(exe, "--path", rootPath, sourcePath, mountPath)
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "Failed to start strata: %v\n", err)
		return 1, true
	}

	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()

	stopped := false
	var waitErr error
waitLoop:
	for {
		select {
		case sig := <-sigCh:
			stopped = true
			if cmd.Process != nil {
				_ = cmd.Process.Signal(sig)
			}
		case waitErr = <-done:
			break waitLoop
		}
	}

	if waitErr == nil {
		return 0, stopped
	}
	var exitErr *exec.ExitError
	if errors.As(waitErr, &exitErr) {
		return exitErr.ExitCode(), stopped
	}
	_, _ = fmt.Fprintf(os.Stderr, "strata wait error: %v\n", waitErr)
	return 1, stopped
}

func executeEntrypoint() int {
	configPath := envOrDefault("CONFIG_PATH", defaultConfigPath)
	if err := os.Setenv("CONFIG_PATH", configPath); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "Failed to set CONFIG_PATH: %v\n", err)
		return 1
	}
	rootPath := envOrDefault("ROOT_PATH", defaultRootPath)
	sourcePath := envOrDefault("SOURCE_PATH", defaultSourcePath)
	mountPath := envOrDefault("MOUNT_PATH", defaultMountPath)
	stateDir := envOrDefault("STATE_DIR", rootPath)
	logDir := envOrDefault("LOG_DIR", filepath.Join(rootPath, "logs"))
	if err := os.Setenv("LOG_DIR", logDir); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "Failed to set LOG_DIR: %v\n", err)
		return 1
	}
	hostMountHint := os.Getenv("HOST_MOUNT_HINT")

	for _, dir := range []string{sourcePath, rootPath, stateDir, logDir} {
		if err := os.MkdirAll(dir, containerDirPerm); err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "Failed to create directory %s: %v\n", dir, err)
			return 1
		}
	}

	mounts, _ := readProcMounts(procMountsPath)
	cleanRoot := filepath.Clean(rootPath)
	for i, dir := range []string{rootPath, stateDir} {
		cleanDir := filepath.Clean(dir)
		if i > 0 && (cleanDir == cleanRoot || cleanRoot == "/" || strings.HasPrefix(cleanDir, strings.TrimSuffix(cleanRoot, "/")+"/")) {
			continue
		}
		if !pathIsPersistent(dir, mounts) {
			emitPersistenceWarning(dir, rootPath, os.Stderr)
		}
	}

	if err := cleanupStaleFUSEMount(mountPath, hostMountHint, mounts, fuse.Unmount, os.Stat, os.Stderr); err != nil {
		return 1
	}
	if err := os.MkdirAll(mountPath, containerDirPerm); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "Failed to create mount directory %s: %v\n", mountPath, err)
		return 1
	}

	fi, err := os.Stat(configPath)
	if err != nil || fi.IsDir() {
		_, _ = fmt.Fprintf(os.Stderr, "Missing required config file at %s\n", configPath)
		return 1
	}

	exe, err := os.Executable()
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "Failed to resolve executable path: %v\n", err)
		return 1
	}

	sigCh := make(chan os.Signal, 4)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	return supervise(
		sigCh,
		func(sc <-chan os.Signal) (int, bool) {
			now := time.Now()
			zone, _ := now.Zone()
			_, _ = fmt.Fprintf(os.Stderr, "Starting strata (Timezone: %s, Time: %s)\n", zone, now.Format(time.RFC1123))
			return runStrataChild(exe, rootPath, sourcePath, mountPath, sc)
		},
		func() error {
			return fuse.Unmount(mountPath)
		},
		os.Stderr,
	)
}
