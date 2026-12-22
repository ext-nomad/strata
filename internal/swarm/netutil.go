package swarm

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base32"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/iplist"
	"github.com/anacrolix/torrent/metainfo"
	"golang.org/x/time/rate"

	"strata/pkg/logging"
)

var logger = logging.New("Swarm")

var defTrackers = []string{
	// Tier 1: Most reliable & fast (UDP)
	"udp://tracker.opentrackr.org:1337/announce",
	"udp://open.stealth.si:80/announce",
	"udp://tracker.torrent.eu.org:451/announce",
	"udp://exodus.desync.com:6969/announce",
	"udp://explodie.org:6969/announce",
	"udp://open.demonii.com:1337/announce",

	// Tier 2: Global reliable
	"udp://tracker.dler.org:6969/announce",
	"udp://tracker.openbittorrent.com:6969/announce",
	"udp://tracker.theoks.net:6969/announce",

	// Tier 3: HTTP/HTTPS fallback
	"http://tracker.opentrackr.org:1337/announce",
	"https://tracker.lilithraws.org:443/announce",

	// RuTracker anonymous announce
	"http://bt.t-ru.org/ann?magnet",
	"http://bt2.t-ru.org/ann?magnet",
	"http://bt3.t-ru.org/ann?magnet",
	"http://bt4.t-ru.org/ann?magnet",
}

var trackersListURLs = []string{
	"https://raw.githubusercontent.com/ngosang/trackerslist/master/trackers_best.txt",
	"https://ngosang.github.io/trackerslist/trackers_best.txt",
	"https://cdn.jsdelivr.net/gh/ngosang/trackerslist@master/trackers_best.txt",
	"https://raw.githack.com/ngosang/trackerslist/master/trackers_best.txt",
}

const (
	trackersFetchTimeout    = 5 * time.Second
	trackersRefreshInterval = 12 * time.Hour
	maxTrackersListBytes    = 1 << 20
)

// ParseLink parses a magnet URL, HTTP(S) URL to a .torrent, or a local file path into a TorrentSpec.
func ParseLink(link string) (*torrent.TorrentSpec, error) {
	urlLink, err := url.Parse(link)
	if err != nil {
		return nil, err
	}

	switch strings.ToLower(urlLink.Scheme) {
	case "magnet":
		return fromMagnet(urlLink.String())
	case "http", "https":
		return fromHTTP(urlLink.String())
	case "":
		return fromMagnet("magnet:?xt=urn:btih:" + urlLink.Path)
	case "file":
		return fromFile(urlLink.Path)
	default:
		return nil, fmt.Errorf("unknown scheme: %s", urlLink.Scheme)
	}
}

func fromMagnet(link string) (*torrent.TorrentSpec, error) {
	mag, err := metainfo.ParseMagnetUri(link)
	if err != nil {
		return nil, err
	}

	var trackers [][]string
	if len(mag.Trackers) > 0 {
		trackers = [][]string{mag.Trackers}
	}

	var peerAddrs []string
	if len(mag.Params["x.pe"]) > 0 {
		peerAddrs = append(peerAddrs, mag.Params["x.pe"]...)
	}

	return &torrent.TorrentSpec{
		AddTorrentOpts: torrent.AddTorrentOpts{
			InfoBytes: nil,
			InfoHash:  mag.InfoHash,
		},
		Trackers:    trackers,
		PeerAddrs:   peerAddrs,
		DisplayName: mag.DisplayName,
	}, nil
}

func fromHTTP(link string) (*torrent.TorrentSpec, error) {
	req, err := http.NewRequest("GET", link, nil)
	if err != nil {
		return nil, err
	}

	client := &http.Client{
		Timeout: 60 * time.Second,
	}
	req.Header.Set("User-Agent", "DWL/1.1.1 (Torrent)")

	resp, err := client.Do(req)
	if er, ok := err.(*url.Error); ok {
		if strings.HasPrefix(er.URL, "magnet:") {
			return fromMagnet(er.URL)
		}
	}
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("http error: %s", resp.Status)
	}

	minfo, err := metainfo.Load(resp.Body)
	if err != nil {
		return nil, err
	}
	info, err := minfo.UnmarshalInfo()
	if err != nil {
		return nil, err
	}
	mag, err := minfo.MagnetV2()
	if err != nil {
		return nil, err
	}

	return &torrent.TorrentSpec{
		AddTorrentOpts: torrent.AddTorrentOpts{
			InfoBytes: minfo.InfoBytes,
			InfoHash:  minfo.HashInfoBytes(),
		},
		Trackers:    [][]string{mag.Trackers},
		DisplayName: info.Name,
	}, nil
}

func fromFile(path string) (*torrent.TorrentSpec, error) {
	if runtime.GOOS == "windows" && strings.HasPrefix(path, "/") {
		path = strings.TrimPrefix(path, "/")
	}
	minfo, err := metainfo.LoadFromFile(path)
	if err != nil {
		return nil, err
	}
	info, err := minfo.UnmarshalInfo()
	if err != nil {
		return nil, err
	}
	mag, err := minfo.MagnetV2()
	if err != nil {
		return nil, err
	}

	return &torrent.TorrentSpec{
		AddTorrentOpts: torrent.AddTorrentOpts{
			InfoBytes: minfo.InfoBytes,
			InfoHash:  minfo.HashInfoBytes(),
		},
		Trackers:    [][]string{mag.Trackers},
		DisplayName: info.Name,
	}, nil
}

// ParseInfoHash parses a 40-character hex or 32-character base32 hash into metainfo.Hash.
func ParseInfoHash(s string) (metainfo.Hash, error) {
	var h metainfo.Hash
	s = strings.TrimSpace(s)
	if len(s) == 40 {
		_, err := hex.Decode(h[:], []byte(s))
		return h, err
	}
	if len(s) == 32 {
		b, err := base32.StdEncoding.DecodeString(strings.ToUpper(s))
		if err != nil {
			return h, err
		}
		copy(h[:], b)
		return h, nil
	}
	return h, fmt.Errorf("invalid infohash length: %d", len(s))
}

// CompareFilePaths performs natural sort comparison on file paths (numbers compared numerically).
func compareFilePaths(first, second string) bool {
	prefixLen := len(commonPrefix(first, second))
	for prefixLen > 0 && unicode.IsDigit(rune(first[prefixLen-1])) {
		prefixLen--
	}
	resultStr1 := first[prefixLen:]
	resultStr2 := second[prefixLen:]
	num1, err1 := numberPrefix(resultStr1)
	num2, err2 := numberPrefix(resultStr2)

	if err1 == nil && err2 == nil {
		if num1 == num2 {
			return resultStr1 < resultStr2
		}
		return num1 < num2
	}
	if err1 == nil {
		return true
	} else if err2 == nil {
		return false
	}
	return resultStr1 < resultStr2
}

func commonPrefix(first, second string) string {
	var result strings.Builder
	minLength := len(first)
	if len(second) < minLength {
		minLength = len(second)
	}
	for i := 0; i < minLength; i++ {
		if first[i] != second[i] {
			break
		}
		result.WriteByte(first[i])
	}
	return result.String()
}

func numberPrefix(str string) (int, error) {
	var result strings.Builder
	for i := 0; i < len(str); i++ {
		if !unicode.IsDigit(rune(str[i])) {
			break
		}
		result.WriteByte(str[i])
	}
	return strconv.Atoi(result.String())
}

// Limit creates a rate.Limiter for a given byte-per-second limit.
func rateLimiter(bytesPerSec int) *rate.Limiter {
	l := rate.NewLimiter(rate.Inf, 0)
	if bytesPerSec > 0 {
		b := bytesPerSec
		if b < 16*1024 {
			b = 16 * 1024
		}
		l = rate.NewLimiter(rate.Limit(bytesPerSec), b)
	}
	return l
}

// PeerIDRandom generates a random peer ID with the given prefix.
func peerIDRandom(prefix string) string {
	if len(prefix) >= 20 {
		return prefix[:20]
	}
	randomBytes := make([]byte, 32)
	if _, err := rand.Read(randomBytes); err != nil {
		panic(err)
	}
	return prefix + base32.StdEncoding.EncodeToString(randomBytes)[:20-len(prefix)]
}

// ValidateProxyScheme reports whether the URL scheme is supported for proxies.
func validateProxyScheme(scheme string) bool {
	switch strings.ToLower(scheme) {
	case "http", "https", "socks5", "socks5h", "socks4", "socks4a":
		return true
	default:
		return false
	}
}

// ValidateProxyMode reports whether the proxy mode is supported by the engine.
func validateProxyMode(mode string) error {
	switch mode {
	case proxyModeTracker:
		return nil
	default:
		return fmt.Errorf("proxy mode %q is not supported: this core has no SOCKS dialer for the peer and the DHT traffic", mode)
	}
}

// trackerLoader manages dynamic tracker list loading per engine instance.
type trackerLoader struct {
	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	loaded []string
	wg     sync.WaitGroup
	client *http.Client
}

func newTrackerLoader() *trackerLoader {
	ctx, cancel := context.WithCancel(context.Background())
	return &trackerLoader{
		ctx:    ctx,
		cancel: cancel,
		client: &http.Client{},
	}
}

func (tl *trackerLoader) setProxy(fn func(*http.Request) (*url.URL, error)) {
	if fn == nil {
		fn = http.ProxyFromEnvironment
	}
	tl.client = &http.Client{
		Transport: &http.Transport{
			Proxy: fn,
		},
	}
}

func (tl *trackerLoader) start(onLoaded func([]string)) {
	tl.wg.Add(1)
	go func() {
		defer tl.wg.Done()
		tl.retryLoadTrackers(onLoaded)
	}()
}

func (tl *trackerLoader) stop() {
	tl.cancel()
	tl.wg.Wait()
}

func (tl *trackerLoader) trackers() []string {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	if len(tl.loaded) == 0 {
		return append([]string(nil), defTrackers...)
	}
	return append([]string(nil), tl.loaded...)
}

func (tl *trackerLoader) trackersFromFile(stateDir string) []string {
	name := "trackers.txt"
	if stateDir != "" {
		name = filepath.Join(stateDir, "trackers.txt")
	}
	buf, err := os.ReadFile(name)
	if err == nil {
		return parseTrackerLines(buf)
	}
	return nil
}

func (tl *trackerLoader) retryLoadTrackers(onLoaded func([]string)) {
	delay := 30 * time.Second
	attempt := 1
	everLoaded := false

	for {
		list, err := tl.loadNewTracker()
		if err == nil {
			tl.mu.Lock()
			tl.loaded = list
			n := len(list)
			tl.mu.Unlock()

			if everLoaded {
				logger.Printf("Tracker list refreshed: %d trackers", n)
			} else {
				logger.Printf("Tracker list loaded: %d trackers", n)
			}
			everLoaded = true
			delay = 30 * time.Second
			attempt = 1

			if onLoaded != nil {
				onLoaded(list)
			}

			if !waitOrStop(tl.ctx, trackersRefreshInterval) {
				return
			}
			continue
		} else if tl.ctx.Err() != nil {
			return
		} else {
			tl.mu.Lock()
			loadedCount := len(tl.loaded)
			tl.mu.Unlock()

			if loadedCount > 0 {
				logger.Printf("Tracker list refresh failed (attempt %d): %v — keeping %d loaded trackers, retrying in %v", attempt, err, loadedCount, delay)
			} else {
				logger.Printf("Tracker list download failed (attempt %d): %v — using %d built-in trackers, retrying in %v", attempt, err, len(defTrackers), delay)
			}
		}

		if !waitOrStop(tl.ctx, delay) {
			return
		}
		if delay < 30*time.Minute {
			delay *= 2
		}
		attempt++
	}
}

func (tl *trackerLoader) loadNewTracker() ([]string, error) {
	var errs []error
	for _, u := range trackersListURLs {
		ret, err := tl.fetchTrackersFromURL(u)
		if err != nil {
			if tl.ctx.Err() != nil {
				return nil, fmt.Errorf("tracker fetch aborted: %w", tl.ctx.Err())
			}
			errs = append(errs, fmt.Errorf("%s: %w", u, err))
			continue
		}
		merged := mergeTrackers(ret, defTrackers)
		return merged, nil
	}
	return nil, fmt.Errorf("all %d mirrors failed: %w", len(trackersListURLs), errors.Join(errs...))
}

func (tl *trackerLoader) fetchTrackersFromURL(u string) ([]string, error) {
	ctx, cancel := context.WithTimeout(tl.ctx, trackersFetchTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := tl.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}

	buf, err := io.ReadAll(io.LimitReader(resp.Body, maxTrackersListBytes+1))
	if err != nil {
		return nil, err
	}
	if len(buf) > maxTrackersListBytes {
		return nil, fmt.Errorf("body over %d bytes", maxTrackersListBytes)
	}
	ret := parseTrackerLines(buf)
	if len(ret) == 0 {
		return nil, fmt.Errorf("no announce URL in %d bytes", len(buf))
	}
	return ret, nil
}

func waitOrStop(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func isLocalRetrackerHost(host string) bool {
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	return strings.HasSuffix(h, ".local") ||
		strings.HasSuffix(h, ".lan") ||
		strings.HasSuffix(h, ".home") ||
		strings.HasSuffix(h, ".internal")
}

func isLocalRetrackerURL(rawURL string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u == nil {
		return false
	}
	return isLocalRetrackerHost(u.Hostname())
}

func normalizeTrackerURL(rawURL string, allowIPv6 bool) (string, bool) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return "", false
	}
	u, err := url.Parse(trimmed)
	if err != nil || u == nil {
		return "", false
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "http", "https", "udp", "udp4", "udp6", "ws", "wss":
	default:
		return "", false
	}
	if scheme == "udp6" && !allowIPv6 {
		return "", false
	}
	host := u.Hostname()
	if host == "" || isLocalRetrackerHost(host) {
		return "", false
	}
	if !allowIPv6 {
		if ip := net.ParseIP(host); ip != nil && ip.To4() == nil {
			return "", false
		}
	}
	port := u.Port()
	if scheme == "udp" || scheme == "udp4" || scheme == "udp6" {
		if port == "" {
			return "", false
		}
		p, convErr := strconv.Atoi(port)
		if convErr != nil || p < 1 || p > 65535 {
			return "", false
		}
	}
	u.Scheme = scheme
	hostLower := strings.ToLower(host)
	if port != "" {
		u.Host = net.JoinHostPort(hostLower, port)
	} else if strings.Contains(hostLower, ":") {
		u.Host = "[" + hostLower + "]"
	} else {
		u.Host = hostLower
	}
	for strings.HasSuffix(u.Path, "/announce/announce") {
		u.Path = strings.TrimSuffix(u.Path, "/announce")
	}
	return u.String(), true
}

func parseTrackerLines(buf []byte) []string {
	var ret []string
	for _, s := range strings.Split(string(buf), "\n") {
		if norm, ok := normalizeTrackerURL(s, true); ok {
			ret = append(ret, norm)
		}
	}
	return ret
}

func mergeTrackers(lists ...[]string) []string {
	seen := make(map[string]struct{})
	var ret []string
	for _, list := range lists {
		for _, t := range list {
			norm, ok := normalizeTrackerURL(t, true)
			if !ok {
				continue
			}
			if _, dup := seen[norm]; dup {
				continue
			}
			seen[norm] = struct{}{}
			ret = append(ret, norm)
		}
	}
	return ret
}

// ParseBlocklistFile parses an IP blocklist file in P2P format with optional description filter.
func parseBlocklistFile(path string, filter *regexp.Regexp) (iplist.Ranger, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var ranges []iplist.Range
	lineCount := 0
	errorCount := 0
	filtered := 0

	for scanner.Scan() {
		lineCount++
		r, ok, err := iplist.ParseBlocklistP2PLine(scanner.Bytes())
		if err != nil {
			errorCount++
			continue
		}
		if !ok {
			continue
		}
		if filter != nil && !filter.MatchString(r.Description) {
			filtered++
			continue
		}
		ranges = append(ranges, r)
	}

	if err := scanner.Err(); err != nil {
		logger.Printf("Scanner error during blocklist parse: %v", err)
	}

	if len(ranges) > 0 {
		sort.Slice(ranges, func(i, j int) bool {
			return bytes.Compare(ranges[i].First, ranges[j].First) < 0
		})
		if filtered > 0 {
			logger.Printf("Read ranges: %d (Total lines: %d, Errors: %d, Filtered out: %d)", len(ranges), lineCount, errorCount, filtered)
		} else {
			logger.Printf("Read ranges: %d (Total lines: %d, Errors: %d)", len(ranges), lineCount, errorCount)
		}
		return iplist.New(ranges), nil
	}

	if err := scanner.Err(); err != nil {
		logger.Printf("No ranges loaded from blocklist! (Lines read: %d, Errors: %d)", lineCount, errorCount)
		return nil, err
	}
	logger.Printf("No ranges loaded from blocklist! (Lines read: %d, Errors: %d)", lineCount, errorCount)
	return nil, fmt.Errorf("no valid ranges parsed (lines read: %d, errors: %d)", lineCount, errorCount)
}
