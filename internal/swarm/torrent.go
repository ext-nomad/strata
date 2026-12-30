package swarm

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"golang.org/x/time/rate"

	"strata/internal/policy"
)

// ReaderSwarmControl describes the per-stream swarm control intent of a single StreamReader.
type ReaderSwarmControl struct {
	RateLimitKB  int
	Braking      bool
	Backpressure bool
	Priority     bool
}

// Torrent wraps anacrolix/torrent.Torrent with L2 cache, lifecycle management, and telemetry.
type Torrent struct {
	Title     string
	Spec      *torrent.TorrentSpec
	Stat      TorrentStat
	Timestamp int64
	Size      int64

	tor    *torrent.Torrent
	mu     sync.Mutex
	engine *Engine
	cache  atomic.Pointer[l2Cache]

	downloadRateLimitKB atomic.Int64
	downloadLimiter     *rate.Limiter
	readerControls      map[*StreamReader]ReaderSwarmControl
	priorityHolders     map[string]struct{}
	hasRateOverride     bool
	overrideRateLimitKB int
	hasPushedBraking    bool
	lastPushedBraking   bool
	boundedReaders      int

	downloadSpeed       float64
	uploadSpeed         float64
	bytesReadUsefulData int64
	bytesWrittenData    int64
	lastTimeSpeed       time.Time

	expiredTime    time.Time
	isPriority     atomic.Bool
	releasePending atomic.Bool

	closed     chan struct{}
	closedOnce sync.Once

	cachedFileStats []FileStat
	cachedStatsOnce sync.Once
}

func newTorrent(spec *torrent.TorrentSpec, title string, eng *Engine) *Torrent {
	t := &Torrent{
		Title:           title,
		Spec:            spec,
		Stat:            TorrentAdded,
		Timestamp:       time.Now().Unix(),
		engine:          eng,
		downloadLimiter: rate.NewLimiter(rate.Inf, 64<<10),
		closed:          make(chan struct{}),
		lastTimeSpeed:   time.Now(),
	}
	timeout := eng.disconnectTimeout()
	t.expiredTime = time.Now().Add(timeout)
	return t
}

func (t *Torrent) Underlying() *torrent.Torrent {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.tor
}

func (t *Torrent) Hash() metainfo.Hash {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.tor != nil {
		return t.tor.InfoHash()
	}
	if t.Spec != nil {
		return t.Spec.InfoHash
	}
	return metainfo.Hash{}
}

// SetDownloadRateLimit overrides the per-torrent download rate limit in KB/s (0 = unlimited).
func (t *Torrent) SetDownloadRateLimit(kb int) {
	if t == nil {
		return
	}
	if kb < 0 {
		kb = 0
	}
	t.mu.Lock()
	if kb > 0 {
		t.hasRateOverride = true
		t.overrideRateLimitKB = kb
	} else {
		t.hasRateOverride = false
		t.overrideRateLimitKB = 0
	}
	t.recomputeControlLocked()
	t.mu.Unlock()
}

// DownloadRateLimit returns the effective per-torrent download rate limit in KB/s.
func (t *Torrent) DownloadRateLimit() int {
	if t == nil {
		return 0
	}
	return int(t.downloadRateLimitKB.Load())
}

func (t *Torrent) setReaderControl(r *StreamReader, ctrl ReaderSwarmControl) {
	if t == nil || r == nil {
		return
	}
	if ctrl.RateLimitKB < 0 {
		ctrl.RateLimitKB = 0
	}
	t.mu.Lock()
	if r.closed.Load() {
		t.mu.Unlock()
		return
	}
	if prev, ok := t.readerControls[r]; ok && prev == ctrl {
		t.mu.Unlock()
		return
	}
	if t.readerControls == nil {
		t.readerControls = make(map[*StreamReader]ReaderSwarmControl)
	}
	t.readerControls[r] = ctrl
	t.recomputeControlLocked()
	t.mu.Unlock()
}

func (t *Torrent) clearReaderControl(r *StreamReader) {
	if t == nil || r == nil {
		return
	}
	t.mu.Lock()
	if _, ok := t.readerControls[r]; ok {
		delete(t.readerControls, r)
		t.recomputeControlLocked()
	}
	t.mu.Unlock()
}

func (t *Torrent) setReaderDownloadRateLimit(r *StreamReader, kb int) {
	if t == nil || r == nil {
		return
	}
	if kb < 0 {
		kb = 0
	}
	t.mu.Lock()
	if r.closed.Load() {
		t.mu.Unlock()
		return
	}
	if t.readerControls == nil {
		t.readerControls = make(map[*StreamReader]ReaderSwarmControl)
	}
	ctrl := t.readerControls[r]
	ctrl.RateLimitKB = max(0, kb)
	t.readerControls[r] = ctrl
	t.recomputeControlLocked()
	t.mu.Unlock()
}

func (t *Torrent) clearReaderDownloadRateLimit(r *StreamReader) {
	t.clearReaderControl(r)
}

func (t *Torrent) setPriorityHolder(key string, active bool) {
	if t == nil || key == "" {
		return
	}
	t.mu.Lock()
	if active {
		if t.priorityHolders == nil {
			t.priorityHolders = make(map[string]struct{})
		}
		t.priorityHolders[key] = struct{}{}
	} else {
		delete(t.priorityHolders, key)
	}
	t.recomputeControlLocked()
	t.mu.Unlock()
}

func (t *Torrent) clearAllPriorityHolders() {
	if t == nil {
		return
	}
	t.mu.Lock()
	clear(t.priorityHolders)
	t.recomputeControlLocked()
	t.mu.Unlock()
}

func (t *Torrent) incBoundedReaders() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.boundedReaders++
	t.recomputeControlLocked()
	t.mu.Unlock()
}

func (t *Torrent) decBoundedReaders() {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.boundedReaders > 0 {
		t.boundedReaders--
	}
	t.recomputeControlLocked()
	t.mu.Unlock()
}

func (t *Torrent) recomputeControlLocked() {
	effective := 0
	if t.hasRateOverride {
		effective = t.overrideRateLimitKB
	} else if t.boundedReaders == 0 && len(t.readerControls) > 0 {
		sum := 0
		nonBPCount := 0
		unconstrained := false
		for _, ctrl := range t.readerControls {
			if ctrl.Backpressure {
				continue
			}
			nonBPCount++
			if ctrl.RateLimitKB <= 0 {
				unconstrained = true
				break
			}
			sum += ctrl.RateLimitKB
		}
		if nonBPCount > 0 && !unconstrained {
			effective = sum
		}
	}
	t.downloadRateLimitKB.Store(int64(effective))
	if t.downloadLimiter != nil {
		applyRateLimit(t.downloadLimiter, effective)
	}

	allBraking := t.boundedReaders == 0 && len(t.readerControls) > 0
	if allBraking {
		for _, ctrl := range t.readerControls {
			if !ctrl.Braking {
				allBraking = false
				break
			}
		}
	}
	if t.tor != nil && (!t.hasPushedBraking || allBraking != t.lastPushedBraking) {
		t.tor.SetSwarmBraking(allBraking)
		t.hasPushedBraking = true
		t.lastPushedBraking = allBraking
	}

	allBP := t.boundedReaders == 0 && len(t.readerControls) > 0
	if allBP {
		for _, ctrl := range t.readerControls {
			if !ctrl.Backpressure {
				allBP = false
				break
			}
		}
	}
	if c := t.cache.Load(); c != nil {
		c.setAggregateBackpressure(allBP)
	}

	hasPriority := len(t.priorityHolders) > 0
	if !hasPriority {
		for _, ctrl := range t.readerControls {
			if ctrl.Priority {
				hasPriority = true
				break
			}
		}
	}
	wasPriority := t.isPriority.Swap(hasPriority)
	if wasPriority && !hasPriority && t.engine != nil {
		t.extendExpiredTimeLocked(t.engine.disconnectTimeout())
	}
}

func (t *Torrent) Info() *metainfo.Info {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.tor != nil {
		return t.tor.Info()
	}
	return nil
}

func (t *Torrent) Files() []*torrent.File {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.tor != nil {
		return t.tor.Files()
	}
	return nil
}

func (t *Torrent) SizeBytes() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.Size > 0 {
		return t.Size
	}
	if t.tor != nil {
		return t.tor.Length()
	}
	return 0
}

func (t *Torrent) BytesMissing() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.tor != nil {
		return t.tor.BytesMissing()
	}
	return 0
}

func (t *Torrent) pieceLength() int64 {
	if info := t.Info(); info != nil {
		return info.PieceLength
	}
	return 0
}

func hasGotInfo(tor *torrent.Torrent) bool {
	if tor == nil {
		return false
	}
	select {
	case <-tor.GotInfo():
		return true
	default:
		return false
	}
}

func (t *Torrent) syncInfoBytes(tor *torrent.Torrent) {
	if t == nil || tor == nil || !hasGotInfo(tor) {
		return
	}
	mi := tor.Metainfo()
	if len(mi.InfoBytes) == 0 {
		return
	}

	t.mu.Lock()
	if t.Spec != nil && len(t.Spec.InfoBytes) == 0 {
		specCopy := *t.Spec
		specCopy.InfoBytes = append([]byte(nil), mi.InfoBytes...)
		t.Spec = &specCopy
	}
	t.mu.Unlock()
}

func (t *Torrent) SortedFileStats() []FileStat {
	t.mu.Lock()
	tor := t.tor
	t.mu.Unlock()

	if !hasGotInfo(tor) {
		return nil
	}

	t.cachedStatsOnce.Do(func() {
		files := append([]*torrent.File(nil), tor.Files()...)
		sort.Slice(files, func(i, j int) bool {
			return compareFilePaths(files[i].Path(), files[j].Path())
		})
		stats := make([]FileStat, 0, len(files))
		for i, f := range files {
			stats = append(stats, FileStat{
				ID:     i + 1, // 1-based indexing for external consumers
				Path:   f.Path(),
				Length: f.Length(),
			})
		}
		t.cachedFileStats = stats
	})
	return t.cachedFileStats
}

func (t *Torrent) fileByID(fileID int) *torrent.File {
	if t == nil {
		return nil
	}
	if fileID > 0 {
		stats := t.SortedFileStats()
		var targetPath string
		for i := range stats {
			if stats[i].ID == fileID {
				targetPath = stats[i].Path
				break
			}
		}
		if targetPath != "" {
			for _, f := range t.Files() {
				if f != nil && f.Path() == targetPath {
					return f
				}
			}
		}
		return nil
	}
	files := t.Files()
	if len(files) == 1 {
		return files[0]
	}
	return nil
}

// FileCompletion returns (bytesCompleted, length, true) for a 1-based sorted FileID.
// For legacy callers passing fileID <= 0 on a single-file torrent, it falls back to that file.
func (t *Torrent) FileCompletion(fileID int) (completed, length int64, ok bool) {
	target := t.fileByID(fileID)
	if target == nil {
		return 0, 0, false
	}
	return target.BytesCompleted(), target.Length(), true
}

// FileBounds returns (offset, length, true) for a 1-based sorted FileID.
// For legacy callers passing fileID <= 0 on a single-file torrent, it falls back to that file.
func (t *Torrent) FileBounds(fileID int) (offset, length int64, ok bool) {
	target := t.fileByID(fileID)
	if target == nil {
		return 0, 0, false
	}
	return target.Offset(), target.Length(), true
}

// FilesForPiece returns the per-file byte overlaps for pieceIndex within this torrent.
func (t *Torrent) FilesForPiece(pieceIndex int, pieceLen int64) []FilePieceOverlap {
	if t == nil || pieceIndex < 0 || pieceLen <= 0 {
		return nil
	}
	stats := t.SortedFileStats()
	if len(stats) == 0 {
		return nil
	}
	files := t.Files()
	if len(files) == 0 {
		return nil
	}
	byPath := make(map[string]*torrent.File, len(files))
	for _, f := range files {
		if f != nil {
			byPath[f.Path()] = f
		}
	}

	pStart := int64(pieceIndex) * pieceLen
	pEndExcl := pStart + pieceLen

	var overlaps []FilePieceOverlap
	for i := range stats {
		st := stats[i]
		f := byPath[st.Path]
		if f == nil {
			continue
		}
		fStart := f.Offset()
		fLen := f.Length()
		fEndExcl := fStart + fLen
		ovStart := max(pStart, fStart)
		ovEndExcl := min(pEndExcl, fEndExcl)
		if ovStart < ovEndExcl {
			overlaps = append(overlaps, FilePieceOverlap{
				FileID:    st.ID,
				FileStart: ovStart - fStart,
				FileEnd:   ovEndExcl - fStart - 1,
				FileSize:  fLen,
			})
		}
	}
	return overlaps
}

func (t *Torrent) Status() TorrentStatus {
	t.mu.Lock()
	stat := t.Stat
	title := t.Title
	name := ""
	var infoHash metainfo.Hash
	if t.tor != nil {
		infoHash = t.tor.InfoHash()
	} else if t.Spec != nil {
		infoHash = t.Spec.InfoHash
	}
	h := infoHash.HexString()
	timestamp := t.Timestamp
	downSpeed := t.downloadSpeed
	upSpeed := t.uploadSpeed
	tor := t.tor
	t.mu.Unlock()

	size := t.SizeBytes()
	fileStats := t.SortedFileStats()

	var (
		loadedSize          int64
		bytesWritten        int64
		bytesWrittenData    int64
		bytesRead           int64
		bytesReadData       int64
		bytesReadUsefulData int64
		chunksWritten       int64
		chunksRead          int64
		chunksReadUseful    int64
		chunksReadWasted    int64
		piecesDirtiedGood   int64
		piecesDirtiedBad    int64
		totalPeers          int
		pendingPeers        int
		activePeers         int
		connectedSeeders    int
		halfOpenPeers       int
	)

	if tor != nil {
		name = tor.Name()
		loadedSize = tor.BytesCompleted()
		st := tor.Stats()
		bytesWritten = st.BytesWritten.Int64()
		bytesWrittenData = st.BytesWrittenData.Int64()
		bytesRead = st.BytesRead.Int64()
		bytesReadData = st.BytesReadData.Int64()
		bytesReadUsefulData = st.BytesReadUsefulData.Int64()
		chunksWritten = st.ChunksWritten.Int64()
		chunksRead = st.ChunksRead.Int64()
		chunksReadUseful = st.ChunksReadUseful.Int64()
		chunksReadWasted = st.ChunksReadWasted.Int64()
		piecesDirtiedGood = st.PiecesDirtiedGood.Int64()
		piecesDirtiedBad = st.PiecesDirtiedBad.Int64()
		totalPeers = st.TotalPeers
		pendingPeers = st.PendingPeers
		activePeers = st.ActivePeers
		connectedSeeders = st.ConnectedSeeders
		halfOpenPeers = st.HalfOpenPeers
	}

	var l2Cap, l2Filled int64
	var l2Pieces int
	if c := t.cache.Load(); c != nil {
		l2Cap, l2Filled, l2Pieces = c.Stats()
	}

	return TorrentStatus{
		Stat:                stat,
		StatString:          stat.String(),
		Title:               title,
		Hash:                h,
		Name:                name,
		Timestamp:           timestamp,
		TorrentSize:         size,
		LoadedSize:          loadedSize,
		DownloadSpeed:       downSpeed,
		UploadSpeed:         upSpeed,
		BytesWritten:        bytesWritten,
		BytesWrittenData:    bytesWrittenData,
		BytesRead:           bytesRead,
		BytesReadData:       bytesReadData,
		BytesReadUsefulData: bytesReadUsefulData,
		ChunksWritten:       chunksWritten,
		ChunksRead:          chunksRead,
		ChunksReadUseful:    chunksReadUseful,
		ChunksReadWasted:    chunksReadWasted,
		PiecesDirtiedGood:   piecesDirtiedGood,
		PiecesDirtiedBad:    piecesDirtiedBad,
		TotalPeers:          totalPeers,
		PendingPeers:        pendingPeers,
		ActivePeers:         activePeers,
		ConnectedSeeders:    connectedSeeders,
		HalfOpenPeers:       halfOpenPeers,
		IsPriority:          t.isPriority.Load(),
		DownloadRateLimitKB: t.DownloadRateLimit(),
		IsBackpressure:      t.IsBackpressure(),
		IsResponsive:        t.IsResponsive(),
		L2CapacityBytes:     l2Cap,
		L2FilledBytes:       l2Filled,
		L2PiecesCount:       l2Pieces,
		FileStats:           fileStats,
	}
}

func countUTPPeers(tor *torrent.Torrent) int {
	if tor == nil {
		return 0
	}
	utp := 0
	for _, pc := range tor.PeerConns() {
		if strings.Contains(pc.Network, "udp") {
			utp++
		}
	}
	return utp
}

func (t *Torrent) StatHighFreq() HighFreqStat {
	t.mu.Lock()
	speed := t.downloadSpeed
	tor := t.tor
	t.mu.Unlock()

	var active, seeders, utp int
	var loaded int64
	if tor != nil {
		st := tor.Stats()
		active = st.ActivePeers
		seeders = st.ConnectedSeeders
		utp = countUTPPeers(tor)
		loaded = tor.BytesCompleted()
	}

	return HighFreqStat{
		DownloadSpeed:    speed,
		ActivePeers:      active,
		ConnectedSeeders: seeders,
		UTPPeers:         utp,
		LoadedSize:       loaded,
	}
}

func (t *Torrent) IsPriority() bool {
	return t.isPriority.Load()
}

// SetAggressiveMode enables or disables aggressive download priority in the cache.
func (t *Torrent) SetAggressiveMode(enabled bool, masterLimit int) {
	if t == nil {
		return
	}
	if c := t.cache.Load(); c != nil {
		c.SetAggressive(enabled, masterLimit)
	}
}

func (t *Torrent) setPriority(active bool) {
	if active {
		t.setPriorityHolder("_legacy", true)
	} else {
		t.clearAllPriorityHolders()
	}
}

func (t *Torrent) IsBackpressure() bool {
	if c := t.cache.Load(); c != nil {
		return c.IsBackpressure()
	}
	return false
}

func (t *Torrent) SetBackpressure(active bool) bool {
	if c := t.cache.Load(); c != nil {
		changed := c.IsBackpressure() != active
		c.SetBackpressure(active)
		return changed
	}
	return false
}

func (t *Torrent) IsResponsive() bool {
	if t == nil {
		return true
	}
	if c := t.cache.Load(); c != nil {
		return c.IsResponsive()
	}
	if t.engine != nil {
		return t.engine.IsResponsive()
	}
	return true
}

func (t *Torrent) ResetShield() {
	if t == nil {
		return
	}
	if c := t.cache.Load(); c != nil {
		c.ResetShield()
	}
}

func (t *Torrent) GotInfo() bool {
	t.mu.Lock()
	if t.Stat == TorrentClosed {
		t.mu.Unlock()
		return false
	}
	if t.Stat == TorrentWorking && hasGotInfo(t.tor) {
		t.mu.Unlock()
		timeout := 30 * time.Second
		if t.engine != nil {
			timeout = t.engine.disconnectTimeout()
		}
		t.addExpiredTime(timeout)
		return true
	}
	t.Stat = TorrentGettingInfo
	t.mu.Unlock()

	return t.waitInfo()
}

func (t *Torrent) waitInfo() bool {
	t.mu.Lock()
	tor := t.tor
	t.mu.Unlock()

	if tor == nil {
		return false
	}

	timeout := policy.WakeTimeout
	if t.engine != nil {
		if dt := t.engine.disconnectTimeout(); dt > timeout {
			timeout = dt
		}
	}
	tm := time.NewTimer(timeout)
	defer tm.Stop()

	select {
	case <-tor.GotInfo():
		t.syncInfoBytes(tor)

		t.mu.Lock()
		if t.Stat == TorrentClosed || t.tor == nil {
			t.mu.Unlock()
			return false
		}
		t.Stat = TorrentWorking
		t.Size = tor.Length()
		t.mu.Unlock()

		t.attachCache(tor)
		_ = t.SortedFileStats()
		return true
	case <-t.closed:
		return false
	case <-tm.C:
		t.Close()
		return false
	}
}

func (t *Torrent) attachCache(tor *torrent.Torrent) {
	if t.cache.Load() == nil && t.engine != nil && t.engine.storage != nil {
		c := t.engine.storage.GetCache(tor.InfoHash())
		if c != nil {
			t.mu.Lock()
			if t.Stat == TorrentClosed {
				t.mu.Unlock()
				return
			}
			c.SetTorrent(tor)
			t.cache.Store(c)
			t.recomputeControlLocked()
			t.mu.Unlock()
		}
	}
}

func (t *Torrent) extendExpiredTimeLocked(d time.Duration) {
	if d <= 0 {
		return
	}
	cand := time.Now().Add(d)
	if cand.After(t.expiredTime) {
		t.expiredTime = cand
	}
}

func (t *Torrent) addExpiredTime(d time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.extendExpiredTimeLocked(d)
}

func (t *Torrent) AnnounceTracked(cb func(peers, errs, total int, failures []string)) {
	t.mu.Lock()
	tor := t.tor
	t.mu.Unlock()
	if tor != nil {
		tor.AnnounceTracked(cb)
	}
}

func (t *Torrent) Close() bool {
	closedNow := false
	t.closedOnce.Do(func() {
		closedNow = true
		close(t.closed)
		h := t.Hash()

		t.mu.Lock()
		t.Stat = TorrentClosed
		t.readerControls = nil
		t.priorityHolders = nil
		t.boundedReaders = 0
		t.hasRateOverride = false
		t.overrideRateLimitKB = 0
		t.hasPushedBraking = false
		t.lastPushedBraking = false
		t.downloadRateLimitKB.Store(0)
		t.isPriority.Store(false)
		t.mu.Unlock()

		replaced := false
		if t.engine != nil {
			t.engine.torrentsMu.Lock()
			if cur, ok := t.engine.torrents[h]; ok {
				if cur == t {
					delete(t.engine.torrents, h)
				} else {
					replaced = true
				}
			}
			t.engine.torrentsMu.Unlock()

			if !replaced {
				t.engine.markClosed(h)
			}
		}

		t.drop()

		if c := t.cache.Swap(nil); c != nil {
			_ = c.Close()
		} else if !replaced && t.engine != nil && t.engine.storage != nil {
			t.engine.storage.CloseHash(h)
		}
	})
	return closedNow
}

func (t *Torrent) drop() {
	if t.engine == nil {
		return
	}
	t.engine.dropMu.Lock()
	defer t.engine.dropMu.Unlock()

	t.mu.Lock()
	tor := t.tor
	t.tor = nil
	t.mu.Unlock()

	if tor != nil && t.engine.client != nil {
		tor.Drop()
	}
}

func (t *Torrent) updateStats() {
	t.mu.Lock()
	now := time.Now()
	diff := now.Sub(t.lastTimeSpeed).Seconds()
	if diff < 0.5 {
		t.mu.Unlock()
		return
	}

	if t.tor != nil {
		st := t.tor.Stats()
		readUseful := st.BytesReadUsefulData.Int64()
		writtenData := st.BytesWrittenData.Int64()

		if t.bytesReadUsefulData > 0 && readUseful >= t.bytesReadUsefulData {
			t.downloadSpeed = float64(readUseful-t.bytesReadUsefulData) / diff
		}
		if t.bytesWrittenData > 0 && writtenData >= t.bytesWrittenData {
			t.uploadSpeed = float64(writtenData-t.bytesWrittenData) / diff
		}

		t.bytesReadUsefulData = readUseful
		t.bytesWrittenData = writtenData
		t.lastTimeSpeed = now
	}
	t.mu.Unlock()

	if t.expired() {
		if t.engine != nil {
			t.engine.forceSaveTorrent(t)
		}
		t.Close()
	}
}

func (t *Torrent) expired() bool {
	if t.engine != nil && t.engine.hasInFlightWake(t.Hash()) {
		return false
	}
	if t.isPriority.Load() {
		return false
	}
	t.mu.Lock()
	stat := t.Stat
	exp := t.expiredTime
	t.mu.Unlock()

	if stat == TorrentGettingInfo {
		return false
	}
	if time.Now().Before(exp) {
		return false
	}
	c := t.cache.Load()
	if c == nil {
		return true
	}
	return c.ActiveReaderCount() == 0
}

func (t *Torrent) openStreamFileReader(ctx context.Context, fileID int, offset int64, targetBegin, targetEnd *atomic.Int64, deadlineState *playbackDeadlineState) (io.ReadCloser, error) {
	return t.openFileReaderOpts(ctx, fileID, offset, targetBegin, targetEnd, deadlineState, false, 0)
}

func (t *Torrent) openBoundedFileReader(ctx context.Context, fileID int, offset, length int64, targetBegin, targetEnd *atomic.Int64) (io.ReadCloser, error) {
	return t.openFileReaderOpts(ctx, fileID, offset, targetBegin, targetEnd, nil, true, length)
}

func (t *Torrent) openFileReaderOpts(ctx context.Context, fileID int, offset int64, targetBegin, targetEnd *atomic.Int64, deadlineState *playbackDeadlineState, bounded bool, maxReadahead int64) (io.ReadCloser, error) {
	if !t.GotInfo() {
		return nil, errors.New("torrent doesn't have info yet")
	}

	stats := t.SortedFileStats()
	var targetFileStat *FileStat
	for i := range stats {
		if stats[i].ID == fileID {
			targetFileStat = &stats[i]
			break
		}
	}
	if targetFileStat == nil {
		return nil, fmt.Errorf("file with id %d not found", fileID)
	}

	files := t.Files()
	var file *torrent.File
	for _, f := range files {
		if f != nil && f.Path() == targetFileStat.Path {
			file = f
			break
		}
	}
	if file == nil {
		return nil, fmt.Errorf("file with path %s not found in torrent", targetFileStat.Path)
	}

	t.mu.Lock()
	tor := t.tor
	t.mu.Unlock()
	if tor != nil {
		t.attachCache(tor)
	}

	c := t.cache.Load()
	if c == nil {
		return nil, errors.New("cannot create torrent reader: cache not attached")
	}

	reader := newL2ReaderOpts(file, c, t, t.engine, ctx, bounded, maxReadahead)
	if targetBegin != nil && targetEnd != nil {
		reader.setTargetRangeSourceNoRefresh(targetBegin, targetEnd)
	}
	if deadlineState != nil {
		reader.setDeadlineStateSource(deadlineState)
	}

	if offset > 0 {
		if _, err := reader.seekNoRefresh(offset, io.SeekStart); err != nil {
			_ = reader.Close()
			return nil, err
		}
	}

	if bounded {
		reader.SetReadahead(maxReadahead)
		reader.pushBoundedDeadlines()
	} else if deadlineState != nil {
		reader.syncDeadlines(time.Now(), true)
	}

	c.refreshPriorities()
	return reader, nil
}
