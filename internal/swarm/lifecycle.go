package swarm

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sort"
	"strings"
	"sync"
	"time"

	"strata/internal/policy"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
)

const (
	registrationRetryDelay    = 15 * time.Second
	readPathRegistrationWait  = 2 * time.Second
	reacquireRegistrationWait = 5 * time.Second
)

// ErrMetadataTimeout indicates metadata retrieval timed out before any info dict arrived.
var ErrMetadataTimeout = errors.New("torrent metadata timeout")

// ErrTorrentClosedWhileWaking indicates the torrent closed before metadata arrived during Wake.
var ErrTorrentClosedWhileWaking = errors.New("torrent closed while waiting for metadata")

// AddTorrent adds a torrent spec to the Engine and attaches L2 caching and trackers.
func (e *Engine) AddTorrent(spec *torrent.TorrentSpec, title string) (*Torrent, error) {
	if spec == nil {
		return nil, errors.New("nil torrent spec")
	}

	hash := spec.InfoHash
	hashHex := hash.HexString()

	e.cfgMu.RLock()
	mode := e.cfg.RetrackersMode
	allowIPv6 := e.cfg.EnableIPv6
	e.cfgMu.RUnlock()

	switch mode {
	case 1:
		spec.Trackers = append(spec.Trackers, [][]string{e.trackers.trackers()}...)
	case 2:
		spec.Trackers = nil
	case 3:
		spec.Trackers = [][]string{e.trackers.trackers()}
	}

	if fileTrackers := e.trackers.trackersFromFile(e.getStateDir()); len(fileTrackers) > 0 {
		spec.Trackers = append(spec.Trackers, [][]string{fileTrackers}...)
	}
	spec.Trackers = filterTrackerTiers(spec.Trackers, allowIPv6)

	e.torrentsMu.RLock()
	existing := e.torrents[hash]
	e.torrentsMu.RUnlock()

	if existing != nil {
		tor := existing.Underlying()
		if tor != nil {
			existing.releasePending.Store(false)
			newTiers := existing.mergeSpecTrackers(spec.Trackers)
			existing.addExpiredTime(e.disconnectTimeout())
			if len(newTiers) > 0 {
				tor.AddTrackers(newTiers)
			}
			addSpecPeerAddrs(tor, spec.PeerAddrs)
			e.saveTorrentDebounced(existing)
			return existing, nil
		}
	}

	if e.store != nil {
		if cached, err := e.store.GetTorrent(hash); err == nil && cached != nil && cached.TorrentSpec != nil {
			if len(spec.InfoBytes) == 0 && len(cached.TorrentSpec.InfoBytes) > 0 {
				spec.InfoBytes = cached.TorrentSpec.InfoBytes
			}
			if len(spec.PeerAddrs) == 0 && len(cached.TorrentSpec.PeerAddrs) > 0 {
				spec.PeerAddrs = cached.TorrentSpec.PeerAddrs
			}
			spec.Trackers = mergeTrackerTiers(spec.Trackers, cached.TorrentSpec.Trackers, allowIPv6)
		}
	}

	if e.client == nil {
		return nil, errors.New("torrent client not started")
	}

	tor, _, err := e.client.AddTorrentSpec(spec)
	if err != nil {
		return nil, fmt.Errorf("client add torrent: %w", err)
	}

	t := newTorrent(spec, title, e)
	t.tor = tor
	tor.SetRateLimiters(t.downloadLimiter, nil)
	if hasGotInfo(tor) {
		t.attachCache(tor)
		t.Stat = TorrentWorking
		t.Size = tor.Length()
	}

	e.torrentsMu.Lock()
	if existing, ok := e.torrents[hash]; ok && existing != nil {
		e.torrentsMu.Unlock()
		existing.releasePending.Store(false)
		exTor := existing.Underlying()
		if t.tor != nil && t.tor != exTor {
			t.drop()
		}
		newTiers := existing.mergeSpecTrackers(spec.Trackers)
		existing.addExpiredTime(e.disconnectTimeout())
		if len(newTiers) > 0 && exTor != nil {
			exTor.AddTrackers(newTiers)
		}
		addSpecPeerAddrs(exTor, spec.PeerAddrs)
		e.saveTorrentDebounced(existing)
		return existing, nil
	}
	e.torrents[hash] = t
	e.torrentsMu.Unlock()

	e.closedHashes.Delete(hash)

	e.saveTorrentDebounced(t)

	e.log().Printf("Torrent added: %s (%s)", title, hashHex)
	return t, nil
}

// GetTorrent returns the torrent, resurrecting from TorrentStore if available and not closed.
func (e *Engine) GetTorrent(hashHex string) *Torrent {
	hash, err := ParseInfoHash(hashHex)
	if err != nil {
		return nil
	}

	timeout := e.disconnectTimeout()

	e.torrentsMu.RLock()
	torr := e.torrents[hash]
	e.torrentsMu.RUnlock()

	if torr != nil {
		torr.releasePending.Store(false)
		torr.addExpiredTime(timeout)
		return torr
	}

	if e.isClosed(hash) {
		return nil
	}

	if e.store != nil {
		rec, err := e.store.GetTorrent(hash)
		if err == nil && rec != nil && rec.TorrentSpec != nil {
			release, owner := e.beginRegistration(hashHex)
			if !owner {
				return e.waitForRegistration(context.Background(), hashHex, readPathRegistrationWait)
			}
			defer release()
			t, err := e.AddTorrent(rec.TorrentSpec, rec.Title)
			if err != nil {
				e.recordRegistrationFailure(hashHex)
				return nil
			}
			return t
		}
	}
	return nil
}

// PeekTorrent returns the torrent from memory only (never resurrects from store).
func (e *Engine) PeekTorrent(hashHex string) *Torrent {
	hash, err := ParseInfoHash(hashHex)
	if err != nil {
		return nil
	}
	e.torrentsMu.RLock()
	defer e.torrentsMu.RUnlock()
	return e.torrents[hash]
}

// GetTorrentByHash returns the torrent by InfoHash from memory only.
func (e *Engine) GetTorrentByHash(hash metainfo.Hash) *Torrent {
	e.torrentsMu.RLock()
	defer e.torrentsMu.RUnlock()
	return e.torrents[hash]
}

// DropTorrent drops an active torrent without deleting its state or warmup cache.
func (e *Engine) DropTorrent(hashHex string) {
	if t := e.PeekTorrent(hashHex); t != nil {
		t.Close()
	}
}

// RemoveTorrent deletes a torrent from RAM and persistent store, and triggers cleanup.
func (e *Engine) RemoveTorrent(hashHex string) error {
	hash, err := ParseInfoHash(hashHex)
	if err != nil {
		return err
	}

	e.torrentsMu.Lock()
	t, ok := e.torrents[hash]
	if ok {
		delete(e.torrents, hash)
	}
	e.torrentsMu.Unlock()

	if t != nil {
		t.Close()
	}

	if e.store != nil {
		_ = e.store.DeleteTorrent(hash)
	}

	e.notifyRemoveTorrent(strings.ToLower(hashHex))
	return nil
}

// ReleaseTorrent releases a torrent when streaming sessions no longer need it.
func (e *Engine) ReleaseTorrent(hash string, fileID int) bool {
	if hash == "" {
		return false
	}
	if tr := e.SetStreamingPriority(hash, false); tr != nil {
		tr.SetAggressiveMode(false, 0)
	}
	if parsed, err := ParseInfoHash(hash); err == nil && e.hasInFlightWake(parsed) {
		if tr := e.PeekTorrent(hash); tr != nil && !tr.GotInfo() {
			tr.releasePending.Store(true)
			return true
		}
	}
	e.DropTorrent(hash)
	return true
}

// ListTorrents returns all currently loaded torrents in memory.
func (e *Engine) ListTorrents() []*Torrent {
	e.torrentsMu.RLock()
	defer e.torrentsMu.RUnlock()

	res := make([]*Torrent, 0, len(e.torrents))
	for _, t := range e.torrents {
		if t != nil {
			res = append(res, t)
		}
	}
	return res
}

// ListActiveTorrents returns torrents currently in working state or active with metadata.
func (e *Engine) ListActiveTorrents() []*Torrent {
	e.torrentsMu.RLock()
	candidates := make([]*Torrent, 0, len(e.torrents))
	for _, t := range e.torrents {
		if t != nil {
			candidates = append(candidates, t)
		}
	}
	e.torrentsMu.RUnlock()

	res := make([]*Torrent, 0, len(candidates))
	for _, t := range candidates {
		t.mu.Lock()
		stat := t.Stat
		tor := t.tor
		t.mu.Unlock()

		if stat != TorrentClosed && hasGotInfo(tor) {
			t.attachCache(tor)
			t.mu.Lock()
			if t.Stat == TorrentClosed || t.tor == nil {
				t.mu.Unlock()
				continue
			}
			if t.Stat != TorrentWorking {
				t.Stat = TorrentWorking
			}
			if t.Size == 0 {
				t.Size = tor.Length()
			}
			t.mu.Unlock()
			res = append(res, t)
		}
	}
	return res
}

// ListAllTorrents returns all torrents, combining active memory torrents with closed records from store,
// sorted by Timestamp DESC.
func (e *Engine) ListAllTorrents() []*Torrent {
	e.torrentsMu.RLock()
	seen := make(map[metainfo.Hash]struct{}, len(e.torrents))
	res := make([]*Torrent, 0, len(e.torrents))
	for h, t := range e.torrents {
		if t != nil {
			seen[h] = struct{}{}
			res = append(res, t)
		}
	}
	e.torrentsMu.RUnlock()

	if e.store != nil {
		recs, err := e.store.ListTorrents()
		if err == nil {
			for _, rec := range recs {
				if rec == nil || rec.TorrentSpec == nil {
					continue
				}
				h := rec.TorrentSpec.InfoHash
				if _, ok := seen[h]; !ok {
					seen[h] = struct{}{}
					t := &Torrent{
						Spec:      rec.TorrentSpec,
						Title:     rec.Title,
						Timestamp: rec.Timestamp,
						Stat:      TorrentClosed,
						engine:    e,
						closed:    make(chan struct{}),
					}
					res = append(res, t)
				}
			}
		}
	}

	sort.Slice(res, func(i, j int) bool {
		t1 := res[i]
		t2 := res[j]
		if t1.Timestamp != t2.Timestamp {
			return t1.Timestamp > t2.Timestamp
		}
		return t1.Title > t2.Title
	})
	return res
}

// ReacquireTorrent re-registers a torrent for a session that lost its handle.
func (e *Engine) ReacquireTorrent(hash string) bool {
	if e == nil || hash == "" {
		return false
	}
	timeout := e.disconnectTimeout()
	if t := e.PeekTorrent(hash); t != nil && t.Underlying() != nil {
		t.releasePending.Store(false)
		t.addExpiredTime(timeout)
		return true
	}
	h, err := ParseInfoHash(hash)
	if err != nil {
		return false
	}
	if e.store != nil {
		rec, err := e.store.GetTorrent(h)
		if err == nil && rec != nil && rec.TorrentSpec != nil {
			release, owner := e.beginRegistration(hash)
			if !owner {
				if tr := e.waitForRegistration(context.Background(), hash, reacquireRegistrationWait); tr != nil && tr.Underlying() != nil {
					tr.addExpiredTime(timeout)
					return true
				}
				return false
			}
			defer release()
			t, err := e.AddTorrent(rec.TorrentSpec, rec.Title)
			if err != nil || t == nil || t.Underlying() == nil {
				e.recordRegistrationFailure(hash)
				return false
			}
			t.addExpiredTime(timeout)
			return true
		}
	}
	if tr := e.waitForRegistration(context.Background(), hash, reacquireRegistrationWait); tr != nil && tr.Underlying() != nil {
		tr.releasePending.Store(false)
		tr.addExpiredTime(timeout)
		return true
	}
	return false
}

// Wake initiates an asynchronous torrent fetch from magnet or hash.
func (e *Engine) Wake(ctx context.Context, magnetURL string, fileIdx int) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	spec, err := ParseLink(magnetURL)
	if err != nil {
		return fmt.Errorf("wake parse link: %w", err)
	}
	spec.Trackers = filterTrackerTiers(spec.Trackers, e.enableIPv6())

	hash := spec.InfoHash
	hashHex := hash.HexString()

	wakeDeadline := time.Now().Add(policy.WakeTimeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(wakeDeadline) {
		wakeDeadline = dl
	}

	endAsyncWake := e.BeginAsyncWake(hashHex)
	defer endAsyncWake()

	var t *Torrent
	if existing := e.PeekTorrent(hashHex); existing != nil && existing.Underlying() != nil {
		t = existing
		t.releasePending.Store(false)
		t.addExpiredTime(e.disconnectTimeout())
		if tor := existing.Underlying(); tor != nil {
			newTiers := existing.mergeSpecTrackers(spec.Trackers)
			if len(newTiers) > 0 {
				tor.AddTrackers(newTiers)
			}
			addSpecPeerAddrs(tor, spec.PeerAddrs)
		}
	}

	if t == nil {
		var err error
		t, err = e.registerTorrent(ctx, hashHex, spec, wakeDeadline)
		if err != nil {
			return err
		}
	}

	var tor *torrent.Torrent
	if t != nil {
		tor = t.Underlying()
	}
	if tor == nil {
		return fmt.Errorf("torrent closed while waking: %s", hashHex)
	}

	fetchedFromSwarm := !hasGotInfo(tor)
	if fetchedFromSwarm {
		remaining := time.Until(wakeDeadline)
		if remaining <= 0 {
			remaining = 5 * time.Second
		}
		timer := time.NewTimer(remaining)
		defer timer.Stop()

		onMetadataTimeout := func() error {
			e.log().Printf("Metadata timeout for %s", hashHex)
			e.NotifyReachability(hashHex, false)
			if t.releasePending.Swap(false) || !t.isPriority.Load() {
				t.Close()
			}
			return fmt.Errorf("%w (%v): %s", ErrMetadataTimeout, policy.WakeTimeout, hashHex)
		}

		select {
		case <-tor.GotInfo():
		case <-tor.Closed():
			t.releasePending.Store(false)
			return fmt.Errorf("%w: %s", ErrTorrentClosedWhileWaking, hashHex)
		case <-timer.C:
			return onMetadataTimeout()
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return onMetadataTimeout()
			}
			if t.releasePending.Swap(false) || !t.isPriority.Load() {
				t.Close()
			}
			return ctx.Err()
		}
	}

	if !hasGotInfo(tor) {
		return fmt.Errorf("torrent metadata unavailable after wake: %s", hashHex)
	}

	t.attachCache(tor)
	t.mu.Lock()
	if t.Stat == TorrentClosed || t.tor == nil {
		t.mu.Unlock()
		return fmt.Errorf("torrent closed while waking: %s", hashHex)
	}
	t.Stat = TorrentWorking
	t.Size = tor.Length()
	t.mu.Unlock()
	t.syncInfoBytes(tor)
	_ = t.SortedFileStats()
	t.addExpiredTime(e.disconnectTimeout())
	if fetchedFromSwarm {
		e.NotifyReachability(hashHex, true)
	}
	endAsyncWake()
	e.forceSaveTorrent(t)
	if t.releasePending.Swap(false) && !t.isPriority.Load() {
		t.Close()
	}

	return nil
}

type asyncWakeEntry struct {
	done chan struct{}
	refs int
}

func (e *Engine) hasInFlightWake(hash metainfo.Hash) bool {
	if e == nil {
		return false
	}
	e.inFlightWakesMu.Lock()
	entry, exists := e.inFlightWakes[hash.HexString()]
	active := exists && entry != nil && entry.refs > 0
	e.inFlightWakesMu.Unlock()
	return active
}

// BeginAsyncWake marks a hash as having an asynchronous wake in progress.
func (e *Engine) BeginAsyncWake(hash string) func() {
	hash = strings.ToLower(strings.TrimSpace(hash))
	e.inFlightWakesMu.Lock()
	defer e.inFlightWakesMu.Unlock()

	entry, exists := e.inFlightWakes[hash]
	if !exists {
		entry = &asyncWakeEntry{done: make(chan struct{})}
		e.inFlightWakes[hash] = entry
	}
	entry.refs++

	var once sync.Once
	return func() {
		once.Do(func() {
			e.inFlightWakesMu.Lock()
			defer e.inFlightWakesMu.Unlock()
			if cur, exists := e.inFlightWakes[hash]; exists && cur == entry {
				cur.refs--
				if cur.refs <= 0 {
					delete(e.inFlightWakes, hash)
					close(cur.done)
				}
			}
		})
	}
}

func (e *Engine) waitForAsyncWake(ctx context.Context, hash string, timeout time.Duration) bool {
	hash = strings.ToLower(strings.TrimSpace(hash))
	e.inFlightWakesMu.Lock()
	entry, exists := e.inFlightWakes[hash]
	e.inFlightWakesMu.Unlock()

	if !exists || entry == nil {
		return false
	}

	tm := time.NewTimer(timeout)
	defer tm.Stop()

	var done <-chan struct{}
	if ctx != nil {
		done = ctx.Done()
	}

	select {
	case <-entry.done:
		return true
	case <-tm.C:
		return false
	case <-done:
		return false
	}
}

type registrationGate struct {
	done chan struct{}
}

// BeginRegistration acquires single-flight registration ownership for a hash.
func (e *Engine) beginRegistration(hashHex string) (release func(), owner bool) {
	hashHex = strings.ToLower(strings.TrimSpace(hashHex))
	if at, failed := e.failedRegistrations.Load(hashHex); failed {
		if t, ok := at.(time.Time); ok && time.Since(t) < registrationRetryDelay {
			return func() {}, false
		}
	}
	gate := &registrationGate{done: make(chan struct{})}
	actual, loaded := e.registrationGates.LoadOrStore(hashHex, gate)
	if loaded {
		return func() {}, false
	}
	var once sync.Once
	release = func() {
		once.Do(func() {
			e.registrationGates.CompareAndDelete(hashHex, actual)
			close(gate.done)
		})
	}
	return release, true
}

func (e *Engine) recordRegistrationFailure(hashHex string) {
	e.failedRegistrations.Store(strings.ToLower(strings.TrimSpace(hashHex)), time.Now())
}

func (e *Engine) hasRecentRegistrationFailure(hashHex string) bool {
	hashHex = strings.ToLower(strings.TrimSpace(hashHex))
	if _, inFlight := e.registrationGates.Load(hashHex); inFlight {
		return false
	}
	v, ok := e.failedRegistrations.Load(hashHex)
	if !ok {
		return false
	}
	t, ok := v.(time.Time)
	if !ok {
		return false
	}
	return time.Since(t) < registrationRetryDelay
}

// SetPriorityHolder adds or removes a keyed priority claim on the torrent.
func (e *Engine) SetPriorityHolder(hash, key string, active bool) *Torrent {
	t := e.PeekTorrent(hash)
	if t != nil {
		if active {
			t.releasePending.Store(false)
		}
		t.setPriorityHolder(key, active)
	}
	return t
}

// SetStreamingPriority sets priority streaming flag for a torrent.
func (e *Engine) SetStreamingPriority(hash string, active bool) *Torrent {
	t := e.PeekTorrent(hash)
	if t != nil {
		if active {
			t.releasePending.Store(false)
		}
		t.setPriority(active)
	}
	return t
}

// ActivePeers returns the number of active peers connected for a given hash.
func (e *Engine) ActivePeers(hash string) int {
	t := e.PeekTorrent(hash)
	if t == nil {
		return 0
	}
	tor := t.Underlying()
	if tor == nil {
		return 0
	}
	return tor.Stats().ActivePeers
}

// PieceLength returns the piece length in bytes for a torrent, or 0 if unknown.
func (e *Engine) PieceLength(hash string) int64 {
	t := e.PeekTorrent(hash)
	if t == nil {
		return 0
	}
	return t.pieceLength()
}

// ActiveHashes returns list of hex hashes for all currently held torrents.
func (e *Engine) ActiveHashes() []string {
	e.torrentsMu.RLock()
	defer e.torrentsMu.RUnlock()

	hashes := make([]string, 0, len(e.torrents))
	for h := range e.torrents {
		hashes = append(hashes, h.HexString())
	}
	return hashes
}

// CleanupHashes cleans up inactive references and returns the number of cleaned entries.
func (e *Engine) CleanupHashes() int {
	var closed []metainfo.Hash
	e.closedHashes.Range(func(key, _ any) bool {
		if h, ok := key.(metainfo.Hash); ok {
			closed = append(closed, h)
		}
		return true
	})
	for _, h := range closed {
		e.closedHashes.Delete(h)
	}
	return len(closed)
}

func (e *Engine) registerTorrent(ctx context.Context, hash string, spec *torrent.TorrentSpec, deadline time.Time) (*Torrent, error) {
	release, owner := e.beginRegistration(hash)
	if owner {
		defer release()
		title := ""
		if spec != nil && spec.DisplayName != "" {
			title = spec.DisplayName
		}
		t, err := e.AddTorrent(spec, title)
		if err != nil {
			e.recordRegistrationFailure(hash)
			return nil, err
		}
		return t, nil
	}

	remaining := time.Until(deadline)
	if remaining <= 0 {
		return nil, fmt.Errorf("registration wait budget exhausted for %s", hash)
	}
	t := e.waitForRegistration(ctx, hash, remaining)
	if t == nil {
		return nil, fmt.Errorf("torrent registration timed out: %s", hash)
	}
	return t, nil
}

func (e *Engine) waitForRegistration(ctx context.Context, hash string, timeout time.Duration) *Torrent {
	if timeout <= 0 {
		return nil
	}
	deadline := time.Now().Add(timeout)
	normHash := strings.ToLower(strings.TrimSpace(hash))

	for {
		if t := e.PeekTorrent(hash); t != nil {
			return t
		}
		if ctx != nil && ctx.Err() != nil {
			return nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil
		}
		if v, ok := e.registrationGates.Load(normHash); ok {
			gate := v.(*registrationGate)
			timer := time.NewTimer(remaining)
			var ctxDone <-chan struct{}
			if ctx != nil {
				ctxDone = ctx.Done()
			}
			select {
			case <-gate.done:
				timer.Stop()
				continue
			case <-timer.C:
				return nil
			case <-ctxDone:
				timer.Stop()
				return nil
			}
		}
		if e.hasRecentRegistrationFailure(normHash) {
			return nil
		}
		if e.waitForAsyncWake(ctx, normHash, remaining) {
			continue
		}
		return e.PeekTorrent(hash)
	}
}

func (e *Engine) getTorrentOrPeek(hash string) *Torrent {
	if t := e.PeekTorrent(hash); t != nil {
		return t
	}
	if e.waitForAsyncWake(context.Background(), hash, readPathRegistrationWait) {
		if t := e.PeekTorrent(hash); t != nil {
			return t
		}
	}
	h, err := ParseInfoHash(hash)
	if err != nil {
		return nil
	}
	if e.isClosed(h) {
		return nil
	}
	rec := e.GetTorrent(hash)
	if rec != nil && rec.Underlying() != nil {
		return rec
	}
	if rec == nil {
		return nil
	}
	return e.waitForRegistration(context.Background(), hash, readPathRegistrationWait)
}

func (e *Engine) saveTorrentDebounced(t *Torrent) {
	if e.store == nil || t == nil {
		return
	}
	h := t.Hash()
	now := time.Now()
	if last, ok := e.lastSaveTimes.Load(h); ok {
		if now.Sub(last.(time.Time)) < 30*time.Second {
			return
		}
	}
	e.lastSaveTimes.Store(h, now)
	e.forceSaveTorrent(t)
}

func (e *Engine) forceSaveTorrent(t *Torrent) {
	if e.store == nil || t == nil {
		return
	}
	t.mu.Lock()
	spec := t.Spec
	title := t.Title
	ts := t.Timestamp
	t.mu.Unlock()

	rec := &TorrentRecord{
		TorrentSpec: spec,
		Title:       title,
		Timestamp:   ts,
	}
	_ = e.store.SaveTorrent(rec)
}

func addSpecPeerAddrs(tor *torrent.Torrent, addrs []string) {
	if tor == nil || len(addrs) == 0 {
		return
	}
	peers := make([]torrent.PeerInfo, 0, len(addrs))
	for _, raw := range addrs {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if ap, err := netip.ParseAddrPort(raw); err == nil {
			peers = append(peers, torrent.PeerInfo{
				Addr:   net.TCPAddrFromAddrPort(ap),
				Source: torrent.PeerSourceDirect,
			})
			continue
		}
		if tcpAddr, err := net.ResolveTCPAddr("tcp", raw); err == nil {
			peers = append(peers, torrent.PeerInfo{
				Addr:   tcpAddr,
				Source: torrent.PeerSourceDirect,
			})
		}
	}
	if len(peers) > 0 {
		tor.AddPeers(peers)
	}
}

func (t *Torrent) mergeSpecTrackers(extra [][]string) [][]string {
	t.mu.Lock()
	defer t.mu.Unlock()

	var base [][]string
	if t.Spec != nil {
		base = t.Spec.Trackers
	}
	allowIPv6 := t.engine != nil && t.engine.enableIPv6()
	merged := mergeTrackerTiers(base, extra, allowIPv6)
	newTiers := diffTrackerTiers(base, merged)
	if len(newTiers) > 0 && t.Spec != nil {
		specCopy := *t.Spec
		specCopy.Trackers = merged
		t.Spec = &specCopy
	}
	return newTiers
}

func filterTrackerTiers(tiers [][]string, allowIPv6 bool) [][]string {
	seen := make(map[string]struct{})
	var out [][]string
	for _, tier := range tiers {
		var filtered []string
		for _, tr := range tier {
			norm, ok := normalizeTrackerURL(tr, allowIPv6)
			if !ok {
				continue
			}
			if _, dup := seen[norm]; dup {
				continue
			}
			seen[norm] = struct{}{}
			filtered = append(filtered, norm)
		}
		if len(filtered) > 0 {
			out = append(out, filtered)
		}
	}
	return out
}

func mergeTrackerTiers(base, extra [][]string, allowIPv6 bool) [][]string {
	seen := make(map[string]bool)
	var out [][]string
	for _, tier := range base {
		var clean []string
		for _, tr := range tier {
			norm, ok := normalizeTrackerURL(tr, allowIPv6)
			if !ok {
				continue
			}
			if !seen[norm] {
				seen[norm] = true
				clean = append(clean, norm)
			}
		}
		if len(clean) > 0 {
			out = append(out, clean)
		}
	}
	var missing []string
	for _, tier := range extra {
		for _, tr := range tier {
			norm, ok := normalizeTrackerURL(tr, allowIPv6)
			if !ok {
				continue
			}
			if !seen[norm] {
				seen[norm] = true
				missing = append(missing, norm)
			}
		}
	}
	if len(missing) > 0 {
		out = append(out, missing)
	}
	return out
}

func diffTrackerTiers(oldTiers, mergedTiers [][]string) [][]string {
	oldSet := make(map[string]struct{})
	for _, tier := range oldTiers {
		for _, tr := range tier {
			oldSet[tr] = struct{}{}
		}
	}
	var newTiers [][]string
	for _, tier := range mergedTiers {
		var newTier []string
		for _, tr := range tier {
			if _, ok := oldSet[tr]; !ok {
				newTier = append(newTier, tr)
			}
		}
		if len(newTier) > 0 {
			newTiers = append(newTiers, newTier)
		}
	}
	return newTiers
}
