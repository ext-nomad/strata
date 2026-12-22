package e2e

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/iplist"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"strata/internal/cache"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/config"
	"strata/internal/fuse"
	"strata/internal/metadb"
	"strata/internal/policy"
	"strata/internal/stream"
	"strata/internal/swarm"
	"strata/internal/telemetry"
	"strata/internal/wiring"
	"strata/pkg/logging"
)

var dbSeq atomic.Int64

// Config defines the configuration for an E2E test environment.
type Config struct {
	TotalMemoryMB         int64
	RewindPct             int
	MaxPumpSlots          int
	DownloadRateLimitKB   int
	ConnectionsLimit      int
	ResponsiveMode        *bool
	AcceptPeerConnections bool
	StealRequestGrace     time.Duration
	DisableWarmup         bool
	WarmupDir             string // if empty, uses t.TempDir(); if set, uses this dir (e.g. for warm restarts)
	LogLevel              string // "debug", "info", "warn", "error" (optional)
	Debug                 bool   // if true, enables verbose debug logging
	UntrustedSwarm        bool   // if true, all spawned peers default to Untrusted (real-world swarm)
	StateDBPath           string // if empty, uses in-memory SQLite; if set, persists SQLite across restarts
}

// BlocklistRange defines an IP range to block.
type BlocklistRange struct {
	StartIP     string
	EndIP       string
	Description string
}

// Snapshot captures a strictly read-only point-in-time state of the system.
type Snapshot struct {
	ActivePumps               int
	SlotsUsed                 int
	PumpPlayers               int
	ReanchorForward           int64
	ReanchorBackward          int64
	L1UsedBytes               int64
	L1Entries                 int
	L1Playheads               int
	L1PieceLens               int
	L1EvictedBytes            int64
	L2FilledBytes             int64
	L2CachedPieces            int
	ActiveTorrents            int
	BridgeActiveHashes        int
	LiveHandles               int
	InUseHandles              int
	GlobalDownloadRateLimitKB int
	DownloadRateLimitKB       int
	BackpressureActive        bool
	ResponsiveActive          bool
	ActivePeers               int
	PendingPeers              int
	HalfOpenPeers             int
	BannedCount               int
	RequestsStolen            int64
	HedgeTriggers             int64
	HedgeCircuitOpen          bool
	SwarmBraking              bool
	ChurnTotal                int64
	EjectTotal                int64
	BlocklistRejections       int64
	BlocklistDistinctIPs      int64
	BlocklistTopRanges        []string
	InferredPauseCount        int
	ShortReadFuse             int64
	ShortReadStream           int64
	PumpOffset                int64
	PlayerOffset              int64
}

// Env represents the isolated in-process E2E testing environment.
// Handle wraps an open VFS file handle for read operations.
type Handle struct {
	env       *Env
	mkvHandle *fuse.FileHandle
	media     *Media
	closed    atomic.Bool
}

// Path returns the virtual VFS path of this handle.
func (h *Handle) Path() string {
	return h.mkvHandle.Path
}

// ReadAt reads bytes into buf starting at offset off.
func (h *Handle) ReadAt(ctx context.Context, buf []byte, off int64) (int, error) {
	if h.closed.Load() {
		return 0, net.ErrClosed
	}
	res, errno := h.mkvHandle.Read(ctx, buf, off)
	if errno != 0 {
		return 0, errno
	}
	defer res.Done()
	data, status := res.Bytes(buf)
	if status != gofuse.OK {
		return 0, syscall.EIO
	}
	if len(data) > 0 && &data[0] != &buf[0] {
		copy(buf, data)
	}
	return len(data), nil
}

const fuseReadChunk = 128 * 1024

// ReadRange reads length bytes starting at offset off and returns the populated buffer.
func (h *Handle) ReadRange(ctx context.Context, off, length int64) ([]byte, error) {
	buf := make([]byte, length)
	var total int
	for int64(total) < length {
		toRead := int(length - int64(total))
		if toRead > fuseReadChunk {
			toRead = fuseReadChunk
		}
		chunk := buf[total : total+toRead]
		n, err := h.ReadAt(ctx, chunk, off+int64(total))
		if n > 0 {
			total += n
		}
		if err != nil {
			return buf[:total], err
		}
		if n == 0 {
			break
		}
	}
	return buf[:total], nil
}

// VerifyReadRange reads length bytes starting at offset off in chunks up to
// fuseReadChunk, reusing a single buffer and verifying each chunk against media.
func (h *Handle) VerifyReadRange(ctx context.Context, media *Media, off, length int64) (int64, error) {
	if length <= 0 {
		return -1, nil
	}
	bufSize := int64(fuseReadChunk)
	if length < bufSize {
		bufSize = length
	}
	buf := make([]byte, bufSize)
	var total int64
	for total < length {
		toRead := length - total
		if toRead > bufSize {
			toRead = bufSize
		}
		chunk := buf[:toRead]
		n, err := h.ReadAt(ctx, chunk, off+total)
		if n > 0 {
			if badOff, ok := media.VerifyRange(chunk[:n], off+total); !ok {
				return badOff, nil
			}
			total += int64(n)
		}
		if err != nil {
			return -1, err
		}
		if n == 0 {
			break
		}
	}
	return -1, nil
}

// Close closes the file handle.
func (h *Handle) Close() error {
	if h.closed.CompareAndSwap(false, true) {
		errno := h.mkvHandle.Release(context.Background())
		if errno != 0 {
			return errno
		}
	}
	return nil
}

type Env struct {
	t              *testing.T
	cfg            Config
	profile        policy.MemoryProfile
	memNet         *MemNetwork
	swarm          *Swarm
	swarmEng       *swarm.Engine
	stateDB        *metadb.DB
	clientListener *MemListener
	warmupCache    *cache.WarmStore
	tempDir        string
	raCache        *cache.RAM
	twoLevelCache  *cache.Store
	streamMgr      *stream.Manager
	fuseFS         *fuse.FS
	telemetry      *telemetry.Telemetry
	logBuf         *testLogBuffer
	webhookHandler http.Handler
	openHandles    []*Handle
	cleanupFns     []func()
	mu             sync.Mutex
	closed         atomic.Bool
}

const maxTestLogBytes = 256 << 10

type testLogBuffer struct {
	mu        sync.Mutex
	buf       bytes.Buffer
	truncated bool
}

func (b *testLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Write(p)
	if b.buf.Len() > maxTestLogBytes {
		tail := append([]byte(nil), b.buf.Bytes()[b.buf.Len()-maxTestLogBytes/2:]...)
		b.buf.Reset()
		b.buf.Write(tail)
		b.truncated = true
	}
	return len(p), nil
}

func (b *testLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.buf.Len() == 0 {
		return ""
	}
	if b.truncated {
		return "... (older logs truncated) ...\n" + b.buf.String()
	}
	return b.buf.String()
}

// SilenceDefaultLogs redirects package-level loggers to io.Discard.
// Call once from TestMain when verbose test logging is disabled.
func SilenceDefaultLogs() {
	logging.SetDefaultOutput(io.Discard)
	log.SetOutput(io.Discard)
}

// NewEnv builds and starts an isolated E2E testing environment.
func NewEnv(t *testing.T, cfg Config) *Env {
	logBuf := &testLogBuffer{}
	verboseLogs := testing.Verbose() || os.Getenv("STRATA_TEST_LOGS") == "1"
	var logOut io.Writer = logBuf
	if verboseLogs {
		logOut = io.MultiWriter(os.Stdout, logBuf)
	}
	t.Cleanup(func() {
		if t.Failed() && !verboseLogs {
			if s := logBuf.String(); s != "" {
				t.Logf("=== captured application logs ===\n%s", s)
			}
		}
	})
	var cleanupFns []func()
	if cfg.Debug || strings.EqualFold(cfg.LogLevel, "debug") {
		prevDebug := logging.IsDebug()
		logging.SetDebug(true)
		cleanupFns = append(cleanupFns, func() {
			logging.SetDebug(prevDebug)
		})
	} else if cfg.LogLevel != "" {
		prevDebug := logging.IsDebug()
		logging.SetLevel(cfg.LogLevel)
		cleanupFns = append(cleanupFns, func() {
			logging.SetDebug(prevDebug)
		})
	}

	if cfg.TotalMemoryMB <= 0 {
		cfg.TotalMemoryMB = 256
	}
	if cfg.RewindPct <= 0 {
		cfg.RewindPct = policy.DefaultRewindProtectionPct
	}
	if cfg.MaxPumpSlots <= 0 {
		cfg.MaxPumpSlots = policy.DefaultPumpConcurrency
	}

	profile := policy.CalculateMemoryProfile(cfg.TotalMemoryMB, cfg.RewindPct)
	fuseBudgetBytes := profile.FuseBudgetMB * 1024 * 1024
	swarmCacheBytes := profile.SwarmBudgetMB * 1024 * 1024
	rewindGuardBytes := profile.RewindGuardMB * 1024 * 1024
	swarmReserveBytes := profile.SwarmReserveMB * 1024 * 1024

	// 1. In-memory SQLite DB
	dbURI := cfg.StateDBPath
	if dbURI == "" {
		dbURI = fmt.Sprintf("file:e2e_%d?mode=memory&cache=shared", dbSeq.Add(1))
	}
	stateDB, err := metadb.New(dbURI, logging.New("E2EDB", logOut))
	if err != nil {
		t.Fatalf("NewEnv: failed to init in-memory SQLite: %v", err)
	}

	// 2. MemNetwork and Swarm
	memNet := NewMemNetwork()
	swarmCluster := NewSwarm(memNet)
	if cfg.UntrustedSwarm {
		swarmCluster.SetDefaultUntrusted(true)
	}

	// 3. Configure Swarm Engine
	engineCfg := config.DefaultSwarmConfig()
	engineCfg.DisableDHT = true
	engineCfg.DisablePEX = true
	engineCfg.DisableUTP = true
	engineCfg.DisableTCP = true
	engineCfg.DisableUpload = false
	engineCfg.EnableIPv6 = false
	engineCfg.ForceEncrypt = false
	connLimit := cfg.ConnectionsLimit
	if connLimit <= 0 {
		connLimit = 25
	}
	engineCfg.ConnectionsLimit = connLimit
	engineCfg.TorrentDisconnectTimeout = 30
	engineCfg.PeersListenPort = 0
	engineCfg.RetrackersMode = 0
	if cfg.ResponsiveMode != nil {
		engineCfg.ResponsiveMode = *cfg.ResponsiveMode
	} else {
		engineCfg.ResponsiveMode = true
	}
	if cfg.DownloadRateLimitKB > 0 {
		engineCfg.DownloadRateLimit = cfg.DownloadRateLimitKB
	}

	var listeners []torrent.Listener
	var clientListener *MemListener
	if cfg.AcceptPeerConnections {
		var err error
		clientListener, err = memNet.Listen("10.10.0.1", 6881)
		if err != nil {
			_ = stateDB.Close()
			t.Fatalf("failed to listen on 10.10.0.1:6881: %v", err)
		}
		listeners = append(listeners, clientListener)
	}

	acceptPeer := cfg.AcceptPeerConnections
	transportOpts := swarm.TransportOptions{
		Dialers:               []torrent.Dialer{memNet.Dialer("10.10.0.1")},
		Listeners:             listeners,
		DisableTrackers:       true,
		DisableWebtorrent:     true,
		DisableWebseeds:       true,
		DisableOSBlocklist:    true,
		AcceptPeerConnections: &acceptPeer,
		StealRequestGrace:     cfg.StealRequestGrace,
	}

	swarmEng := swarm.NewEngine(swarm.EngineOptions{
		Config:         engineCfg,
		CacheSizeBytes: swarmCacheBytes,
		Transport:      transportOpts,
		Store:          wiring.NewSQLiteTorrentStore(stateDB.TorrentRepository()),
		BanStore:       stateDB,
		BanMaxAge:      30 * 24 * time.Hour,
		Logger:         logging.New("E2ESwarm", logOut),
	})
	swarmEng.SetUSMAParams(rewindGuardBytes, swarmReserveBytes)
	if err := swarmEng.Start(); err != nil {
		_ = stateDB.Close()
		t.Fatalf("NewEnv: failed to start swarm engine: %v", err)
	}

	// 4. DiskWarmup
	var diskWarmup *cache.WarmStore
	var tempDir string
	if !cfg.DisableWarmup {
		if cfg.WarmupDir != "" {
			tempDir = cfg.WarmupDir
		} else {
			tempDir = t.TempDir()
		}
		diskWarmup = cache.NewWarmStore(cache.WarmOptions{
			Dir:    tempDir,
			Logger: logging.New("E2EWarm", logOut),
		})
	}

	// 5. Caches and SwarmEngine wiring
	baseChunk := int64(policy.DefaultChunkSize)
	raCache := cache.NewRAM(baseChunk, fuseBudgetBytes, logging.New("E2EL1", logOut))
	twoLevelCache := cache.NewStore(raCache, diskWarmup)
	twoLevelCache.SetRewindProtectionPct(cfg.RewindPct)

	wiring.BindWarmStore(diskWarmup, swarmEng)

	streamMgr := stream.NewManager(stream.ManagerConfig{
		Concurrency: cfg.MaxPumpSlots,
		Cache:       twoLevelCache,
		Swarm:       swarmEng,
		Logger:      logging.New("E2EStream", logOut),
	})
	playbackRegistry := streamMgr.Playback()

	// 6. FUSE Subsystem
	tel := telemetry.New(telemetry.Options{
		Logger: logging.New("E2ETTFF", logOut),
	})
	fuseFS := fuse.New(fuse.Config{
		Telemetry:           tel,
		ReadAheadBudget:     fuseBudgetBytes,
		StreamCache:         twoLevelCache,
		Playback:            playbackRegistry,
		Swarm:               swarmEng,
		SessionManager:      streamMgr,
		SequentialTolerance: 4 * 1024 * 1024,
		Logger:              logging.New("E2EFUSE", logOut),
		SessionFactory: wiring.NewSessionFactory(func() wiring.SessionRuntimeParams {
			return wiring.SessionRuntimeParams{
				ReadAheadBudget: fuseBudgetBytes,
				RewindGuardPct:  cfg.RewindPct,
			}
		}, swarmEng, playbackRegistry, streamMgr),
		ResolveTargetFile: func(u string, sz int64, p string) (string, int, error) {
			return swarmclient.ResolveTargetFile(swarmEng, "/movies", u, sz, p)
		},
	})

	swarmEng.SetPieceCorruptionHandler(wiring.NewPieceCorruptionHandler(diskWarmup, twoLevelCache, fuseFS, streamMgr, swarmEng, logging.New("E2ECorrupt", logOut)))
	swarmEng.SetStrictEscalationHandler(wiring.NewStrictEscalationHandler(twoLevelCache, fuseFS, streamMgr))

	// 7. Session release & Webhook Handler
	wiring.BindSessionReleaseCallback(streamMgr, playbackRegistry, stateDB, swarmEng)
	webhookHandler := wiring.NewPlaybackWebhookHandler(streamMgr, playbackRegistry, stateDB, swarmEng, diskWarmup, fuseFS, logging.New("E2EWebhook", logOut))

	env := &Env{
		t:              t,
		cfg:            cfg,
		profile:        profile,
		memNet:         memNet,
		swarm:          swarmCluster,
		swarmEng:       swarmEng,
		stateDB:        stateDB,
		clientListener: clientListener,
		warmupCache:    diskWarmup,
		tempDir:        tempDir,
		raCache:        raCache,
		twoLevelCache:  twoLevelCache,
		streamMgr:      streamMgr,
		fuseFS:         fuseFS,
		telemetry:      tel,
		logBuf:         logBuf,
		webhookHandler: webhookHandler,
		openHandles:    make([]*Handle, 0),
		cleanupFns:     cleanupFns,
	}

	return env
}

// Swarm returns the attached in-process peer swarm.
func (env *Env) Swarm() *Swarm {
	return env.swarm
}

// ClientAddr returns the Strata client listen address on MemNetwork.
func (env *Env) ClientAddr() string {
	return "10.10.0.1:6881"
}

// WarmupDir returns the temporary SSD warmup directory path.
func (env *Env) WarmupDir() string {
	return env.tempDir
}

// TotalMemoryProfile returns the strictly read-only calculated memory profile.
func (env *Env) TotalMemoryProfile() policy.MemoryProfile {
	return env.profile
}

// FuseBudgetBytes returns the calculated FUSE L1 cache budget in bytes.
func (env *Env) FuseBudgetBytes() int64 {
	return env.profile.FuseBudgetMB * 1024 * 1024
}

// L2BudgetBytes returns the calculated Swarm L2 cache budget in bytes.
func (env *Env) L2BudgetBytes() int64 {
	return env.profile.SwarmBudgetMB * 1024 * 1024
}

// AnnouncePeers announces peers directly to the active torrent in Swarm Engine.
func (env *Env) AnnouncePeers(hash string, peers ...*Peer) {
	if env.swarmEng == nil || hash == "" || len(peers) == 0 {
		return
	}
	tr := env.swarmEng.PeekTorrent(hash)
	if tr == nil {
		return
	}
	utor := tr.Underlying()
	if utor == nil {
		return
	}
	peerInfos := make([]torrent.PeerInfo, 0, len(peers))
	for _, p := range peers {
		if p != nil && !p.closed.Load() {
			peerInfos = append(peerInfos, p.PeerInfo())
		}
	}
	if len(peerInfos) > 0 {
		utor.AddPeers(peerInfos)
	}
}

// RegisterMedia registers media in the swarm and updates its advertised peer addresses.
func (env *Env) RegisterMedia(media *Media) {
	if media == nil {
		return
	}
	media.ensureInit()
	if env.swarm != nil {
		env.swarm.AddMedia(media)
		media.SetPeerAddrs(env.swarm.PeerAddrs())
	}
}

// OpenFile opens a media file through the full VFS / Session / Pump stack.
func (env *Env) OpenFile(ctx context.Context, media *Media, fileID int) (*Handle, error) {
	if media == nil {
		return nil, fmt.Errorf("media cannot be nil")
	}
	target := media.WithFileID(fileID)
	if len(target.getPeerAddrs()) == 0 && env.swarm != nil {
		target.SetPeerAddrs(env.swarm.PeerAddrsFor(target.Hash))
	}

	vMeta := &fuse.Metadata{
		Path:   target.VirtualPath(),
		URL:    target.VirtualURL(),
		Magnet: target.MagnetURL(),
		Size:   target.FileSize,
	}

	wakeFn := func(ctx context.Context, link string, fileID int) error {
		if env.swarmEng == nil {
			return nil
		}
		if env.swarm != nil && len(target.getPeerAddrs()) == 0 {
			untrusted := env.swarm.UntrustedPeersFor(target.Hash)
			if len(untrusted) > 0 {
				done := make(chan struct{})
				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()
					ticker := time.NewTicker(5 * time.Millisecond)
					defer ticker.Stop()
					for {
						if tr := env.swarmEng.PeekTorrent(target.Hash); tr != nil && tr.Underlying() != nil {
							env.AnnouncePeers(target.Hash, untrusted...)
							return
						}
						select {
						case <-done:
							return
						case <-ctx.Done():
							return
						case <-ticker.C:
						}
					}
				}()
				defer func() {
					close(done)
					wg.Wait()
				}()
			}
		}
		err := env.swarmEng.Wake(ctx, link, fileID)
		if err == nil && env.swarm != nil {
			env.AnnouncePeers(target.Hash, env.swarm.UntrustedPeersFor(target.Hash)...)
		}
		return err
	}
	node := env.fuseFS.NewFileNode(vMeta, wakeFn)
	fh, _, errno := node.Open(ctx, uint32(syscall.O_RDONLY))
	if errno != 0 {
		return nil, errno
	}
	if env.swarm != nil {
		env.AnnouncePeers(target.Hash, env.swarm.UntrustedPeersFor(target.Hash)...)
	}

	mkvHandle, ok := fh.(*fuse.FileHandle)
	if !ok {
		return nil, fmt.Errorf("unexpected handle type: %T", fh)
	}

	h := &Handle{
		env:       env,
		mkvHandle: mkvHandle,
		media:     target,
	}

	env.mu.Lock()
	env.openHandles = append(env.openHandles, h)
	env.mu.Unlock()

	return h, nil
}

// Open opens the default file (fileID 1) of the media.
func (env *Env) Open(ctx context.Context, media *Media) (*Handle, error) {
	if media == nil {
		return nil, fmt.Errorf("media cannot be nil")
	}
	return env.OpenFile(ctx, media, media.FileID)
}

// SendWebhook dispatches a mock HTTP webhook request and returns the HTTP status code.
func (env *Env) SendWebhook(payloadJSON string) int {
	req := httptest.NewRequest("POST", "/playback/webhook", strings.NewReader(payloadJSON))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	env.webhookHandler.ServeHTTP(rec, req)
	return rec.Code
}

// SetIPBlocklist installs a new hot-swappable IP blocklist on the running client.
func (env *Env) SetIPBlocklist(entries []BlocklistRange) {
	if len(entries) == 0 {
		if env.swarmEng != nil {
			env.swarmEng.SetIPBlocklist(nil)
		}
		return
	}
	ranges := make([]iplist.Range, 0, len(entries))
	for _, e := range entries {
		start := net.ParseIP(e.StartIP)
		end := net.ParseIP(e.EndIP)
		if start != nil && end != nil {
			ranges = append(ranges, iplist.Range{
				First:       start,
				Last:        end,
				Description: e.Description,
			})
		}
	}
	sort.Slice(ranges, func(i, j int) bool {
		return bytes.Compare(ranges[i].First, ranges[j].First) < 0
	})
	list := iplist.New(ranges)
	if env.swarmEng != nil {
		env.swarmEng.SetIPBlocklist(list)
	}
}

// SetResponsiveMode live-swaps ResponsiveMode.
func (env *Env) SetResponsiveMode(enabled bool) {
	if env.swarmEng != nil {
		cfg := env.swarmEng.Config()
		cfg.ResponsiveMode = enabled
		env.swarmEng.UpdateConfig(cfg)
	}
}

// Snapshot captures a strictly read-only point-in-time metric snapshot.
func (env *Env) Snapshot(hash string) Snapshot {
	snap := Snapshot{
		PumpOffset:   -1,
		PlayerOffset: -1,
	}
	if env.streamMgr != nil {
		mSnap := env.streamMgr.Metrics()
		snap.ActivePumps = int(mSnap.PumpActive)
		snap.SlotsUsed = int(mSnap.PumpSlotsUsed)
		snap.PumpPlayers = int(mSnap.PumpPlayers)
		snap.ReanchorForward = mSnap.PumpReanchor[stream.ReanchorForward]
		snap.ReanchorBackward = mSnap.PumpReanchor[stream.ReanchorBackward]
	}
	if env.raCache != nil {
		snap.L1UsedBytes = env.raCache.Used()
		_, _, snap.L1Entries = env.raCache.Stats()
		snap.L1Playheads = env.raCache.PlayheadCount()
		snap.L1PieceLens = env.raCache.PieceLenCount()
		snap.L1EvictedBytes, _ = env.raCache.EvictionStats()
	}
	if env.swarmEng != nil {
		_, snap.L2FilledBytes, snap.L2CachedPieces = env.swarmEng.CacheStats()
		snap.ActiveTorrents = len(env.swarmEng.ListTorrents())
		snap.BridgeActiveHashes = len(env.swarmEng.ActiveHashes())
		snap.GlobalDownloadRateLimitKB = env.swarmEng.DownloadRateLimit()
		if hash == "" {
			snap.DownloadRateLimitKB = env.swarmEng.DownloadRateLimit()
		}
	}
	if env.fuseFS != nil {
		snap.LiveHandles, snap.InUseHandles = env.fuseFS.HandleStats(fuse.HandleIdleWindow)
	}

	var tr *swarm.Torrent
	if hash != "" && env.swarmEng != nil {
		tr = env.swarmEng.PeekTorrent(hash)
	}
	if tr != nil {
		snap.DownloadRateLimitKB = tr.DownloadRateLimit()
		snap.BackpressureActive = tr.IsBackpressure()
		if tor := tr.Underlying(); tor != nil {
			snap.ActivePeers = tor.Stats().ActivePeers
			snap.PendingPeers = tor.Stats().PendingPeers
			snap.HalfOpenPeers = tor.Stats().HalfOpenPeers
			snap.HedgeTriggers = tor.HedgeTriggerCount()
			snap.HedgeCircuitOpen = tor.HedgeCircuitOpen()
			snap.SwarmBraking = tor.IsSwarmBraking()
			snap.ChurnTotal, _ = tor.PeerChurnCounts()
			snap.EjectTotal = tor.PeerEjectCount()
			snap.RequestsStolen = tor.RequestsStolenCount()
		}
	} else if env.swarmEng != nil {
		for _, t := range env.swarmEng.ListTorrents() {
			if t.IsBackpressure() {
				snap.BackpressureActive = true
			}
			if tor := t.Underlying(); tor != nil {
				snap.ActivePeers += tor.Stats().ActivePeers
				snap.PendingPeers += tor.Stats().PendingPeers
				snap.HalfOpenPeers += tor.Stats().HalfOpenPeers
				snap.HedgeTriggers += tor.HedgeTriggerCount()
				if tor.HedgeCircuitOpen() {
					snap.HedgeCircuitOpen = true
				}
				if tor.IsSwarmBraking() {
					snap.SwarmBraking = true
				}
				churn, _ := tor.PeerChurnCounts()
				snap.ChurnTotal += churn
				snap.EjectTotal += tor.PeerEjectCount()
				snap.RequestsStolen += tor.RequestsStolenCount()
			}
		}
	}

	if env.swarmEng != nil {
		snap.BannedCount = env.swarmEng.BannedCount()
		snap.BlocklistRejections = int64(env.swarmEng.IPBlocklistRejections())
		snap.BlocklistDistinctIPs = int64(env.swarmEng.IPBlocklistDistinctIPs())
		topRanges := env.swarmEng.IPBlocklistTopRanges(10)
		snap.BlocklistTopRanges = make([]string, len(topRanges))
		for i, r := range topRanges {
			snap.BlocklistTopRanges[i] = fmt.Sprintf("%s (%d)", r.Description, r.IPs)
		}
	}

	if env.streamMgr != nil {
		snap.InferredPauseCount = int(env.streamMgr.Metrics().InferredPauses)
	}
	if env.fuseFS != nil {
		fuseShort, _, _ := env.fuseFS.ShortReadStats()
		snap.ShortReadFuse = fuseShort
	}
	if env.swarmEng != nil {
		streamShort, _ := env.swarmEng.ShortReadCounts()
		snap.ShortReadStream = streamShort
	}

	if env.swarmEng != nil {
		if hash != "" {
			snap.ResponsiveActive = env.swarmEng.IsTorrentResponsive(hash)
		} else {
			snap.ResponsiveActive = env.swarmEng.IsResponsive()
		}
	}
	if env.streamMgr != nil && hash != "" {
		env.mu.Lock()
		var matchedPath string
		for i := len(env.openHandles) - 1; i >= 0; i-- {
			h := env.openHandles[i]
			if h != nil && h.media != nil && h.media.Hash == hash {
				matchedPath = h.mkvHandle.Path
				break
			}
		}
		env.mu.Unlock()
		if matchedPath != "" {
			if p := env.streamMgr.Get(matchedPath); p != nil {
				snap.PumpOffset = p.CurrentOffset()
				snap.PlayerOffset = p.PlayerOffset()
			}
		}
	}

	return snap
}

// Close tears down all open handles, session manager, swarm engine, and cleans up state.
func (env *Env) Close() {
	if env.closed.Swap(true) {
		return
	}

	env.mu.Lock()
	handles := make([]*Handle, len(env.openHandles))
	copy(handles, env.openHandles)
	env.mu.Unlock()

	for _, h := range handles {
		_ = h.Close()
	}

	if env.fuseFS != nil {
		env.fuseFS.Close()
	}

	if env.streamMgr != nil {
		env.streamMgr.Close()
	}

	if env.twoLevelCache != nil {
		env.twoLevelCache.Close()
	}

	if env.swarmEng != nil {
		env.swarmEng.SetDownloadRateLimit(0)
		_ = env.swarmEng.Close()
	}

	if env.clientListener != nil {
		_ = env.clientListener.Close()
	}

	if env.swarm != nil {
		env.swarm.Close()
	}

	if env.stateDB != nil {
		_ = env.stateDB.Close()
	}

	for _, fn := range env.cleanupFns {
		if fn != nil {
			fn()
		}
	}

	time.Sleep(15 * time.Second)
	synctest.Wait()
}

// PersistedBans returns sorted IP addresses persisted in the peer_bans SQLite table.
func (env *Env) PersistedBans() []string {
	if env == nil || env.stateDB == nil {
		return nil
	}
	bans, err := env.stateDB.LoadPeerBans(30 * 24 * time.Hour)
	if err != nil {
		return nil
	}
	sort.Strings(bans)
	return bans
}

// Logs returns the application logs captured for this test environment.
func (env *Env) Logs() string {
	if env == nil || env.logBuf == nil {
		return ""
	}
	return env.logBuf.String()
}

// CloseTTFFSession closes the active TTFF session for path, flushing its summary log line.
func (env *Env) CloseTTFFSession(path string) {
	if env == nil || env.telemetry == nil {
		return
	}
	env.telemetry.Tracker().CloseSession(path)
}

// SetDebug toggles verbose debug logging across all subsystems.
func SetDebug(debug bool) {
	logging.SetDebug(debug)
}

// SetLevel sets the active logging level ("debug", "info", "warn", "error").
func SetLevel(level string) {
	logging.SetLevel(level)
}
