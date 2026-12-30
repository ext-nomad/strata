package swarm

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/dht/v2"
	"github.com/anacrolix/publicip"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/iplist"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/mse"
	"golang.org/x/time/rate"

	"strata/internal/config"
	"strata/internal/policy"
	"strata/pkg/logging"
)

const (
	maxShieldEvents   = 256
	shieldEventMaxAge = 10 * time.Minute
)

var dhtBootstrapHosts = []string{
	"router.bittorrent.com:6881",
	"router.utorrent.com:6881",
	"dht.transmissionbt.com:6881",
	"dht.libtorrent.org:25401",
	"dht.aelitis.com:6881",
	"router.bitcomet.com:6881",
	"dht.vuze.com:6881",
}

type torrentSlogHandler struct {
	attrs  []slog.Attr
	group  string
	logger *logging.Logger
}

func (h torrentSlogHandler) log() *logging.Logger {
	if h.logger != nil {
		return h.logger
	}
	return logger
}

func (h torrentSlogHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= slog.LevelWarn || logging.IsDebug()
}

func (h torrentSlogHandler) Handle(_ context.Context, r slog.Record) error {
	var sb strings.Builder
	sb.WriteString(strings.TrimSpace(r.Message))
	appendAttr := func(a slog.Attr) {
		if a.Equal(slog.Attr{}) {
			return
		}
		key := a.Key
		if h.group != "" {
			key = h.group + "." + key
		}
		if sb.Len() > 0 {
			sb.WriteByte(' ')
		}
		sb.WriteString(key)
		sb.WriteByte('=')
		sb.WriteString(a.Value.String())
	}
	for _, a := range h.attrs {
		appendAttr(a)
	}
	r.Attrs(func(a slog.Attr) bool {
		appendAttr(a)
		return true
	})
	msg := strings.TrimSpace(sb.String())
	if msg == "" {
		return nil
	}
	lg := h.log()
	if r.Level < slog.LevelWarn || strings.Contains(msg, "announce dispatcher torrent input is not synced") {
		if logging.IsDebug() {
			lg.Debugln(msg)
		}
		return nil
	}
	lg.Println(msg)
	return nil
}

func (h torrentSlogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := make([]slog.Attr, len(h.attrs)+len(attrs))
	copy(next, h.attrs)
	copy(next[len(h.attrs):], attrs)
	return torrentSlogHandler{attrs: next, group: h.group, logger: h.logger}
}

func (h torrentSlogHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	group := name
	if h.group != "" {
		group = h.group + "." + name
	}
	return torrentSlogHandler{attrs: h.attrs, group: group, logger: h.logger}
}

// Engine owns the torrent.Client, L2 cache, lifecycle management, and network policies.
type Engine struct {
	client       *torrent.Client
	clientConfig *torrent.ClientConfig

	storage *l2Storage

	torrents   map[metainfo.Hash]*Torrent
	torrentsMu sync.RWMutex
	dropMu     sync.Mutex

	cfg   config.SwarmConfig
	cfgMu sync.RWMutex

	cacheSize           atomic.Int64
	downloadRateLimitKB atomic.Int64

	usmaRewindGuard atomic.Int64
	usmaForwardLead atomic.Int64

	store     TorrentStore
	banStore  PeerBanStore
	banMaxAge time.Duration

	proxyURL    string
	proxyMode   string
	proxyRouter ProxyRouter
	proxyMu     sync.RWMutex

	stateDir         string
	blocklistEnabled atomic.Bool
	blocklistFilter  atomic.Pointer[regexp.Regexp]
	stateMu          sync.RWMutex

	transport TransportOptions

	trackers *trackerLoader

	dhtNodes []dht.Addr
	dhtOnce  sync.Once

	lastSaveTimes       sync.Map // hashHex string -> time.Time
	registrationGates   sync.Map // hashHex string -> *registrationGate
	failedRegistrations sync.Map // hashHex string -> time.Time
	closedHashes        sync.Map // metainfo.Hash -> struct{}

	inFlightWakes   map[string]*asyncWakeEntry
	inFlightWakesMu sync.Mutex

	shortReadStream   atomic.Int64
	shortReadFetch    atomic.Int64
	shortReadRepaired atomic.Int64
	shortReadUnfilled atomic.Int64

	shieldMu     sync.RWMutex
	shieldSeq    uint64
	shieldEvents []ShieldEvent

	callbacksMu        sync.RWMutex
	onPieceCorruption  func(hash string, pieceIndex int, pieceLen int64)
	onStrictEscalation func(hash string)
	onReachability     func(hash string, resolved bool)
	onRemoveTorrent    func(hash string)
	onShieldEvent      func(ShieldEvent)

	closeOnce sync.Once
	closeCh   chan struct{}
	natCancel context.CancelFunc
	wg        sync.WaitGroup
	logger    *logging.Logger

	stunConnMu sync.Mutex
	stunConn   *stunPacketConn
	natMapper  *natMapper

	scrapeMu       sync.Mutex
	scrapeCache    map[string]scrapeCacheEntry
	scrapeTrackers []string
}

func (e *Engine) log() *logging.Logger {
	if e != nil && e.logger != nil {
		return e.logger
	}
	return logger
}

// NewEngine constructs a new Engine instance.
func NewEngine(opts EngineOptions) *Engine {
	e := &Engine{
		torrents:          make(map[metainfo.Hash]*Torrent),
		cfg:               opts.Config,
		stateDir:          opts.StateDir,
		proxyURL:          opts.ProxyURL,
		proxyMode:         opts.ProxyMode,
		proxyRouter:       opts.ProxyRouter,
		transport:         opts.Transport,
		store:             opts.Store,
		banStore:          opts.BanStore,
		banMaxAge:         opts.BanMaxAge,
		onPieceCorruption: opts.OnPieceCorruption,
		onReachability:    opts.OnReachability,
		onRemoveTorrent:   opts.OnRemoveTorrent,
		logger:            opts.Logger,
		closeCh:           make(chan struct{}),
		inFlightWakes:     make(map[string]*asyncWakeEntry),
		trackers:          newTrackerLoader(),
	}

	if e.banMaxAge <= 0 {
		e.banMaxAge = 30 * 24 * time.Hour
	}

	if opts.CacheSizeBytes <= 0 {
		opts.CacheSizeBytes = 256 * 1024 * 1024
	}
	e.cacheSize.Store(opts.CacheSizeBytes)
	e.downloadRateLimitKB.Store(int64(opts.Config.DownloadRateLimit))
	e.blocklistEnabled.Store(opts.BlocklistEnabled)
	if opts.BlocklistFilter != "" {
		if re, err := regexp.Compile(opts.BlocklistFilter); err == nil {
			e.blocklistFilter.Store(re)
		}
	}

	e.storage = newL2Storage(opts.CacheSizeBytes, e)
	e.clientConfig = torrent.NewDefaultClientConfig()

	return e
}

// Start initializes the torrent client, loads bans, and starts background workers.
func (e *Engine) Start() error {
	var blocklist iplist.Ranger
	if !e.transport.DisableOSBlocklist {
		blocklist, _ = e.readBlockedIP()
	}

	e.clientConfig.Slogger = slog.New(torrentSlogHandler{logger: e.log()})

	e.clientConfig.DefaultStorage = e.storage

	userAgent := "qBittorrent/5.0.3"
	peerID := "-qB5030-"
	cliVers := userAgent

	e.cfgMu.RLock()
	cfg := e.cfg
	e.cfgMu.RUnlock()

	e.clientConfig.Debug = logging.IsDebug()
	e.clientConfig.DisableIPv6 = !cfg.EnableIPv6
	e.clientConfig.DisableTCP = cfg.DisableTCP
	e.clientConfig.DisableUTP = cfg.DisableUTP
	e.clientConfig.NoDHT = cfg.DisableDHT
	e.clientConfig.DisablePEX = cfg.DisablePEX
	e.clientConfig.NoDefaultPortForwarding = true
	e.clientConfig.DisableTrackers = e.transport.DisableTrackers
	e.clientConfig.DisableWebtorrent = true
	e.clientConfig.DisableWebseeds = e.transport.DisableWebseeds
	if e.transport.AcceptPeerConnections != nil {
		e.clientConfig.AcceptPeerConnections = *e.transport.AcceptPeerConnections
	}
	if e.transport.StealRequestGrace > 0 {
		e.clientConfig.StealRequestGrace = e.transport.StealRequestGrace
	}

	if !cfg.DisableDHT {
		e.clientConfig.DhtStartingNodes = func(network string) dht.StartingNodesGetter {
			return func() ([]dht.Addr, error) {
				addrs := e.resolveDHTBootstrapNodes()
				if len(addrs) == 0 {
					e.log().Println("DHT Bootstrap: using library defaults (resolution failed)")
					return dht.GlobalBootstrapAddrs(network)
				}
				return addrs, nil
			}
		}
	}

	e.clientConfig.NoUpload = cfg.DisableUpload
	e.clientConfig.IPBlocklist = blocklist
	e.clientConfig.Bep20 = peerID
	e.clientConfig.PeerID = peerIDRandom(peerID)
	e.clientConfig.HTTPUserAgent = userAgent
	e.clientConfig.ExtendedHandshakeClientVersion = cliVers
	e.clientConfig.EstablishedConnsPerTorrent = cfg.ConnectionsLimit
	e.clientConfig.AggressivePeerManagement = true
	e.clientConfig.TotalHalfOpenConns = 500
	e.clientConfig.HalfOpenConnsPerTorrent = 60
	e.clientConfig.DisableAcceptRateLimiting = false
	e.clientConfig.PieceHashersPerTorrent = 2
	e.clientConfig.DialRateLimiter = rate.NewLimiter(40, 40)
	e.clientConfig.KeepAliveTimeout = 30 * time.Second
	e.clientConfig.HandshakesTimeout = 5 * time.Second
	e.clientConfig.TorrentPeersHighWater = 500
	e.clientConfig.TorrentPeersLowWater = 50
	e.clientConfig.DropMutuallyCompletePeers = true
	e.clientConfig.MaxAllocPeerRequestDataPerConn = 16 << 20
	e.clientConfig.NominalDialTimeout = 6 * time.Second
	e.clientConfig.MinDialTimeout = 2 * time.Second

	e.clientConfig.HeaderObfuscationPolicy = torrent.HeaderObfuscationPolicy{
		RequirePreferred: cfg.ForceEncrypt,
		Preferred:        cfg.ForceEncrypt,
	}
	if cfg.ForceEncrypt {
		e.clientConfig.CryptoProvides = mse.CryptoMethodRC4
		e.clientConfig.CryptoSelector = mse.DefaultCryptoSelector
	} else {
		e.clientConfig.CryptoProvides = mse.AllSupportedCrypto
		e.clientConfig.CryptoSelector = func(provided mse.CryptoMethod) mse.CryptoMethod {
			if provided&mse.CryptoMethodPlaintext != 0 {
				return mse.CryptoMethodPlaintext
			}
			return mse.DefaultCryptoSelector(provided)
		}
	}

	e.clientConfig.DownloadRateLimiter = rateLimiter(cfg.DownloadRateLimit * 1024)
	e.clientConfig.UploadRateLimiter = rateLimiter(cfg.UploadRateLimit * 1024)

	if cfg.PeersListenPort > 0 {
		e.log().Println("Set listen port", cfg.PeersListenPort)
		e.clientConfig.ListenPort = cfg.PeersListenPort
	} else {
		e.log().Println("Set listen port to random autoselect (0)")
		e.clientConfig.ListenPort = 0
		if cfg.DisableDHT && cfg.DisableUTP && cfg.DisablePEX {
			if !(e.clientConfig.DisableTCP && e.clientConfig.DisableUTP && e.clientConfig.NoDHT) {
				e.clientConfig.ListenHost = func(network string) string {
					if strings.Contains(network, "6") {
						return "::1"
					}
					return "127.0.0.1"
				}
			}
		}
	}

	if err := e.configureProxy(); err != nil {
		e.log().Println("Proxy configuration error:", err)
	}

	if !cfg.DisableDHT && e.clientConfig.PublicIp4 == nil {
		ipCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		var err error
		e.clientConfig.PublicIp4, err = publicip.Get4(ipCtx)
		cancel()
		if err != nil {
			e.log().Printf("error getting public ipv4 address: %v", err)
		}
	}
	if e.clientConfig.PublicIp4 != nil && e.clientConfig.PublicIp4.To4() == nil {
		e.clientConfig.PublicIp4 = nil
	}
	if e.clientConfig.PublicIp4 != nil {
		e.log().Println("PublicIp4:", e.clientConfig.PublicIp4)
	}

	if !cfg.DisableDHT && e.clientConfig.PublicIp6 == nil && cfg.EnableIPv6 {
		ipCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		var err error
		e.clientConfig.PublicIp6, err = publicip.Get6(ipCtx)
		cancel()
		if err != nil {
			e.log().Printf("error getting public ipv6 address: %v", err)
		}
	}
	if e.clientConfig.PublicIp6 != nil && e.clientConfig.PublicIp6.To16() == nil {
		e.clientConfig.PublicIp6 = nil
	}
	if e.clientConfig.PublicIp6 != nil {
		e.log().Println("PublicIp6:", e.clientConfig.PublicIp6)
	}

	useSTUN := !cfg.DisableUTP && !e.transport.DisableTrackers && len(e.transport.Dialers) == 0 && len(e.transport.Listeners) == 0
	if useSTUN {
		e.clientConfig.ListenPacket = func(network, addr string) (net.PacketConn, error) {
			pc, listenErr := net.ListenPacket(network, addr)
			if listenErr != nil {
				return nil, listenErr
			}
			isIPv4 := network == "udp4"
			if !isIPv4 && network == "udp" {
				if ua, ok := pc.LocalAddr().(*net.UDPAddr); ok && ua != nil && ua.IP.To4() != nil {
					isIPv4 = true
				}
			}
			if !isIPv4 {
				return pc, nil
			}
			sc := newSTUNPacketConn(pc)
			e.stunConnMu.Lock()
			e.stunConn = sc
			e.stunConnMu.Unlock()
			return sc, nil
		}
	}

	var err error
	e.client, err = torrent.NewClient(e.clientConfig)
	if err != nil {
		return err
	}

	if useSTUN {
		e.stunConnMu.Lock()
		sc := e.stunConn
		e.stunConnMu.Unlock()
		if sc != nil {
			mapper := newNATMapper(sc, defaultSTUNServers, e.log(), func(port int) {
				e.client.SetMappedUDPPort(port)
			})
			e.natMapper = mapper

			initCtx, initCancel := context.WithTimeout(context.Background(), stunInitialProbeTimeout)
			mapper.probeEIM(initCtx)
			initCancel()

			natCtx, natCancel := context.WithCancel(context.Background())
			e.natCancel = natCancel
			e.wg.Add(1)
			go func() {
				defer e.wg.Done()
				mapper.run(natCtx)
			}()
		}
	}

	for _, d := range e.transport.Dialers {
		e.client.AddDialer(d)
	}
	for _, l := range e.transport.Listeners {
		e.client.AddListener(l)
	}

	if e.banStore != nil {
		if ips, err := e.banStore.LoadPeerBans(e.banMaxAge); err == nil {
			e.client.LoadBans(ips)
		}
		e.client.SetOnBan(func(ip string) {
			if err := e.banStore.SavePeerBan(ip); err != nil {
				e.log().Printf("[WARN] Failed to persist peer ban for %s: %v", ip, err)
			}
		})
	}

	if !e.transport.DisableTrackers {
		e.trackers.start(e.applyTrackersToLoadedTorrents)
	}

	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				e.torrentsMu.RLock()
				list := make([]*Torrent, 0, len(e.torrents))
				for _, t := range e.torrents {
					list = append(list, t)
				}
				e.torrentsMu.RUnlock()

				for _, t := range list {
					t.updateStats()
				}
			case <-e.closeCh:
				return
			}
		}
	}()

	return nil
}

// Close gracefully stops the Engine, all active torrents, trackers, and background routines.
func (e *Engine) Close() error {
	e.closeOnce.Do(func() {
		close(e.closeCh)
		if e.natCancel != nil {
			e.natCancel()
		}
	})

	if e.banStore != nil && e.client != nil {
		e.client.SetOnBan(nil)
	}

	if e.trackers != nil {
		e.trackers.stop()
	}

	e.torrentsMu.Lock()
	torrents := make([]*Torrent, 0, len(e.torrents))
	for _, t := range e.torrents {
		torrents = append(torrents, t)
	}
	e.torrents = make(map[metainfo.Hash]*Torrent)
	e.torrentsMu.Unlock()

	for _, t := range torrents {
		t.Close()
	}

	if e.client != nil {
		e.client.Close()
	}

	if e.storage != nil {
		_ = e.storage.Close()
	}

	e.wg.Wait()
	return nil
}

// Config returns the active SwarmConfig.
func (e *Engine) Config() config.SwarmConfig {
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	return e.cfg
}

func applyRateLimit(lim *rate.Limiter, kb int) {
	if lim == nil {
		return
	}
	const (
		minRateBurst = 16 * 1024
		maxRateBurst = 64 * 1024
	)
	if kb > 0 {
		limit := kb * 1024
		burst := limit
		if burst > maxRateBurst {
			burst = maxRateBurst
		}
		if burst < minRateBurst {
			burst = minRateBurst
		}
		lim.SetBurst(burst)
		lim.SetLimit(rate.Limit(limit))
	} else {
		lim.SetLimit(rate.Inf)
		lim.SetBurst(maxRateBurst)
	}
}

// UpdateConfig updates runtime configuration parameters without a full client restart.
func (e *Engine) UpdateConfig(cfg config.SwarmConfig) {
	e.cfgMu.Lock()
	e.cfg = cfg
	e.cfgMu.Unlock()

	e.SetDownloadRateLimit(cfg.DownloadRateLimit)
	if e.clientConfig != nil && e.clientConfig.UploadRateLimiter != nil {
		applyRateLimit(e.clientConfig.UploadRateLimiter, cfg.UploadRateLimit)
	}

	if e.storage != nil {
		e.storage.UpdateShieldConfig(cfg.ResponsiveMode, cfg.AdaptiveShield)
	}
}

// CacheSize returns the current cache size in bytes.
func (e *Engine) CacheSize() int64 {
	return e.cacheSize.Load()
}

// SetCacheSize dynamically updates storage capacity and anacrolix reader readahead.
func (e *Engine) SetCacheSize(sizeBytes int64) {
	if sizeBytes <= 0 {
		return
	}
	e.cacheSize.Store(sizeBytes)
	if e.storage != nil {
		e.storage.SetCapacity(sizeBytes)
	}
}

// CacheStats returns capacity, filled bytes, and cached piece count across all active torrents.
func (e *Engine) CacheStats() (capacityBytes, filledBytes int64, pieceCount int) {
	if e.storage != nil {
		return e.storage.Stats()
	}
	return e.cacheSize.Load(), 0, 0
}

// SetUSMAParams updates Unified Streaming Memory Architecture parameters.
func (e *Engine) SetUSMAParams(rewindGuardBytes, forwardLeadBytes int64) {
	e.usmaRewindGuard.Store(rewindGuardBytes)
	e.usmaForwardLead.Store(forwardLeadBytes)
}

// CalculatePriorityRange computes the target byte range [begin, end) using the engine's USMA parameters.
func (e *Engine) calculatePriorityRange(playhead, warmupCov, pumpOffset, fileLength, pieceLen int64) (begin, end int64) {
	rewind := e.usmaRewindGuard.Load()
	forward := e.usmaForwardLead.Load()
	return policy.CalculatePriorityRange(playhead, warmupCov, pumpOffset, fileLength, pieceLen, rewind, forward)
}

// SetDownloadRateLimit updates download rate limit in KB/s (0 = unlimited).
func (e *Engine) SetDownloadRateLimit(kb int) {
	e.downloadRateLimitKB.Store(int64(kb))
	if e.clientConfig != nil && e.clientConfig.DownloadRateLimiter != nil {
		applyRateLimit(e.clientConfig.DownloadRateLimiter, kb)
	}
}

// DownloadRateLimit returns current download rate limit in KB/s.
func (e *Engine) DownloadRateLimit() int {
	return int(e.downloadRateLimitKB.Load())
}

// SetTorrentDownloadRateLimit updates the per-torrent download rate limit in KB/s (0 = unlimited).
func (e *Engine) SetTorrentDownloadRateLimit(hash string, kb int) {
	if t := e.PeekTorrent(hash); t != nil {
		t.SetDownloadRateLimit(kb)
	}
}

// TorrentDownloadRateLimit returns the effective per-torrent download rate limit in KB/s.
func (e *Engine) TorrentDownloadRateLimit(hash string) int {
	if t := e.PeekTorrent(hash); t != nil {
		return t.DownloadRateLimit()
	}
	return 0
}

// SetSwarmBraking signals to the torrent core whether pump braking is active for the given torrent.
func (e *Engine) SetSwarmBraking(hash string, active bool) {
	if t := e.PeekTorrent(hash); t != nil {
		if tor := t.Underlying(); tor != nil {
			tor.SetSwarmBraking(active)
		}
	}
}

// IsSwarmBraking reports whether pump braking is active for the given torrent.
func (e *Engine) IsSwarmBraking(hash string) bool {
	if t := e.PeekTorrent(hash); t != nil {
		if tor := t.Underlying(); tor != nil {
			return tor.IsSwarmBraking()
		}
	}
	return false
}

func (e *Engine) shieldConfig() (responsive, adaptive bool) {
	e.cfgMu.RLock()
	responsive = e.cfg.ResponsiveMode
	adaptive = e.cfg.AdaptiveShield
	e.cfgMu.RUnlock()
	return responsive, adaptive
}

// IsResponsive reports whether global ResponsiveMode config is enabled.
func (e *Engine) IsResponsive() bool {
	if e == nil {
		return true
	}
	responsive, _ := e.shieldConfig()
	return responsive
}

// IsTorrentResponsive reports whether ResponsiveMode is active for the given torrent.
func (e *Engine) IsTorrentResponsive(hash string) bool {
	if e == nil {
		return true
	}
	if hash != "" {
		if t := e.PeekTorrent(hash); t != nil {
			return t.IsResponsive()
		}
		if h, err := ParseInfoHash(hash); err == nil && e.storage != nil {
			if c := e.storage.GetCache(h); c != nil {
				return c.IsResponsive()
			}
		}
	}
	return e.IsResponsive()
}

// ResetTorrentShield resets the adaptive shield watchdog for the given torrent.
func (e *Engine) ResetTorrentShield(hash string) {
	if e == nil || hash == "" {
		return
	}
	if t := e.PeekTorrent(hash); t != nil {
		t.ResetShield()
		return
	}
	if h, err := ParseInfoHash(hash); err == nil && e.storage != nil {
		if c := e.storage.GetCache(h); c != nil {
			c.ResetShield()
		}
	}
}

// SetIPBlocklist hot-swaps the underlying torrent client's IP blocklist.
func (e *Engine) SetIPBlocklist(list iplist.Ranger) {
	if e.client != nil {
		e.client.SetIPBlocklist(list)
	}
}

// ConfigureBlocklist updates blocklist state and filters.
func (e *Engine) ConfigureBlocklist(stateDir string, enabled bool, filter string) error {
	e.stateMu.Lock()
	if stateDir != "" {
		e.stateDir = stateDir
	}
	e.stateMu.Unlock()

	if strings.TrimSpace(filter) == "" {
		e.blocklistFilter.Store(nil)
	} else {
		re, err := regexp.Compile(filter)
		if err != nil {
			return fmt.Errorf("blocklist filter %q: %w", filter, err)
		}
		e.blocklistFilter.Store(re)
	}
	e.blocklistEnabled.Store(enabled)

	if !enabled {
		e.SetIPBlocklist(nil)
	} else if list, err := e.readBlockedIP(); err != nil {
		e.log().Printf("[BlockList] WARNING: failed to reload blocklist on config update: %v", err)
	} else {
		e.SetIPBlocklist(list)
	}
	return nil
}

// StateDir returns the current state directory.
func (e *Engine) getStateDir() string {
	e.stateMu.RLock()
	defer e.stateMu.RUnlock()
	return e.stateDir
}

func (e *Engine) blocklistDir() (string, error) {
	if dir := e.getStateDir(); dir != "" {
		return dir, nil
	}
	exePath, err := os.Executable()
	if err != nil {
		return "", err
	}
	return filepath.Dir(exePath), nil
}

// ReadBlockedIP loads the blocklist from the state directory or binary directory.
func (e *Engine) readBlockedIP() (iplist.Ranger, error) {
	if !e.blocklistEnabled.Load() {
		return nil, nil
	}

	stateDir := e.getStateDir()
	filter := e.blocklistFilter.Load()

	if stateDir != "" {
		path := filepath.Join(stateDir, "blocklist")
		if _, err := os.Stat(path); err == nil {
			e.log().Printf("Reading blocklist from state dir: %s", path)
			return parseBlocklistFile(path, filter)
		}
	}

	exePath, err := os.Executable()
	if err == nil {
		path := filepath.Join(filepath.Dir(exePath), "blocklist")
		if _, err := os.Stat(path); err == nil {
			e.log().Printf("Reading blocklist from executable dir: %s", path)
			return parseBlocklistFile(path, filter)
		}
	}
	return nil, nil
}

// BannedCount returns the number of IPs banned across this engine's client.
func (e *Engine) BannedCount() int {
	if e == nil || e.client == nil {
		return 0
	}
	return e.client.BannedCount()
}

// IPBlocklistRejections returns the total IP blocklist rejections on this engine's client.
func (e *Engine) IPBlocklistRejections() uint64 {
	if e == nil || e.client == nil {
		return 0
	}
	return e.client.IPBlocklistRejections()
}

// IPBlocklistDistinctIPs returns the number of distinct blocked IPs tracked on this engine's client.
func (e *Engine) IPBlocklistDistinctIPs() uint64 {
	if e == nil || e.client == nil {
		return 0
	}
	return e.client.IPBlocklistDistinctIPs()
}

// IPBlocklistTopRanges returns the top n blocked IP ranges on this engine's client.
func (e *Engine) IPBlocklistTopRanges(n int) []torrent.BlockedRange {
	if e == nil || e.client == nil {
		return nil
	}
	return e.client.IPBlocklistTopRanges(n)
}

// SetPieceCorruptionHandler sets the callback for piece corruption events.
func (e *Engine) SetPieceCorruptionHandler(fn func(hash string, pieceIndex int, pieceLen int64)) {
	e.callbacksMu.Lock()
	defer e.callbacksMu.Unlock()
	e.onPieceCorruption = fn
}

// SetStrictEscalationHandler sets the callback invoked when AdaptiveShield escalates FAST -> STRICT.
func (e *Engine) SetStrictEscalationHandler(fn func(hash string)) {
	e.callbacksMu.Lock()
	defer e.callbacksMu.Unlock()
	e.onStrictEscalation = fn
}

// SetShieldEventHandler sets the callback invoked when an AdaptiveShield event is recorded.
func (e *Engine) SetShieldEventHandler(fn func(ShieldEvent)) {
	if e == nil {
		return
	}
	e.callbacksMu.Lock()
	e.onShieldEvent = fn
	e.callbacksMu.Unlock()
}

func (e *Engine) recordShieldEvent(ev ShieldEvent) {
	if e == nil {
		return
	}
	cutoffMs := time.Now().Add(-shieldEventMaxAge).UnixMilli()

	e.shieldMu.Lock()
	e.shieldSeq++
	ev.Seq = e.shieldSeq
	n := 0
	for _, existing := range e.shieldEvents {
		if existing.TimeMs >= cutoffMs {
			e.shieldEvents[n] = existing
			n++
		}
	}
	e.shieldEvents = append(e.shieldEvents[:n], ev)
	if len(e.shieldEvents) > maxShieldEvents {
		drop := len(e.shieldEvents) - maxShieldEvents
		copy(e.shieldEvents, e.shieldEvents[drop:])
		e.shieldEvents = e.shieldEvents[:maxShieldEvents]
	}
	e.shieldMu.Unlock()

	e.callbacksMu.RLock()
	fn := e.onShieldEvent
	e.callbacksMu.RUnlock()
	if fn != nil {
		fn(ev)
	}
}

// ShieldEvents returns a copy of recent AdaptiveShield events within window.
func (e *Engine) ShieldEvents(window time.Duration) []ShieldEvent {
	if e == nil {
		return nil
	}
	if window <= 0 {
		window = shieldEventMaxAge
	}
	cutoffMs := time.Now().Add(-window).UnixMilli()

	e.shieldMu.RLock()
	defer e.shieldMu.RUnlock()
	if len(e.shieldEvents) == 0 {
		return nil
	}
	var out []ShieldEvent
	for _, ev := range e.shieldEvents {
		if ev.TimeMs >= cutoffMs {
			out = append(out, ev)
		}
	}
	return out
}

func (e *Engine) notifyStrictEscalation(hash string) {
	e.callbacksMu.RLock()
	fn := e.onStrictEscalation
	e.callbacksMu.RUnlock()
	if fn != nil {
		fn(hash)
	}
}

// SetReachabilityHandler sets the callback for network reachability changes.
func (e *Engine) SetReachabilityHandler(fn func(hash string, resolved bool)) {
	e.callbacksMu.Lock()
	defer e.callbacksMu.Unlock()
	e.onReachability = fn
}

// NotifyReachability triggers reachability notification.
func (e *Engine) NotifyReachability(hash string, resolved bool) {
	e.callbacksMu.RLock()
	fn := e.onReachability
	e.callbacksMu.RUnlock()
	if fn != nil {
		fn(hash, resolved)
	}
}

// SetRemoveTorrentHandler sets the callback when a torrent is removed.
func (e *Engine) SetRemoveTorrentHandler(fn func(hash string)) {
	e.callbacksMu.Lock()
	defer e.callbacksMu.Unlock()
	e.onRemoveTorrent = fn
}

func (e *Engine) notifyRemoveTorrent(hash string) {
	e.callbacksMu.RLock()
	fn := e.onRemoveTorrent
	e.callbacksMu.RUnlock()
	if fn != nil {
		fn(hash)
	}
}

func (e *Engine) disconnectTimeout() time.Duration {
	e.cfgMu.RLock()
	timeoutSec := e.cfg.TorrentDisconnectTimeout
	e.cfgMu.RUnlock()
	if timeoutSec <= 0 {
		return 30 * time.Second
	}
	return time.Duration(timeoutSec) * time.Second
}

func (e *Engine) streamReadTimeout() time.Duration {
	const minStreamReadTimeout = 60 * time.Second
	if e == nil {
		return minStreamReadTimeout
	}
	if dt := e.disconnectTimeout(); dt > minStreamReadTimeout {
		return dt
	}
	return minStreamReadTimeout
}

func (e *Engine) enableIPv6() bool {
	if e == nil {
		return false
	}
	e.cfgMu.RLock()
	allow := e.cfg.EnableIPv6
	e.cfgMu.RUnlock()
	return allow
}

func (e *Engine) applyTrackersToLoadedTorrents(list []string) {
	tiers := filterTrackerTiers([][]string{list}, e.enableIPv6())
	if len(tiers) == 0 {
		return
	}
	e.torrentsMu.RLock()
	torrents := make([]*Torrent, 0, len(e.torrents))
	for _, t := range e.torrents {
		torrents = append(torrents, t)
	}
	e.torrentsMu.RUnlock()

	for _, t := range torrents {
		if t != nil {
			if tor := t.Underlying(); tor != nil {
				tor.AddTrackers(tiers)
			}
		}
	}
}

func (e *Engine) configureProxy() error {
	e.proxyMu.RLock()
	pURL := e.proxyURL
	pMode := e.proxyMode
	pRouter := e.proxyRouter
	e.proxyMu.RUnlock()

	if pMode == "" {
		pMode = proxyModeTracker
	}

	var parsedURL *url.URL
	if pURL != "" {
		var err error
		parsedURL, err = url.Parse(pURL)
		if err != nil {
			return fmt.Errorf("invalid proxy URL: %w", err)
		}
		if !validateProxyScheme(parsedURL.Scheme) {
			return fmt.Errorf("unsupported proxy protocol: %s", parsedURL.Scheme)
		}
		if err := validateProxyMode(pMode); err != nil {
			return err
		}
		e.log().Printf("Proxy configured: %s://%s (mode %s)", parsedURL.Scheme, parsedURL.Host, pMode)
	}

	var proxyFunc func(*http.Request) (*url.URL, error)
	if pRouter != nil {
		proxyFunc = pRouter
		e.clientConfig.HTTPProxy = proxyFunc
		e.log().Println("Proxy routing is delegated to router")
	} else if parsedURL != nil {
		proxyFunc = func(req *http.Request) (*url.URL, error) {
			return parsedURL, nil
		}
		e.clientConfig.HTTPProxy = proxyFunc
	}
	if e.trackers != nil {
		e.trackers.setProxy(proxyFunc)
	}
	return nil
}

func (e *Engine) resolveDHTBootstrapNodes() []dht.Addr {
	e.dhtOnce.Do(func() {
		for _, host := range dhtBootstrapHosts {
			addr, err := net.ResolveUDPAddr("udp", host)
			if err == nil {
				e.dhtNodes = append(e.dhtNodes, dht.NewAddr(addr))
			}
		}
	})
	return e.dhtNodes
}

func (e *Engine) notifyPieceCorruption(hash string, pieceIndex int, pieceLen int64) {
	e.callbacksMu.RLock()
	fn := e.onPieceCorruption
	e.callbacksMu.RUnlock()
	if fn != nil {
		fn(hash, pieceIndex, pieceLen)
	}
}

func (e *Engine) markClosed(hash metainfo.Hash) {
	e.closedHashes.Store(hash, struct{}{})
}

func (e *Engine) isClosed(hash metainfo.Hash) bool {
	_, ok := e.closedHashes.Load(hash)
	return ok
}
