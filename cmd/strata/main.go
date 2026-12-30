package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	_ "time/tzdata"

	"golang.org/x/sys/cpu"

	"strata/internal/cache"
	"strata/internal/catalog/library"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/catalog/syncer/engines"
	"strata/internal/catalog/syncer/scheduler"
	"strata/internal/config"
	"strata/internal/fuse"
	"strata/internal/metadb"
	"strata/internal/policy"
	"strata/internal/services"
	"strata/internal/stream"
	"strata/internal/swarm"
	"strata/internal/telemetry"
	"strata/internal/wiring"
	"strata/pkg/lockmgr"
	"strata/pkg/logging"
	"strata/pkg/network"
)

var logger = logging.New("Core")

func checkHardwareSupport() {
	if runtime.GOARCH == "amd64" && !cpu.X86.HasAVX2 {
		fmt.Fprintln(os.Stderr, "WARNING: this CPU does not support AVX2 (pre-2013 x86_64).")
		fmt.Fprintln(os.Stderr, "WARNING: SHA1 piece verification falls back to its slowest path.")
	}
}

func main() {
	var dbPath string
	var runHealthcheck bool
	var runEntrypoint bool
	var showVersion bool
	flag.StringVar(&dbPath, "path", "", "path to database and config")
	flag.BoolVar(&runHealthcheck, "healthcheck", false, "probe local /metrics endpoint and exit")
	flag.BoolVar(&runEntrypoint, "entrypoint", false, "run container startup checks and supervise strata")
	flag.BoolVar(&showVersion, "version", false, "print version and exit")
	flag.Parse()

	if showVersion {
		fmt.Println(AppVersion)
		return
	}
	if runHealthcheck {
		os.Exit(executeHealthcheck())
	}
	if runEntrypoint {
		os.Exit(executeEntrypoint())
	}

	logging.InitStandardLogger("Core")
	checkHardwareSupport()
	startTime := time.Now()

	if dbPath == "" {
		if exe, err := os.Executable(); err == nil {
			dbPath = filepath.Dir(exe)
		}
	}

	source, mount := flag.Arg(0), flag.Arg(1)
	var cfg config.Config
	if dbPath != "" && os.Getenv("CONFIG_PATH") == "" {
		candidate := filepath.Join(dbPath, "config.json")
		if _, err := os.Stat(candidate); err == nil {
			cfg = config.LoadConfig(candidate)
		} else {
			cfg = config.LoadConfig()
		}
	} else {
		cfg = config.LoadConfig()
	}

	if dbPath != "" {
		if fi, err := os.Stat(dbPath); err == nil && fi.IsDir() {
			cfg.RootPath = dbPath
		} else {
			cfg.RootPath = filepath.Dir(dbPath)
		}
	} else {
		cfg.RootPath = "/state"
	}

	proxyMgr := network.NewProxyManager()
	if cfg.Network.ProxyURL != "" {
		if err := proxyMgr.SetProxy(cfg.Network.ProxyURL); err != nil {
			logger.Printf("[Proxy-Engine] Invalid ProxyURL: %v", err)
		}
	}

	if source == "" {
		source = cfg.Storage.PhysicalSourcePath
	}
	if mount == "" {
		mount = cfg.Storage.FuseMountPath
	}
	if source == "" || mount == "" {
		fmt.Println("Usage: strata [--path /path/to/db] <source_path> <mount_path>")
		os.Exit(1)
	}

	logging.SetLevel(cfg.LogLevel)
	var strataLogWriter *logging.RotatingFileWriter
	if cfg.LogDir != "" {
		logPath := filepath.Join(cfg.LogDir, "strata.log")
		if rot, err := logging.NewRotatingFileWriter(logging.RotatingFileOptions{
			Path:       logPath,
			MaxBytes:   logging.DefaultRotateMaxBytes,
			MaxBackups: logging.DefaultRotateMaxBackups,
		}); err != nil {
			logger.Printf("WARNING: failed to open log file %s: %v (logging to stdout only)", logPath, err)
		} else {
			strataLogWriter = rot
			logging.SetDefaultOutput(logging.Tee(os.Stdout, rot))
		}
	}
	var syncLogClosers []io.Closer
	var closeLogsOnce sync.Once
	closeLogs := func() {
		closeLogsOnce.Do(func() {
			for _, c := range syncLogClosers {
				_ = c.Close()
			}
			logging.SetDefaultOutput(os.Stdout)
			if strataLogWriter != nil {
				_ = strataLogWriter.Close()
			}
		})
	}
	defer closeLogs()
	cfg.LogConfig(logger.Standard())

	stateDir := cfg.RootPath
	if err := os.MkdirAll(stateDir, 0755); err != nil {
		logger.Fatalf("Failed to create state directory %s: %v", stateDir, err)
	}

	dbFilePath := filepath.Join(stateDir, "strata.db")
	stateDB, err := metadb.New(dbFilePath, logger)
	if err != nil {
		logger.Fatalf("Failed to initialize state database at %s: %v", dbFilePath, err)
	}
	defer func() {
		if err := stateDB.Close(); err != nil {
			logger.Printf("WARNING: failed to close state database: %v", err)
		}
	}()

	swarmStore := wiring.NewSQLiteTorrentStore(stateDB.TorrentRepository())
	p := policy.CalculateMemoryProfile(cfg.Cache.StreamingRAMBudgetMB, cfg.Cache.RewindProtectionPct)
	torrCacheBytes := p.SwarmBudgetMB * 1024 * 1024

	swarmEng := swarm.NewEngine(swarm.EngineOptions{
		Config:           cfg.Swarm,
		CacheSizeBytes:   torrCacheBytes,
		StateDir:         cfg.RootPath,
		BlocklistEnabled: cfg.Blocklist.Enabled,
		BlocklistFilter:  cfg.Blocklist.Filter,
		ProxyURL:         proxyMgr.ProxyURL(),
		ProxyMode:        "tracker",
		ProxyRouter:      proxyMgr.HTTPProxyFunc(),
		Store:            swarmStore,
		BanStore:         stateDB,
		BanMaxAge:        30 * 24 * time.Hour,
	})
	if err := swarmEng.Start(); err != nil {
		logger.Fatalf("Failed to start swarm engine: %v", err)
	}
	defer func() {
		if err := swarmEng.Close(); err != nil {
			logger.Printf("WARNING: failed to close swarm engine: %v", err)
		}
	}()

	var warmStore *cache.WarmStore
	if cfg.Warmup.UseDisk {
		warmStore = cache.NewWarmStore(cache.WarmOptions{
			Dir:          cfg.Warmup.Path,
			QuotaBytes:   int64(cfg.Warmup.QuotaGB) * 1024 * 1024 * 1024,
			MigrateDense: true,
			EnableReaper: true,
		})
	}

	wiring.BindWarmStore(warmStore, swarmEng)

	stopChan := make(chan struct{})
	var bgWg sync.WaitGroup
	spawnBg := func(fn func()) {
		bgWg.Add(1)
		go func() {
			defer bgWg.Done()
			fn()
		}()
	}

	// Caches
	lockMgr := lockmgr.NewLockManager(time.Minute)
	metaCache := fuse.NewLRUCache(cfg.MetadataCacheSize, 24*time.Hour)
	dirCache := fuse.NewDirCache(10 * time.Second)
	inodeMap := fuse.NewInodeMap(stateDB, logger)
	_ = inodeMap.LoadFromDisk()

	raCache := cache.NewRAM(cfg.ReadAheadBase, cfg.ReadAheadBudget, logging.New("L1-CACHE"))
	streamCache := cache.NewStore(raCache, warmStore)

	streamMgr := stream.NewManager(stream.ManagerConfig{
		Concurrency: cfg.Cache.PumpConcurrency,
		Cache:       streamCache,
		Swarm:       swarmEng,
		TailProbe: policy.TailProbeConfig{
			Pct:   cfg.Cache.TailProbeZonePct,
			MinMB: cfg.Cache.TailProbeZoneMinMB,
			MaxMB: cfg.Cache.TailProbeZoneMaxMB,
		},
	})
	applyRewindProtectionConfig(&cfg, streamCache)
	applyPumpConcurrencyConfig(&cfg, streamMgr)
	applyUSMAProfile(&cfg, swarmEng, streamMgr)

	playbackRegistry := streamMgr.Playback()
	_ = playbackRegistry.RestoreFromDB(stateDB, func(hash, path string) {
		if tr := swarmEng.PeekTorrent(hash); tr != nil {
			tr.SetAggressiveMode(true, 0)
		}
	})

	failDB := stateDB
	swarmEng.SetReachabilityHandler(func(hash string, resolved bool) {
		var err error
		if resolved {
			if n, qerr := failDB.MetadataFailureCount(hash); qerr != nil || n == 0 {
				return
			}
			err = failDB.ClearMetadataFailure(hash)
		} else {
			short := hash
			if len(short) > 8 {
				short = short[:8]
			}
			err = failDB.RecordMetadataFailure(hash)
			if err == nil {
				logger.Printf("[DeadSwarm] Swarm unreachable for %s...", short)
			}
		}
		if err != nil {
			logger.Printf("WARNING: Failed to record reachability outcome for %s: %v", hash, err)
		}
	})

	tel := telemetry.New(telemetry.Options{
		Swarm:    swarmEng,
		TailSize: cache.DefaultTailSize,
	})

	// Removers & Cleaners
	torrentRemover := newTorrentRemover(swarmEng, stateDB, logger.Standard())

	// Config state management for live reload
	var cfgMu sync.RWMutex
	currentCfg := cfg
	getConfig := func() *config.Config {
		cfgMu.RLock()
		defer cfgMu.RUnlock()
		copyCfg := currentCfg
		return &copyCfg
	}

	fuseFS := fuse.New(fuse.Config{
		SourcePath:          source,
		MountPath:           mount,
		ReadAheadBudget:     cfg.ReadAheadBudget,
		StateDir:            stateDir,
		MetaCache:           metaCache,
		DirCache:            dirCache,
		InodeMap:            inodeMap,
		StreamCache:         streamCache,
		Playback:            playbackRegistry,
		Swarm:               swarmEng,
		SessionManager:      streamMgr,
		Telemetry:           tel,
		Logger:              logging.New("VFS"),
		StdLogger:           logging.NewStd("VFS"),
		SequentialTolerance: cfg.SequentialTolerance,
		SessionFactory: wiring.NewSessionFactory(func() wiring.SessionRuntimeParams {
			cur := getConfig()
			return wiring.SessionRuntimeParams{
				ReadAheadBudget: cur.ReadAheadBudget,
				RewindGuardPct:  cur.Cache.RewindProtectionPct,
			}
		}, swarmEng, playbackRegistry, streamMgr),
		ResolveTargetFile: func(u string, sz int64, p string) (string, int, error) {
			return swarmclient.ResolveTargetFile(swarmEng, source, u, sz, p)
		},
		RemoveTorrent: torrentRemover.RemoveTorrentFromFile,
	})

	swarmEng.SetPieceCorruptionHandler(wiring.NewPieceCorruptionHandler(warmStore, streamCache, fuseFS, streamMgr, swarmEng, logger))
	swarmEng.SetStrictEscalationHandler(wiring.NewStrictEscalationHandler(streamCache, fuseFS, streamMgr))

	bgCtx, bgCancel := context.WithCancel(context.Background())

	spawnBg(func() {
		tel.TTFF.RunCleanup(bgCtx, fuseFS.IsPathOpen)
	})

	cleanupMgr := stream.NewCleanupManager(stream.CleanupDeps{
		CleanupCaches: func() {
			if metaCache != nil {
				metaCache.CleanupExpired()
			}
			if dirCache != nil {
				dirCache.CleanupExpired()
			}
		},
		PruneInodes: func(validFiles map[string]bool) {
			if inodeMap != nil {
				inodeMap.PruneMissing(validFiles)
			}
		},
		Swarm:              swarmEng,
		PhysicalSourcePath: source,
		Registry:           playbackRegistry,
		StateDB:            stateDB,
		GetActivePaths: func() map[string]bool {
			res := make(map[string]bool)
			fuseFS.RangeHandles(func(h *fuse.FileHandle) bool {
				res[h.Path] = true
				return true
			})
			return res
		},
		EvictCachePath: func(path string) {
			if streamCache != nil && streamCache.RAM() != nil {
				streamCache.RAM().EvictPath(path)
			}
		},
		DrainCachePool: func() int {
			if streamCache != nil && streamCache.RAM() != nil {
				return streamCache.RAM().DrainPool()
			}
			return 0
		},
		DropTorrentPriority: func(hash string) {
			if streamMgr != nil && streamMgr.HasOtherHolders(hash, "") {
				logger.Printf("[Cleanup] Skipping torrent drop for hash %s: held by active session", hash)
				return
			}
			sharedInVFS := false
			fuseFS.RangeHandles(func(h *fuse.FileHandle) bool {
				hashVal, _ := h.HashSnapshot()
				if hashVal == hash {
					sharedInVFS = true
					return false
				}
				return true
			})
			if sharedInVFS {
				logger.Printf("[Cleanup] Skipping torrent drop for hash %s: active VFS handle exists", hash)
				return
			}
			if swarmEng != nil {
				if tr := swarmEng.SetStreamingPriority(hash, false); tr != nil {
					tr.SetAggressiveMode(false, 0)
				}
				swarmEng.DropTorrent(hash)
			}
		},
		TerminatePump: func(path string) bool {
			streamMgr.ForceStop(path)
			return true
		},
	})
	cleanupMgr.Start()

	tuner := stream.NewTuner(swarmEng, streamMgr, nil)
	tuner.Start(bgCtx)

	var blocklistMgr *swarm.BlockListManager
	if cfg.Blocklist.Enabled && cfg.Blocklist.URL != "" {
		blocklistMgr = swarm.NewBlockListManager(swarmEng, nil)
		blocklistMgr.StartLoop(bgCtx, cfg.Blocklist.URL)
	}

	spawnBg(func() {
		stream.RunHandleGC(bgCtx, 0, buildHandleGCChecker(fuseFS, playbackRegistry), nil)
	})

	// Periodic 1h background database maintenance and negative-cache cleanup
	spawnBg(func() {
		ticker := time.NewTicker(1 * time.Hour)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if deleted, err := stateDB.CleanupStale(12 * time.Hour); err == nil && deleted > 0 {
					logger.Printf("Cleaned up %d stale negative cache entries", deleted)
				}
				if err := stateDB.RunMaintenance(context.Background()); err != nil {
					logger.Printf("Warning: metadb maintenance failed: %v", err)
				}
			case <-stopChan:
				return
			}
		}
	})

	// Startup cache population
	cacheBuilder := fuse.NewStartupCacheBuilderFromFS(fuseFS)
	cacheBuilder.Start(bgCtx)

	// Services container
	appServices := services.NewContainer(&cfg, stateDB, proxyMgr, swarmEng)

	var restartRequested atomic.Bool

	var syncers map[string]scheduler.Syncer
	var syncersMu sync.RWMutex
	var sched *scheduler.Scheduler
	var schedMu sync.RWMutex

	saveConfig := func(newCfg *config.Config) error {
		if newCfg.ConfigPath == "" {
			cfgMu.RLock()
			newCfg.ConfigPath = currentCfg.ConfigPath
			cfgMu.RUnlock()
		}
		if newCfg.ConfigPath == "" {
			if _, err := os.Stat("/config"); err == nil {
				newCfg.ConfigPath = "/config/config.json"
			} else {
				newCfg.ConfigPath = "config.json"
			}
		}
		if err := newCfg.Save(); err != nil {
			return err
		}
		loaded := config.LoadConfig(newCfg.ConfigPath)
		cfgMu.Lock()
		currentCfg = loaded
		cfgMu.Unlock()

		logging.SetLevel(loaded.LogLevel)

		appServices.ApplyConfig(&loaded)
		applyUSMAProfile(&loaded, swarmEng, streamMgr)
		applyPumpConcurrencyConfig(&loaded, streamMgr)
		applyRewindProtectionConfig(&loaded, streamCache)
		// The rewind window is derived from the budget: the cache refreshes it
		// when the L1 grid and the budget change.
		streamCache.UpdateConfig(loaded.ReadAheadBase, loaded.ReadAheadBudget)
		if fuseFS != nil {
			fuseFS.SetReadAheadBudget(loaded.ReadAheadBudget)
		}
		if streamMgr != nil {
			streamMgr.SetReadAheadConfig(loaded.ReadAheadBudget, loaded.Cache.RewindProtectionPct)
		}
		if swarmEng != nil {
			swarmEng.UpdateConfig(loaded.Swarm)
			_ = swarmEng.ConfigureBlocklist(stateDir, loaded.Blocklist.Enabled, loaded.Blocklist.Filter)
		}

		syncersMu.RLock()
		if syncers != nil {
			if ms, ok := syncers["movies"].(*engines.MovieEngine); ok {
				ms.SetDiscovery(loaded.Discovery.Movies)
				ms.SetUpgrade(loaded.Upgrade.Movies)
			}
			if ts, ok := syncers["tv"].(*engines.TVEngine); ok {
				ts.SetDiscovery(loaded.Discovery.TV)
				ts.SetUpgrade(loaded.Upgrade.TV)
			}
		}
		syncersMu.RUnlock()

		schedMu.RLock()
		s := sched
		schedMu.RUnlock()
		if s != nil {
			s.UpdateConfig(toSchedulerConfig(loaded.Scheduler))
		}

		return nil
	}

	onRestart := func() {
		restartRequested.Store(true)
		time.Sleep(150 * time.Millisecond)
		p, _ := os.FindProcess(os.Getpid())
		if p != nil {
			_ = p.Signal(syscall.SIGTERM)
		}
	}

	// Scheduler setup
	schedCfg := toSchedulerConfig(cfg.Scheduler)
	invalidateSyncRemovedPath := buildSyncPathInvalidator(&cfg, fuseFS, streamMgr, playbackRegistry, metaCache, dirCache, streamCache)

	movieEng := engines.NewMovieEngine(engines.MovieEngineConfig{
		Services:       appServices,
		MoviesDir:      filepath.Join(cfg.Storage.PhysicalSourcePath, "movies"),
		LogsDir:        cfg.LogDir,
		SectionID:      cfg.MediaServer.Libraries.Movies,
		Language:       cfg.Language,
		QualityScoring: cfg.QualityScoringConfig,
		Discovery:      cfg.Discovery.Movies,
		Upgrade:        cfg.Upgrade.Movies,
		InvalidatePath: invalidateSyncRemovedPath,
	})
	tvEng := engines.NewTVEngine(engines.TVEngineConfig{
		Services:       appServices,
		TVDir:          filepath.Join(cfg.Storage.PhysicalSourcePath, "tv"),
		LogsDir:        cfg.LogDir,
		SectionID:      cfg.MediaServer.Libraries.TV,
		Language:       cfg.Language,
		QualityScoring: cfg.QualityScoringConfig,
		Discovery:      cfg.Discovery.TV,
		Upgrade:        cfg.Upgrade.TV,
		InvalidatePath: invalidateSyncRemovedPath,
	})
	watchlistEng := engines.NewWatchlistEngine(engines.WatchlistConfig{
		Services:       appServices,
		MoviesDir:      filepath.Join(cfg.Storage.PhysicalSourcePath, "movies"),
		TVDir:          filepath.Join(cfg.Storage.PhysicalSourcePath, "tv"),
		LogsDir:        cfg.LogDir,
		MovieSectionID: cfg.MediaServer.Libraries.Movies,
		TVSectionID:    cfg.MediaServer.Libraries.TV,
		QualityScoring: cfg.QualityScoringConfig,
		Language:       cfg.Language,
		InvalidatePath: invalidateSyncRemovedPath,
	})
	syncLogClosers = []io.Closer{movieEng, tvEng, watchlistEng}

	syncersMu.Lock()
	syncers = map[string]scheduler.Syncer{
		"movies":    movieEng,
		"tv":        tvEng,
		"watchlist": watchlistEng,
	}
	syncersMu.Unlock()

	schedMu.Lock()
	sched = scheduler.New(schedCfg, syncers, stateDB)
	schedMu.Unlock()
	spawnBg(func() {
		sched.Run(stopChan)
	})
	if cfg.Scheduler.Enabled {
		logger.Printf("[Scheduler] enabled (Go native)")
	} else {
		logger.Printf("[Scheduler] initialized (disabled in config)")
	}

	wiring.BindSessionReleaseCallback(streamMgr, playbackRegistry, stateDB, swarmEng)
	webhookHandler := wiring.NewPlaybackWebhookHandler(streamMgr, playbackRegistry, stateDB, swarmEng, warmStore, fuseFS, logger)

	libMgr := library.New(library.Config{
		MoviesDir:      filepath.Join(cfg.Storage.PhysicalSourcePath, "movies"),
		TVDir:          filepath.Join(cfg.Storage.PhysicalSourcePath, "tv"),
		SwarmClient:    appServices.GetSwarmClient(),
		InvalidatePath: invalidateSyncRemovedPath,
		GetMediaServer: func() library.MediaServer {
			return appServices.GetMediaServer()
		},
		GetSections: func() (int, int) {
			c := getConfig()
			return c.MediaServer.Libraries.Movies, c.MediaServer.Libraries.TV
		},
	})
	libHandler := library.NewHandler(libMgr)

	mux, monCollector := registerRoutes(serverConfig{
		cfg:            &cfg,
		startTime:      startTime,
		mount:          mount,
		source:         source,
		appServices:    appServices,
		sched:          sched,
		getConfig:      getConfig,
		saveConfig:     saveConfig,
		onRestart:      onRestart,
		metaCache:      metaCache,
		cleanupMgr:     cleanupMgr,
		streamMgr:      streamMgr,
		lockMgr:        lockMgr,
		stateDB:        stateDB,
		raCache:        raCache,
		streamCache:    streamCache,
		swarm:          swarmEng,
		telemetry:      tel,
		webhookHandler: webhookHandler,
		libHandler:     libHandler,
		stopChan:       stopChan,
		fuseFS:         fuseFS,
	})

	spawnBg(func() {
		monCollector.Run(stopChan)
	})

	httpSrv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Network.MetricsPort),
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Printf("HTTP server error: %v", err)
		}
	}()

	// Mount FUSE
	rootNode := fuseFS.NewRoot()
	var attrTimeout, entryTimeout time.Duration
	if cfg.FUSE.AttrTimeoutSeconds > 0 {
		attrTimeout = time.Duration(cfg.FUSE.AttrTimeoutSeconds * float64(time.Second))
	}
	if cfg.FUSE.EntryTimeoutSeconds > 0 {
		entryTimeout = time.Duration(cfg.FUSE.EntryTimeoutSeconds * float64(time.Second))
	}
	server, err := fuse.Mount(mount, rootNode, fuse.MountOptions{
		MaxInflightMB: int(cfg.FUSE.MaxInflightMB),
		Concurrency:   cfg.ConcurrencyLimit,
		UID:           cfg.UID,
		GID:           cfg.GID,
		AttrTimeout:   attrTimeout,
		EntryTimeout:  entryTimeout,
	})
	if err != nil {
		logger.Fatalf("Failed to mount FUSE at %s: %v", mount, err)
	}
	logger.Printf("FUSE mounted successfully at %s -> %s", source, mount)

	// Graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	go setupGracefulShutdown(shutdownConfig{
		stopChan:         stopChan,
		bgCancel:         bgCancel,
		tuner:            tuner,
		blocklistMgr:     blocklistMgr,
		cleanupMgr:       cleanupMgr,
		streamMgr:        streamMgr,
		cacheBuilder:     cacheBuilder,
		fuseFS:           fuseFS,
		inodeMap:         inodeMap,
		playbackRegistry: playbackRegistry,
		stateDB:          stateDB,
		swarmEng:         swarmEng,
		server:           server,
		mount:            mount,
		streamCache:      streamCache,
		restartRequested: restartRequested.Load,
		sigChan:          sigChan,
		httpSrv:          httpSrv,
		bgWg:             &bgWg,
		closeLogs:        closeLogs,
	})

	server.Wait()
}
