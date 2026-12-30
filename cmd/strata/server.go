package main

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/pprof"
	"os"
	"strconv"
	"sync"
	"time"

	"strata/internal/cache"
	"strata/internal/catalog/library"
	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/syncer/scheduler"
	"strata/internal/config"
	"strata/internal/fuse"
	"strata/internal/metadb"
	"strata/internal/monitor/collector"
	"strata/internal/monitor/dashboard"
	"strata/internal/policy"
	"strata/internal/services"
	"strata/internal/stream"
	"strata/internal/swarm"
	"strata/internal/telemetry"
	"strata/pkg/lockmgr"
	"strata/pkg/logging"

	"github.com/anacrolix/torrent"
	gofuse "github.com/hanwen/go-fuse/v2/fuse"
)

type metricsPayload struct {
	Version                    string          `json:"version"`
	ConfigSource               string          `json:"config_source"`
	Uptime                     string          `json:"uptime"`
	CacheEntries               int             `json:"cache_entries"`
	CacheSizeMB                float64         `json:"cache_size_mb"`
	CleanupHashes              int             `json:"cleanup_hashes"`
	CleanupOffsets             int             `json:"cleanup_offsets"`
	CleanupActivities          int             `json:"cleanup_activities"`
	LocksTotal                 int             `json:"locks_total"`
	MasterConcurrencyLimit     int             `json:"master_concurrency_limit"`
	NegativeCacheEntries       int             `json:"negative_cache_entries"`
	FullpackCacheEntries       int             `json:"fullpack_cache_entries"`
	MaxConnsPerHost            int             `json:"max_conns_per_host"`
	ReadAheadTotalBytes        int64           `json:"read_ahead_total_bytes"`
	ReadAheadActiveBytes       int64           `json:"read_ahead_active_bytes"`
	ReadAheadStaleBytes        int64           `json:"read_ahead_stale_bytes"`
	ReadAheadEntries           int             `json:"read_ahead_entries"`
	ReadAheadBudget            int64           `json:"read_ahead_budget"`
	ReadAheadPercent           float64         `json:"read_ahead_percent"`
	ReadAheadActivePercent     float64         `json:"read_ahead_active_percent"`
	ReadAheadStalePercent      float64         `json:"read_ahead_stale_percent"`
	BannedPeers                int             `json:"banned_peers"`
	IPBlocklistRejections      uint64          `json:"ip_blocklist_rejections"`
	IPBlocklistIPs             uint64          `json:"ip_blocklist_ips"`
	FuseShortReads             int64           `json:"fuse_short_reads"`
	FuseShortReadsRepaired     int64           `json:"fuse_short_reads_repaired"`
	FuseShortReadsFailed       int64           `json:"fuse_short_reads_failed"`
	ShortReadStream            int64           `json:"short_read_stream"`
	ShortReadFetch             int64           `json:"short_read_fetch"`
	ShortReadRepaired          int64           `json:"short_read_repaired"`
	ShortReadUnfilled          int64           `json:"short_read_unfilled"`
	FetchSingleflightDedup     int64           `json:"fetch_singleflight_dedup"`
	PlaybackInferredPauseTotal int64           `json:"playback_inferred_pause_total"`
	USMATotalBudgetMB          int64           `json:"usma_total_budget_mb"`
	USMAFuseBudgetMB           int64           `json:"usma_fuse_budget_mb"`
	USMASwarmBudgetMB          int64           `json:"usma_swarm_budget_mb"`
	USMARewindGuardMB          int64           `json:"usma_rewind_guard_mb"`
	USMAPumpLeadLimitMB        int64           `json:"usma_pump_lead_limit_mb"`
	USMASwarmReserveMB         int64           `json:"usma_swarm_reserve_mb"`
	USMARewindProtectionPct    int             `json:"usma_rewind_protection_pct"`
	SwarmCacheCapacityBytes    int64           `json:"swarm_cache_capacity_bytes"`
	SwarmCacheFilledBytes      int64           `json:"swarm_cache_filled_bytes"`
	SwarmCachePiecesCount      int             `json:"swarm_cache_pieces_count"`
	PumpThrottleEngaged        bool            `json:"pump_throttle_engaged"`
	PumpLastThrottlePct        int             `json:"pump_last_throttle_pct"`
	Chain                      json.RawMessage `json:"chain"`
	Engine                     json.RawMessage `json:"engine"`
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

type runtimeMetricsAdapter struct {
	currentCfg func() *config.Config
	raCache    *cache.RAM
	streamMgr  *stream.Manager
	swarm      *swarm.Engine
	telemetry  *telemetry.Telemetry
}

func (a *runtimeMetricsAdapter) RuntimeSnapshot(includeHitRate bool) collector.RuntimeSnapshot {
	var curCfg *config.Config
	if a.currentCfg != nil {
		curCfg = a.currentCfg()
	}
	if curCfg == nil {
		curCfg = &config.Config{}
	}

	var throttleEngaged bool
	var throttlePct int
	var hashSnaps map[string]stream.HashStreamSnapshot
	if a.streamMgr != nil {
		throttleEngaged, throttlePct = a.streamMgr.ThrottleStatus()
		hashSnaps = a.streamMgr.HashStreamSnapshots()
	}

	var raTotal, raActive int64
	var pathStats map[string]cache.PathStats
	if a.raCache != nil {
		raTotal, raActive, _, pathStats = a.raCache.StatsSnapshot(len(hashSnaps) > 0)
	}
	raStale := raTotal - raActive
	if raStale < 0 {
		raStale = 0
	}

	var perHash map[string]collector.HashBufferStats
	if len(hashSnaps) > 0 {
		perHash = make(map[string]collector.HashBufferStats, len(hashSnaps))
		for h, hs := range hashSnaps {
			hb := collector.HashBufferStats{
				ThrottleEngaged: hs.ThrottleEngaged,
				ThrottlePct:     hs.ThrottlePct,
			}
			for _, p := range hs.Paths {
				if ps, ok := pathStats[p]; ok {
					hb.L1ActiveBytes += ps.ActiveBytes
					hb.L1RewindBytes += ps.RewindBytes
					hb.L1StaleBytes += ps.StaleBytes
				}
			}
			perHash[h] = hb
		}
	}

	usmaProf := policy.CalculateMemoryProfile(curCfg.Cache.StreamingRAMBudgetMB, curCfg.Cache.RewindProtectionPct)

	var swarmCapBytes, swarmFilledBytes int64
	var swarmPieces int
	var bannedCount int
	var blocklistRej, blocklistIPs int
	var shieldEvents []collector.ShieldEvent
	if a.swarm != nil {
		swarmCapBytes, swarmFilledBytes, swarmPieces = a.swarm.CacheStats()
		bannedCount = a.swarm.BannedCount()
		blocklistRej = int(a.swarm.IPBlocklistRejections())
		blocklistIPs = int(a.swarm.IPBlocklistDistinctIPs())
		rawEvents := a.swarm.ShieldEvents(10 * time.Minute)
		if len(rawEvents) > 0 {
			shieldEvents = make([]collector.ShieldEvent, len(rawEvents))
			for i, ev := range rawEvents {
				shieldEvents[i] = collector.ShieldEvent{
					Seq:     ev.Seq,
					Hash:    ev.Hash,
					Type:    ev.Type,
					Time:    ev.TimeMs,
					PieceID: ev.PieceID,
				}
			}
		}
	}

	var hitRatePtr *float64
	if includeHitRate && a.telemetry != nil {
		if prof := a.telemetry.Profiler(); prof != nil {
			rate := prof.HitRatePct()
			hitRatePtr = &rate
		}
	}

	return collector.RuntimeSnapshot{
		ReadAheadActiveBytes:    raActive,
		ReadAheadStaleBytes:     raStale,
		ReadAheadBudget:         curCfg.ReadAheadBudget,
		USMATotalBudgetMB:       usmaProf.TotalBudgetMB,
		USMAFuseBudgetMB:        usmaProf.FuseBudgetMB,
		USMASwarmBudgetMB:       usmaProf.SwarmBudgetMB,
		USMARewindGuardMB:       usmaProf.RewindGuardMB,
		USMAPumpLeadLimitMB:     usmaProf.PumpLeadLimitMB,
		USMASwarmReserveMB:      usmaProf.SwarmReserveMB,
		USMARewindProtectionPct: usmaProf.RewindProtectionPct,
		SwarmCacheCapacityBytes: swarmCapBytes,
		SwarmCacheFilledBytes:   swarmFilledBytes,
		SwarmCachePiecesCount:   swarmPieces,
		PumpThrottleEngaged:     throttleEngaged,
		PumpThrottlePct:         throttlePct,
		BannedPeers:             bannedCount,
		IPBlocklistRejections:   blocklistRej,
		IPBlocklistIPs:          blocklistIPs,
		CacheHitRatePct:         hitRatePtr,
		PerHash:                 perHash,
		ShieldEvents:            shieldEvents,
	}
}

type serverConfig struct {
	cfg            *config.Config
	startTime      time.Time
	mount          string
	source         string
	appServices    *services.Container
	sched          *scheduler.Scheduler
	getConfig      func() *config.Config
	saveConfig     func(*config.Config) error
	onRestart      func()
	metaCache      *fuse.LRUCache
	fuseFS         *fuse.FS
	cleanupMgr     *stream.CleanupManager
	streamMgr      *stream.Manager
	lockMgr        *lockmgr.LockManager
	stateDB        *metadb.DB
	raCache        *cache.RAM
	streamCache    *cache.Store
	swarm          *swarm.Engine
	telemetry      *telemetry.Telemetry
	webhookHandler http.Handler
	libHandler     *library.Handler
	stopChan       chan struct{}
}

func registerRoutes(s serverConfig) (*http.ServeMux, *collector.Collector) {
	mux := http.NewServeMux()
	cfg := s.cfg
	if cfg == nil {
		cfg = &config.Config{}
	}
	currentCfg := func() *config.Config {
		if s.getConfig != nil {
			if cur := s.getConfig(); cur != nil {
				return cur
			}
		}
		return cfg
	}
	runtimeAdapter := &runtimeMetricsAdapter{
		currentCfg: currentCfg,
		raCache:    s.raCache,
		streamMgr:  s.streamMgr,
		swarm:      s.swarm,
		telemetry:  s.telemetry,
	}
	monCollector := collector.New(collector.Config{
		Services:    s.appServices,
		FusePath:    s.mount,
		SourcePath:  s.source,
		MetricsPort: cfg.Network.MetricsPort,
		LogsDir:     cfg.LogDir,
		Runtime:     runtimeAdapter,
	})
	if s.swarm != nil {
		s.swarm.SetShieldEventHandler(func(_ swarm.ShieldEvent) {
			monCollector.Trigger()
		})
	}
	if s.streamMgr != nil {
		s.streamMgr.SetOnStreamChange(func() {
			monCollector.Trigger()
		})
	}
	dashHandler := dashboard.New(dashboard.HandlerConfig{
		Collector:   monCollector,
		Services:    s.appServices,
		LogsDir:     cfg.LogDir,
		LogHub:      logging.DefaultHub(),
		GetConfig:   s.getConfig,
		SaveConfig:  s.saveConfig,
		OnRestart:   s.onRestart,
		Scheduler:   s.sched,
		SwarmEngine: s.swarm,
		Stop:        s.stopChan,
	})

	mux.HandleFunc("/dashboard", dashHandler.Dashboard)
	mux.HandleFunc("/control", dashHandler.Dashboard)
	mux.Handle("/static/", dashHandler.StaticHandler())
	mux.HandleFunc("/api/ws/telemetry", dashHandler.WSTelemetry)
	mux.HandleFunc("/api/ws/logs", dashHandler.WSLogs)
	mux.HandleFunc("/api/health", dashHandler.Health)
	mux.HandleFunc("/api/torrents", dashHandler.Torrents)
	mux.HandleFunc("/api/speed-history", dashHandler.SpeedHistory)
	mux.HandleFunc("/api/shield-events", dashHandler.ShieldEvents)
	mux.HandleFunc("/api/logs", dashHandler.Logs)
	mux.HandleFunc("/api/media-thumb", dashHandler.MediaThumb)
	mux.HandleFunc("/api/kill-stream/", dashHandler.KillStream)
	mux.HandleFunc("/api/config", dashHandler.Config)
	mux.HandleFunc("/api/usma/profile", dashHandler.USMAProfile)
	mux.HandleFunc("/api/restart", dashHandler.Restart)
	mux.HandleFunc("/api/scheduler/status", dashHandler.SchedulerStatus)
	mux.HandleFunc("/api/scheduler/", dashHandler.SchedulerAction)

	if s.webhookHandler != nil {
		mux.HandleFunc("/playback/webhook", s.webhookHandler.ServeHTTP)
		mux.HandleFunc("/plex/webhook", s.webhookHandler.ServeHTTP)
		mux.HandleFunc("/jellyfin/webhook", s.webhookHandler.ServeHTTP)
	}

	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		curCfg := currentCfg()
		var cacheStats fuse.CacheStats
		if s.metaCache != nil {
			cacheStats = s.metaCache.Stats()
		}
		var cleanupStats stream.CleanupStats
		if s.cleanupMgr != nil {
			cleanupStats = s.cleanupMgr.Stats()
		}
		var lockStats lockmgr.LockStats
		if s.lockMgr != nil {
			lockStats = s.lockMgr.Stats()
		}
		var negEntries int
		if s.stateDB != nil {
			negEntries, _ = s.stateDB.CountNegatives()
		}

		var raTotal, raActive int64
		var raEntries int
		if s.raCache != nil {
			raTotal, raActive, raEntries = s.raCache.Stats()
		}
		raStale := raTotal - raActive
		if raStale < 0 {
			raStale = 0
		}
		raBudget := curCfg.ReadAheadBudget
		raPercent := 0.0
		raActivePercent := 0.0
		raStalePercent := 0.0
		if raBudget > 0 {
			raPercent = float64(raTotal) / float64(raBudget) * 100
			raActivePercent = float64(raActive) / float64(raBudget) * 100
			raStalePercent = float64(raStale) / float64(raBudget) * 100
		}

		var fuseShortCount, fuseShortRepaired, fuseShortFailed int64
		if s.fuseFS != nil {
			fuseShortCount, fuseShortRepaired, fuseShortFailed = s.fuseFS.ShortReadStats()
		}
		var shortStream, shortFetch, repairedStream, unfilledStream int64
		if s.swarm != nil {
			shortStream, shortFetch = s.swarm.ShortReadCounts()
			repairedStream, unfilledStream = s.swarm.ShortReadRepairCounts()
		}

		// Streaming pipeline counters exposed under "chain".
		var chainJSON []byte
		var flightDedup int64
		var inferredPause int64
		var throttleEngaged bool
		var throttlePct int
		if s.streamMgr != nil {
			snap := s.streamMgr.Metrics()
			if s.streamCache != nil && s.streamCache.RAM() != nil {
				snap.L1ChunkSizeBytes = s.streamCache.RAM().ActiveChunkSize()
			}
			flightDedup = snap.FetchFlightDedup
			inferredPause = snap.InferredPauses
			throttleEngaged, throttlePct = s.streamMgr.ThrottleStatus()
			chainJSON, _ = json.Marshal(snap)
		}
		if len(chainJSON) == 0 {
			chainJSON = []byte("{}")
		}

		// Engine counters exposed under "engine" (tail hedges, playout deadlines).
		var engineJSON []byte
		if s.swarm != nil {
			engineJSON, _ = json.Marshal(s.swarm.EngineCounters())
		}
		if len(engineJSON) == 0 {
			engineJSON = []byte("{}")
		}

		usmaProf := policy.CalculateMemoryProfile(curCfg.Cache.StreamingRAMBudgetMB, curCfg.Cache.RewindProtectionPct)
		var swarmCapBytes, swarmFilledBytes int64
		var swarmPieces int
		if s.swarm != nil {
			swarmCapBytes, swarmFilledBytes, swarmPieces = s.swarm.CacheStats()
		}

		bannedCount := 0
		var blocklistRej, blocklistIPs uint64
		if s.swarm != nil {
			bannedCount = s.swarm.BannedCount()
			blocklistRej = s.swarm.IPBlocklistRejections()
			blocklistIPs = s.swarm.IPBlocklistDistinctIPs()
		}

		payload := metricsPayload{
			Version:                    AppVersion,
			ConfigSource:               curCfg.ConfigPath,
			Uptime:                     time.Since(s.startTime).String(),
			CacheEntries:               cacheStats.Entries,
			CacheSizeMB:                round2(float64(cacheStats.Size) / (1024 * 1024)),
			CleanupHashes:              cleanupStats.DeletedHashesTotal,
			CleanupOffsets:             cleanupStats.OffsetsTotal,
			CleanupActivities:          cleanupStats.ActivitiesTotal,
			LocksTotal:                 lockStats.TotalLocks,
			MasterConcurrencyLimit:     curCfg.Resilience.MasterConcurrencyLimit,
			NegativeCacheEntries:       negEntries,
			FullpackCacheEntries:       0,
			MaxConnsPerHost:            curCfg.MaxConnsPerHost,
			ReadAheadTotalBytes:        raTotal,
			ReadAheadActiveBytes:       raActive,
			ReadAheadStaleBytes:        raStale,
			ReadAheadEntries:           raEntries,
			ReadAheadBudget:            raBudget,
			ReadAheadPercent:           round2(raPercent),
			ReadAheadActivePercent:     round2(raActivePercent),
			ReadAheadStalePercent:      round2(raStalePercent),
			BannedPeers:                bannedCount,
			IPBlocklistRejections:      blocklistRej,
			IPBlocklistIPs:             blocklistIPs,
			FuseShortReads:             fuseShortCount,
			FuseShortReadsRepaired:     fuseShortRepaired,
			FuseShortReadsFailed:       fuseShortFailed,
			ShortReadStream:            shortStream,
			ShortReadFetch:             shortFetch,
			ShortReadRepaired:          repairedStream,
			ShortReadUnfilled:          unfilledStream,
			FetchSingleflightDedup:     flightDedup,
			PlaybackInferredPauseTotal: inferredPause,
			USMATotalBudgetMB:          usmaProf.TotalBudgetMB,
			USMAFuseBudgetMB:           usmaProf.FuseBudgetMB,
			USMASwarmBudgetMB:          usmaProf.SwarmBudgetMB,
			USMARewindGuardMB:          usmaProf.RewindGuardMB,
			USMAPumpLeadLimitMB:        usmaProf.PumpLeadLimitMB,
			USMASwarmReserveMB:         usmaProf.SwarmReserveMB,
			USMARewindProtectionPct:    usmaProf.RewindProtectionPct,
			SwarmCacheCapacityBytes:    swarmCapBytes,
			SwarmCacheFilledBytes:      swarmFilledBytes,
			SwarmCachePiecesCount:      swarmPieces,
			PumpThrottleEngaged:        throttleEngaged,
			PumpLastThrottlePct:        throttlePct,
			Chain:                      json.RawMessage(chainJSON),
			Engine:                     json.RawMessage(engineJSON),
		}
		_ = json.NewEncoder(w).Encode(payload)
	})

	mux.HandleFunc("/metrics/blocklist", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		curCfg := currentCfg()
		var distinctIPs, rejections uint64
		topRanges := []torrent.BlockedRange{}
		if s.swarm != nil {
			distinctIPs = s.swarm.IPBlocklistDistinctIPs()
			rejections = s.swarm.IPBlocklistRejections()
			if r := s.swarm.IPBlocklistTopRanges(25); len(r) > 0 {
				topRanges = r
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"enabled":      curCfg.Blocklist.Enabled,
			"url":          curCfg.Blocklist.URL,
			"distinct_ips": distinctIPs,
			"rejections":   rejections,
			"top_ranges":   topRanges,
		})
	})

	mux.HandleFunc("/metrics/profiling", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		curCfg := currentCfg()
		_, _ = w.Write([]byte(s.telemetry.Profiler().MetricsJSON(AppVersion, curCfg.MaxConnsPerHost)))
	})

	mux.HandleFunc("/metrics/ttff", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(s.telemetry.Tracker().MetricsJSON()))
	})

	mux.HandleFunc("/api/prowlarr/search", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		prowlClient := s.appServices.GetProwlarr()
		if prowlClient == nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[]`))
			return
		}
		imdbID := r.URL.Query().Get("imdb_id")
		contentType := r.URL.Query().Get("type")
		title := r.URL.Query().Get("title")
		if imdbID == "" {
			http.Error(w, "missing imdb_id parameter", http.StatusBadRequest)
			return
		}
		if contentType == "" {
			contentType = "movie"
		}
		year, _ := strconv.Atoi(r.URL.Query().Get("year"))
		streams, err := prowlClient.FetchTorrents(r.Context(), imdbID, contentType, title, year)
		if err != nil {
			http.Error(w, "prowlarr search failed: "+err.Error(), http.StatusBadGateway)
			return
		}
		if streams == nil {
			streams = []prowlarr.Stream{}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(streams)
	})

	if s.libHandler != nil {
		mux.HandleFunc("/api/library/add", s.libHandler.Add)
		mux.HandleFunc("/api/library/remove", s.libHandler.Remove)
		mux.HandleFunc("/api/library/list", s.libHandler.List)
	}

	// Explicit pprof handlers
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	return mux, monCollector
}

type shutdownConfig struct {
	stopChan         chan struct{}
	bgCancel         context.CancelFunc
	tuner            *stream.Tuner
	blocklistMgr     *swarm.BlockListManager
	cleanupMgr       *stream.CleanupManager
	streamMgr        *stream.Manager
	cacheBuilder     *fuse.StartupCacheBuilder
	fuseFS           *fuse.FS
	inodeMap         *fuse.InodeMap
	playbackRegistry *stream.Registry
	stateDB          *metadb.DB
	swarmEng         *swarm.Engine
	server           *gofuse.Server
	mount            string
	streamCache      *cache.Store
	restartRequested func() bool
	sigChan          chan os.Signal
	httpSrv          *http.Server
	bgWg             *sync.WaitGroup
	closeLogs        func()
}

// setupGracefulShutdown installs signal handlers for SIGINT/SIGTERM and manages
// teardown of caches, state database, FUSE unmount, and potential process restart.
func setupGracefulShutdown(cfg shutdownConfig) {
	sig := <-cfg.sigChan
	logger.Printf("Received signal %v, initiating graceful shutdown...", sig)

	if cfg.stopChan != nil {
		close(cfg.stopChan)
	}
	if cfg.bgCancel != nil {
		cfg.bgCancel()
	}

	if cfg.httpSrv != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = cfg.httpSrv.Shutdown(shutCtx)
		cancel()
	}

	if cfg.cacheBuilder != nil {
		cfg.cacheBuilder.Wait()
	}
	if cfg.fuseFS != nil {
		cfg.fuseFS.Close()
	}

	if cfg.tuner != nil {
		cfg.tuner.Stop()
	}
	if cfg.blocklistMgr != nil {
		cfg.blocklistMgr.Stop()
	}
	if cfg.cleanupMgr != nil {
		cfg.cleanupMgr.Stop()
	}

	if cfg.bgWg != nil {
		done := make(chan struct{})
		go func() {
			cfg.bgWg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			logger.Printf("Graceful shutdown: background workers timed out after 5s, proceeding")
		}
	}

	if cfg.streamMgr != nil {
		cfg.streamMgr.Close()
	}

	if cfg.inodeMap != nil && cfg.inodeMap.IsDirty() {
		_ = cfg.inodeMap.SaveToDisk()
	}

	if cfg.playbackRegistry != nil && cfg.stateDB != nil {
		cfg.playbackRegistry.SaveAllToDB(cfg.stateDB)
	}

	if cfg.swarmEng != nil {
		_ = cfg.swarmEng.Close()
	}
	if cfg.stateDB != nil {
		_ = cfg.stateDB.Close()
	}

	if cfg.server != nil {
		_ = cfg.server.Unmount()
	}
	if cfg.mount != "" {
		_ = fuse.Unmount(cfg.mount)
	}

	if cfg.streamCache != nil {
		cfg.streamCache.Close()
	}

	if cfg.restartRequested != nil && cfg.restartRequested() {
		logger.Println("Restarting process (exit code 75)...")
		if cfg.closeLogs != nil {
			cfg.closeLogs()
		}
		os.Exit(restartExitCode)
	}
	logger.Println("Shutdown complete.")
	if cfg.closeLogs != nil {
		cfg.closeLogs()
	}
	os.Exit(0)
}
