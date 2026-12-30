# Strata Architecture

Strata is a single-process FUSE3 server written in Go (`go 1.26.12`) with an embedded BitTorrent streaming engine built on a vendored, patched `anacrolix/torrent` (`v1.66.2`, `./vendor/anacrolix-torrent`), for Jellyfin, Plex, Emby, and local video players.

```text
Player (Jellyfin / Plex / Emby)
   | POSIX open / read / release (FOPEN_DIRECT_IO, MaxReadAhead: 0)
   v
internal/fuse (FS, Root, DirNode, FileNode, FileHandle, InodeMap, LRUCache, DirCache)
   | ReadAtWithSource / OnHandlePromoted / Telemetry
   v
internal/stream (Manager[pathState], FileSession, Pump, flightTable, Registry, Webhooks, Tuner, CleanupManager)
   | L1 RAM (80%) + Optional SSD Warmup        | StreamReader / FetchAhead / ApplyControl
   v                                           v
internal/cache (Store, RAM, WarmStore)      internal/swarm (Engine, L2 buffer 20%, AdaptiveShield, PeerBans, BlockListManager)
                                               |
                                               v
                                            vendor/anacrolix-torrent v1.66.2 (P2P)
```

`go.work` (`use .`) and `go.work.sum` stay in the repository root so Go resolves modules normally instead of switching automatically to `-mod=vendor` because `vendor/anacrolix-torrent` lives under `vendor/`.

## 1. Core Architectural Invariants

- **Direct I/O FUSE:** Mounts run with `FOPEN_DIRECT_IO` and `MaxReadAhead: 0` (plus configured `AttrTimeout` and `EntryTimeout`), bypassing kernel page-cache duplication so Strata controls buffering, seek latency, rewind retention, and memory accounting.
- **Single owner per state and control surface:**
  - Per-path lifecycle, refcounts, holdings, tiers, and grace timers live in `stream.Manager` (`paths map[string]*pathState`) with lock order `m.mu -> p.mu -> graceEntry.mu`.
  - Swarm control knobs (priorities, readahead, braking, rate limits) are reconciled through `Pump.reconcileSwarm` (`ctrlMu`) via `ChunkReader.ApplyControl(swarm.ReaderSwarmControl)` and aggregated per reader inside `swarm.Torrent`.
  - `*swarm.StreamReader` is created and owned by `Pump` (`Pump.Start` / `Pump.closeReader`).
- **Hybrid 80/20 USMA memory profile:** L2 acts as a thin piece-assembly buffer (~20% of RAM budget, `128-256 MB`, floor `96 MB`). L1 (`cache.RAM`) holds ~80% (`384 MB` at 512 MB, `816 MB` at 1024 MB) for playhead lead, rewind window, and L1 edge-pinning without double-pinning pieces.
- **Inferred playback and pause baseline:** Handle promotion (`TierProbe -> TierInferredWarm -> TierInferredSteady`) and pause/backpressure detection run from POSIX read patterns (serialized under per-handle `promoMu` and applied via `Manager.OnHandlePromoted`). HTTP webhooks speed up promotion to `TierConfirmed` and grace handling.
- **Optional SSD warmup with L1 fallback:** On-disk head/tail warmup (`WarmStore`: Head 64 MB / Tail 16 MB with `.cov` tail-proof gate) speeds up cold starts and metadata probes. When `warmup.use_disk` is false, `cache.RAM` pins head/tail edges (up to 16 MB per edge) in L1 and clears them on `DeletePlayhead` / `EvictPath`.
- **Vendored `anacrolix/torrent` patches:** Deadline-driven scheduling, tail-hedging, request stealing, peer churn/ejection, `PieceParole` poisoner isolation, interruptible per-torrent rate limiting, `PeerBan` peer bans, and hot-swappable IP blocklists live in `patches/anacrolix-torrent.patch`, checked byte-for-byte against upstream `v1.66.2`.
- **No UPnP, WebTorrent, or BoltDB:** UPnP port forwarding, WebTorrent/WebRTC, and BoltDB storage backends are excluded from the vendored BitTorrent tree in favor of explicit network/proxy config and RAM-only L2 caching.
- **DI and shared wiring:** Core packages avoid mutable package-level globals, `init()` side effects, production test seams, and reverse imports on `internal/catalog/*`, `internal/services/*`, `internal/monitor/*`, or `cmd/*`. Shared core wiring lives in `internal/wiring` and is used by both `cmd/strata/main.go` and `test/e2e/env.go`.

## 2. Package Layers and Dependency Graph (DAG)

| Package | Internal Imports (`strata/...`) | Responsibility |
| --- | --- | --- |
| `internal/policy` | none (pure leaf) | Pure streaming math and policies: USMA `MemoryProfile`, `SessionTier`, `WakeTimeout` (45s), `BulkRateThreshold`, `TailProbeConfig`, `TailPlaybackConfirmBytes`, `ClassifySeek`, `DecidePumpReanchor`, `ThrottleForStable`, `StarvationWatchdog`, `PieceRange`, `DecideGraceBounded`. No I/O, `time.Now()`, `sync`, or `atomic`. |
| `internal/telemetry` | `pkg/logging` | DI root `*telemetry.Telemetry`: `TTFFTracker` (logarithmic histograms, wake/resume/stall tracking, swarm reachability via `SwarmObserver`, context-bound `RunCleanup`) and `ReadProfiler`. |
| `internal/config` | `internal/policy` | JSON config loading (`//` comment stripping), env overrides, validation, defaults, and domain sub-configs. |
| `internal/metadb` | none (imports `anacrolix/torrent`) | SQLite database (`modernc.org/sqlite`, WAL mode, schema v17): `inodes`, `torrents` (including `info_bytes BLOB` for fast `Wake()` without `ut_metadata` round-trips), `playback_states`, `peer_bans`, `blacklist`, `removed_torrents`, `scheduler_state`, `tv_episodes`, `episode_gaps`, `movie_caches`, `imdb_cache`, `sync_caches`, `metadata_failures`. |
| `internal/cache` | `internal/policy`, `pkg/logging` | Sharded L1 RAM cache (`RAM`: sharded by `(path, idx)` with ordered multi-shard locking, dynamic piece-aligned `ChunkSize`, zero-alloc progressive chunk writes, byte-budgeted buffer pool, rewind window, L1 edge-pinning when SSD is off, coalesced eviction, `BumpCorruptionGen`), optional SSD warmup (`WarmStore`: Head 64 MB / Tail 16 MB, `hashGen`-guarded async writes, `quotaMu`, tail-proof `.cov` gate, `InvalidateFileRange`), and unified `Store` facade. |
| `internal/swarm` | `internal/config`, `internal/policy`, `pkg/logging` | Embedded BitTorrent engine (`Engine`), RAM-only L2 piece cache (`l2Storage` / `l2Piece` / `l2Reader`), `StreamReader`, `FetchBlock` / `FetchAhead`, per-reader control aggregation (`readerControls`, `priorityHolders`), multi-file coordinate mapping (`FilePieceOverlap`, `FileBounds`, `FilesForPiece`), `adaptiveShield`, `BlockListManager` (streaming download, `iplist` pre-validation, hot-reload via `ConfigureBlocklist`), and DI interfaces `TorrentStore` / `PeerBanStore`. |
| `internal/stream` | `internal/cache`, `internal/metadb`, `internal/policy`, `internal/swarm`, `pkg/logging` | DI root `*stream.Manager` (`paths map[string]*pathState`, refcount, single `Release()`), `FileSession`, progressive `Pump` (USMA lead control, `reconcileSwarm`, `SwarmThrottle`, backpressure), `flightTable` (in-flight chunk deduplication), `Registry` / `PlaybackState` and webhooks, `Tuner`, `CleanupManager`, `RunHandleGC`. |
| `internal/fuse` | `internal/cache`, `internal/metadb`, `internal/policy`, `internal/stream`, `internal/swarm`, `internal/telemetry`, `pkg/logging` | DI root `*fuse.FS` over `go-fuse/v2`: `Root`, `DirNode`, `FileNode`, `FileHandle` (`promoMu`), `FOPEN_DIRECT_IO` / `MaxReadAhead: 0`, sharded `InodeMap`, `LRUCache`, generation-guarded `DirCache`, context-cancellable `StartupCacheBuilder`, `Mount`/`Unmount`. |
| `internal/wiring` | `internal/cache`, `internal/fuse`, `internal/metadb`, `internal/stream`, `internal/swarm`, `pkg/logging` | Shared core wiring (`NewSQLiteTorrentStore`, `BindWarmStore`, `NewSessionFactory`, `NewPieceCorruptionHandler`, `NewStrictEscalationHandler`, `BindSessionReleaseCallback`, `NewPlaybackWebhookHandler`), used by both `cmd/strata` and `test/e2e/env.go`. |
| `cmd/strata` | All layers | Composition root (`main.go`, `wiring.go`, `server.go`, `remover.go`, `version.go`) and rotating file logging (`pkg/logging.RotatingFileWriter` in `$LOG_DIR`). |

Outer subsystems (`internal/catalog/*`, `internal/services`, `internal/monitor/{collector,dashboard,logtail}`) sit outside the core DAG. The core never imports them; `internal/catalog/providers/swarmclient` adapts `*swarm.Engine`, and `internal/monitor/collector` reads core state through narrow adapters.

## 3. USMA Memory Budget Architecture

`policy.CalculateMemoryProfile(streaming_ram_budget_mb, rewind_protection_pct)` partitions the total streaming RAM budget (min `256 MB`, default `512 MB`) into an 80/20 profile and computes a matching Go GC soft limit (`GOMEMLIMIT = totalMB * 1.5 + 256 MB`, floor `640 MB`, applied when `GOMEMLIMIT` is unset in the environment):

- **Swarm L2 (`SwarmBudgetMB`):** ~20% of total budget (16 MB aligned), clamped to `[128 MB, 256 MB]`, capped so L1 retains at least ~60%, with floor `MinL2CacheMB = 96 MB`.
- **FUSE L1 (`FuseBudgetMB`):** `TotalBudgetMB - SwarmBudgetMB` (floor `64 MB`).
- **Rewind Guard (`RewindGuardMB`):** `rewind_protection_pct` (`5%-25%`, default `15%`) of L1; runtime `RewindWindow` is clamped to `[3 * chunkSize, budget / 4]`.
- **Pump Concurrency:** `policy.ClampPumpConcurrency` bounds active pumps to `[1, 8]` and to what L1 can hold (`FuseBudgetMB / chunkMB`).

| Total Budget | L1 FUSE (`FuseBudgetMB`) | L2 Swarm (`SwarmBudgetMB`) | Rewind Guard (15%) | Pump Lead Limit | Auto `GOMEMLIMIT` |
| --- | --- | --- | --- | --- | --- |
| `256 MB` | `160 MB` | `96 MB` | `24 MB` | `136 MB` | `640 MB` |
| `512 MB` (default) | `384 MB` | `128 MB` | `58 MB` | `326 MB` | `1024 MB` |
| `1024 MB` | `816 MB` | `208 MB` | `122 MB` | `694 MB` | `1792 MB` |
| `2048 MB` | `1792 MB` | `256 MB` | `269 MB` | `1523 MB` | `3328 MB` |

## 4. Data Hot Path, Control Loop, and Resource Ownership

### Read lifecycle (`internal/fuse` -> `internal/stream` -> `internal/cache` / `internal/swarm`)

1. **Lazy non-blocking `FileNode.Open` (`internal/fuse/node.go`):**
   - Registers a TTFF session in `telemetry.TTFFTracker` and inserts `*FileHandle` into `FS.activeHandles` immediately so incoming player webhooks can bind without blocking on torrent metadata.
   - Does not block `Open()` on `wake()` or create a `StreamReader`. Creates a lightweight `stream.FileSession` bound to `(hash, fileID)` (updated once metadata resolves).
   - If `WarmStore` has `HeadReady` or `TailReady`, cache hits are served directly without touching the swarm.
2. **`FileHandle.Read` (`internal/fuse/handle.go`):**
   - Updates handle offset and evaluates `SessionTier` promotion under per-handle `promoMu` (sequential advance check, bulk-rate guard against `ffmpeg`, tail-probe classification). Tier transitions call `Manager.OnHandlePromoted` to activate `PlaybackState` and update L1/pump state.
   - Tail-zone reads (`policy.IsTailProbe`) separate one-shot metadata probes (stateless, served from SSD `WarmStore.ReadTail` or direct block fetch without moving playback position) from confirmed end-of-file playback (`policy.TailPlaybackConfirmBytes`, `FileHandle.IsTailPlayback` / `FileSession.classifyTailProbe`), keeping live players in the last 32 MB on `Pump`, RAM, and `FetchAhead`.
   - Calls `Session.ReadAtWithSource(ctx, dest, off)`:
     - On cache miss, runs single-flight `ensureWoken` (`policy.WakeTimeout = 45s`), re-resolving `FileID` and updating `Session.UpdateTarget` / `Manager.UpdateHolding` (also restoring `SetPriorityHolder` and `SetAggressiveMode` for webhooks that arrived before wake).
     - Progressive `Pump` reads chunks in piece-aligned substeps (`512 KiB -> 1 MiB` via `nextPumpSubstepEnd`), skipping prefixes already in RAM, writing deltas to L1, and notifying `flightTable` after each substep. When `Pump` is active, `FetchAhead` acts as a bounded bridge (`2-4 MiB` up to chunk/piece boundaries, respecting multi-file `fileOffset`) and keeps a 2-piece L2 cold-start pipeline (`min(2 * pieceLen, 32 MiB)`).
     - `flightTable` deduplicates concurrent chunk fetches and extends wait deadlines on `<-progCh` progress signals (including from `Pump`), deleting only its own entries via `CompareAndDelete`.
     - `ReadAtWithSource` serves RAM/SSD cache hits before calling `cancelStaleFetches` / `retargetSeek`. `promotion.go` enforces one active player per path (`PlayerWatchWindow`) and defers promotion for cached head probes behind an active pump. `Pump` skips `DecidePumpReanchor` on the same tick a `seekTarget` is applied.
     - Records read telemetry (`ReadSource` and latency) once before any bounded `shortReadRefill` retry away from EOF; returns `EIO` and increments `FS.ShortReadStats()` if retries are exhausted.
3. **`FileHandle.Release` (`internal/fuse/handle.go`):**
   - Removes the handle from `FS.activeHandles`, calls `TTFFTracker.ReleaseClose(path, FS.IsPathOpen)`, persists `ResumeOffset` for active playback (never overwritten by tail probes), and calls `Session.Close()`.
   - `Manager.Release(path, tier, allowLazyGrace)` decrements `ps.refs`, updates holdings and grace transitions atomically, and runs the 3-phase teardown (`stop_pump -> drop_torrent -> evict_l1`) once grace expires with `refs == 0`.
   - On shared-hash torrents (`d.SharedBy > 0`), `BindSessionReleaseCallback` clears `SetAggressiveMode(false, 0)` only when no other active confirmed sessions remain on that infohash, and `l2Reader.Close()` / `isPriority: true -> false` extend `expiredTime` monotonically for episode handoffs.

### Swarm control loop and multi-file integrity

- `Pump.reconcileSwarm` (serialized under `ctrlMu`, triggered on read progress, state transitions, and the 2s ticker including during `inReadAt` / `HardStop`) computes `ThrottleDecision` (`policy.ThrottleForStable`, with `Braking` decoupled from UI `DisplayPct` hysteresis) and pushes `swarm.ReaderSwarmControl` via `ChunkReader.ApplyControl`.
- `swarm.Torrent` aggregates `readerControls` and keyed `priorityHolders` (`Engine.SetPriorityHolder(hash, key, active)`) across concurrent readers on the same infohash, pushing `SetSwarmBraking` into `anacrolix/torrent` only on aggregate transitions so `swarmBrakingEndedAt` stays intact. `l2Reader` applies `syncReadahead()` under `trApplyMu` outside `r.mu` (safe while `inFlight > 0`) and guards active readers' deadlines under `l2Cache.deadlineMu`.
- `PlaybackState.IsInferredPause(hasBufferedLead)` avoids inferring a user pause while the swarm is starving (`!hasBufferedLead`). `StarvationWatchdog` revival calls both `rd.Interrupt()` and `rd.ResetShield()`.
- `wiring.NewPieceCorruptionHandler` maps `(hash, pieceIndex, pieceLen)` through `swarm.Torrent.FilesForPiece` (`FilePieceOverlap` / `FileBounds`) from torrent coordinates to per-file offsets, bumping `RAM.BumpCorruptionGen()` and invalidating only affected paths and ranges (`WarmStore.InvalidateFileRange` leaves SSD head/tail untouched on mid-file corruption).

### Concurrency and lifecycle guarantees

- **Metadata synchronization (`internal/swarm`):** Readiness checks synchronize on `tor.GotInfo()` (`hasGotInfo`) rather than `tor.Info() != nil`. `metainfo.InfoBytes` is stored in SQLite `torrents.info_bytes BLOB` (schema v17) via `Torrent.syncInfoBytes` so subsequent `Wake()` calls resolve without waiting for `ut_metadata`.
- **Wake and timeout separation:** `Torrent.expired()` checks `Engine.hasInFlightWake` so a 45s `Wake` cannot be reaped by a 30s `TorrentDisconnectTimeout`. `waitInfo()` uses `max(policy.WakeTimeout, disconnectTimeout())`, while read I/O uses `Engine.streamReadTimeout()` (minimum `60s`). `Engine.Wake` rejects closing torrents and re-injects `spec.Trackers` and `spec.PeerAddrs` into already-loaded idle torrents. `ReacquireTorrent` recovers dropped torrents across `closedHashes`.
- **L2 piece cache (`internal/swarm`):** Thin RAM-only piece assembly buffer (`maxRewind = 1 * pieceLength`, no duplicate `fileBEBounds` pinning). Priority triggers run asynchronously via `prioTrigger` to avoid `Client.lock()` self-deadlocks; `OpenTorrent` closes superseded caches asynchronously to prevent AB-BA deadlocks; `l2Piece` closes the `Release()`/`WriteAt()`/`MarkComplete()` race using `writeSeq` + `memPiece.ReleaseWithStatus()` and conditional `DiscardPartial()`.
- **Grace and teardown safety (`internal/stream`):** `graceEntry.paused` (`pauseAndStop` / `resumeTimer`) and `Pump.MarkRetiring()` / `FinishTeardown()` keep `expireGrace`, `ForceStop`, and `Manager.Close` from racing on `teardownDone` or tearing down a live or re-attached pump. `Pump.restart()` recreates `StreamReader` when `p.reader == nil`.

## 5. Vendored `anacrolix/torrent` (`v1.66.2`) and Patch Tooling

`vendor/anacrolix-torrent` is a trimmed upstream tree (`v1.66.2`, 35 reachable packages). Unused upstream packages (`fs`, `analysis`, `storage/possum`, `storage/sqlite`, `storage/disabled`, `tracker/*/server`, `util/dirwatch`, UPnP `portfwd.go`, WebTorrent/WebRTC, BoltDB backends) are excluded. Strata changes are kept in `patches/anacrolix-torrent.patch` (34 files, with Strata state and helpers isolated in `strata_*.go` files and minimal hooks in upstream files).

### Custom mechanics in `patches/anacrolix-torrent.patch`

- **Deadline-driven scheduling (`strata_streaming.go`, `internal/request-strategy/*`, `requesting.go`, `torrent.go`):** Playout deadlines (`SetStreamDeadlines`, monotonic `SetStreamDeadlinesIfEarlier`, `ClearStreamDeadlinesRange`, `PieceDeadlineCount`) with exported `PieceRequestOrderState.DeadlineRank()` ordered above `Priority` in `pieceOrderLess` and `desiredPeerRequests.lessByValue`, so active playhead deadlines preempt paused pieces on shared-hash torrents. Includes cursor-aware intra-piece `chunkRank` (`readerCursors`), batch `SetPiecePriorities`, and 5 ms request-rebuild debouncing that keeps `RemoteReject`/`PeerCancel` reasons.
- **Adaptive pipeline (`adaptive-pipeline.go`, `peerconn.go`):** Per-peer request queue sizing based on windowed minimum delivery latency (`windowedMin`), clamped to `PeerMaxRequests` including cold start.
- **Request stealing (`steal-request-grace.go`, `peer-latency.go`, `requesting.go`):** Per-peer mean delivery latency grace (`peerStealGrace`, capped at `peerGraceMin` for urgent pieces within `urgentHorizon`).
- **Tail-hedging and circuit breaker (`strata_hedge.go`, `torrent.go`, `peerconn.go`, `requesting.go`):** Size-keyed rolling p95 latency (`chunkP95`, `2x p95` trigger) tail-hedging for urgent pieces with a per-torrent circuit breaker (cancelled on `Torrent.close()`), `PeerMaxRequests` enforcement, per-`PeerConn` `hedgedRequests` tracking (preventing duplicate `pp.Request` / BEP 6 disconnects), cleanup on `pp.Choke` / `remoteRejectedRequest` / `deletePeerConn`, and race-free `hedgeWatchdogRunning` lifecycle.
- **Peer management, `PieceParole`, and `PeerBan` (`strata_streaming.go`, `strata_parole.go`, `peer_ban.go`, `client.go`, `torrent.go`):**
  - `PEXChurn` (`churnIfUseless`): probes new peers over a 3s window and drops peers lacking urgent pieces (within `activeDeadlineHorizon = 2m`) under slot pressure with escalating cooldowns and bounded map pruning.
  - `OutlierEject` (`maybeEjectOutlierPeer`): drops chronic slow outliers relative to swarm median EWMA while protecting sole-source peers (`peerIsSolePieceSource`) and marking `probed: true` on eject.
  - `PieceParole` (`strata_parole.go`): isolates suspected poisoners on failing pieces and wakes peers cleanly on parole reset (`activeParolePeerLocked`). This runs independently of `internal/swarm`'s `AdaptiveShield`, which governs `FAST`/`STRICT` read mode transitions on piece corruption.
  - Per-torrent `SwarmBraking`: atomic flags (`SetSwarmBraking` / `IsSwarmBraking`) pause `TailHedge` and `PeerEject` and filter `brakingTainted` latency samples in `receiveChunkPrologue` while a pump intentionally throttles its swarm.
- **Interruptible rate limiters (`ratelimitreader.go`, `torrent-rate.go`):** `rateLimitedReader` and upstream per-torrent `torrentLimitedReader` (`Torrent.SetRateLimiters`) share `sleepRateDelay`, sleeping in 50 ms quanta and waking immediately on `done` or switch to `rate.Inf`.
- **Sole-dirtier peer bans (`peer_ban.go`, `torrent.go`, `client.go`):** IP ban set (`bannedIPs`) persisted via `SetOnBan`, with `LoadBans`, `BannedCount`, and `ResetBans`.
- **Hot-swappable IP blocklist (`client.go`):** Runtime-replaceable `swappableIPBlocklist` shared with DHT (`Client.SetIPBlocklist`) with bounded distinct-IP rejection counters (`maxTrackedBlockedIPs = 65536`).
- **Reliability fixes:** `Torrent.AvailableRange` roaring-bitmap scan plus `SetNonResponsive`, atomic `reader.pos`, atomic `atomicPendingWrites` with single initialization of `pw.piece`, `Piece.DiscardPartial()` with `smartban.ForgetBlock`, `AnnounceTracked` bound to `t.closedCtx`, `mytimer.Stop()` / locked `When()`, and `Torrent.Drop()` unlock-before-wait.

### Scripts (`scripts/`)

- `./scripts/make-patches.sh`: regenerates `patches/anacrolix-torrent.patch` deterministically against upstream `v1.66.2`.
- `./scripts/verify-patch-apply.sh`: applies the patch onto a clean upstream `v1.66.2` clone and checks byte-for-byte equality (`cmp -s`) across every vendored file.
- `./scripts/bump-anacrolix.sh <NEW_TAG> [--dry-run]`: filters an upstream tag with Strata's vendoring rules, applies the patch (printing `.rej` hunks on conflict), tidies modules, updates script versions, and re-runs verification.
- `./scripts/verify-chain.sh`: runs `go build`, `go vet`, `golangci-lint` (if installed), `go test -race -count=1 ./...`, standalone vendor build, patch regeneration, and patch apply check.
- `./scripts/release.sh <VERSION> [--push] [--skip-checks]`: validates clean `main` and `CHANGELOG.md` entry, updates `AppVersion`, runs `verify-chain.sh`, commits, tags, and optionally pushes.

## 6. Composition Root, HTTP Surface, and Shutdown (`cmd/strata`)

`cmd/strata` wires the application across 6 files (`main.go`, `wiring.go`, `server.go`, `remover.go`, `container.go`, `version.go`), delegating core streaming hooks to `internal/wiring`, configuring rotating log files (`strata.log`, `*-sync.log`) via `pkg/logging.RotatingFileWriter`, and handling container modes (`--entrypoint`, `--healthcheck`, `--version`) with embedded `time/tzdata` for the distroless `FROM scratch` Docker image (no shell, `apk`, `curl`, OpenSSL, or SUID/SGID binaries).

The HTTP server runs on a dedicated `http.NewServeMux()` with `ReadHeaderTimeout: 10s`:

- **Metrics:** `GET /metrics`, `GET /metrics/blocklist`, `GET /metrics/profiling`, `GET /metrics/ttff`.
- **Profiling:** `/debug/pprof/` (`Index`, `Cmdline`, `Profile`, `Symbol`, `Trace`).
- **Webhooks:** `POST /playback/webhook`, `POST /plex/webhook`, `POST /jellyfin/webhook`.
- **Dashboard, WebSockets, and API:** `/dashboard`, `/control`, `/static/`, `/api/ws/telemetry`, `/api/ws/logs`, `/api/health`, `/api/torrents`, `/api/speed-history`, `/api/shield-events`, `/api/logs`, `/api/media-thumb`, `/api/kill-stream/`, `/api/config`, `/api/usma/profile`, `/api/restart`, `/api/scheduler/status`, `/api/scheduler/`, `/api/prowlarr/search`, `/api/library/{add,remove,list}`.

`POST /api/config` hot-reloads log level, USMA profile (`L1`/`L2` budgets, rewind window, pump concurrency), swarm settings, IP blocklist (`swarmEng.ConfigureBlocklist`), syncer toggles, and scheduler settings without restarting.

Background loops (`TTFF.RunCleanup`, `RunHandleGC`, hourly DB maintenance, `sched.Run`, `monCollector.Run`) run under `bgWg`. Shutdown on `SIGINT`/`SIGTERM` runs in order:

1. `close(stopChan)` and `bgCancel()`.
2. `httpSrv.Shutdown` (5s timeout).
3. `cacheBuilder.Wait()` and `fuseFS.Close()`.
4. `tuner.Stop()`, `blocklistMgr.Stop()`, `cleanupMgr.Stop()`.
5. Wait on `bgWg.Wait()` (5s cap).
6. `streamMgr.Close()`.
7. Flush dirty `inodeMap.SaveToDisk()` and `playbackRegistry.SaveAllToDB(stateDB)`.
8. `swarmEng.Close()`, then `stateDB.Close()`.
9. `server.Unmount()` and `fuse.Unmount(mount)`.
10. `streamCache.Close()`.
11. Close rotating log files and exit (`75` on requested restart, else `0`).

## 7. Testing and Verification

- **Black-box E2E suite (`test/e2e`, `package e2e_test`):** 41 top-level tests (25 subtests across 10 domain test files + `e2e_helpers_test.go`) running inside `testing/synctest` over an in-memory `MemNetwork` (no OS sockets, no goroutine leaks) wired through `internal/wiring`, with no `strata/internal/*` imports in test files. Covers lifecycle, warm SSD restart, grace expedite on active playback switch, slow metadata wake + early webhook, Jellyfin/Emby/Plex webhooks, tier promotion, bulk-rate guard, probe fail-fast, parallel scan isolation, instant/gray-zone seeks, orphaned `FetchAhead` cancellation, single-player re-anchor isolation, cache-hit head probe protection, confirmed tail playback, USMA L1/L2 budgeting and large-piece cold starts, rate adaptation, inferred pause/resume, starvation recovery, multi-file shared-hash handoff and active-beats-paused deadlines, tail-proof gate, SHA-1 corruption recovery, premature EOF, abandoned partial pieces, and custom `anacrolix/torrent` patches (`TailHedge`, `PEXChurn`, `OutlierEject` + `SoleSourceGuard`, `RequestStealing`, `AdaptiveShield` per-torrent isolation, sole-dirtier bans, `SwappableIPBlocklist`, and backpressure behavior).
- **Unit tests:** Package-level tests across `internal/policy`, `internal/cache`, `internal/swarm`, `internal/stream`, `internal/fuse`, `internal/telemetry`, `internal/config`, `internal/metadb`, `internal/catalog`, `internal/monitor`, and `pkg`.
- **Verification commands:**
  - `GORACE="halt_on_error=1" go test -race -count=1 ./...`
  - `golangci-lint run`
  - `./scripts/verify-patch-apply.sh` and `./scripts/verify-chain.sh`
  - `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build ./...`
