# Changelog

All notable changes to Strata are documented in this file.

## [1.1.3] - 2026-12-30

### Added

- Batch BEP 15 UDP tracker scraping (`internal/swarm.Engine.ScrapeUDP`) with shared UDP socket, quorum early-exit with straggler grace, batching, and 3-minute bounded TTL caching to detect inflated seeder counts and demote dead releases without touching rate-limited private trackers (private-only releases absent from public trackers keep their claimed count).
- Swarm Liveness Probe (`internal/swarm.Engine.ProbeLiveness`) that reads a bounded prefix (256 KiB, 10s timeout) from candidate releases after metadata resolution, before stub creation.
- Optional `LivenessProber` and `UDPScraper` capability interfaces in `internal/catalog/providers/swarmclient`, integrated into `TVWorker` and `MovieWorker`: tie-breaking equal scores by scraped seeders, negatively caching failed probes as `swarm_dead` in `metadb` (now also shared with `TVWorker`), dropping dead candidates, and automatically falling back to the next live release.

## [1.1.2] - 2026-12-30

### Changed

- Hardened `docker/Dockerfile` into a distroless `FROM scratch` runtime image containing only `strata`, `tini`, `fusermount3` with its minimal `musl` runtime libraries, `/etc/fuse.conf`, and `ca-certificates-bundle`, removing `apk`, `/bin/sh`, `busybox`, `curl`, `libcurl`, OpenSSL (`libssl`/`libcrypto`), `tzdata` files, and all SUID/SGID bits.
- Moved container startup supervision (persistent-volume warning, stale FUSE mount cleanup, Control Panel exit-75 restart loop, and signal forwarding) and HTTP health checks into `cmd/strata` (`--entrypoint`, `--healthcheck`, `--version`), embedding Go `time/tzdata` in the binary and removing `docker/docker-entrypoint.sh`.

## [1.1.1] - 2026-12-30

### Fixed

- Prevented `int(float64(math.MaxInt))` overflow in vendored `setDefaultDownloadRateLimiterBurstIfZero` (`vendor/anacrolix-torrent/rate.go`) when `DownloadRateLimiter` has `rate.Inf` with burst `0`, which produced a negative burst (`math.MinInt64`) on `amd64` and blocked `Torrent.openNewConns` from dialing peers.
- Initialized unlimited download and upload limiters in `internal/swarm.rateLimiter` with a positive `64 KiB` burst instead of `0`.

## [1.1.0] - 2026-12-30

### Changed

- Updated vendored `anacrolix/torrent` from `v1.63.0` to `v1.66.2` (per-torrent lock domains, `peerWire.State`, separate `Peer`/`WebSeed` types, upstream `Torrent.SetRateLimiters`, storage/bencode hardening, and tracker announce fixes).
- Updated Go module and workspace version to `go 1.26.12` and Docker builder image to `golang:1.27-alpine`.
- Refactored `patches/anacrolix-torrent.patch` to isolate Strata state and helpers into `strata_*.go` files and `internal/peer-wire/strata_hedge.go`, replacing custom UPnP deletions with `strata_noupnp.go` and dropping upstreamed hunks in `client-stats.go`, `doc.go`, `smartban/smartban.go`, `version/version.go`, `client-tracker-announcer.go`, and `reader.go`.
- Switched per-torrent download rate limiting in `internal/swarm` onto upstream `Torrent.SetRateLimiters` while keeping interruptible 50 ms sleep quanta in `torrent-rate.go` and `ratelimitreader.go`.

### Removed

- Stripped WebTorrent/WebRTC (`webtorrent` package, `webtorrent-enabled.go`, `webrtc.go`, `wstracker.go`, and `github.com/pion/*` dependencies) from the vendored BitTorrent tree, made `webtorrent-disabled.go` unconditional, set `DisableWebtorrent = true` in `swarm.Engine`, and filtered `ws://`/`wss://` URLs out of `normalizeTrackerURL`.

### Fixed

- Validated cached upstream clones in `scripts/{bump-anacrolix,make-patches,verify-patch-apply}.sh` as clean Git worktrees so partially evicted `$TMPDIR` caches are automatically re-cloned.

## [1.0.3] - 2026-12-22

### Fixed

- Stopped propagating `preserveOnce` into `evictFurthestOverBudget` so over-budget L1 eviction always trims non-playhead, rewind, and furthest forward chunks first instead of evicting closer forward chunks behind a newly inserted frontier chunk.

### Changed

- Added `Overview` and `Features` sections to `README.md`.

## [1.0.2] - 2026-12-22

### Added

- Automatic STUN-based external UDP port discovery and keepalive (`internal/swarm/stun.go`) sharing the uTP/DHT UDP socket via `ClientConfig.ListenPacket`. It verifies Endpoint-Independent Mapping against two distinct STUN servers, disables mapping automatically on Symmetric NAT, and re-probes on NAT rebinding.
- Atomic `Client.SetMappedUDPPort` / `MappedUDPPort` in vendored `anacrolix/torrent` wired into `incomingPeerPort()` (trackers, BEP 10 `p`, BEP 40) and `dhtPort()`, plus `Client.HolepunchConnectedCount()`.
- Peer transport and NAT counters in `/metrics` under `engine` (`active_peers`, `seeders`, `utp_peers` per torrent, `holepunch_connected_total`, and `nat_mapped_port` when active).

### Fixed

- Filtered and normalized tracker URLs before `AddTrackers` (scheme allowlist, IPv6 literal and `udp6://` drop when IPv6 is disabled, UDP port validation, `/announce/announce` suffix collapse, and cross-tier deduplication).
- Retried UDP tracker announces once with a fresh `ActionConnect` on `"Connection ID missmatch."` responses.
- Isolated `"Torrent not registered"` and `"Unregistered torrent"` rejections in a per-`(torrent, tracker)` cooldown instead of cooling the tracker client-wide, expanded reachability error classification (HTTP 5xx/404/410, decode errors, `*net.OpError`, `io.EOF`), and skipped cooled-down trackers in both `AnnounceTracked` and the regular announce dispatcher (except `event=stopped`).
- Removed the torrent-wide 60s inbound PEX discard cooldown in `pexconn.go` while retaining the per-peer 45s rate limit.
- Suppressed redundant `ut_holepunch` rendezvous retries by requiring `ut_pex` membership in `remoteLiveConns`, ranking relays by `PexHolepunchSupport` and uTP with a cap of 2 relays per target, applying a bounded 5m per-`(relay, target)` cooldown and stale-entry pruning, normalizing little-endian `NoSupport` error codes (`0x03000000` -> `3`), and caching `NoSupport` targets per torrent for 30m.

### Changed

- Ordered `AnnounceTracked` to query previously healthy trackers first with a bounded pool of 16 workers, and reported deduplicated unique peer counts alongside `active`/`seeds`/`utp` in `[DiscoveryBoost]` logs.
- Preferred uTP dialers with `NominalDialTimeout` for incoming `ut_holepunch` `Connect` attempts and advertised `PexHolepunchSupport` in PEX flags.

## [1.0.1] - 2026-12-22

### Fixed

- Prevented over-budget L1 eviction from punching holes at the pump frontier by adding chunk-alignment slack to the lead limit, enforcing `leadLimit` while paused, and evicting non-playhead and behind-playhead buffers before forward cache.
- Stitched reads spanning `WarmStore` head/tail and L1 `RAM` boundaries in `Store.ReadAt` to avoid false cache misses and backward pump re-anchors.
- Preserved confirmed-player tail playback progress, froze remaining grace time while file handles remain open, and silenced false `StarvationWatchdog` revivals once the pump reaches EOF.
- Guarded startup tail probes against forward pump re-anchoring on unconfirmed sessions, preserved cold-start `TTFF` warmup flags across repeated opens, and cleaned up `SwarmBackpressure OFF` log output when unconstrained.
- Rescued stuck `PiecePriorityNow` requests and evicted stalled non-sole-source peers even during swarm braking or with distant playout deadlines, added post-seek grace to the `TailHedge` circuit breaker, and removed the post-warmup `3 MB/s` `cycleCap` floor that pinned `demandRate` at `3072 KB/s`.
- Moved the Prowlarr API key from query strings to the `X-Api-Key` header and redacted secrets from Prowlarr and TMDB HTTP error logs.
- Deleted stopped `PlaybackState` records from SQLite on session release, prevented false `HandleGC` leak warnings right after resuming from long pauses, and hardened lazy metadata wake cancellation with repeated probe-timeout `DeadSwarm` tracking.
- Skipped unaired TV seasons during catalog sync, fixed Torrentio fallback stream count logging, and reduced routine `SwarmThrottle` and stale L1 eviction log noise.

### Changed

- Replaced Docker entrypoint FIFO/tee logging and midnight truncation with Go `RotatingFileWriter` (`strata.log` and syncer logs) and a `LogHub.Tail` fallback for `GET /api/logs`.
- Split vendored `[PieceParole]` and `[PeerBan]` log prefixes from `[AdaptiveShield]` and renamed the dashboard corruption legend dot to `Corrupt Piece`.
- Isolated per-client ban/blocklist state and per-torrent steal counters in vendored `anacrolix/torrent` to run `test/e2e` in parallel, scoped GitHub Actions CI checks by changed paths with a separate release workflow, and added Web UI screenshots to `README.md`.

## [1.0.0] - 2026-12-21

### Added

- Direct-I/O FUSE3 virtual filesystem (`go-fuse/v2`, `FOPEN_DIRECT_IO`, `MaxReadAhead: 0`) with SQLite-backed stable inodes and metadata/directory caching.
- Embedded BitTorrent streaming engine based on vendored `anacrolix/torrent v1.63.0` (`patches/anacrolix-torrent.patch`) with playout-deadline scheduling, adaptive pipelining, request stealing, p95 tail-hedging with circuit breaking, PEX churn, slow-outlier ejection with sole-source protection, `AdaptiveShield` poisoner parole, interruptible per-torrent rate limiting, peer bans, and hot-swappable IP blocklists.
- Hybrid 80/20 USMA RAM budgeting splitting `streaming_ram_budget_mb` between a sharded L1 playhead/rewind cache (`cache.RAM`) and a thin L2 piece assembly buffer, with automatic `GOMEMLIMIT` calculation and live reload via `POST /api/config`.
- Optional SSD head/tail warmup cache (Head 64 MB / Tail 16 MB with `.cov` tail-proof gate and range-scoped corruption invalidation) plus L1 edge-pinning fallback when disk warmup is disabled.
- Autonomous POSIX playback tier promotion, bulk-rate scanner guards, inferred pause/backpressure handling, and webhook support (`/playback/webhook`, `/plex/webhook`, `/jellyfin/webhook`) for Jellyfin, Plex, and Emby.
- Multi-file shared-hash coordination with active-beats-paused deadline preemption, priority handoff, and per-file range corruption recovery.
- Pure-Go SQLite persistence (`modernc.org/sqlite`, WAL mode, schema v17) including cached `info_bytes` for faster torrent wake, and explicit HTTP/HTTPS/SOCKS proxy routing (`pkg/network.ProxyManager`) with `NO_PROXY` and LAN CIDR bypass.
- Library catalog syncer and scheduler integrating TMDB, Prowlarr, Torrentio, Seerr, and watchlists, plus `/api/library/{add,remove,list}`.
- Embedded Web UI (`/dashboard`, `/control`) with live WebSocket telemetry and log streaming, `/metrics*` endpoints, and `/debug/pprof/`.
- Black-box E2E suite in `test/e2e` (41 suites, 25 subtests) running on `testing/synctest` and an in-memory network without root or kernel FUSE.
- Zero-CGO static Linux builds (`amd64`, `arm64`), multi-arch Docker image (`docker/Dockerfile`), and GitHub Actions CI with GHCR image and release publishing on `v*` tags.
- CLI utilities `cmd/inspect` (release scoring inspector) and `cmd/ui-dev` (local dashboard dev proxy).
