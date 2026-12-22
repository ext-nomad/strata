# Changelog

All notable changes to Strata are documented in this file.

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
