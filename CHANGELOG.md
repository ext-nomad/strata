# Changelog

All notable changes to Strata are documented in this file.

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
