# Strata

Strata is a single-process FUSE3 virtual filesystem and embedded BitTorrent streaming engine written in Go for Jellyfin, Plex, and Emby. It exposes media libraries as ordinary video files over Direct I/O and pulls bytes on demand from an in-process BitTorrent engine (`anacrolix/torrent v1.63.0` with patches in `patches/anacrolix-torrent.patch`).

Development and the full test suite also run on macOS without root privileges or FUSE.

![Strata dashboard](docs/screenshots/dashboard.png)

## How it works

```text
Player (Jellyfin / Plex / Emby)
   | POSIX open / read / release (FOPEN_DIRECT_IO, MaxReadAhead: 0)
   v
internal/fuse    FUSE3 VFS, SQLite inodes, metadata and directory caches
   |
   v
internal/stream  Manager (pathState), FileSession, Pump, flightTable, webhooks
   |
   +--> internal/cache  Sharded L1 RAM cache (80%, rewind + edge pins) + optional SSD warmup
   +--> internal/swarm  Embedded BitTorrent engine, thin L2 buffer (20%), AdaptiveShield, blocklists
           |
           v
        vendor/anacrolix-torrent v1.63.0 (patched via patches/anacrolix-torrent.patch)
```

- Direct-I/O FUSE mount (`FOPEN_DIRECT_IO`, `MaxReadAhead: 0`) bypasses Linux page-cache duplication and reads directly from the embedded cache.
- A single `streaming_ram_budget_mb` setting splits RAM roughly 80/20 between the L1 playhead/rewind cache (`cache.RAM`) and a thin L2 piece assembly buffer (`128-256 MB`, floor `96 MB`). When `GOMEMLIMIT` is unset, Strata sets it from the same budget (`budget * 1.5 + 256 MB`, floor `640 MB`).
- Optional SSD warmup (`warmup.use_disk`) caches the first 64 MB and last 16 MB of each file with a hash-verified tail-proof gate. When SSD warmup is off, L1 pins head and tail edges in memory.
- Handle promotion (`TierProbe -> TierInferredWarm -> TierInferredSteady`), scanner guards against `ffmpeg`, and pause/backpressure inference work from POSIX read patterns without webhooks. Playback webhooks (`/playback/webhook`, `/plex/webhook`, `/jellyfin/webhook`) speed up confirmation and grace handling.
- Vendored `anacrolix/torrent` patches add playout-deadline scheduling (preempting paused torrents on shared hashes), adaptive pipelining, request stealing, p95 tail-hedging with a circuit breaker, PEX churn, slow-outlier ejection with sole-source protection, poisoner parole (`PieceParole`) and peer bans (`PeerBan`), interruptible per-torrent rate limiting, and hot-swappable IP blocklists.
- State lives in SQLite via pure-Go `modernc.org/sqlite` (WAL mode) with zero CGO required for static Linux builds. Explicit HTTP/HTTPS/SOCKS proxy routing runs through `pkg/network.ProxyManager` with LAN/CIDR and `NO_PROXY` bypass. UPnP and BoltDB backends are removed from the vendored BitTorrent tree.
- A built-in scheduler and syncer can populate libraries from TMDB, Prowlarr, Torrentio, Seerr, and watchlists, and a live Web UI runs on port `9080`.

See [docs/architecture.md](docs/architecture.md) for package layering, lock ordering, USMA budget math, patch details, and shutdown order.

## Installation

### Docker Compose

1. Create host directories and copy the example config:

```bash
mkdir -p config state mnt/mkv-real mnt/mkv-virtual
cp config.json.example config/config.json
```

Edit `config/config.json` for your media server, indexers, and paths. The container entrypoint exits if `$CONFIG_PATH` (`/config/config.json` by default) is missing.

2. Create `docker-compose.yml`:

```yaml
services:
  strata:
    image: ghcr.io/ext-nomad/strata:latest
    # Or build locally:
    # build:
    #   context: .
    #   dockerfile: docker/Dockerfile
    container_name: strata
    restart: unless-stopped
    devices:
      - /dev/fuse:/dev/fuse
    cap_add:
      - SYS_ADMIN
    security_opt:
      - apparmor:unconfined
    ports:
      - "9080:9080"
    environment:
      - TZ=UTC
      - CONFIG_PATH=/config/config.json
      - ROOT_PATH=/state
      - SOURCE_PATH=/mnt/mkv-real
      - MOUNT_PATH=/mnt/mkv-virtual
      - LOG_DIR=/state/logs
      - UID=1000
      - GID=1000
    volumes:
      - ./config:/config
      - ./state:/state
      - /path/to/mkv-real:/mnt/mkv-real
      - /path/to/mkv-virtual:/mnt/mkv-virtual:rshared
```

3. Start the container:

```bash
docker compose up -d
```

Keep `:rshared` propagation on the virtual mount bind so the host and media server containers see files mounted inside `/mnt/mkv-virtual`.

### Build from source

Requirements:

- Go 1.26 or newer
- `fuse3` (`fusermount3`) on the target Linux host at runtime (no C compiler or `fuse3` headers are needed to build)

```bash
git clone https://github.com/ext-nomad/strata.git
cd strata
CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o strata ./cmd/strata
```

Run:

```bash
./strata --path /path/to/state /path/to/source /path/to/virtual_mount
```

If `<source_path>` and `<mount_path>` are omitted, Strata reads `storage.physical_source_path` and `storage.fuse_mount_path` from `config.json`.

## Configuration

Strata reads `config.json` (JSON with `//` line comments allowed) and applies environment variable overrides on top. Most runtime settings can be edited live through `/control` or `POST /api/config`. See [config.json.example](config.json.example) and [internal/config/config.go](internal/config/config.go) for the full schema.

Top-level sections: `log_level`, `storage`, `network`, `media_server`, `torrentio`, `prowlarr`, `seerr`, `tmdb`, `discovery`, `upgrade`, `scheduler`, `language`, `quality_scoring`, `blocklist`, `fuse`, `cache`, `warmup`, `resilience`, `swarm`.

### CLI flags

| Flag / Argument | Description | Default |
| --- | --- | --- |
| `--path` | Directory for `strata.db` state (and fallback `config.json`) | Executable directory (`/state` if empty) |
| `<source_path> <mount_path>` | Physical stub directory and FUSE virtual mount path | `storage.physical_source_path` / `storage.fuse_mount_path` |

### Environment variables

Binary overrides (`internal/config`, `cmd/strata`, `pkg/network`, `internal/monitor/dashboard`):

| Variable | Description | Default |
| --- | --- | --- |
| `CONFIG_PATH` | Path to `config.json` | `/config/config.json` if present, else `./config.json` |
| `LOG_DIR` | Directory for rotated log files (`strata.log`, `*-sync.log`) | `<config_dir>/logs` (`/state/logs` in Docker) |
| `LOG_LEVEL` | Logging level (`DEBUG`, `INFO`, etc.) | `INFO` |
| `CONCURRENCY` | Overrides `resilience.master_concurrency_limit` | `25` |
| `STREAMING_RAM_BUDGET` | Overrides `cache.streaming_ram_budget_mb` (e.g. `512MB`, `1GB`, min `256MB`) | `512` MB (`384 MB` L1 / `128 MB` L2) |
| `REWIND_PROTECTION_PCT` | Overrides `cache.rewind_protection_pct` (`5`-`25`) | `15` |
| `READ_AHEAD_BUDGET` | Legacy fallback when `streaming_ram_budget_mb <= 0` | Derived from `STREAMING_RAM_BUDGET` |
| `PROXY_URL` | Overrides `network.proxy_url` (`http`, `https`, `socks5`, `socks5h`, `socks4`, `socks4a`) | `""` |
| `NO_PROXY` / `no_proxy` | Comma-separated hosts or CIDRs bypassing `PROXY_URL` | `""` |
| `MEDIA_SERVER_URL` / `PLEX_URL` | Overrides `media_server.url` (`MEDIA_SERVER_URL` wins) | `""` |
| `MEDIA_SERVER_TOKEN` / `PLEX_TOKEN` | Overrides `media_server.token` (`MEDIA_SERVER_TOKEN` wins) | `""` |
| `UID` | Owner UID for the FUSE mount | `1000` |
| `GID` | Owner GID for the FUSE mount | `1000` |
| `GOMEMLIMIT` | Go soft memory limit (auto-computed when unset: `budget * 1.5 + 256 MB`, min `640 MB`) | Auto (`1024 MB` at `512 MB` budget) |
| `STRATA_UI_DIR` | Serve dashboard assets from a local directory instead of embedded files | `""` |

Docker entrypoint (`docker/docker-entrypoint.sh`):

| Variable | Description | Default |
| --- | --- | --- |
| `ROOT_PATH` | Passed to `--path` and used as base state directory | `/state` |
| `SOURCE_PATH` | Passed as `<source_path>` | `/mnt/mkv-real` |
| `MOUNT_PATH` | Passed as `<mount_path>` | `/mnt/mkv-virtual` |
| `STATE_DIR` | Directory checked for persistent volume mount | `$ROOT_PATH` |
| `HOST_MOUNT_HINT` | Host path printed in stale-mount unmount hints | `$MOUNT_PATH` |

## Web UI and HTTP endpoints

Served on `network.metrics_port` (`:9080` by default):

- UI: `GET /dashboard`, `GET /control`, `GET /static/`
- WebSockets and API: `/api/ws/telemetry`, `/api/ws/logs`, `/api/health`, `/api/torrents`, `/api/speed-history`, `/api/shield-events`, `/api/logs`, `/api/media-thumb`, `/api/kill-stream/`, `/api/config`, `/api/usma/profile`, `/api/restart`, `/api/scheduler/status`, `/api/scheduler/`, `/api/prowlarr/search`, `/api/library/{add,remove,list}`
- Metrics and profiling: `/metrics`, `/metrics/blocklist`, `/metrics/profiling`, `/metrics/ttff`, `/debug/pprof/`
- Webhooks: `POST /playback/webhook`, `POST /plex/webhook`, `POST /jellyfin/webhook`

![Strata settings](docs/screenshots/settings.png)

## Development and testing

`test/e2e` contains 41 top-level test suites (25 subtests across 10 files) built on Go's `testing/synctest`, an in-memory network, and `internal/wiring`. It runs without OS sockets, root privileges, or kernel FUSE on Linux and macOS.

Run checks:

```bash
go test -race ./...
golangci-lint run
./scripts/verify-patch-apply.sh
./scripts/verify-chain.sh
```

Use `SKIP_PATCH_CHECK=1 ./scripts/verify-chain.sh` when working offline.

Helper tools in `cmd/`:

- `go run ./cmd/inspect -title "Example" -config config.json` inspects release scoring and rejection reasons for movies, TV shows, or pending Seerr requests.
- `go run ./cmd/ui-dev -backend http://127.0.0.1:9080` serves dashboard assets from disk and proxies API/WebSocket calls to a running backend.

## License and acknowledgements

Strata is licensed under the [GNU General Public License v3.0](LICENSE.md). Third-party licenses and upstream origins are listed in [NOTICE](NOTICE).

- [anacrolix/torrent](https://github.com/anacrolix/torrent) (MPL-2.0): BitTorrent engine base (`v1.63.0`, vendored under `vendor/anacrolix-torrent` with `patches/anacrolix-torrent.patch`)
- [hanwen/go-fuse](https://github.com/hanwen/go-fuse): Go FUSE3 bindings
- Upstream roots in [GoStream/Tiramisu](https://github.com/MrRobotoGit/tiramisu) and [YouROK/TorrServer](https://github.com/YouROK/TorrServer) (GPL-3.0)
