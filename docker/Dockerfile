# Multi-stage build for strata
FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS builder
ARG TARGETOS
ARG TARGETARCH
ARG APP_VERSION=

WORKDIR /app

# Copy module manifests and vendored torrent tree first for layer caching
COPY go.mod go.sum go.work go.work.sum ./
COPY vendor/ ./vendor/

RUN go mod download

COPY . .

# Build zero-CGO static binary; fall back to cmd/strata/version.go when APP_VERSION is empty
RUN LDFLAGS="-s -w" && \
    if [ -n "$APP_VERSION" ]; then LDFLAGS="$LDFLAGS -X main.AppVersion=$APP_VERSION"; fi && \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="$LDFLAGS" -o /strata ./cmd/strata && \
    chmod 0755 /strata

# Minimal runtime rootfs assembly (no shell, apk, curl, OpenSSL, or SUID/SGID)
FROM alpine:3.24 AS runtime-prep

RUN apk add --no-cache \
    fuse3 \
    tini \
    ca-certificates-bundle

RUN set -eu; \
    mkdir -p /rootfs/etc/ssl/certs /rootfs/sbin /rootfs/usr/bin /rootfs/usr/local/bin \
        /rootfs/tmp /rootfs/config /rootfs/state \
        /rootfs/mnt/mkv-real /rootfs/mnt/mkv-virtual /rootfs/mnt/mkv-cache; \
    chmod 1777 /rootfs/tmp; \
    TINI="$(command -v tini)"; \
    FUSERMOUNT="$(command -v fusermount3)"; \
    cp -aL "$TINI" /rootfs/sbin/tini; \
    cp -aL "$FUSERMOUNT" /rootfs/usr/bin/fusermount3; \
    chmod 0755 /rootfs/sbin/tini /rootfs/usr/bin/fusermount3; \
    cp -aL /etc/ssl/certs/ca-certificates.crt /rootfs/etc/ssl/certs/ca-certificates.crt; \
    ln -s certs/ca-certificates.crt /rootfs/etc/ssl/cert.pem; \
    [ -f /etc/fuse.conf ] && cp -a /etc/fuse.conf /rootfs/etc/fuse.conf || true; \
    ln -s /proc/mounts /rootfs/etc/mtab; \
    printf 'root:x:0:0:root:/root:/sbin/nologin\n' > /rootfs/etc/passwd; \
    printf 'root:x:0:\n' > /rootfs/etc/group; \
    [ -f /etc/nsswitch.conf ] && cp -a /etc/nsswitch.conf /rootfs/etc/nsswitch.conf || true; \
    for bin in "$TINI" "$FUSERMOUNT"; do \
        ldd "$bin" 2>/dev/null | awk '{for (i = 1; i <= NF; i++) if ($i ~ /^\//) print $i}' | sort -u; \
    done | sort -u | while IFS= read -r lib; do \
        [ -e "$lib" ] || continue; \
        mkdir -p "/rootfs$(dirname "$lib")"; \
        cp -aL "$lib" "/rootfs${lib}"; \
    done

COPY --from=builder /strata /rootfs/usr/local/bin/strata

RUN set -eu; \
    chroot /rootfs /sbin/tini --version; \
    chroot /rootfs /usr/bin/fusermount3 -V; \
    chroot /rootfs /usr/local/bin/strata --version; \
    test ! -e /rootfs/bin/sh; \
    test ! -e /rootfs/sbin/apk; \
    test ! -e /rootfs/usr/bin/curl; \
    test -z "$(find /rootfs \( -name 'libssl*' -o -name 'libcrypto*' -o -name 'libcurl*' \))"; \
    test -z "$(find /rootfs -perm /6000)"; \
    rm -f /rootfs/usr/local/bin/strata

# Distroless runtime image
FROM scratch

COPY --from=runtime-prep /rootfs /
COPY --from=builder /strata /usr/local/bin/strata

ENV PATH="/usr/local/bin:/usr/bin:/sbin:/bin"

EXPOSE 9080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD ["/usr/local/bin/strata", "--healthcheck"]

ENTRYPOINT ["/sbin/tini", "--", "/usr/local/bin/strata", "--entrypoint"]
