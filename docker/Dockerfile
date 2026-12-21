# Multi-stage build for strata
FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS builder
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
    go build -trimpath -ldflags="$LDFLAGS" -o /strata ./cmd/strata

# Runtime image
FROM alpine:3.24

RUN apk add --no-cache \
    fuse3 \
    tini \
    curl \
    ca-certificates \
    tzdata

COPY --from=builder /strata /usr/local/bin/strata
COPY docker/docker-entrypoint.sh /docker-entrypoint.sh
RUN chmod +x /docker-entrypoint.sh /usr/local/bin/strata

RUN mkdir -p /config /state /mnt/mkv-real /mnt/mkv-virtual /mnt/mkv-cache

EXPOSE 9080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD curl -f http://127.0.0.1:9080/metrics || exit 1

ENTRYPOINT ["/sbin/tini", "--", "/docker-entrypoint.sh"]
