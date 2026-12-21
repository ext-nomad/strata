package mediaserver

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"strata/internal/catalog"
)

// Libraries identifies target section IDs for library scans.
type Libraries struct {
	Movies int
	TV     int
}

// Config holds media server parameters.
type Config struct {
	Type      string
	URL       string
	Token     string
	Libraries Libraries
	Proxy     catalog.ProxyFunc
	Retry     *catalog.RetryPolicy
}

// MediaSession represents an active playback session from a media server.
type MediaSession struct {
	Hash            string `json:"hash"`
	Title           string `json:"title"`
	Year            string `json:"year"`
	Poster          string `json:"poster"`
	VideoResolution string `json:"video_resolution"`
	AudioCodec      string `json:"audio_codec"`
	AudioChannels   int    `json:"audio_channels"`
}

// Status describes media server health and identity.
type Status struct {
	Product string `json:"product"`
	Name    string `json:"name,omitempty"`
	OK      bool   `json:"ok"`
	Latency int    `json:"latency_ms,omitempty"`
	Message string `json:"message,omitempty"`
}

// Client refreshes a media server library section and provides server metadata.
type Client interface {
	RefreshLibrary(ctx context.Context, sectionID int) error
	ServerType() string
	URL() string
	Token() string
	GetSessions(ctx context.Context) ([]MediaSession, error)
	GetStatus(ctx context.Context) (Status, error)
	GetThumbnail(ctx context.Context, thumbPath string) (io.ReadCloser, string, error)
}

// New creates the appropriate client based on server type.
func New(serverType, url, token string) Client {
	return NewFromConfig(Config{
		Type:  serverType,
		URL:   url,
		Token: token,
	})
}

// NewFromConfig creates the media server client from Config.
func NewFromConfig(cfg Config) Client {
	serverType := strings.ToLower(strings.TrimSpace(cfg.Type))
	switch serverType {
	case "none":
		return &NoopClient{}
	case "jellyfin":
		return &JellyfinClient{
			http:     catalog.NewClient(15*time.Second, cfg.Proxy),
			URLVal:   strings.TrimRight(cfg.URL, "/"),
			TokenVal: cfg.Token,
			retry:    cfg.Retry,
		}
	default:
		if cfg.URL == "" && cfg.Token == "" && serverType == "" {
			return &NoopClient{}
		}
		return &PlexClient{
			http:     catalog.NewClient(15*time.Second, cfg.Proxy),
			URLVal:   strings.TrimRight(cfg.URL, "/"),
			TokenVal: cfg.Token,
			retry:    cfg.Retry,
		}
	}
}

// NoopClient implements Client when no media server is configured.
type NoopClient struct{}

func (n *NoopClient) RefreshLibrary(ctx context.Context, sectionID int) error {
	return nil
}

func (n *NoopClient) ServerType() string {
	return "none"
}

func (n *NoopClient) URL() string {
	return ""
}

func (n *NoopClient) Token() string {
	return ""
}

func (n *NoopClient) GetSessions(ctx context.Context) ([]MediaSession, error) {
	return nil, nil
}

func (n *NoopClient) GetStatus(ctx context.Context) (Status, error) {
	return Status{Product: "None", OK: false, Message: "not configured"}, nil
}

func (n *NoopClient) GetThumbnail(ctx context.Context, thumbPath string) (io.ReadCloser, string, error) {
	return nil, "", fmt.Errorf("no media server configured")
}
