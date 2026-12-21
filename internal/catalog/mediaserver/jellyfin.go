package mediaserver

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"strata/internal/catalog"
)

var reJellyfinHash8 = regexp.MustCompile(`(?i)[_.]([a-f0-9]{8})\.mkv$`)

// JellyfinClient implements Client for Jellyfin Media Server.
type JellyfinClient struct {
	http     *http.Client
	URLVal   string
	TokenVal string
	retry    *catalog.RetryPolicy
}

func (c *JellyfinClient) ServerType() string {
	return "jellyfin"
}

func (c *JellyfinClient) URL() string {
	return c.URLVal
}

func (c *JellyfinClient) Token() string {
	return c.TokenVal
}

// RefreshLibrary triggers a Jellyfin library scan.
func (c *JellyfinClient) RefreshLibrary(ctx context.Context, _ int) error {
	if c.URLVal == "" || c.TokenVal == "" {
		return nil
	}

	urlStr := fmt.Sprintf("%s/Library/Refresh", c.URLVal)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, urlStr, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", fmt.Sprintf("MediaBrowser Token=%q", c.TokenVal))

	resp, err := catalog.DoWithPolicy(ctx, c.http, req, c.retry)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("jellyfin refresh: status %d", resp.StatusCode)
	}

	return nil
}

// GetStatus checks server reachability and latency.
func (c *JellyfinClient) GetStatus(ctx context.Context) (Status, error) {
	if c.URLVal == "" {
		return Status{Product: ProductJellyfin, OK: false, Message: "not configured"}, nil
	}
	start := time.Now()
	product := Identify(ctx, c.URLVal, 5*time.Second)
	latency := int(time.Since(start).Milliseconds())

	if product == "" {
		return Status{Product: ProductJellyfin, OK: false, Latency: latency, Message: "unreachable"}, nil
	}
	return Status{Product: product, OK: true, Latency: latency}, nil
}

type jellyfinSessionResponse struct {
	Id             string `json:"Id"`
	NowPlayingItem *struct {
		Name           string `json:"Name"`
		SeriesName     string `json:"SeriesName"`
		Type           string `json:"Type"`
		ProductionYear int    `json:"ProductionYear"`
		SeriesId       string `json:"SeriesId"`
		Id             string `json:"Id"`
		Path           string `json:"Path"`
		MediaSources   []struct {
			Path         string `json:"Path"`
			MediaStreams []struct {
				Type     string `json:"Type"`
				Codec    string `json:"Codec"`
				Channels int    `json:"Channels"`
				Height   int    `json:"Height"`
				Width    int    `json:"Width"`
			} `json:"MediaStreams"`
		} `json:"MediaSources"`
	} `json:"NowPlayingItem"`
}

// GetSessions queries Jellyfin active playback sessions and returns normalized sessions.
func (c *JellyfinClient) GetSessions(ctx context.Context) ([]MediaSession, error) {
	if c.URLVal == "" || c.TokenVal == "" {
		return nil, nil
	}

	urlStr := fmt.Sprintf("%s/Sessions", c.URLVal)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", fmt.Sprintf("MediaBrowser Token=%q", c.TokenVal))

	resp, err := catalog.DoWithPolicy(ctx, c.http, req, c.retry)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("jellyfin sessions: status %d", resp.StatusCode)
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var rawSessions []jellyfinSessionResponse
	if err := json.Unmarshal(data, &rawSessions); err != nil {
		return nil, err
	}

	var sessions []MediaSession
	for _, s := range rawSessions {
		if s.NowPlayingItem == nil {
			continue
		}
		item := s.NowPlayingItem
		title := item.Name
		year := ""
		if item.ProductionYear > 0 {
			year = strconv.Itoa(item.ProductionYear)
		}
		poster := ""
		if strings.EqualFold(item.Type, "episode") && item.SeriesName != "" {
			title = item.SeriesName
			if item.SeriesId != "" {
				poster = "/api/media-thumb?p=/Items/" + item.SeriesId + "/Images/Primary"
			}
		}
		if poster == "" && item.Id != "" {
			poster = "/api/media-thumb?p=/Items/" + item.Id + "/Images/Primary"
		}

		filePath := item.Path
		if filePath == "" && len(item.MediaSources) > 0 {
			filePath = item.MediaSources[0].Path
		}
		m := reJellyfinHash8.FindStringSubmatch(filePath)
		if len(m) < 2 {
			continue
		}
		hash := strings.ToLower(m[1])

		videoRes := ""
		audioCodec := ""
		audioChannels := 0
		if len(item.MediaSources) > 0 {
			for _, ms := range item.MediaSources[0].MediaStreams {
				if strings.EqualFold(ms.Type, "video") {
					if ms.Height >= 2160 || ms.Width >= 3840 {
						videoRes = "4k"
					} else if ms.Height >= 1080 || ms.Width >= 1920 {
						videoRes = "1080"
					} else if ms.Height >= 720 || ms.Width >= 1280 {
						videoRes = "720"
					}
				} else if strings.EqualFold(ms.Type, "audio") && audioCodec == "" {
					audioCodec = strings.ToLower(ms.Codec)
					audioChannels = ms.Channels
				}
			}
		}

		sessions = append(sessions, MediaSession{
			Hash:            hash,
			Title:           title,
			Year:            year,
			Poster:          poster,
			VideoResolution: videoRes,
			AudioCodec:      audioCodec,
			AudioChannels:   audioChannels,
		})
	}

	return sessions, nil
}

// GetThumbnail proxies a thumbnail request to Jellyfin.
func (c *JellyfinClient) GetThumbnail(ctx context.Context, thumbPath string) (io.ReadCloser, string, error) {
	if c.URLVal == "" {
		return nil, "", fmt.Errorf("no jellyfin URL configured")
	}
	urlStr := c.URLVal + thumbPath
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Authorization", fmt.Sprintf("MediaBrowser Token=%q", c.TokenVal))
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, "", fmt.Errorf("jellyfin thumb error: status %d", resp.StatusCode)
	}
	return resp.Body, resp.Header.Get("Content-Type"), nil
}
