package mediaserver

import (
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"strata/internal/catalog"
)

var rePlexHash8 = regexp.MustCompile(`(?i)_([a-f0-9]{8})\.mkv$`)

// PlexClient implements Client for Plex Media Server.
type PlexClient struct {
	http     *http.Client
	URLVal   string
	TokenVal string
	retry    *catalog.RetryPolicy
}

func (c *PlexClient) ServerType() string {
	return "plex"
}

func (c *PlexClient) URL() string {
	return c.URLVal
}

func (c *PlexClient) Token() string {
	return c.TokenVal
}

// RefreshLibrary triggers a Plex library scan. A section ID of 0 means "not configured".
func (c *PlexClient) RefreshLibrary(ctx context.Context, sectionID int) error {
	if c.URLVal == "" || c.TokenVal == "" || sectionID <= 0 {
		return nil
	}

	urlStr := fmt.Sprintf("%s/library/sections/%d/refresh?X-Plex-Token=%s", c.URLVal, sectionID, c.TokenVal)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return err
	}

	resp, err := catalog.DoWithPolicy(ctx, c.http, req, c.retry)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("plex refresh: status %d", resp.StatusCode)
	}

	return nil
}

// GetStatus checks server reachability and latency.
func (c *PlexClient) GetStatus(ctx context.Context) (Status, error) {
	if c.URLVal == "" {
		return Status{Product: ProductPlex, OK: false, Message: "not configured"}, nil
	}
	start := time.Now()
	product := Identify(ctx, c.URLVal, 5*time.Second)
	latency := int(time.Since(start).Milliseconds())

	if product == "" {
		return Status{Product: ProductPlex, OK: false, Latency: latency, Message: "unreachable"}, nil
	}
	return Status{Product: product, OK: true, Latency: latency}, nil
}

type plexMediaContainer struct {
	XMLName xml.Name    `xml:"MediaContainer"`
	Videos  []plexVideo `xml:"Video"`
}

type plexVideo struct {
	Type             string `xml:"type,attr"`
	Title            string `xml:"title,attr"`
	GrandparentTitle string `xml:"grandparentTitle,attr"`
	GrandparentYear  string `xml:"grandparentYear,attr"`
	Year             string `xml:"year,attr"`
	Thumb            string `xml:"thumb,attr"`
	GrandparentThumb string `xml:"grandparentThumb,attr"`
	ParentIndex      int    `xml:"parentIndex,attr"`
	Index            int    `xml:"index,attr"`
	Media            []struct {
		VideoResolution string `xml:"videoResolution,attr"`
		AudioCodec      string `xml:"audioCodec,attr"`
		AudioChannels   int    `xml:"audioChannels,attr"`
		Parts           []struct {
			File string `xml:"file,attr"`
		} `xml:"Part"`
	} `xml:"Media"`
}

// GetSessions queries Plex active playback sessions and returns normalized sessions.
func (c *PlexClient) GetSessions(ctx context.Context) ([]MediaSession, error) {
	if c.URLVal == "" || c.TokenVal == "" {
		return nil, nil
	}

	urlStr := fmt.Sprintf("%s/status/sessions?X-Plex-Token=%s", c.URLVal, c.TokenVal)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return nil, err
	}
	resp, err := catalog.DoWithPolicy(ctx, c.http, req, c.retry)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("plex sessions: status %d", resp.StatusCode)
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	var container plexMediaContainer
	if err := xml.Unmarshal(data, &container); err != nil {
		return nil, err
	}

	var sessions []MediaSession
	for _, v := range container.Videos {
		title := v.Title
		year := v.Year
		thumbPath := v.Thumb
		if v.Type == "episode" && v.GrandparentTitle != "" {
			title = v.GrandparentTitle
			if v.GrandparentYear != "" {
				year = v.GrandparentYear
			}
			if v.GrandparentThumb != "" {
				thumbPath = v.GrandparentThumb
			}
		}
		poster := ""
		if thumbPath != "" {
			poster = "/api/media-thumb?p=" + thumbPath
		}
		for _, media := range v.Media {
			videoRes := strings.ToLower(media.VideoResolution)
			audioCodec := strings.ToLower(media.AudioCodec)
			audioChannels := media.AudioChannels
			for _, p := range media.Parts {
				m := rePlexHash8.FindStringSubmatch(p.File)
				if len(m) >= 2 {
					sessions = append(sessions, MediaSession{
						Hash:            strings.ToLower(m[1]),
						Title:           title,
						Year:            year,
						Poster:          poster,
						VideoResolution: videoRes,
						AudioCodec:      audioCodec,
						AudioChannels:   audioChannels,
					})
				}
			}
		}
	}
	return sessions, nil
}

// GetThumbnail proxies a thumbnail request to Plex.
func (c *PlexClient) GetThumbnail(ctx context.Context, thumbPath string) (io.ReadCloser, string, error) {
	if c.URLVal == "" {
		return nil, "", fmt.Errorf("no plex URL configured")
	}
	sep := "?"
	if strings.Contains(thumbPath, "?") {
		sep = "&"
	}
	urlStr := c.URLVal + thumbPath + sep + "X-Plex-Token=" + c.TokenVal
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if err != nil {
		return nil, "", err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, "", fmt.Errorf("plex thumb error: status %d", resp.StatusCode)
	}
	return resp.Body, resp.Header.Get("Content-Type"), nil
}
