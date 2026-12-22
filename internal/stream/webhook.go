package stream

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"strata/pkg/logging"
)

const webhookMaxBody = 5 * 1024 * 1024

// FlexibleBool handles unmarshaling booleans from bool, string ("true"/"false"/"True"/"False"), or number.
type FlexibleBool bool

func (b *FlexibleBool) UnmarshalJSON(data []byte) error {
	raw := strings.Trim(strings.TrimSpace(string(data)), `"`)
	switch strings.ToLower(raw) {
	case "true", "1", "yes", "on":
		*b = true
		return nil
	case "false", "0", "no", "off", "", "null":
		*b = false
		return nil
	default:
		*b = false
		return nil
	}
}

var (
	reEmptyNumber = regexp.MustCompile(`\"(year|season|episode|index|parentIndex|ParentIndexNumber|IndexNumber|SeasonNumber|EpisodeNumber|ratingKey)\":\s*,`)
	reCapitalBool = regexp.MustCompile(`:\s*(True|False|None)\b`)
	reEmptyValue  = regexp.MustCompile(`:\s*([,}])`)
	reImdbID      = regexp.MustCompile(`(?i)(?:imdb://|provider_imdb[\"\s:=]+|imdb[\"\s:=]+)(tt\d+|\d+)`)
	reSxxExx      = regexp.MustCompile(`(?i)(?:^|[^a-zA-Z])S(\d{1,4})[\s._-]?[eE](\d{1,4})(?:[^0-9]|$)`)
)

func sanitizeJSON(s string) string {
	s = reEmptyNumber.ReplaceAllString(s, `"$1":0,`)
	s = reCapitalBool.ReplaceAllStringFunc(s, func(m string) string {
		parts := strings.SplitN(m, ":", 2)
		val := strings.TrimSpace(parts[1])
		switch strings.ToLower(val) {
		case "true":
			return ": true"
		case "false":
			return ": false"
		case "none":
			return ": null"
		default:
			return m
		}
	})
	s = reEmptyValue.ReplaceAllString(s, `: null$1`)
	return s
}

// extractSxxExx parses season and episode numbers from a filename if matching SxxExx pattern.
func extractSxxExx(filename string) (season, episode int, ok bool) {
	m := reSxxExx.FindStringSubmatch(filename)
	if len(m) < 3 {
		return 0, 0, false
	}
	s, err1 := strconv.Atoi(m[1])
	e, err2 := strconv.Atoi(m[2])
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return s, e, true
}

// matchSeasonEpisodePath checks if a file path or name matches season and episode numbers.
func matchSeasonEpisodePath(path string, season, episode int) bool {
	if season <= 0 || episode <= 0 {
		return false
	}
	base := filepath.Base(path)
	if s, ep, ok := extractSxxExx(base); ok && s == season && ep == episode {
		return true
	}
	if s, ep, ok := extractSxxExx(path); ok && s == season && ep == episode {
		return true
	}

	// Match S%02dE%02d (case-insensitive)
	sxxExx := fmt.Sprintf("s%02de%02d", season, episode)
	lowerPath := strings.ToLower(path)
	if strings.Contains(lowerPath, sxxExx) {
		return true
	}

	// Match Season.%02d/.*E%02d (flexible with separators and leading zeros)
	slashPath := filepath.ToSlash(path)
	pattern := fmt.Sprintf(`(?i)Season[._ ]*0*%d/.*(?:E|Episode)[._ ]*0*%d\b`, season, episode)
	if matched, _ := regexp.MatchString(pattern, slashPath); matched {
		return true
	}

	return false
}

func extractImdbID(payload string) string {
	if m := reImdbID.FindStringSubmatch(payload); len(m) > 1 {
		id := strings.ToLower(m[1])
		if !strings.HasPrefix(id, "tt") {
			id = "tt" + id
		}
		return id
	}
	return ""
}

func normalizeTitle(s string) string {
	s = strings.ToLower(s)
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte(' ')
		}
	}
	return strings.Join(strings.Fields(b.String()), " ")
}

// matchesTitle checks whether targetTitle or seriesTitle matches the filename.
func matchesTitle(filename, targetTitle, seriesTitle string, targetYear int) bool {
	normFile := normalizeTitle(filename)
	normTitle := normalizeTitle(targetTitle)
	normSeries := normalizeTitle(seriesTitle)

	if normTitle != "" && strings.Contains(normFile, normTitle) {
		return true
	}

	if targetTitle != "" {
		lowerFile := strings.ToLower(filename)
		lowerTitle := strings.ToLower(targetTitle)
		if strings.Contains(lowerFile, strings.ReplaceAll(lowerTitle, " ", ".")) ||
			strings.Contains(lowerFile, strings.ReplaceAll(lowerTitle, " ", "_")) {
			return true
		}
		words := strings.Fields(normTitle)
		if len(words) > 1 {
			allMatch := true
			for _, w := range words {
				if len(w) > 2 && !strings.Contains(normFile, w) {
					allMatch = false
					break
				}
			}
			if allMatch {
				return true
			}
		}
	}

	if normSeries != "" && strings.Contains(normFile, normSeries) {
		return true
	}
	if seriesTitle != "" {
		lowerFile := strings.ToLower(filename)
		lowerSeries := strings.ToLower(seriesTitle)
		if strings.Contains(lowerFile, strings.ReplaceAll(lowerSeries, " ", ".")) ||
			strings.Contains(lowerFile, strings.ReplaceAll(lowerSeries, " ", "_")) {
			return true
		}
	}

	if normTitle != "" && targetYear > 0 {
		words := strings.Fields(normTitle)
		if len(words) > 0 && len(words[0]) > 3 {
			if strings.Contains(normFile, words[0]) && strings.Contains(normFile, strconv.Itoa(targetYear)) {
				return true
			}
		}
	}

	return false
}

// NormalizeWebhookEvent standardizes disparate media server event names to Plex-style events.
func NormalizeWebhookEvent(event string, isPaused bool) string {
	switch event {
	case "PlaybackStart":
		return "media.play"
	case "PlaybackStop":
		return "media.stop"
	case "PlaybackPause":
		return "media.pause"
	case "PlaybackUnpause":
		return "media.resume"
	case "PlaybackProgress":
		if isPaused {
			return "media.pause"
		}
		return "media.resume"
	default:
		return event
	}
}

// ExactMatchKeys contains target identity keys for exact match searching.
type ExactMatchKeys struct {
	ImdbID        string
	Basenames     []string
	SeasonNumber  int
	EpisodeNumber int
	SeriesName    string
}

// FindExactMatch matches webhook keys against current active playback entries.
func FindExactMatch(keys ExactMatchKeys, entries []ExactMatchEntry) (string, *PlaybackState) {
	// 1. Basename exact match
	for _, e := range entries {
		if e.State == nil {
			continue
		}
		base := filepath.Base(e.Path)
		for _, want := range keys.Basenames {
			if want == base || strings.EqualFold(want, base) {
				return e.Path, e.State
			}
		}
	}

	// 2. Exact IMDB match (whether series or episode)
	if keys.ImdbID != "" {
		var imdbMatches []ExactMatchEntry
		for _, e := range entries {
			if e.State == nil {
				continue
			}
			if imdb := e.State.GetImdbID(); imdb != "" && strings.EqualFold(imdb, keys.ImdbID) {
				imdbMatches = append(imdbMatches, e)
			}
		}
		if len(imdbMatches) == 1 {
			return imdbMatches[0].Path, imdbMatches[0].State
		} else if len(imdbMatches) > 1 {
			if keys.SeasonNumber > 0 && keys.EpisodeNumber > 0 {
				for _, e := range imdbMatches {
					if matchSeasonEpisodePath(e.Path, keys.SeasonNumber, keys.EpisodeNumber) {
						return e.Path, e.State
					}
				}
			}
			return imdbMatches[0].Path, imdbMatches[0].State
		}
	}

	// 3. Season and Episode match against virtual filenames/paths
	if keys.SeasonNumber > 0 && keys.EpisodeNumber > 0 {
		var epMatches []ExactMatchEntry
		for _, e := range entries {
			if e.State == nil {
				continue
			}
			if matchSeasonEpisodePath(e.Path, keys.SeasonNumber, keys.EpisodeNumber) {
				epMatches = append(epMatches, e)
			}
		}
		if len(epMatches) == 1 {
			return epMatches[0].Path, epMatches[0].State
		} else if len(epMatches) > 1 {
			if keys.SeriesName != "" {
				for _, e := range epMatches {
					base := filepath.Base(e.Path)
					if matchesTitle(base, keys.SeriesName, keys.SeriesName, 0) ||
						matchesTitle(e.Path, keys.SeriesName, keys.SeriesName, 0) {
						return e.Path, e.State
					}
				}
			}
			if keys.ImdbID != "" {
				for _, e := range epMatches {
					if strings.EqualFold(e.State.GetImdbID(), keys.ImdbID) {
						return e.Path, e.State
					}
				}
			}
			return epMatches[0].Path, epMatches[0].State
		}
	}

	return "", nil
}

// ActiveHandleInfo contains metadata of an open VFS handle for webhook matching.
type ActiveHandleInfo struct {
	Path   string
	Hash   string
	Size   int64
	FileID int
	ImdbID string
}

// WebhookCallbacks contains transition hooks triggered by authoritative webhook events.
type WebhookCallbacks struct {
	OnStart  func(path, hash string)
	OnResume func(path, hash string)
	OnPause  func(path, hash string)
	// OnStop runs before NewWebhookHandler marks IsStopped=true/IsHealthy=false so callers
	// can inspect pre-stop confirmed/healthy state; callbacks that park a pump must call
	// ps.SetStopped(true) before waking it.
	OnStop           func(path, hash string)
	ActiveCandidates func() []ExactMatchEntry
	GetActiveHandles func() []ActiveHandleInfo
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func firstNonZero(vals ...int) int {
	for _, v := range vals {
		if v != 0 {
			return v
		}
	}
	return 0
}

func matchPlaybackEntry(keys ExactMatchKeys, title string, year int, entries []ExactMatchEntry) (string, *PlaybackState) {
	if p, s := FindExactMatch(keys, entries); p != "" {
		return p, s
	}
	if title != "" || keys.SeriesName != "" {
		for _, e := range entries {
			base := filepath.Base(e.Path)
			if matchesTitle(base, title, keys.SeriesName, year) {
				return e.Path, e.State
			}
		}
	}
	return "", nil
}

// NewWebhookHandler returns an HTTP handler for playback webhooks (Plex, Jellyfin, Emby).
func NewWebhookHandler(reg *Registry, callbacks WebhookCallbacks) http.HandlerFunc {
	logger := logging.New("Webhook")
	if reg != nil && reg.logger != nil {
		logger = reg.logger
	}

	return func(w http.ResponseWriter, r *http.Request) {
		var payloadStr string
		if strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
			body, err := io.ReadAll(io.LimitReader(r.Body, 10*1024*1024))
			if err != nil {
				http.Error(w, "Bad request", 400)
				return
			}
			payloadStr = string(body)
		} else {
			r.Body = http.MaxBytesReader(w, r.Body, webhookMaxBody)
			if err := r.ParseForm(); err != nil {
				http.Error(w, "Bad request", 400)
				return
			}
			if err := r.ParseMultipartForm(webhookMaxBody); err != nil && !errors.Is(err, http.ErrNotMultipart) {
				http.Error(w, "Bad request", 400)
				return
			}
			payloadStr = r.FormValue("payload")
		}

		if payloadStr == "" {
			w.WriteHeader(200)
			return
		}

		var payload struct {
			Event             string       `json:"event"`
			NotificationType  string       `json:"NotificationType"`
			IsPaused          FlexibleBool `json:"isPaused"`
			IsPausedAlt       FlexibleBool `json:"IsPaused"`
			ItemPath          string       `json:"ItemPath"`
			Path              string       `json:"Path"`
			Name              string       `json:"Name"`
			SeriesName        string       `json:"SeriesName"`
			SeasonNumber      int          `json:"SeasonNumber"`
			EpisodeNumber     int          `json:"EpisodeNumber"`
			ParentIndexNumber int          `json:"ParentIndexNumber"`
			IndexNumber       int          `json:"IndexNumber"`
			Year              int          `json:"Year"`
			ItemType          string       `json:"ItemType"`
			Item              struct {
				Name              string `json:"Name"`
				SeriesName        string `json:"SeriesName"`
				Path              string `json:"Path"`
				Year              int    `json:"Year"`
				SeasonNumber      int    `json:"SeasonNumber"`
				EpisodeNumber     int    `json:"EpisodeNumber"`
				ParentIndexNumber int    `json:"ParentIndexNumber"`
				IndexNumber       int    `json:"IndexNumber"`
			} `json:"Item"`
			Metadata struct {
				Title              string `json:"title"`
				GrandparentTitle   string `json:"grandparentTitle"`
				Year               int    `json:"year"`
				LibrarySectionType string `json:"librarySectionType"`
				ParentIndex        int    `json:"parentIndex"`
				Index              int    `json:"index"`
				SeasonNumber       int    `json:"seasonNumber"`
				EpisodeNumber      int    `json:"episodeNumber"`
				Guid               []struct {
					ID string `json:"id"`
				} `json:"Guid"`
				GUID  string `json:"guid"`
				Media []struct {
					Part []struct {
						File string `json:"file"`
					} `json:"Part"`
				} `json:"Media"`
			} `json:"Metadata"`
		}

		sanitized := sanitizeJSON(payloadStr)
		if err := json.Unmarshal([]byte(sanitized), &payload); err != nil {
			snippet := sanitized
			if len(snippet) > 200 {
				snippet = snippet[:200] + "..."
			}
			logger.Printf("[Webhook] Failed to unmarshal payload from %s: %v (payload: %s)", r.RemoteAddr, err, snippet)
			w.WriteHeader(200)
			return
		}
		payload.Event = firstNonEmpty(payload.Event, payload.NotificationType)
		payload.Metadata.Title = firstNonEmpty(payload.Metadata.Title, payload.Name, payload.Item.Name)
		payload.Metadata.GrandparentTitle = firstNonEmpty(payload.Metadata.GrandparentTitle, payload.SeriesName, payload.Item.SeriesName)
		payload.Metadata.Year = firstNonZero(payload.Metadata.Year, payload.Year, payload.Item.Year)
		payload.ItemPath = firstNonEmpty(payload.ItemPath, payload.Path, payload.Item.Path)

		seasonNum := firstNonZero(
			payload.Metadata.ParentIndex,
			payload.Metadata.SeasonNumber,
			payload.ParentIndexNumber,
			payload.SeasonNumber,
			payload.Item.ParentIndexNumber,
			payload.Item.SeasonNumber,
		)

		episodeNum := firstNonZero(
			payload.Metadata.Index,
			payload.Metadata.EpisodeNumber,
			payload.IndexNumber,
			payload.EpisodeNumber,
			payload.Item.IndexNumber,
			payload.Item.EpisodeNumber,
		)

		if seasonNum == 0 && episodeNum == 0 {
			for _, candidateName := range []string{payload.Metadata.Title, payload.Name, payload.ItemPath, payload.Path, payload.Item.Name, payload.Item.Path} {
				if s, e, ok := extractSxxExx(candidateName); ok {
					seasonNum = s
					episodeNum = e
					break
				}
			}
		}

		webhookImdbID := extractImdbID(sanitized)
		if webhookImdbID == "" && payload.Metadata.GUID != "" {
			webhookImdbID = extractImdbID(payload.Metadata.GUID)
		}
		if webhookImdbID == "" {
			for _, g := range payload.Metadata.Guid {
				if id := extractImdbID(g.ID); id != "" {
					webhookImdbID = id
					break
				}
			}
		}

		isPaused := bool(payload.IsPaused) || bool(payload.IsPausedAlt)
		event := NormalizeWebhookEvent(payload.Event, isPaused)
		isProgress := payload.Event == "PlaybackProgress"

		if !isProgress {
			logger.Printf("[Webhook] Received %s from %s (title=%q, imdb=%s)", event, r.RemoteAddr, payload.Metadata.Title, webhookImdbID)
		}
		if logging.IsDebug() {
			display := payloadStr
			if len(display) > 2000 {
				display = display[:2000] + "..."
			}
			logger.Printf("[DEBUG] Webhook raw payload from %s: %s", r.RemoteAddr, display)
		}

		var basenames []string
		if payload.ItemPath != "" {
			basenames = append(basenames, filepath.Base(payload.ItemPath))
		}
		if payload.Path != "" {
			basenames = append(basenames, filepath.Base(payload.Path))
		}
		for _, m := range payload.Metadata.Media {
			for _, p := range m.Part {
				if p.File != "" {
					basenames = append(basenames, filepath.Base(p.File))
				}
			}
		}

		matchKeys := ExactMatchKeys{
			ImdbID:        webhookImdbID,
			Basenames:     basenames,
			SeasonNumber:  seasonNum,
			EpisodeNumber: episodeNum,
			SeriesName:    payload.Metadata.GrandparentTitle,
		}

		matchPath, matchState := matchPlaybackEntry(
			matchKeys,
			payload.Metadata.Title,
			payload.Metadata.Year,
			reg.SnapshotEntries(),
		)

		if matchPath == "" && (callbacks.ActiveCandidates != nil || callbacks.GetActiveHandles != nil) {
			var activeEntries []ExactMatchEntry
			if callbacks.ActiveCandidates != nil {
				activeEntries = callbacks.ActiveCandidates()
			} else if callbacks.GetActiveHandles != nil {
				for _, h := range callbacks.GetActiveHandles() {
					activeEntries = append(activeEntries, ExactMatchEntry{
						Path: h.Path,
						State: &PlaybackState{
							Path:   h.Path,
							Hash:   h.Hash,
							Size:   h.Size,
							FileID: h.FileID,
							ImdbID: h.ImdbID,
						},
					})
				}
			}

			foundPath, foundState := matchPlaybackEntry(
				matchKeys,
				payload.Metadata.Title,
				payload.Metadata.Year,
				activeEntries,
			)

			if foundPath == "" && len(activeEntries) == 1 {
				foundPath = activeEntries[0].Path
				foundState = activeEntries[0].State
			}

			if foundPath != "" && foundState != nil {
				matchPath = foundPath
				matchState = reg.GetOrCreate(matchPath)
				matchState.mu.Lock()
				matchState.Size = foundState.Size
				matchState.Hash = foundState.Hash
				matchState.FileID = foundState.FileID
				if foundState.ImdbID != "" && matchState.ImdbID == "" {
					matchState.ImdbID = foundState.ImdbID
				}
				matchState.mu.Unlock()
				logger.Printf("[Webhook] Bound to active open handle: %s", filepath.Base(matchPath))
			}
		}

		if matchPath == "" {
			var solePath string
			var soleState *PlaybackState
			activeCount := 0

			var nonStoppedPath string
			var nonStoppedState *PlaybackState
			nonStoppedCount := 0

			var totalPath string
			var totalState *PlaybackState
			totalCount := 0

			reg.Range(func(p string, ps *PlaybackState) bool {
				totalCount++
				totalPath = p
				totalState = ps

				if !ps.GetStopped() {
					nonStoppedCount++
					nonStoppedPath = p
					nonStoppedState = ps

					if ps.GetStatus() || ps.IsConfirmedPlayback() {
						solePath = p
						soleState = ps
						activeCount++
					}
				}
				return true
			})

			if activeCount == 1 {
				matchPath = solePath
				matchState = soleState
				logger.Printf("[Webhook] Bound to sole active playback: %s", filepath.Base(matchPath))
			} else if activeCount == 0 && nonStoppedCount == 1 {
				matchPath = nonStoppedPath
				matchState = nonStoppedState
				logger.Printf("[Webhook] Bound to sole non-stopped playback: %s", filepath.Base(matchPath))
			} else if totalCount == 1 {
				matchPath = totalPath
				matchState = totalState
				logger.Printf("[Webhook] Bound to sole registry playback: %s", filepath.Base(matchPath))
			}
		}

		if matchPath == "" && !isProgress {
			logger.Printf("[Webhook] Warning: No active playback matching title=%q, imdb=%s for event=%s", payload.Metadata.Title, webhookImdbID, event)
		}

		if matchPath != "" && matchState != nil {
			matchState.mu.Lock()
			if matchState.IsStopped && (event == "media.play" || event == "media.resume") {
				matchState.ConfirmedAt = time.Time{}
				matchState.IsStopped = false
				matchState.IsPaused = false
				matchState.InferredPaused = false
				matchState.resetRateWindowLocked()
			}
			isFirstRegistration := matchState.ConfirmedAt.IsZero() && (event == "media.play" || event == "media.resume")
			if isFirstRegistration {
				matchState.ConfirmedAt = time.Now()
			}
			if matchState.ImdbID == "" && webhookImdbID != "" {
				matchState.ImdbID = webhookImdbID
			}
			matchState.mu.Unlock()

			if isFirstRegistration {
				logger.Printf("[Webhook] Playback registered for: %s", filepath.Base(matchPath))
			}

			switch event {
			case "media.play", "media.resume":
				now := time.Now()
				matchState.mu.Lock()
				wasPaused := matchState.IsPaused
				if wasPaused {
					matchState.resetRateWindowLocked()
					matchState.resetCycleWindowLocked()
					matchState.lastResumedAt = now
				}
				matchState.IsPaused = false
				matchState.IsStopped = false
				matchState.ConfirmedAt = now
				matchState.mu.Unlock()
				matchState.SetHealthy(true)

				if isFirstRegistration && callbacks.OnStart != nil {
					callbacks.OnStart(matchPath, matchState.GetHash())
				}

				if wasPaused {
					logger.Printf("[Playback] RESUME for %s (webhook)", filepath.Base(matchPath))
					if callbacks.OnResume != nil {
						callbacks.OnResume(matchPath, matchState.GetHash())
					}
				}

			case "media.pause":
				matchState.mu.Lock()
				wasPaused := matchState.IsPaused
				matchState.IsPaused = true
				matchState.mu.Unlock()

				if !wasPaused {
					logger.Printf("[Playback] PAUSE for %s (webhook)", filepath.Base(matchPath))
					if callbacks.OnPause != nil {
						callbacks.OnPause(matchPath, matchState.GetHash())
					}
				}

			case "media.stop":
				matchState.mu.Lock()
				wasStopped := matchState.IsStopped
				matchState.mu.Unlock()

				if !wasStopped {
					logger.Printf("[Webhook] STOP for %s", filepath.Base(matchPath))
					if callbacks.OnStop != nil {
						callbacks.OnStop(matchPath, matchState.GetHash())
					}
				}

				matchState.mu.Lock()
				matchState.IsStopped = true
				matchState.IsHealthy = false
				matchState.mu.Unlock()
			}
		}

		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": "ok", "event": event})
	}
}
