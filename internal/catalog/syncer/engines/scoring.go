package engines

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"strata/internal/catalog/library"
	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/catalog/providers/swarmclient"
	"strata/internal/config"
)

const (
	scrapeInflationMinClaimed = 50
	scrapeInflationRatio      = 10
	scrapeHealthyFloor        = 10
)

// reconcileSeedersWithScrape adjusts claimed seeder counts using BEP 15 UDP scrape data.
// Private-only torrents absent from public trackers (0/0/0) keep their claimed count.
func reconcileSeedersWithScrape(claimed int, sc swarmclient.ScrapeCounts, minReq int) int {
	if sc.Seeders > claimed {
		return sc.Seeders
	}
	known := sc.Seeders > 0 || sc.Completed > 0 || sc.Leechers > 0
	if !known {
		return claimed
	}
	floor := max(minReq, scrapeHealthyFloor)
	if claimed >= scrapeInflationMinClaimed && sc.Seeders < floor && claimed >= sc.Seeders*scrapeInflationRatio {
		return sc.Seeders
	}
	return claimed
}

// ScoreBreakdownItem represents a component of the quality score.
type ScoreBreakdownItem struct {
	Name   string `json:"name"`
	Points int    `json:"points"`
}

var (
	reSeeders = regexp.MustCompile(`👤\s*(\d+)`)
	reGarbage = regexp.MustCompile(`(?i)camrip|hdcam|hdts|telesync|\bts\b|telecine|\btc\b|\bscr\b|screener|webscreener`)

	reTVFullpack         = regexp.MustCompile(`(?i)(?:^|[^\p{L}\p{N}])(?:season|seasons|complete|full|pack|сезон|сезоны|полный\s+сезон)(?:[^\p{L}\p{N}]|$)`)
	reTVRange            = regexp.MustCompile(`(?i)s\d+e\d+\s*[-–]\s*e?\d+`)
	reTVMultiEp          = regexp.MustCompile(`(?i)s\d+e\d+`)
	reTVEpNxN            = regexp.MustCompile(`(?i)\b(\d{1,2})x(\d{1,2})\b`)
	reTVSeason           = regexp.MustCompile(`\.s\d{2}\.`)
	reTVSeasonP          = regexp.MustCompile(`\ss\d{2}\s*\(`)
	reTVSeasonBracket    = regexp.MustCompile(`(?i)[\[\(]s(\d{1,2})(?:\s*[-–]\s*s?(\d{1,2}))?[\]\)]`)
	reTVSeasonStandalone = regexp.MustCompile(`(?i)(?:^|[\s._\-\[(])s(\d{1,2})(?:[\s._\-)\]]|$)`)
	reTVRusEpRange       = regexp.MustCompile(`(?i)(?:^|[^\p{L}\p{N}])сери[ий]\s*[:\s]?\s*\d+\s*[-–]\s*\d+(?:[^\p{L}\p{N}]|$)`)
	reTVRusSingleEp      = regexp.MustCompile(`(?i)(?:^|[^\p{L}\p{N}])(?:(?:серия|эпизод)\s*[:\s]?\s*(\d{1,3})|(\d{1,3})\s*(?:-?[а-я]{1,2})?\s*(?:серия|эпизод))(?:[^\p{L}\p{N}]|$)`)
	reTVRusEp            = regexp.MustCompile(`(?i)(?:^|[\s._\-\[(])(?:серия|эпизод|ep)[\s._\-:]*(\d{1,3})(?:[\s._\-)\]]|$)`)
	reTVSpecialTitle     = regexp.MustCompile(`(?i)\b(special|christmas|bonus|extra|ova)\b`)
	reTVSeasonWord       = regexp.MustCompile(`(?i)(?:^|[\s._\-\[(])(?:season|сезон)[\s._\-:]*(\d{1,2})(?:[\s._\-)\]]|$)`)
	reTVSeasonBeforeWord = regexp.MustCompile(`(?i)(?:^|[\s._\-\[(])(\d{1,2})[\s._\-]*(?:-?й|-?ый|-?ой)?[\s._\-]*(?:season|сезон)(?:[\s._\-)\]]|$)`)
	reTVSeasonN          = regexp.MustCompile(`[Ss](\d+)`)
	reTVSeasonR          = regexp.MustCompile(`(?i)(?:^|[\s._\-\[(])s(\d{1,2})\s*[-–]\s*s?(\d{1,2})(?:[\s._\-)\]]|$)`)
	reTVSeasonW          = regexp.MustCompile(`(?i)(?:^|[\s._\-\[(])(?:seasons?|сезон[а-я]*)\s*[:\s]?\s*(\d{1,2})\s*[-–]\s*(\d{1,2})(?:[\s._\-)\]]|$)`)
	reTVSeasonWRev       = regexp.MustCompile(`(?i)(?:^|[\s._\-\[(])(\d{1,2})\s*[-–]\s*(\d{1,2})\s*(?:-?[а-я]{0,2})?\s*(?:seasons?|сезон[а-я]*)(?:[\s._\-)\]]|$)`)
	reTVCompleteS        = regexp.MustCompile(`(?i)(?:^|[^\p{L}\p{N}])(?:complete\s+series|all\s+seasons|full\s+series|все\s+сезоны|полный\s+сериал)(?:[^\p{L}\p{N}]|$)`)
	reTVEpNum            = regexp.MustCompile(`(?i)[Ss](\d+)[\s._\-]*[Ee](\d+)`)
)

// extractSeeders extracts seeder count embedded in a release title.
func extractSeeders(title string) int {
	m := reSeeders.FindStringSubmatch(title)
	if len(m) > 1 {
		n, _ := strconv.Atoi(m[1])
		return n
	}
	return 0
}

// extractTVEpisode extracts episode number from a TV release title.
func extractTVEpisode(title string) int {
	if m := reTVEpNum.FindStringSubmatch(title); len(m) > 2 {
		n, _ := strconv.Atoi(m[2])
		return n
	} else if m := reTVEpNxN.FindStringSubmatch(title); len(m) > 2 {
		n, _ := strconv.Atoi(m[2])
		return n
	} else if m := reTVRusEp.FindStringSubmatch(title); len(m) > 1 {
		n, _ := strconv.Atoi(m[1])
		return n
	}
	return 0
}

// resolveStreamSeeders returns titleSeeders if > 0, otherwise structSeeders if > 0, else 0.
func resolveStreamSeeders(titleSeeders, structSeeders int) int {
	if titleSeeders > 0 {
		return titleSeeders
	}
	if structSeeders > 0 {
		return structSeeders
	}
	return 0
}

// scoreMovieReleaseWithBreakdown calculates the quality score for a movie release and provides a breakdown.
func scoreMovieReleaseWithBreakdown(text string, seeders int, sizeGB float64, is4K bool, w config.MovieWeights, preferredLang *regexp.Regexp) (int, []ScoreBreakdownItem) {
	score := 0
	var breakdown []ScoreBreakdownItem

	add := func(name string, pts int) {
		if pts != 0 {
			breakdown = append(breakdown, ScoreBreakdownItem{Name: name, Points: pts})
		}
	}

	if is4K {
		score += w.Res4K
		add("Resolution 4K", w.Res4K)
	} else {
		score += w.Res1080p
		add("Resolution 1080p", w.Res1080p)
	}

	meta := library.ParseReleaseMeta(text)

	if meta.IsDV {
		score += w.DolbyVision
		add("Dolby Vision", w.DolbyVision)
	} else if meta.IsHDR {
		score += w.HDR
		add("HDR", w.HDR)
	}

	if meta.IsAtmos {
		score += w.Atmos
		add("Dolby Atmos", w.Atmos)
	} else if meta.Is51 {
		score += w.Audio51
		add("Surround 5.1", w.Audio51)
	} else if meta.IsStereo {
		score += w.StereoPenalty
		add("Stereo Penalty", w.StereoPenalty)
	}

	if meta.IsRemux {
		score += w.Remux
		add("Remux", w.Remux)
	}

	if preferredLang != nil && preferredLang.MatchString(text) {
		score += w.PreferredLanguage
		add("Preferred Language", w.PreferredLanguage)
	}

	if sizeGB == 0 && is4K {
		score += w.UnknownSize4KPenalty
		add("Unknown 4K Size Penalty", w.UnknownSize4KPenalty)
	}

	seederBonus := seeders
	if seederBonus > w.SeederCap {
		seederBonus = w.SeederCap
	}
	score += seederBonus
	if seederBonus > 0 {
		add(fmt.Sprintf("Seeders Bonus (capped at %d)", w.SeederCap), seederBonus)
	}

	return score, breakdown
}

// scoreMovieRelease is a wrapper over scoreMovieReleaseWithBreakdown returning only the score.
func scoreMovieRelease(text string, seeders int, sizeGB float64, is4K bool, w config.MovieWeights, preferredLang *regexp.Regexp) int {
	score, _ := scoreMovieReleaseWithBreakdown(text, seeders, sizeGB, is4K, w, preferredLang)
	return score
}

type movieClassifyParams struct {
	Weights            config.MovieWeights
	PreferredLang      *regexp.Regexp
	ExcludedLang       *regexp.Regexp
	IsTitleBlacklisted func(title string) bool
	IsHashBlacklisted  func(hash string) bool
	Scrape             map[string]swarmclient.ScrapeCounts
}

type movieClassifyResult struct {
	Stream       *MovieStream
	RejectReason string
	RejectDetail string
	Seeders      int
	SizeGB       float64
	Is4K         bool
	Breakdown    []ScoreBreakdownItem
}

// classifyMovieRelease classifies and evaluates a movie release stream.
func classifyMovieRelease(s prowlarr.Stream, p movieClassifyParams) movieClassifyResult {
	title := s.Title
	fullText := title + " " + s.Name

	meta := library.ParseReleaseMeta(fullText)
	seeders := resolveStreamSeeders(extractSeeders(title), s.Seeders)
	sizeGB := s.SizeGB
	is4K := meta.Is4K

	res := movieClassifyResult{
		Seeders: seeders,
		SizeGB:  sizeGB,
		Is4K:    is4K,
	}

	if reGarbage.MatchString(fullText) {
		res.RejectReason = "garbage"
		res.RejectDetail = "Matched garbage release tags (CAM, TS, Telesync, SCR, Sample, etc.)"
		return res
	}
	if p.ExcludedLang != nil && p.ExcludedLang.MatchString(title) {
		res.RejectReason = "excl_lang"
		res.RejectDetail = "Contains excluded foreign language flag or audio track"
		return res
	}
	if p.IsTitleBlacklisted != nil && p.IsTitleBlacklisted(title) {
		res.RejectReason = "blacklist_title"
		res.RejectDetail = "Title is present in the blacklist database"
		return res
	}
	if p.IsHashBlacklisted != nil && p.IsHashBlacklisted(s.InfoHash) {
		res.RejectReason = "blacklist_hash"
		res.RejectDetail = "Torrent infohash is blacklisted in database"
		return res
	}

	sc, hasScrape := p.Scrape[strings.ToLower(s.InfoHash)]
	if max(seeders, sc.Seeders) < p.Weights.MinSeeders {
		res.RejectReason = "low_seeders"
		res.RejectDetail = fmt.Sprintf("Seeders %d < minimum required %d", max(seeders, sc.Seeders), p.Weights.MinSeeders)
		return res
	}

	is1080p := meta.Is1080p
	if !is4K && !is1080p {
		res.RejectReason = "resolution_unknown"
		res.RejectDetail = "Not recognized as 4K (2160p) or 1080p (e.g. 720p/480p or unknown tag)"
		return res
	}

	if is4K {
		if sizeGB != 0 && (sizeGB < float64(p.Weights.Min4KGB) || sizeGB > float64(p.Weights.Max4KGB)) {
			res.RejectReason = "4k_size_oob"
			res.RejectDetail = fmt.Sprintf("4K size %.2f GB outside bounds [%d..%d GB]", sizeGB, p.Weights.Min4KGB, p.Weights.Max4KGB)
			return res
		}
	} else {
		if sizeGB == 0 || sizeGB < float64(p.Weights.Min1080pGB) || sizeGB > float64(p.Weights.Max1080pGB) {
			res.RejectReason = "1080p_size_oob"
			res.RejectDetail = fmt.Sprintf("1080p size %.2f GB outside bounds [%d..%d GB]", sizeGB, p.Weights.Min1080pGB, p.Weights.Max1080pGB)
			return res
		}
	}

	scoreSeeders := seeders
	if hasScrape {
		scoreSeeders = reconcileSeedersWithScrape(seeders, sc, p.Weights.MinSeeders)
	}
	score, breakdown := scoreMovieReleaseWithBreakdown(fullText, scoreSeeders, sizeGB, is4K, p.Weights, p.PreferredLang)
	if score <= 0 {
		res.RejectReason = "zero_score"
		res.RejectDetail = "Calculated quality score is <= 0"
		return res
	}

	res.Stream = &MovieStream{
		Title:          title,
		Hash:           strings.ToLower(s.InfoHash),
		Is4K:           is4K,
		QualityScore:   score,
		Seeders:        seeders,
		ScrapedSeeders: sc.Seeders,
		SizeGB:         sizeGB,
		DownloadURL:    s.DownloadURL,
	}
	res.Breakdown = breakdown
	return res
}

// isTVFullpack checks if the given release title indicates a full TV season pack.
func isTVFullpack(title string) bool {
	firstLine := strings.Split(title, "\n")[0]
	t := strings.ToLower(firstLine)

	if reTVRange.MatchString(t) {
		return true
	}
	if reTVRusEpRange.MatchString(t) {
		return true
	}
	if len(reTVMultiEp.FindAllString(t, -1)) >= 2 {
		return true
	}
	// Bracketed season: [S01], [S01-03], (S01)
	if reTVSeasonBracket.MatchString(t) && !reTVMultiEp.MatchString(t) && !reTVEpNxN.MatchString(t) && !reTVRusSingleEp.MatchString(t) {
		if !reTVSpecialTitle.MatchString(t) {
			return true
		}
	}
	// Season/pack word match: season, complete, full, pack, сезон, сезоны, полный
	if reTVFullpack.MatchString(t) {
		if reTVRusSingleEp.MatchString(t) || reTVEpNum.MatchString(t) || reTVEpNxN.MatchString(t) {
			return false
		}
		return true
	}
	// Dotted season: .S01.
	if reTVSeason.MatchString(t) && !reTVMultiEp.MatchString(t) && !reTVEpNxN.MatchString(t) {
		if !reTVSpecialTitle.MatchString(t) {
			return true
		}
	}
	// Season with parenthesis: " S01 ("
	if reTVSeasonP.MatchString(t) && !reTVMultiEp.MatchString(t) && !reTVEpNxN.MatchString(t) {
		if !reTVSpecialTitle.MatchString(t) {
			return true
		}
	}
	// Standalone season tag: " S01 "
	if reTVSeasonStandalone.MatchString(t) && !reTVMultiEp.MatchString(t) && !reTVEpNxN.MatchString(t) && !reTVRusSingleEp.MatchString(t) {
		if !reTVSpecialTitle.MatchString(t) {
			return true
		}
	}
	return false
}

// extractTVSeason extracts season number from a TV release title, defaulting to 1.
func extractTVSeason(title string) int {
	if m := reTVSeasonWord.FindStringSubmatch(title); len(m) > 1 {
		if n, err := strconv.Atoi(m[1]); err == nil && n > 0 {
			return n
		}
	}
	if m := reTVSeasonBeforeWord.FindStringSubmatch(title); len(m) > 1 {
		if n, err := strconv.Atoi(m[1]); err == nil && n > 0 {
			return n
		}
	}
	for _, re := range []*regexp.Regexp{reTVSeasonBracket, reTVSeasonStandalone, reTVSeasonN, reTVSeasonP, reTVSeason} {
		if m := re.FindStringSubmatch(title); len(m) > 1 {
			if n, err := strconv.Atoi(m[1]); err == nil && n > 0 {
				return n
			}
		}
	}
	return 1
}

// extractTVSeasonSpan extracts season span [start, end] from a TV release title if present.
func extractTVSeasonSpan(title string) *[2]int {
	firstLine := strings.ToLower(strings.Split(title, "\n")[0])

	for _, re := range []*regexp.Regexp{reTVSeasonR, reTVSeasonW, reTVSeasonWRev} {
		if m := re.FindStringSubmatch(firstLine); len(m) > 2 {
			a, _ := strconv.Atoi(m[1])
			b, _ := strconv.Atoi(m[2])
			if a > 0 && b > 0 {
				if a > b {
					a, b = b, a
				}
				return &[2]int{a, b}
			}
		}
	}

	if reTVCompleteS.MatchString(firstLine) {
		return &[2]int{1, 99}
	}

	return nil
}

// scoreTVQualityWithBreakdown computes quality score and breakdown for TV releases.
func scoreTVQualityWithBreakdown(text string, seeders int, w config.TVWeights, preferredLang *regexp.Regexp) (int, []ScoreBreakdownItem) {
	meta := library.ParseReleaseMeta(text)
	score := 0
	var breakdown []ScoreBreakdownItem

	add := func(name string, pts int) {
		if pts != 0 {
			breakdown = append(breakdown, ScoreBreakdownItem{Name: name, Points: pts})
		}
	}

	if meta.Is4K {
		score += w.Res4K
		add("Resolution 4K", w.Res4K)
	} else if meta.Is1080p {
		score += w.Res1080p
		add("Resolution 1080p", w.Res1080p)
	} else {
		return 0, nil
	}

	if meta.IsDV {
		score += w.DolbyVision
		add("Dolby Vision", w.DolbyVision)
	} else if meta.IsHDR {
		score += w.HDR
		add("HDR", w.HDR)
	}

	if meta.IsAtmos {
		score += w.Atmos
		add("Dolby Atmos", w.Atmos)
	} else if meta.Is51 {
		score += w.Audio51
		add("Surround 5.1", w.Audio51)
	}

	if preferredLang != nil && preferredLang.MatchString(text) {
		score += w.PreferredLanguage
		add("Preferred Language", w.PreferredLanguage)
	}

	if seeders >= 100 {
		score += w.SeederTier100
		add("Seeders 100+", w.SeederTier100)
	} else if seeders >= 50 {
		score += w.SeederTier50
		add("Seeders 50+", w.SeederTier50)
	} else if seeders >= 20 {
		score += w.SeederTier20
		add("Seeders 20+", w.SeederTier20)
	}

	return score, breakdown
}

// tvPackBonusWithBreakdown calculates bonus points for full and partial season packs.
func tvPackBonusWithBreakdown(isFullpack, isPartialPack bool, w config.TVWeights) (int, *ScoreBreakdownItem) {
	if !isFullpack || w.Fullpack <= 0 {
		return 0, nil
	}
	if isPartialPack {
		bonus := w.Fullpack / 2
		if bonus > 0 {
			return bonus, &ScoreBreakdownItem{Name: "Partial Pack Bonus", Points: bonus}
		}
		return 0, nil
	}
	return w.Fullpack, &ScoreBreakdownItem{Name: "Fullpack Bonus", Points: w.Fullpack}
}

type tvClassifyParams struct {
	Weights            config.TVWeights
	PreferredLang      *regexp.Regexp
	ExcludedLang       *regexp.Regexp
	IsTitleBlacklisted func(title string) bool
	IsHashBlacklisted  func(hash string) bool
	IsDeadPackHash     func(hash string) bool
	Scrape             map[string]swarmclient.ScrapeCounts
}

type tvClassifyResult struct {
	Stream       *TVStream
	RejectReason string
	RejectDetail string
	Seeders      int
	SeasonSpan   *[2]int
	Breakdown    []ScoreBreakdownItem
	Is4K         bool
}

// classifyTVRelease classifies and evaluates a TV release stream.
func classifyTVRelease(s prowlarr.Stream, p tvClassifyParams) tvClassifyResult {
	title := s.Title
	name := s.Name
	fullText := title + " " + name

	meta := library.ParseReleaseMeta(fullText)
	seeders := resolveStreamSeeders(extractSeeders(title), s.Seeders)
	is4K := meta.Is4K
	res := tvClassifyResult{
		Seeders: seeders,
		Is4K:    is4K,
	}

	if p.IsHashBlacklisted != nil && p.IsHashBlacklisted(s.InfoHash) {
		res.RejectReason = "blacklist_hash"
		res.RejectDetail = "Torrent infohash is blacklisted in database"
		return res
	}

	if p.IsDeadPackHash != nil && p.IsDeadPackHash(s.InfoHash) {
		res.RejectReason = "dead_pack_hash"
		res.RejectDetail = "Release was marked dead during this run"
		return res
	}

	if p.IsTitleBlacklisted != nil && p.IsTitleBlacklisted(title) {
		res.RejectReason = "blacklist_title"
		res.RejectDetail = "Title is present in blacklist"
		return res
	}

	minReq := p.Weights.MinSeeders4K
	if !is4K {
		minReq = p.Weights.MinSeeders
	}
	sc, hasScrape := p.Scrape[strings.ToLower(s.InfoHash)]
	scoreSeeders := seeders
	if hasScrape {
		scoreSeeders = reconcileSeedersWithScrape(seeders, sc, minReq)
	}

	qualityScore, breakdown := scoreTVQualityWithBreakdown(fullText, scoreSeeders, p.Weights, p.PreferredLang)
	if qualityScore == 0 {
		is1080p := meta.Is1080p
		if !is4K && !is1080p {
			res.RejectReason = "resolution_unknown"
			res.RejectDetail = "Not 4K or 1080p (e.g. 720p or lower)"
		} else {
			res.RejectReason = "zero_score"
			res.RejectDetail = "Calculated quality score is 0"
		}
		return res
	}

	if max(seeders, sc.Seeders) < minReq {
		res.RejectReason = "low_seeders"
		res.RejectDetail = fmt.Sprintf("Seeders %d < minimum required %d", max(seeders, sc.Seeders), minReq)
		return res
	}

	if p.ExcludedLang != nil && p.ExcludedLang.MatchString(title) {
		res.RejectReason = "excl_lang"
		res.RejectDetail = "Matched excluded language regex"
		return res
	}

	isFullpack := isTVFullpack(title)
	season := extractTVSeason(title)
	episodeNum := 0
	if !isFullpack {
		episodeNum = extractTVEpisode(title)
	}
	isPartialPack := false
	if isFullpack {
		isPartialPack = reTVRange.MatchString(strings.Split(title, "\n")[0]) && !strings.Contains(strings.ToLower(title), " of ")
	}

	packBonus, packItem := tvPackBonusWithBreakdown(isFullpack, isPartialPack, p.Weights)
	if packItem != nil {
		breakdown = append(breakdown, *packItem)
	}

	res.Stream = &TVStream{
		Title:          title,
		Hash:           strings.ToLower(s.InfoHash),
		IsFullpack:     isFullpack,
		IsPartialPack:  isPartialPack,
		QualityScore:   qualityScore,
		Season:         season,
		EpisodeNum:     episodeNum,
		Seeders:        seeders,
		ScrapedSeeders: sc.Seeders,
		SizeGB:         s.SizeGB,
		Priority:       qualityScore + packBonus,
		DownloadURL:    s.DownloadURL,
	}
	res.Breakdown = breakdown
	res.SeasonSpan = extractTVSeasonSpan(title)
	return res
}

// checkTVStreamRange checks if a TV stream fits the target season range and TMDB limits.
func checkTVStreamRange(st *TVStream, span *[2]int, startSeason, endSeason int, tmdbSeasonEps map[int]int) (rejectReason, rejectDetail string) {
	if st == nil {
		return "", ""
	}
	if st.Season < startSeason || st.Season > endSeason {
		return "season_out_of_range", fmt.Sprintf("Season %d not in requested range [%d..%d]", st.Season, startSeason, endSeason)
	}
	if !st.IsFullpack && st.EpisodeNum > 0 {
		if maxEp, ok := tmdbSeasonEps[st.Season]; ok && st.EpisodeNum > maxEp {
			return "episode_exceeds_tmdb", fmt.Sprintf("Episode %d exceeds TMDB canonical count (%d)", st.EpisodeNum, maxEp)
		}
	}
	if span != nil && span[0] < startSeason {
		return "span_out_of_range", fmt.Sprintf("Pack season span [%d..%d] starts before requested start season %d", span[0], span[1], startSeason)
	}
	return "", ""
}
