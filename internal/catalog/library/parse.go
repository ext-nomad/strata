package library

import (
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

var (
	re4K       = regexp.MustCompile(`(?i)2160p|(?:^|[^A-Za-z0-9])(?:4k|uhd)(?:$|[^A-Za-z0-9])`)
	re1080p    = regexp.MustCompile(`(?i)1080p|1080i|fhd`)
	re720p     = regexp.MustCompile(`(?i)720p|720i`)
	reHDR      = regexp.MustCompile(`(?i)(?:^|[^A-Za-z0-9])hdr(?:$|[^A-Za-z0-9])|hdr10\+?`)
	reDV       = regexp.MustCompile(`(?i)(?:^|[^A-Za-z0-9])dv(?:$|[^A-Za-z0-9])|dovi|dolby.?vision`)
	reAtmos    = regexp.MustCompile(`(?i)atmos`)
	re51Strict = regexp.MustCompile(`(?i)5\.1|dd5|ddp5|dts|truehd`)
	re51Codec  = regexp.MustCompile(`(?i)ddp|dd\+|eac3|ac3`)
	reStereo   = regexp.MustCompile(`(?i)stereo|aac|mp3|2\.0`)
	reRemux    = regexp.MustCompile(`(?i)remux(?:$|[^A-Za-z0-9])`)

	reStreamHash40 = regexp.MustCompile(`(?i)link=([a-f0-9]{40})`)
	reStubHash8    = regexp.MustCompile(`(?i)_([a-f0-9]{8})(?:\.mkv)?$`)

	// reQualityMarker: where a stub filename stops being the title and starts being
	// release metadata.
	reQualityMarker = regexp.MustCompile(`(?i)^(2160p|1080p|720p|480p|4k|uhd|hdr|dv|atmos|remux|bluray|web|webrip|web-dl|hevc|x264|x265|multi|ita|eng)$`)

	// reShowFolderYear splits "A_Good_Girls_Guide_to_Murder (2024)" into name and year.
	reShowFolderYear = regexp.MustCompile(`^(.*?)\s*\((\d{4})\)$`)

	// reSeasonDir matches the season directory the TV sync writes, e.g. "Season.01".
	reSeasonDir = regexp.MustCompile(`(?i)^season[._ ]?\d{1,3}$`)

	reEpisodeStubFile = regexp.MustCompile(`(?i)(.+)_S(\d+)E(\d+)_([a-f0-9]{8})\.mkv$`)
)

// ReleaseMeta contains parsed release quality and audio metadata.
type ReleaseMeta struct {
	Is4K     bool
	Is1080p  bool
	IsHDR    bool
	IsDV     bool
	IsAtmos  bool
	Is51     bool
	IsStereo bool
	IsRemux  bool
}

// ParseReleaseMeta extracts quality and audio metadata from a release title.
func ParseReleaseMeta(title string) ReleaseMeta {
	return ReleaseMeta{
		Is4K:     re4K.MatchString(title),
		Is1080p:  re1080p.MatchString(title) && !re720p.MatchString(title),
		IsHDR:    reHDR.MatchString(title),
		IsDV:     reDV.MatchString(title),
		IsAtmos:  reAtmos.MatchString(title),
		Is51:     re51Strict.MatchString(title) || (re51Codec.MatchString(title) && !reStereo.MatchString(title)),
		IsStereo: reStereo.MatchString(title),
		IsRemux:  reRemux.MatchString(title),
	}
}

// ExtractStubHash8 extracts an 8-character hex hash from a stub filename.
// Supports both movie stubs and TV episode stubs, with or without file extension.
func ExtractStubHash8(name string) string {
	m := reStubHash8.FindStringSubmatch(name)
	if len(m) >= 2 {
		return strings.ToLower(m[1])
	}
	return ""
}

// StripStubHash8 strips trailing _<hash8> (8 hex characters) from a filename or title.
func StripStubHash8(name string) string {
	if loc := reStubHash8.FindStringSubmatchIndex(name); loc != nil && loc[1] == loc[3] {
		return name[:loc[0]]
	}
	return name
}

// ExtractStreamHash40 extracts the 40-character infohash from a stream URL (link=<hash40>).
func ExtractStreamHash40(rawURL string) string {
	m := reStreamHash40.FindStringSubmatch(rawURL)
	if len(m) >= 2 {
		return strings.ToLower(m[1])
	}
	return ""
}

// StripNonAlnum removes all characters from s except lowercase ASCII letters and digits [a-z0-9].
func StripNonAlnum(s string) string {
	return reNonWord.ReplaceAllString(strings.ToLower(s), "")
}

// TitleFromFilename extracts a clean display title from an MKV filename.
// e.g. "Your_Friends_Neighbors_S01E09_17361ba1.mkv" → "Your Friends Neighbors S01E09"
func TitleFromFilename(filename string) string {
	s := strings.TrimSuffix(filename, filepath.Ext(filename))
	s = StripStubHash8(s)
	s = strings.ReplaceAll(s, "_", " ")
	s = strings.ReplaceAll(s, ".", " ")
	return strings.TrimSpace(s)
}

// TitleFromStubName recovers a searchable title and year from a stub filename.
func TitleFromStubName(name string) (string, int) {
	base := strings.TrimSuffix(name, filepath.Ext(name))
	base = StripStubHash8(base)
	sep := func(r rune) bool { return r == '_' || r == '.' || r == ' ' }
	parts := strings.FieldsFunc(base, sep)
	var words []string
	for _, p := range parts {
		if reQualityMarker.MatchString(p) {
			break
		}
		words = append(words, p)
	}
	year := 0
	for i := len(words) - 1; i > 0; i-- {
		if n, err := strconv.Atoi(words[i]); err == nil && n >= 1900 && n <= 2100 {
			year = n
			words = words[:i]
			break
		}
	}
	return strings.Join(words, " "), year
}

// ShowQueryFromPath recovers a searchable show name and year from an episode path.
func ShowQueryFromPath(episodePath string) (name, year string) {
	// <tv>/<Show Folder>/Season.NN/<episode>.mkv
	seasonDir := filepath.Dir(episodePath)
	if !reSeasonDir.MatchString(filepath.Base(seasonDir)) {
		return "", ""
	}
	folder := filepath.Base(filepath.Dir(seasonDir))
	if folder == "." || folder == string(filepath.Separator) || folder == "" {
		return "", ""
	}
	yearStr := ""
	if m := reShowFolderYear.FindStringSubmatch(folder); len(m) == 3 {
		folder, yearStr = m[1], m[2]
	}
	return strings.TrimSpace(strings.ReplaceAll(folder, "_", " ")), yearStr
}

// ShowNameFromEpisodePath is ShowQueryFromPath without the year, for callers that
// only need the readable name.
func ShowNameFromEpisodePath(episodePath string) string {
	name, _ := ShowQueryFromPath(episodePath)
	return name
}

// ParseEpisodeStubName parses an episode stub filename into show name, season, episode, and hash8.
func ParseEpisodeStubName(filename string) (show string, season, episode int, hash8 string, ok bool) {
	m := reEpisodeStubFile.FindStringSubmatch(filename)
	if len(m) < 5 {
		return "", 0, 0, "", false
	}
	s, err1 := strconv.Atoi(m[2])
	e, err2 := strconv.Atoi(m[3])
	if err1 != nil || err2 != nil {
		return "", 0, 0, "", false
	}
	return m[1], s, e, strings.ToLower(m[4]), true
}
