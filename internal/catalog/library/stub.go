package library

import (
	"encoding/json"
	"os"
	"regexp"
	"strconv"
	"strings"
)

var (
	reStubIndex = regexp.MustCompile(`index=(\d+)`)
	reStubIMDB  = regexp.MustCompile(`tt\d{7,10}`)
)

// StubInfo represents parsed metadata from a .mkv stub file.
type StubInfo struct {
	URL       string
	Hash      string
	FileIndex int
	Magnet    string
	IMDB      string
	Size      int64
}

// ReadStub reads a .mkv stub file (both JSON and legacy 4-line text format).
// Returns zero StubInfo and false if the file cannot be read, exceeds 10KB, or cannot be parsed.
func ReadStub(path string) (StubInfo, bool) {
	data, err := os.ReadFile(path)
	if err != nil || len(data) > 10240 {
		return StubInfo{}, false
	}
	content := strings.TrimSpace(string(data))
	if content == "" {
		return StubInfo{}, false
	}

	var out StubInfo
	if strings.HasPrefix(content, "{") {
		var obj struct {
			URL    string      `json:"url"`
			Size   interface{} `json:"size"`
			Magnet string      `json:"magnet"`
			IMDB   string      `json:"imdb"`
		}
		if err := json.Unmarshal(data, &obj); err != nil {
			return StubInfo{}, false
		}
		out.URL = strings.TrimSpace(obj.URL)
		out.Magnet = strings.TrimSpace(obj.Magnet)
		out.IMDB = strings.TrimSpace(obj.IMDB)
		switch v := obj.Size.(type) {
		case float64:
			out.Size = int64(v)
		case int64:
			out.Size = v
		case json.Number:
			n, _ := v.Int64()
			out.Size = n
		case string:
			out.Size, _ = strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		}
	} else {
		lines := strings.SplitN(content, "\n", 4)
		if len(lines) >= 1 {
			out.URL = strings.TrimSpace(lines[0])
		}
		if len(lines) >= 2 {
			out.Size, _ = strconv.ParseInt(strings.TrimSpace(lines[1]), 10, 64)
		}
		if len(lines) >= 3 {
			out.Magnet = strings.TrimSpace(lines[2])
		}
		if len(lines) >= 4 {
			out.IMDB = strings.TrimSpace(lines[3])
		}
		if out.IMDB == "" {
			if m := reStubIMDB.FindString(content); m != "" {
				out.IMDB = m
			}
		}
	}

	if out.URL == "" && out.Magnet == "" && out.IMDB == "" {
		return StubInfo{}, false
	}

	out.Hash = ExtractStreamHash40(out.URL)
	if m := reStubIndex.FindStringSubmatch(out.URL); len(m) > 1 {
		out.FileIndex, _ = strconv.Atoi(m[1])
	}
	return out, true
}

func readStub(path string) StubInfo {
	st, _ := ReadStub(path)
	return st
}
