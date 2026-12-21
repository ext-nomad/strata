package engines

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

func TestParseExampleSeerr(t *testing.T) {
	// Find seerr_sample.json fixture relative to repository root
	fixturePath := filepath.Join("..", "..", "..", "..", "test", "fixtures", "seerr_sample.json")
	data, err := os.ReadFile(fixturePath)
	if err != nil {
		t.Skipf("seerr fixture not found: %v", err)
	}

	var page seerrResponse
	if err := json.Unmarshal(data, &page); err != nil {
		t.Fatalf("failed to unmarshal seerr fixture: %v", err)
	}

	if len(page.Results) != 6 {
		t.Fatalf("expected 6 results, got %d", len(page.Results))
	}

	var items []WatchlistItem
	for _, req := range page.Results {
		if req.Status == 3 || req.Media.Status == 5 {
			continue
		}

		mediaType := strings.ToLower(req.Type)
		if mediaType == "" {
			mediaType = strings.ToLower(req.Media.MediaType)
		}
		if mediaType == "show" || mediaType == "series" {
			mediaType = "tv"
		}
		if mediaType != "movie" && mediaType != "tv" {
			continue
		}

		var seasons []int
		if mediaType == "tv" {
			for _, s := range req.Seasons {
				if s.Status != 5 && s.SeasonNumber > 0 {
					seasons = append(seasons, s.SeasonNumber)
				}
			}
			if len(seasons) == 0 && len(req.Seasons) > 0 {
				for _, s := range req.Seasons {
					if s.SeasonNumber > 0 {
						seasons = append(seasons, s.SeasonNumber)
					}
				}
			}
			sort.Ints(seasons)
		}

		items = append(items, WatchlistItem{
			TMDBID:  req.Media.TMDBID,
			IMDBID:  strings.TrimSpace(req.Media.IMDBID),
			Type:    mediaType,
			Seasons: seasons,
		})
	}

	if len(items) != 6 {
		t.Fatalf("expected 6 items, got %d", len(items))
	}

	// First two should be TV shows
	if items[0].Type != "tv" || items[0].TMDBID != 247718 {
		t.Errorf("item 0 mismatch: %+v", items[0])
	}
	expectedSeasons0 := []int{1, 2}
	if !reflect.DeepEqual(items[0].Seasons, expectedSeasons0) {
		t.Errorf("item 0 seasons mismatch: got %v, want %v", items[0].Seasons, expectedSeasons0)
	}

	if items[1].Type != "tv" || items[1].TMDBID != 125988 {
		t.Errorf("item 1 mismatch: %+v", items[1])
	}
	expectedSeasons1 := []int{1, 2, 3, 4}
	if !reflect.DeepEqual(items[1].Seasons, expectedSeasons1) {
		t.Errorf("item 1 seasons mismatch: got %v, want %v", items[1].Seasons, expectedSeasons1)
	}

	// Remaining four should be movies
	for i := 2; i < 6; i++ {
		if items[i].Type != "movie" {
			t.Errorf("item %d expected movie, got %s", i, items[i].Type)
		}
		if items[i].TMDBID == 0 {
			t.Errorf("item %d expected TMDBID > 0", i)
		}
	}
}

func TestMergeWatchlistItems(t *testing.T) {
	// TV show with seasons 1 and 2
	show1 := WatchlistItem{
		TMDBID:  100,
		Title:   "Test Show",
		Type:    "tv",
		Seasons: []int{1, 2},
	}
	// Another request for same show with seasons 2 and 3
	show2 := WatchlistItem{
		TMDBID:  100,
		Type:    "tv",
		Seasons: []int{2, 3},
		IMDBID:  "tt9999999",
	}

	mergeWatchlistItems(&show1, &show2)

	if show1.IMDBID != "tt9999999" {
		t.Errorf("expected IMDBID to be merged, got %q", show1.IMDBID)
	}
	expectedSeasons := []int{1, 2, 3}
	if !reflect.DeepEqual(show1.Seasons, expectedSeasons) {
		t.Errorf("expected seasons %v, got %v", expectedSeasons, show1.Seasons)
	}

	// Merging with a request for all seasons (empty Seasons)
	showAll := WatchlistItem{
		TMDBID:  100,
		Type:    "tv",
		Seasons: nil,
	}
	mergeWatchlistItems(&show1, &showAll)
	if len(show1.Seasons) != 0 {
		t.Errorf("expected empty seasons when merged with all-seasons request, got %v", show1.Seasons)
	}
}

func TestItemKey(t *testing.T) {
	item1 := WatchlistItem{TMDBID: 123}
	if itemKey(&item1) != "tmdb:123" {
		t.Errorf("expected tmdb:123, got %s", itemKey(&item1))
	}

	item2 := WatchlistItem{IMDBID: "tt1234567"}
	if itemKey(&item2) != "imdb:tt1234567" {
		t.Errorf("expected imdb:tt1234567, got %s", itemKey(&item2))
	}

	item3 := WatchlistItem{Title: "Inception", Year: "2010"}
	if itemKey(&item3) != "title:inception:2010" {
		t.Errorf("expected title:inception:2010, got %s", itemKey(&item3))
	}
}
