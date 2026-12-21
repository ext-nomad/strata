package engines

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"golang.org/x/time/rate"

	"strata/internal/catalog/providers/prowlarr"
	"strata/internal/config"
	"strata/internal/services"
)

func sumBreakdown(items []ScoreBreakdownItem) int {
	total := 0
	for _, it := range items {
		total += it.Points
	}
	return total
}

func TestResolveStreamSeeders(t *testing.T) {
	tests := []struct {
		name          string
		titleSeeders  int
		structSeeders int
		want          int
	}{
		{
			name:          "title seeders win over struct seeders",
			titleSeeders:  15,
			structSeeders: 50,
			want:          15,
		},
		{
			name:          "zero title seeders falls back to struct seeders",
			titleSeeders:  0,
			structSeeders: 42,
			want:          42,
		},
		{
			name:          "both zero returns zero",
			titleSeeders:  0,
			structSeeders: 0,
			want:          0,
		},
		{
			name:          "negative title seeders falls back to struct seeders",
			titleSeeders:  -1,
			structSeeders: 20,
			want:          20,
		},
		{
			name:          "positive title seeders with zero struct seeders",
			titleSeeders:  30,
			structSeeders: 0,
			want:          30,
		},
		{
			name:          "both negative returns zero",
			titleSeeders:  -5,
			structSeeders: -10,
			want:          0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveStreamSeeders(tc.titleSeeders, tc.structSeeders)
			if got != tc.want {
				t.Errorf("resolveStreamSeeders(%d, %d) = %d, want %d", tc.titleSeeders, tc.structSeeders, got, tc.want)
			}
		})
	}
}

func TestClassifyMovieRelease_RejectReasonsAndPriority(t *testing.T) {
	weights := config.DefaultMovieWeights()
	exclLang := regexp.MustCompile(`(?i)\b(french|fr|german|de)\b`)
	isTitleBlacklisted := func(title string) bool {
		return strings.Contains(title, "BlacklistedTitle")
	}
	isHashBlacklisted := func(hash string) bool {
		return strings.EqualFold(hash, "badhash0000000000000000000000000000000000")
	}

	baseParams := movieClassifyParams{
		Weights:            weights,
		ExcludedLang:       exclLang,
		IsTitleBlacklisted: isTitleBlacklisted,
		IsHashBlacklisted:  isHashBlacklisted,
	}

	tests := []struct {
		name       string
		stream     prowlarr.Stream
		params     movieClassifyParams
		wantReason string
	}{
		{
			name: "1. garbage has top priority (CAM with 4K, 50 seeds, blacklisted title and hash)",
			stream: prowlarr.Stream{
				Title:    "BlacklistedTitle 2024 2160p CAMRip UHD 👤 50",
				InfoHash: "badhash0000000000000000000000000000000000",
				SizeGB:   25.0,
				Seeders:  50,
			},
			params:     baseParams,
			wantReason: "garbage",
		},
		{
			name: "2. excl_lang priority over blacklists (French title with blacklisted title and hash)",
			stream: prowlarr.Stream{
				Title:    "BlacklistedTitle 2024 1080p FRENCH BluRay 👤 50",
				InfoHash: "badhash0000000000000000000000000000000000",
				SizeGB:   10.0,
				Seeders:  50,
			},
			params:     baseParams,
			wantReason: "excl_lang",
		},
		{
			name: "3. blacklist_title priority over blacklist_hash",
			stream: prowlarr.Stream{
				Title:    "BlacklistedTitle 2024 1080p BluRay 👤 50",
				InfoHash: "badhash0000000000000000000000000000000000",
				SizeGB:   10.0,
				Seeders:  50,
			},
			params:     baseParams,
			wantReason: "blacklist_title",
		},
		{
			name: "4. blacklist_hash when title is clean",
			stream: prowlarr.Stream{
				Title:    "Clean Movie 2024 1080p BluRay 👤 50",
				InfoHash: "badhash0000000000000000000000000000000000",
				SizeGB:   10.0,
				Seeders:  50,
			},
			params:     baseParams,
			wantReason: "blacklist_hash",
		},
		{
			name: "5. low_seeders when seeders below MinSeeders (5 < 15)",
			stream: prowlarr.Stream{
				Title:    "Clean Movie 2024 1080p BluRay 👤 5",
				InfoHash: "goodhash1111111111111111111111111111111111",
				SizeGB:   10.0,
				Seeders:  0,
			},
			params:     baseParams,
			wantReason: "low_seeders",
		},
		{
			name: "6a. resolution_unknown for 720p release",
			stream: prowlarr.Stream{
				Title:    "Clean Movie 2024 720p BluRay 👤 30",
				InfoHash: "goodhash1111111111111111111111111111111111",
				SizeGB:   8.0,
				Seeders:  30,
			},
			params:     baseParams,
			wantReason: "resolution_unknown",
		},
		{
			name: "6b. resolution_unknown when no resolution tag present",
			stream: prowlarr.Stream{
				Title:    "Clean Movie 2024 BluRay x264 👤 30",
				InfoHash: "goodhash1111111111111111111111111111111111",
				SizeGB:   8.0,
				Seeders:  30,
			},
			params:     baseParams,
			wantReason: "resolution_unknown",
		},
		{
			name: "6c. resolution_unknown for 1080p and 720p simultaneously",
			stream: prowlarr.Stream{
				Title:    "Clean Movie 2024 1080p downscaled to 720p 👤 30",
				InfoHash: "goodhash1111111111111111111111111111111111",
				SizeGB:   8.0,
				Seeders:  30,
			},
			params:     baseParams,
			wantReason: "resolution_unknown",
		},
		{
			name: "7a. 4k_size_oob when 4K size below Min4KGB (5 < 10)",
			stream: prowlarr.Stream{
				Title:    "Clean Movie 2024 2160p UHD 👤 30",
				InfoHash: "goodhash1111111111111111111111111111111111",
				SizeGB:   5.0,
				Seeders:  30,
			},
			params:     baseParams,
			wantReason: "4k_size_oob",
		},
		{
			name: "7b. 4k_size_oob when 4K size above Max4KGB (50 > 40)",
			stream: prowlarr.Stream{
				Title:    "Clean Movie 2024 2160p UHD 👤 30",
				InfoHash: "goodhash1111111111111111111111111111111111",
				SizeGB:   50.0,
				Seeders:  30,
			},
			params:     baseParams,
			wantReason: "4k_size_oob",
		},
		{
			name: "8a. 1080p_size_oob when sizeGB == 0",
			stream: prowlarr.Stream{
				Title:    "Clean Movie 2024 1080p BluRay 👤 30",
				InfoHash: "goodhash1111111111111111111111111111111111",
				SizeGB:   0.0,
				Seeders:  30,
			},
			params:     baseParams,
			wantReason: "1080p_size_oob",
		},
		{
			name: "8b. 1080p_size_oob when size below Min1080pGB (2 < 4)",
			stream: prowlarr.Stream{
				Title:    "Clean Movie 2024 1080p BluRay 👤 30",
				InfoHash: "goodhash1111111111111111111111111111111111",
				SizeGB:   2.0,
				Seeders:  30,
			},
			params:     baseParams,
			wantReason: "1080p_size_oob",
		},
		{
			name: "8c. 1080p_size_oob when size above Max1080pGB (25 > 20)",
			stream: prowlarr.Stream{
				Title:    "Clean Movie 2024 1080p BluRay 👤 30",
				InfoHash: "goodhash1111111111111111111111111111111111",
				SizeGB:   25.0,
				Seeders:  30,
			},
			params:     baseParams,
			wantReason: "1080p_size_oob",
		},
		{
			name: "9. zero_score when penalties outweigh base points",
			stream: prowlarr.Stream{
				Title:    "Clean Movie 2024 1080p Stereo 👤 15",
				InfoHash: "goodhash1111111111111111111111111111111111",
				SizeGB:   10.0,
				Seeders:  15,
			},
			params: movieClassifyParams{
				Weights: config.MovieWeights{
					Res1080p:      50,
					StereoPenalty: -100,
					MinSeeders:    10,
					Min1080pGB:    1,
					Max1080pGB:    50,
					SeederCap:     0,
				},
			},
			wantReason: "zero_score",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res := classifyMovieRelease(tc.stream, tc.params)
			if res.Stream != nil {
				t.Fatalf("expected stream to be nil on rejection, got %+v", res.Stream)
			}
			if res.RejectReason != tc.wantReason {
				t.Errorf("RejectReason = %q, want %q", res.RejectReason, tc.wantReason)
			}
			if res.RejectDetail == "" {
				t.Errorf("expected non-empty RejectDetail for %q", tc.wantReason)
			}
		})
	}

	// Verify that struct seeders without 👤 tag in title saves release from false low_seeders
	t.Run("struct seeders without icon saves from false low_seeders", func(t *testing.T) {
		s := prowlarr.Stream{
			Title:    "Clean Movie 2024 1080p BluRay",
			InfoHash: "goodhash1111111111111111111111111111111111",
			SizeGB:   10.0,
			Seeders:  20,
		}
		res := classifyMovieRelease(s, baseParams)
		if res.Stream == nil {
			t.Fatalf("expected stream to pass when struct seeders >= MinSeeders, got reject: %s (%s)", res.RejectReason, res.RejectDetail)
		}
		if res.Seeders != 20 {
			t.Errorf("expected Seeders=20, got %d", res.Seeders)
		}
	})

	// Verify 4K size == 0 is allowed with UnknownSize4KPenalty
	t.Run("4k size 0 allowed with penalty", func(t *testing.T) {
		s := prowlarr.Stream{
			Title:    "Clean Movie 2024 2160p UHD 👤 20",
			InfoHash: "goodhash1111111111111111111111111111111111",
			SizeGB:   0.0,
			Seeders:  20,
		}
		res := classifyMovieRelease(s, baseParams)
		if res.Stream == nil {
			t.Fatalf("expected 4K with sizeGB == 0 to pass, got reject: %s (%s)", res.RejectReason, res.RejectDetail)
		}
		if !res.Is4K {
			t.Errorf("expected Is4K to be true")
		}
		var hasPenalty bool
		for _, it := range res.Breakdown {
			if it.Name == "Unknown 4K Size Penalty" && it.Points == weights.UnknownSize4KPenalty {
				hasPenalty = true
				break
			}
		}
		if !hasPenalty {
			t.Errorf("expected breakdown to contain Unknown 4K Size Penalty (%d)", weights.UnknownSize4KPenalty)
		}
	})
}

func TestScoreMovieReleaseWithBreakdown_Invariant(t *testing.T) {
	weights := config.DefaultMovieWeights()
	preferredLang := regexp.MustCompile(`(?i)\bita\b`)

	tests := []struct {
		name          string
		text          string
		seeders       int
		sizeGB        float64
		is4K          bool
		w             config.MovieWeights
		preferredLang *regexp.Regexp
		verifyItems   func(t *testing.T, breakdown []ScoreBreakdownItem)
	}{
		{
			name:          "4K + DV + Atmos + Remux + PreferredLang + seeders > SeederCap",
			text:          "Movie 2024 2160p DV Atmos Remux ITA",
			seeders:       100, // SeederCap is 50
			sizeGB:        30.0,
			is4K:          true,
			w:             weights,
			preferredLang: preferredLang,
			verifyItems: func(t *testing.T, breakdown []ScoreBreakdownItem) {
				foundSeederCap := false
				for _, it := range breakdown {
					if it.Name == "Seeders Bonus (capped at 50)" && it.Points == 50 {
						foundSeederCap = true
					}
				}
				if !foundSeederCap {
					t.Errorf("expected seeder bonus capped at 50 in breakdown")
				}
			},
		},
		{
			name:          "4K + HDR + 5.1 + sizeGB == 0 (UnknownSize4KPenalty)",
			text:          "Movie 2024 2160p HDR 5.1",
			seeders:       10,
			sizeGB:        0.0,
			is4K:          true,
			w:             weights,
			preferredLang: nil,
			verifyItems: func(t *testing.T, breakdown []ScoreBreakdownItem) {
				foundPenalty := false
				for _, it := range breakdown {
					if it.Name == "Unknown 4K Size Penalty" && it.Points == weights.UnknownSize4KPenalty {
						foundPenalty = true
					}
				}
				if !foundPenalty {
					t.Errorf("expected Unknown 4K Size Penalty in breakdown")
				}
			},
		},
		{
			name:          "1080p + Stereo (StereoPenalty) + small seeders",
			text:          "Movie 2024 1080p Stereo",
			seeders:       3,
			sizeGB:        10.0,
			is4K:          false,
			w:             weights,
			preferredLang: nil,
			verifyItems: func(t *testing.T, breakdown []ScoreBreakdownItem) {
				foundStereo := false
				for _, it := range breakdown {
					if it.Name == "Stereo Penalty" && it.Points == weights.StereoPenalty {
						foundStereo = true
					}
				}
				if !foundStereo {
					t.Errorf("expected Stereo Penalty in breakdown")
				}
			},
		},
		{
			name:          "1080p + Remux + Atmos + PreferredLang + high seeders",
			text:          "Movie 2024 1080p Remux Atmos ITA",
			seeders:       40,
			sizeGB:        15.0,
			is4K:          false,
			w:             weights,
			preferredLang: preferredLang,
			verifyItems: func(t *testing.T, breakdown []ScoreBreakdownItem) {
				var count int
				for _, it := range breakdown {
					if it.Name == "Resolution 1080p" || it.Name == "Remux" || it.Name == "Dolby Atmos" || it.Name == "Preferred Language" {
						count++
					}
				}
				if count != 4 {
					t.Errorf("expected 4 matched features, found %d", count)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			score, breakdown := scoreMovieReleaseWithBreakdown(tc.text, tc.seeders, tc.sizeGB, tc.is4K, tc.w, tc.preferredLang)
			singleScore := scoreMovieRelease(tc.text, tc.seeders, tc.sizeGB, tc.is4K, tc.w, tc.preferredLang)

			if singleScore != score {
				t.Fatalf("scoreMovieRelease (%d) != scoreMovieReleaseWithBreakdown (%d)", singleScore, score)
			}

			sum := sumBreakdown(breakdown)
			if sum != score {
				t.Fatalf("invariant broken: sum(Breakdown) = %d != score = %d", sum, score)
			}

			if tc.verifyItems != nil {
				tc.verifyItems(t, breakdown)
			}
		})
	}
}

func TestClassifyTVRelease_AndBreakdownInvariant(t *testing.T) {
	weights := config.DefaultTVWeights()
	exclLang := regexp.MustCompile(`(?i)\b(french|fr|german|de)\b`)
	prefLang := regexp.MustCompile(`(?i)\bita\b`)

	isTitleBlacklisted := func(title string) bool {
		return strings.Contains(title, "BlacklistedShow")
	}
	isHashBlacklisted := func(hash string) bool {
		return strings.EqualFold(hash, "badhash0000000000000000000000000000000000")
	}
	isDeadPackHash := func(hash string) bool {
		return strings.EqualFold(hash, "deadhash000000000000000000000000000000000")
	}

	baseParams := tvClassifyParams{
		Weights:            weights,
		PreferredLang:      prefLang,
		ExcludedLang:       exclLang,
		IsTitleBlacklisted: isTitleBlacklisted,
		IsHashBlacklisted:  isHashBlacklisted,
		IsDeadPackHash:     isDeadPackHash,
	}

	t.Run("Rejections", func(t *testing.T) {
		tests := []struct {
			name       string
			stream     prowlarr.Stream
			params     tvClassifyParams
			wantReason string
		}{
			{
				name: "blacklist_hash rejection",
				stream: prowlarr.Stream{
					Title:    "Show.S01E01.1080p.BluRay 👤 20",
					InfoHash: "badhash0000000000000000000000000000000000",
					Seeders:  20,
				},
				params:     baseParams,
				wantReason: "blacklist_hash",
			},
			{
				name: "dead_pack_hash rejection",
				stream: prowlarr.Stream{
					Title:    "Show.S01.1080p.BluRay 👤 20",
					InfoHash: "deadhash000000000000000000000000000000000",
					Seeders:  20,
				},
				params:     baseParams,
				wantReason: "dead_pack_hash",
			},
			{
				name: "blacklist_title rejection",
				stream: prowlarr.Stream{
					Title:    "BlacklistedShow.S01E01.1080p.BluRay 👤 20",
					InfoHash: "clean00000000000000000000000000000000000",
					Seeders:  20,
				},
				params:     baseParams,
				wantReason: "blacklist_title",
			},
			{
				name: "resolution_unknown rejection for 720p",
				stream: prowlarr.Stream{
					Title:    "Show.S01E01.720p.HDTV 👤 20",
					InfoHash: "clean00000000000000000000000000000000000",
					Seeders:  20,
				},
				params:     baseParams,
				wantReason: "resolution_unknown",
			},
			{
				name: "zero_score rejection for 1080p when qualityScore is 0",
				stream: prowlarr.Stream{
					Title:    "Show.S01E01.1080p 👤 10",
					InfoHash: "clean00000000000000000000000000000000000",
					Seeders:  10,
				},
				params: tvClassifyParams{
					Weights: config.TVWeights{
						Res1080p:      0,
						SeederTier20:  0,
						SeederTier50:  0,
						SeederTier100: 0,
					},
				},
				wantReason: "zero_score",
			},
			{
				name: "low_seeders rejection for 1080p (seeders < MinSeeders)",
				stream: prowlarr.Stream{
					Title:    "Show.S01E01.1080p.WEB-DL 👤 3",
					InfoHash: "clean00000000000000000000000000000000000",
					Seeders:  3,
				},
				params: tvClassifyParams{
					Weights: config.TVWeights{
						Res1080p:   200,
						MinSeeders: 10,
					},
				},
				wantReason: "low_seeders",
			},
			{
				name: "low_seeders rejection for 4K (seeders < MinSeeders4K)",
				stream: prowlarr.Stream{
					Title:    "Show.S01E01.2160p.UHD 👤 4",
					InfoHash: "clean00000000000000000000000000000000000",
					Seeders:  4,
				},
				params: tvClassifyParams{
					Weights: config.TVWeights{
						Res4K:        1000,
						MinSeeders:   2,
						MinSeeders4K: 10,
					},
				},
				wantReason: "low_seeders",
			},
			{
				name: "excl_lang rejection",
				stream: prowlarr.Stream{
					Title:    "Show.S01E01.1080p.FRENCH.WEB-DL 👤 20",
					InfoHash: "clean00000000000000000000000000000000000",
					Seeders:  20,
				},
				params:     baseParams,
				wantReason: "excl_lang",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				res := classifyTVRelease(tc.stream, tc.params)
				if res.Stream != nil {
					t.Fatalf("expected stream to be nil on rejection, got %+v", res.Stream)
				}
				if res.RejectReason != tc.wantReason {
					t.Errorf("RejectReason = %q, want %q", res.RejectReason, tc.wantReason)
				}
				if res.RejectDetail == "" {
					t.Errorf("expected non-empty RejectDetail for %q", tc.wantReason)
				}
			})
		}
	})

	t.Run("Accepted releases and breakdown invariant", func(t *testing.T) {
		tests := []struct {
			name        string
			stream      prowlarr.Stream
			wantFull    bool
			wantPartial bool
			wantSeason  int
			wantEp      int
			wantIs4K    bool
			verifyBonus func(t *testing.T, res tvClassifyResult)
		}{
			{
				name: "Single episode 1080p + HDR + 5.1 with struct seeders fallback without icon",
				stream: prowlarr.Stream{
					Title:    "Show.S01E05.1080p.WEB-DL.HDR.DDP5.1.x265",
					InfoHash: "clean00000000000000000000000000000000001",
					Seeders:  25, // Fallback struct seeders
					SizeGB:   2.5,
				},
				wantFull:    false,
				wantPartial: false,
				wantSeason:  1,
				wantEp:      5,
				wantIs4K:    false,
				verifyBonus: func(t *testing.T, res tvClassifyResult) {
					if res.Stream.Priority != res.Stream.QualityScore {
						t.Errorf("single episode Priority (%d) should equal QualityScore (%d)", res.Stream.Priority, res.Stream.QualityScore)
					}
				},
			},
			{
				name: "Accepted full season pack",
				stream: prowlarr.Stream{
					Title:    "Show.S01.1080p.BluRay.x264.Atmos 👤 55",
					InfoHash: "clean00000000000000000000000000000000002",
					Seeders:  55,
					SizeGB:   20.0,
				},
				wantFull:    true,
				wantPartial: false,
				wantSeason:  1,
				wantEp:      0,
				wantIs4K:    false,
				verifyBonus: func(t *testing.T, res tvClassifyResult) {
					expectedPriority := res.Stream.QualityScore + weights.Fullpack
					if res.Stream.Priority != expectedPriority {
						t.Errorf("Priority = %d, want QualityScore + Fullpack = %d", res.Stream.Priority, expectedPriority)
					}
					var foundBonus bool
					for _, it := range res.Breakdown {
						if it.Name == "Fullpack Bonus" && it.Points == weights.Fullpack {
							foundBonus = true
							break
						}
					}
					if !foundBonus {
						t.Errorf("expected 'Fullpack Bonus' (%d) in breakdown", weights.Fullpack)
					}
				},
			},
			{
				name: "Accepted partial pack S01E01-E04",
				stream: prowlarr.Stream{
					Title:    "Show.S01E01-E04.1080p.WEB-DL 👤 25",
					InfoHash: "clean00000000000000000000000000000000003",
					Seeders:  25,
					SizeGB:   8.0,
				},
				wantFull:    true,
				wantPartial: true,
				wantSeason:  1,
				wantEp:      0,
				wantIs4K:    false,
				verifyBonus: func(t *testing.T, res tvClassifyResult) {
					expectedBonus := weights.Fullpack / 2
					expectedPriority := res.Stream.QualityScore + expectedBonus
					if res.Stream.Priority != expectedPriority {
						t.Errorf("Priority = %d, want QualityScore + Fullpack/2 = %d", res.Stream.Priority, expectedPriority)
					}
					var foundBonus bool
					for _, it := range res.Breakdown {
						if it.Name == "Partial Pack Bonus" && it.Points == expectedBonus {
							foundBonus = true
							break
						}
					}
					if !foundBonus {
						t.Errorf("expected 'Partial Pack Bonus' (%d) in breakdown", expectedBonus)
					}
				},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				res := classifyTVRelease(tc.stream, baseParams)
				if res.Stream == nil {
					t.Fatalf("expected stream to pass, got reject %s (%s)", res.RejectReason, res.RejectDetail)
				}
				if res.Is4K != tc.wantIs4K {
					t.Errorf("Is4K = %v, want %v", res.Is4K, tc.wantIs4K)
				}
				if res.Stream.IsFullpack != tc.wantFull {
					t.Errorf("IsFullpack = %v, want %v", res.Stream.IsFullpack, tc.wantFull)
				}
				if res.Stream.IsPartialPack != tc.wantPartial {
					t.Errorf("IsPartialPack = %v, want %v", res.Stream.IsPartialPack, tc.wantPartial)
				}
				if res.Stream.Season != tc.wantSeason {
					t.Errorf("Season = %d, want %d", res.Stream.Season, tc.wantSeason)
				}
				if res.Stream.EpisodeNum != tc.wantEp {
					t.Errorf("EpisodeNum = %d, want %d", res.Stream.EpisodeNum, tc.wantEp)
				}

				// Strict Invariant: sum(Breakdown) == Stream.Priority
				sum := sumBreakdown(res.Breakdown)
				if sum != res.Stream.Priority {
					t.Fatalf("invariant broken: sum(Breakdown) = %d != Priority = %d", sum, res.Stream.Priority)
				}

				if tc.verifyBonus != nil {
					tc.verifyBonus(t, res)
				}
			})
		}
	})
}

func TestCheckTVStreamRange(t *testing.T) {
	tmdbSeasonEps := map[int]int{
		1: 10,
		2: 8,
		3: 12,
	}

	tests := []struct {
		name         string
		stream       *TVStream
		span         *[2]int
		startSeason  int
		endSeason    int
		tmdbEps      map[int]int
		wantReason   string
		expectDetail bool
	}{
		{
			name:        "nil stream returns empty",
			stream:      nil,
			startSeason: 1,
			endSeason:   3,
			tmdbEps:     tmdbSeasonEps,
			wantReason:  "",
		},
		{
			name: "season_out_of_range when below startSeason",
			stream: &TVStream{
				Season:     1,
				EpisodeNum: 1,
			},
			startSeason:  2,
			endSeason:    4,
			tmdbEps:      tmdbSeasonEps,
			wantReason:   "season_out_of_range",
			expectDetail: true,
		},
		{
			name: "season_out_of_range when above endSeason",
			stream: &TVStream{
				Season:     5,
				EpisodeNum: 1,
			},
			startSeason:  1,
			endSeason:    3,
			tmdbEps:      tmdbSeasonEps,
			wantReason:   "season_out_of_range",
			expectDetail: true,
		},
		{
			name: "episode_exceeds_tmdb for single episode > canonical count",
			stream: &TVStream{
				Season:     1,
				EpisodeNum: 15,
				IsFullpack: false,
			},
			startSeason:  1,
			endSeason:    3,
			tmdbEps:      tmdbSeasonEps,
			wantReason:   "episode_exceeds_tmdb",
			expectDetail: true,
		},
		{
			name: "fullpack is not rejected by episode_exceeds_tmdb",
			stream: &TVStream{
				Season:     1,
				EpisodeNum: 15,
				IsFullpack: true,
			},
			startSeason: 1,
			endSeason:   3,
			tmdbEps:     tmdbSeasonEps,
			wantReason:  "",
		},
		{
			name: "span_out_of_range when span starts before startSeason",
			stream: &TVStream{
				Season:     2,
				IsFullpack: true,
			},
			span:         &[2]int{1, 3},
			startSeason:  2,
			endSeason:    4,
			tmdbEps:      tmdbSeasonEps,
			wantReason:   "span_out_of_range",
			expectDetail: true,
		},
		{
			name: "valid single episode stream in range",
			stream: &TVStream{
				Season:     2,
				EpisodeNum: 5,
				IsFullpack: false,
			},
			startSeason: 1,
			endSeason:   3,
			tmdbEps:     tmdbSeasonEps,
			wantReason:  "",
		},
		{
			name: "valid fullpack with span in range",
			stream: &TVStream{
				Season:     2,
				IsFullpack: true,
			},
			span:        &[2]int{2, 3},
			startSeason: 2,
			endSeason:   3,
			tmdbEps:     tmdbSeasonEps,
			wantReason:  "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			reason, detail := checkTVStreamRange(tc.stream, tc.span, tc.startSeason, tc.endSeason, tc.tmdbEps)
			if reason != tc.wantReason {
				t.Errorf("checkTVStreamRange reason = %q, want %q", reason, tc.wantReason)
			}
			if tc.expectDetail && detail == "" {
				t.Errorf("expected non-empty detail for %q", tc.wantReason)
			}
		})
	}
}

func TestInspectorWorkerParity(t *testing.T) {
	cfg := config.Config{
		Language: config.LanguageConfig{
			PreferredTerms: []string{"ita", "italian"},
			PreferredFlags: []string{"IT"},
			ExcludedFlags:  []string{"ES", "FR", "DE"},
		},
		Storage: config.StorageConfig{
			PhysicalSourcePath: t.TempDir(),
		},
	}
	defM := config.DefaultMovieWeights()
	defT := config.DefaultTVWeights()
	cfg.QualityScoringConfig.Movies = &defM
	cfg.QualityScoringConfig.TV = &defT

	svc := services.NewContainer(&cfg, nil, nil)
	insp := NewInspector(&cfg, svc)

	t.Run("Movie stream parity", func(t *testing.T) {
		movieStreams := []prowlarr.Stream{
			{
				Title:    "Good.Movie.2024.1080p.BluRay",
				Seeders:  20, // Struct seeders fallback without icon
				SizeGB:   10.0,
				InfoHash: "hashm01",
			},
			{
				Title:    "Good.Movie.2024.2160p.DV.Atmos.Remux 👤 50",
				Seeders:  50,
				SizeGB:   25.0,
				InfoHash: "hashm02",
			},
			{
				Title:    "Good.Movie.2024.1080p.FRENCH.BluRay 👤 20",
				Seeders:  20,
				SizeGB:   10.0,
				InfoHash: "hashm03",
			},
			{
				Title:    "Good.Movie.2024.1080p 👤 2", // Low seeders
				Seeders:  2,
				SizeGB:   10.0,
				InfoHash: "hashm04",
			},
			{
				Title:    "Good.Movie.2024.CAMRip 👤 30", // Garbage
				Seeders:  30,
				SizeGB:   2.0,
				InfoHash: "hashm05",
			},
			{
				Title:    "Good.Movie.2024.2160p 👤 25", // Size OOB below 10GB
				Seeders:  25,
				SizeGB:   4.0,
				InfoHash: "hashm06",
			},
		}

		for _, s := range movieStreams {
			item := insp.inspectMovieStream(s)
			workerStream, rejectReason := insp.movieWorker.classifyMovieStream(s)

			workerPassed := workerStream != nil
			if item.Passed != workerPassed {
				t.Fatalf("[%s] inspectMovieStream.Passed (%v) != worker.Passed (%v)", s.Title, item.Passed, workerPassed)
			}

			if item.Passed {
				if item.Score != workerStream.QualityScore {
					t.Errorf("[%s] item.Score (%d) != workerStream.QualityScore (%d)", s.Title, item.Score, workerStream.QualityScore)
				}
				sum := sumBreakdown(item.Breakdown)
				if sum != item.Score {
					t.Errorf("[%s] sum(Breakdown) = %d != item.Score = %d", s.Title, sum, item.Score)
				}
			} else {
				if item.RejectReason != rejectReason {
					t.Errorf("[%s] item.RejectReason (%s) != worker rejectReason (%s)", s.Title, item.RejectReason, rejectReason)
				}
			}
		}
	})

	t.Run("TV stream parity", func(t *testing.T) {
		tvStreams := []prowlarr.Stream{
			{
				Title:    "Show.S01E03.1080p.WEB-DL",
				Seeders:  20, // Struct seeders fallback without icon
				SizeGB:   2.0,
				InfoHash: "hashtv01",
			},
			{
				Title:    "Show.S01.1080p.BluRay 👤 25", // Fullpack
				Seeders:  25,
				SizeGB:   20.0,
				InfoHash: "hashtv02",
			},
			{
				Title:    "Show.S01E01-E04.1080p.WEB-DL 👤 25", // Partial pack
				Seeders:  25,
				SizeGB:   8.0,
				InfoHash: "hashtv03",
			},
			{
				Title:    "Show.S01E01.1080p.FRENCH.WEB-DL 👤 25", // Excluded language
				Seeders:  25,
				SizeGB:   2.0,
				InfoHash: "hashtv04",
			},
			{
				Title:    "Show.S05E01.1080p.WEB-DL 👤 25", // Season out of range
				Seeders:  25,
				SizeGB:   2.0,
				InfoHash: "hashtv05",
			},
			{
				Title:    "Show.S01E25.1080p.WEB-DL 👤 25", // Episode exceeds TMDB
				Seeders:  25,
				SizeGB:   2.0,
				InfoHash: "hashtv06",
			},
			{
				Title:    "Show.S01E01.1080p 👤 2", // Low seeders
				Seeders:  2,
				SizeGB:   2.0,
				InfoHash: "hashtv07",
			},
		}

		startSeason := 1
		endSeason := 3
		tmdbSeasonEps := map[int]int{
			1: 10,
			2: 10,
			3: 10,
		}

		for _, s := range tvStreams {
			item := insp.inspectTVStream(s, startSeason, endSeason, tmdbSeasonEps)
			workerFiltered := insp.tvWorker.classifyAndFilter([]prowlarr.Stream{s}, startSeason, endSeason, tmdbSeasonEps)

			workerPassed := len(workerFiltered) > 0
			if item.Passed != workerPassed {
				t.Fatalf("[%s] inspectTVStream.Passed (%v) != workerPassed (%v)", s.Title, item.Passed, workerPassed)
			}

			if item.Passed {
				expectedStream := workerFiltered[0]
				if item.Score != expectedStream.Priority {
					t.Errorf("[%s] item.Score (%d) != workerStream.Priority (%d)", s.Title, item.Score, expectedStream.Priority)
				}
				sum := sumBreakdown(item.Breakdown)
				if sum != item.Score {
					t.Errorf("[%s] sum(Breakdown) = %d != item.Score = %d", s.Title, sum, item.Score)
				}
			} else {
				// If rejected due to checkTVStreamRange, breakdown must be cleared
				if item.RejectReason == "season_out_of_range" || item.RejectReason == "episode_exceeds_tmdb" || item.RejectReason == "span_out_of_range" {
					if len(item.Breakdown) != 0 {
						t.Errorf("[%s] expected len(item.Breakdown) == 0 on range reject, got %d", s.Title, len(item.Breakdown))
					}
				}
			}
		}
	})
}

func TestInspector_InspectMovie_Offline(t *testing.T) {
	ctx := context.Background()

	prowlarrServer := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", "application/json")
		results := []prowlarr.ProwlarrResult{
			{
				Title:    "Test Movie 2024 2160p UHD HDR Atmos Remux 👤 50",
				InfoHash: "aaaa1111aaaa1111aaaa1111aaaa1111aaaa1111",
				Size:     26843545600, // 25 GB
				Seeders:  50,
				Indexer:  "Rutracker",
			},
			{
				Title:    "Test Movie 2024 1080p BluRay x264 👤 20",
				InfoHash: "bbbb2222bbbb2222bbbb2222bbbb2222bbbb2222",
				Size:     8589934592, // 8 GB
				Seeders:  20,
				Indexer:  "Rutracker",
			},
			{
				Title:    "Test Movie 2024 CAMRip x264 👤 40",
				InfoHash: "cccc3333cccc3333cccc3333cccc3333cccc3333",
				Size:     1073741824, // 1 GB
				Seeders:  40,
				Indexer:  "Rutracker",
			},
		}
		_ = json.NewEncoder(rw).Encode(results)
	}))
	defer prowlarrServer.Close()

	torrentioServer := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", "application/json")
		stremioResp := `{
			"streams": [
				{
					"name": "Torrentio\n1080p",
					"title": "Test.Movie.2024.1080p.WEBDL\n👤 30\n💾 6.0 GB",
					"infoHash": "dddd4444dddd4444dddd4444dddd4444dddd4444"
				}
			]
		}`
		_, _ = rw.Write([]byte(stremioResp))
	}))
	defer torrentioServer.Close()

	cfg := config.Config{
		Storage: config.StorageConfig{
			PhysicalSourcePath: t.TempDir(),
		},
		Prowlarr: prowlarr.ConfigProwlarr{
			Enabled: true,
			URL:     prowlarrServer.URL,
			APIKey:  "test-key",
		},
		Torrentio: config.TorrentioConfig{
			Enabled: true,
			URL:     torrentioServer.URL,
		},
	}
	defM := config.DefaultMovieWeights()
	defT := config.DefaultTVWeights()
	cfg.QualityScoringConfig.Movies = &defM
	cfg.QualityScoringConfig.TV = &defT

	svc := services.NewContainer(&cfg, nil, nil)
	if svc.GetTorrentio() != nil {
		svc.GetTorrentio().SetLimiter(rate.NewLimiter(rate.Inf, 100))
	}

	insp := NewInspector(&cfg, svc)

	res, err := insp.InspectMovie(ctx, "tt1234567", "Test Movie", 2024)
	if err != nil {
		t.Fatalf("InspectMovie failed: %v", err)
	}
	if res == nil {
		t.Fatalf("expected non-nil MovieInspectResult")
	}

	// 4 streams total: 3 from Prowlarr + 1 from Torrentio
	if res.TotalStreams != 4 {
		t.Errorf("TotalStreams = %d, want 4", res.TotalStreams)
	}
	// PassedCount: 4K prowlarr + 1080p prowlarr + 1080p torrentio = 3
	if res.PassedCount != 3 {
		t.Errorf("PassedCount = %d, want 3", res.PassedCount)
	}
	// RejectCounts: CAMRip -> garbage
	if res.RejectCounts["garbage"] != 1 {
		t.Errorf("RejectCounts['garbage'] = %d, want 1", res.RejectCounts["garbage"])
	}

	// Winner must be selected
	if res.Winner == nil {
		t.Fatalf("expected non-nil Winner")
	}
	// Winner must be the 4K release
	if !res.Winner.Is4K {
		t.Errorf("expected Winner to be 4K release, got %s", res.Winner.Title)
	}
	if !strings.Contains(res.Winner.Title, "2160p") {
		t.Errorf("expected Winner title to contain 2160p, got %s", res.Winner.Title)
	}

	// Winner invariant
	sum := sumBreakdown(res.Winner.Breakdown)
	if sum != res.Winner.Score {
		t.Errorf("Winner sum(Breakdown) = %d != Winner.Score = %d", sum, res.Winner.Score)
	}
}
