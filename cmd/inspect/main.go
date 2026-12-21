package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"strata/internal/catalog/syncer/engines"
	"strata/internal/config"
	"strata/pkg/logging"
)

const (
	colorReset  = "\033[0m"
	colorRed    = "\033[31m"
	colorGreen  = "\033[32m"
	colorYellow = "\033[33m"
	colorBlue   = "\033[34m"
	colorPurple = "\033[35m"
	colorCyan   = "\033[36m"
	colorGray   = "\033[90m"
	colorBold   = "\033[1m"
)

func main() {
	var (
		cfgPath     = flag.String("config", "config.json", "path to config.json")
		title       = flag.String("title", "", "movie or show title to inspect")
		year        = flag.Int("year", 0, "release year")
		imdbID      = flag.String("imdb", "", "IMDb ID (e.g. tt15239678)")
		tmdbID      = flag.Int("tmdb", 0, "TMDB ID")
		mediaType   = flag.String("type", "", "media type: 'movie' or 'tv' (defaults to movie or auto-detected)")
		seasonsFlag = flag.String("seasons", "", "comma-separated seasons for TV (e.g. '1,2')")
		seerrMode   = flag.Bool("seerr", false, "inspect pending requests from Seerr")
		requestID   = flag.Int("request-id", 0, "specific Seerr request ID to inspect")
		allSeerr    = flag.Bool("all", false, "inspect all Seerr requests sequentially")
		showRejects = flag.Bool("show-rejects", true, "show rejected releases and reasons")
		jsonOutput  = flag.Bool("json", false, "output results as JSON")
	)
	flag.Parse()

	logging.InitStandardLogger("Inspect")

	if _, err := os.Stat(*cfgPath); os.IsNotExist(err) {
		fmt.Fprintf(os.Stderr, "Config file not found at %s. Please specify -config.\n", *cfgPath)
		os.Exit(1)
	}

	cfg := config.LoadConfig(*cfgPath)
	insp := engines.NewInspector(&cfg, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if *seerrMode {
		handleSeerrMode(ctx, insp, *requestID, *allSeerr, *showRejects, *jsonOutput)
		return
	}

	if *title == "" && *imdbID == "" && *tmdbID == 0 {
		printUsage()
		os.Exit(1)
	}

	resolvedType := strings.ToLower(strings.TrimSpace(*mediaType))
	if resolvedType == "" {
		resolvedType = "movie"
	}

	if resolvedType == "tv" || resolvedType == "show" || resolvedType == "series" {
		var seasons []int
		if *seasonsFlag != "" {
			for _, part := range strings.Split(*seasonsFlag, ",") {
				if s, err := strconv.Atoi(strings.TrimSpace(part)); err == nil && s > 0 {
					seasons = append(seasons, s)
				}
			}
		}
		if len(seasons) == 0 {
			seasons = []int{1}
		}

		res, err := insp.InspectTV(ctx, *imdbID, *title, *tmdbID, seasons...)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%sError inspecting TV show:%s %v\n", colorRed, colorReset, err)
			os.Exit(1)
		}

		if *jsonOutput {
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			_ = enc.Encode(res)
			return
		}

		printTVReport(res, *showRejects)
		return
	}

	// Movie Inspection
	res, err := insp.InspectMovie(ctx, *imdbID, *title, *year)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%sError inspecting movie:%s %v\n", colorRed, colorReset, err)
		os.Exit(1)
	}

	if *jsonOutput {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(res)
		return
	}

	printMovieReport(res, *showRejects)
}

func handleSeerrMode(ctx context.Context, insp *engines.Inspector, requestID int, all bool, showRejects, jsonOut bool) {
	fmt.Printf("%s[Seerr]%s Querying unavailable requests from Seerr...\n", colorCyan, colorReset)
	requests, err := insp.FetchSeerrRequests(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%sError querying Seerr:%s %v\n", colorRed, colorReset, err)
		os.Exit(1)
	}

	if len(requests) == 0 {
		fmt.Printf("%sNo unavailable requests pending in Seerr.%s\n", colorGreen, colorReset)
		return
	}

	fmt.Printf("%sFound %d unavailable request(s) in Seerr:%s\n", colorBold, len(requests), colorReset)
	for i, r := range requests {
		seasonInfo := ""
		if len(r.Seasons) > 0 {
			seasonInfo = fmt.Sprintf(" (Seasons: %v)", r.Seasons)
		}
		fmt.Printf(" [%d] ID=%d Type=%-5s TMDB=%-7d IMDb=%-10s %s (%s)%s\n",
			i+1, r.ID, r.Type, r.TMDBID, r.IMDBID, r.Title, r.Year, seasonInfo)
	}
	fmt.Println()

	if requestID > 0 {
		for _, r := range requests {
			if r.ID == requestID {
				inspectSeerrRequest(ctx, insp, r, showRejects, jsonOut)
				return
			}
		}
		fmt.Fprintf(os.Stderr, "Request ID %d not found in unavailable list.\n", requestID)
		return
	}

	if all {
		for _, r := range requests {
			inspectSeerrRequest(ctx, insp, r, showRejects, jsonOut)
			fmt.Println(strings.Repeat("=", 80))
		}
		return
	}

	// Default: inspect the first request
	fmt.Printf("%sInspecting first request (ID=%d). Use -request-id=<ID> or -all to inspect others.%s\n\n",
		colorYellow, requests[0].ID, colorReset)
	inspectSeerrRequest(ctx, insp, requests[0], showRejects, jsonOut)
}

func inspectSeerrRequest(ctx context.Context, insp *engines.Inspector, r engines.SeerrRequestInspect, showRejects, jsonOut bool) {
	if r.Type == "tv" {
		seasons := r.Seasons
		if len(seasons) == 0 {
			seasons = []int{1}
		}
		res, err := insp.InspectTV(ctx, r.IMDBID, r.Title, r.TMDBID, seasons...)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%sFailed to inspect TV show %s:%s %v\n", colorRed, r.Title, colorReset, err)
			return
		}
		if jsonOut {
			_ = json.NewEncoder(os.Stdout).Encode(res)
		} else {
			printTVReport(res, showRejects)
		}
	} else {
		yr, _ := strconv.Atoi(r.Year)
		res, err := insp.InspectMovie(ctx, r.IMDBID, r.Title, yr)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%sFailed to inspect movie %s:%s %v\n", colorRed, r.Title, colorReset, err)
			return
		}
		if jsonOut {
			_ = json.NewEncoder(os.Stdout).Encode(res)
		} else {
			printMovieReport(res, showRejects)
		}
	}
}

func printMovieReport(r *engines.MovieInspectResult, showRejects bool) {
	fmt.Printf("%s================================================================================%s\n", colorCyan, colorReset)
	fmt.Printf("%sMOVIE INSPECTION:%s %s%s%s", colorBold, colorReset, colorBold, r.Title, colorReset)
	if r.Year > 0 {
		fmt.Printf(" (%d)", r.Year)
	}
	if r.IMDBID != "" {
		fmt.Printf(" [%s]", r.IMDBID)
	}
	fmt.Println()
	fmt.Printf("Total Raw Releases: %s%d%s | Passed: %s%d%s | Rejected: %s%d%s\n",
		colorBold, r.TotalStreams, colorReset,
		colorGreen, r.PassedCount, colorReset,
		colorRed, r.TotalStreams-r.PassedCount, colorReset)

	if len(r.RejectCounts) > 0 {
		fmt.Printf("Rejection Reasons Breakdown: ")
		var parts []string
		for reason, cnt := range r.RejectCounts {
			parts = append(parts, fmt.Sprintf("%s%s%s: %d", colorYellow, reason, colorReset, cnt))
		}
		fmt.Println(strings.Join(parts, ", "))
	}
	fmt.Printf("%s================================================================================%s\n\n", colorCyan, colorReset)

	// WINNER
	if r.Winner != nil {
		fmt.Printf("%sWINNER (TOP SCORE):%s\n", colorGreen, colorReset)
		printStreamCard(r.Winner, true)
		fmt.Println()
	} else {
		fmt.Printf("%sNO CANDIDATE PASSED FILTERS! Title would be marked as no_valid_stream.%s\n\n", colorRed, colorReset)
	}

	// PASSED CANDIDATES
	if r.PassedCount > 0 {
		fmt.Printf("%s--- PASSED CANDIDATES (%d releases, sorted by score) ---%s\n", colorGreen, r.PassedCount, colorReset)
		rank := 1
		for _, s := range r.Streams {
			if s.Passed {
				fmt.Printf("#%d ", rank)
				printStreamCard(&s, false)
				rank++
			}
		}
		fmt.Println()
	}

	// REJECTED RELEASES
	if showRejects && (r.TotalStreams-r.PassedCount) > 0 {
		fmt.Printf("%s--- REJECTED RELEASES (%d releases) ---%s\n", colorRed, r.TotalStreams-r.PassedCount, colorReset)
		for _, s := range r.Streams {
			if !s.Passed {
				printRejectedCard(&s)
			}
		}
		fmt.Println()
	}
}

func printTVReport(r *engines.TVInspectResult, showRejects bool) {
	fmt.Printf("%s================================================================================%s\n", colorCyan, colorReset)
	fmt.Printf("%sTV SHOW INSPECTION:%s %s%s%s", colorBold, colorReset, colorBold, r.Title, colorReset)
	if r.IMDBID != "" {
		fmt.Printf(" [%s]", r.IMDBID)
	}
	if r.TMDBID > 0 {
		fmt.Printf(" (TMDB: %d)", r.TMDBID)
	}
	fmt.Println()
	fmt.Printf("Total Raw Releases: %s%d%s | Passed: %s%d%s | Rejected: %s%d%s\n",
		colorBold, r.TotalStreams, colorReset,
		colorGreen, r.PassedCount, colorReset,
		colorRed, r.TotalStreams-r.PassedCount, colorReset)

	if len(r.RejectCounts) > 0 {
		fmt.Printf("Rejection Reasons Breakdown: ")
		var parts []string
		for reason, cnt := range r.RejectCounts {
			parts = append(parts, fmt.Sprintf("%s%s%s: %d", colorYellow, reason, colorReset, cnt))
		}
		fmt.Println(strings.Join(parts, ", "))
	}
	fmt.Printf("%s================================================================================%s\n\n", colorCyan, colorReset)

	// PASSED CANDIDATES
	if r.PassedCount > 0 {
		fmt.Printf("%s--- PASSED CANDIDATES (%d releases, sorted by score) ---%s\n", colorGreen, r.PassedCount, colorReset)
		rank := 1
		for _, s := range r.Streams {
			if s.Passed {
				fmt.Printf("#%d ", rank)
				printStreamCard(&s, false)
				rank++
			}
		}
		fmt.Println()
	} else {
		fmt.Printf("%sNO CANDIDATE PASSED FILTERS!%s\n\n", colorRed, colorReset)
	}

	// REJECTED RELEASES
	if showRejects && (r.TotalStreams-r.PassedCount) > 0 {
		fmt.Printf("%s--- REJECTED RELEASES (%d releases) ---%s\n", colorRed, r.TotalStreams-r.PassedCount, colorReset)
		for _, s := range r.Streams {
			if !s.Passed {
				printRejectedCard(&s)
			}
		}
		fmt.Println()
	}
}

func printStreamCard(s *engines.StreamInspection, highlight bool) {
	tag := "1080p"
	if s.Is4K {
		tag = "4K"
	}
	extra := ""
	if s.IsFullpack {
		extra = " [Fullpack]"
	} else if s.Season > 0 && s.Episode > 0 {
		extra = fmt.Sprintf(" [S%02dE%02d]", s.Season, s.Episode)
	}

	indexer := s.Source
	if s.Indexer != "" {
		indexer = fmt.Sprintf("%s (%s)", s.Source, s.Indexer)
	}

	titlePrefix := ""
	if highlight {
		titlePrefix = colorBold
	}

	fmt.Printf("%s%s%s\n", titlePrefix, cleanTitleDisplay(s.Title), colorReset)
	fmt.Printf("   %sScore: %s%d%s | %s%s%s%s | Size: %.2f GB | Seeds: %d | Source: %s\n",
		colorBold, colorGreen, s.Score, colorReset,
		colorPurple, tag, extra, colorReset,
		s.SizeGB, s.Seeders, indexer)

	if len(s.Breakdown) > 0 {
		var bParts []string
		for _, b := range s.Breakdown {
			sign := "+"
			if b.Points < 0 {
				sign = ""
			}
			bParts = append(bParts, fmt.Sprintf("%s: %s%s%d%s", b.Name, colorCyan, sign, b.Points, colorReset))
		}
		fmt.Printf("   %s└─ Score Breakdown: %s\n", colorGray, strings.Join(bParts, " | "))
	}
}

func printRejectedCard(s *engines.StreamInspection) {
	indexer := s.Source
	if s.Indexer != "" {
		indexer = fmt.Sprintf("%s (%s)", s.Source, s.Indexer)
	}

	fmt.Printf("%s[REJECT]%s %s\n", colorRed, colorReset, cleanTitleDisplay(s.Title))
	fmt.Printf("   %sReason:%s %s%s%s", colorGray, colorReset, colorYellow, s.RejectReason, colorReset)
	if s.RejectDetail != "" {
		fmt.Printf(" (%s)", s.RejectDetail)
	}
	fmt.Printf(" | Size: %.2f GB | Seeds: %d | Source: %s\n", s.SizeGB, s.Seeders, indexer)
}

func cleanTitleDisplay(raw string) string {
	lines := strings.Split(raw, "\n")
	return strings.TrimSpace(lines[0])
}

func printUsage() {
	fmt.Println("Usage of inspect:")
	fmt.Println("  go run ./cmd/inspect -title <Title> [-year <YYYY>] [-config config.json]")
	fmt.Println("  go run ./cmd/inspect -imdb <IMDbID>")
	fmt.Println("  go run ./cmd/inspect -title <Show> -type tv [-seasons 1,2]")
	fmt.Println("  go run ./cmd/inspect -seerr [-all | -request-id <ID>]")
	fmt.Println()
	fmt.Println("Flags:")
	flag.PrintDefaults()
}
