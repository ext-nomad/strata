package engines

import (
	"context"
	"errors"
	"fmt"

	"strata/internal/catalog/library"
	"strata/internal/catalog/providers/tmdb"
	"strata/internal/metadb"
)

// ErrShowIdentityUnclear is returned when the id stored on the episodes and the one
// the name search resolves to disagree. Acting on either would mean re-searching one
// show while deciding the fate of another's files, so the caller must not act at all.
var ErrShowIdentityUnclear = errors.New("stored show id disagrees with the name search")

// resolveShow finds the TMDB show behind a set of episodes and makes sure their rows
// carry its IMDB id. Episodes registered before the id was stored have none, and the
// id is what lets a dead release be re-searched: TVExternalIDs needs the numeric TMDB
// id, so the name is the bridge back to it.
//
// Resolution is lazy on purpose: only the shows with something to decide pay for it,
// and the id is persisted so the next run does not ask again.
func (e *TVEngine) resolveShow(ctx context.Context, entries []metadb.EpisodeEntry) (tmdb.TVShow, string, error) {
	if len(entries) == 0 {
		return tmdb.TVShow{}, "", fmt.Errorf("no episodes to resolve")
	}

	stored := ""
	for _, ep := range entries {
		if ep.ShowIMDB != "" {
			stored = ep.ShowIMDB
			break
		}
	}

	// The first path that yields a name, not simply the first entry: the set has no
	// meaningful order, and one unusable path should not decide for the rest.
	name, year := "", ""
	for _, ep := range entries {
		if n, y := library.ShowQueryFromPath(ep.FilePath); n != "" {
			name, year = n, y
			break
		}
	}
	if name == "" {
		return tmdb.TVShow{}, stored, fmt.Errorf("cannot read a show name from %d episode path(s)", len(entries))
	}

	tmdbClient := e.getTMDB()
	if tmdbClient == nil {
		return tmdb.TVShow{}, stored, fmt.Errorf("tmdb client is not configured")
	}

	show, err := tmdbClient.SearchTVBest(ctx, name, year)
	if err != nil {
		return tmdb.TVShow{}, stored, fmt.Errorf("search %q: %w", name, err)
	}

	imdbID, err := tmdbClient.TVExternalIDs(ctx, show.ID)
	if err != nil || imdbID == "" {
		// The show was found but has no external id: usable for a re-search, not for
		// persisting an identity.
		return show, stored, nil
	}

	// A stored id that disagrees with the search is the search being wrong, not the
	// record: names are ambiguous, ids are not.
	if stored != "" && stored != imdbID {
		e.logger.Printf("[TVSync] %s resolves to %s but its episodes carry %s: identity unclear, not acting", name, imdbID, stored)
		// Written to the rows that still lack it, or the same search runs again next time.
		e.persistShowIMDB(entries, stored)
		// The show returned by the search belongs to the other id: handing it back with
		// the stored one would re-search one show to decide about another's files.
		return tmdb.TVShow{}, stored, ErrShowIdentityUnclear
	}

	e.persistShowIMDB(entries, imdbID)
	return show, imdbID, nil
}

// persistShowIMDB fills in the id for the episodes that lack it. Only that column is
// written: entries reach here as a snapshot taken when the run started, and the reaper
// reads it half an hour later, by which time the discovery loop may have replaced the
// episode. Writing whole rows from that snapshot put the old release back and left its
// replacement unregistered, for the orphan cleanup to delete on the next run.
func (e *TVEngine) persistShowIMDB(entries []metadb.EpisodeEntry, imdbID string) {
	db := e.getDB()
	if db == nil || imdbID == "" {
		return
	}
	for _, ep := range entries {
		if ep.ShowIMDB == imdbID {
			continue
		}
		if err := db.SetEpisodeShowIMDB(ep.EpisodeKey, imdbID); err != nil {
			// One row failing (a busy DB, say) must not cost the whole set: the
			// unwritten ones would send the search back to TMDB on the next run.
			e.logger.Printf("[TVSync] Warning: could not store the show id for %s: %v", ep.EpisodeKey, err)
			continue
		}
	}
}
