package library

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"strata/internal/metadb"
)

// Add registers the torrent with the swarm engine, waits for its file list, and writes the stub
// files the FUSE layer serves. On any failure after the torrent was added it is removed
// again, so a failed call leaves nothing hydrated.
func (m *Manager) Add(ctx context.Context, req AddRequest) (*AddResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, errf(http.StatusRequestTimeout, "request cancelled: %v", err)
	}
	// Registered first so it runs after the unlocks below: dropping a torrent takes its
	// own hash lock, and nesting that inside the one this add holds is how two adds
	// replacing each other's episodes would deadlock. Every drop is reference-checked -
	// an earlier add of the same hash may still have stubs streaming from it.
	dropped := map[string]bool{}
	defer func() {
		// The engine keys torrents by hex; a base32 request spelling would match nothing.
		for h := range dropped {
			m.dropTorrentIfUnused(ctx, canonicalHashKey(h))
		}
	}()

	kind, hash, err := m.validate(&req)
	if err != nil {
		return nil, err
	}

	// Two clients asking for the same release at once would otherwise both pay the
	// metadata wait and write two stubs; the second one waits here and finds the
	// title already present.
	unlock := m.lockHash(hash)
	defer unlock()

	// Two releases of the same episode carry different hashes, so the lock above does
	// not cover them: they would both write and race on the registry key. A pack takes
	// the show exclusively, because it writes episodes for seasons it discovers in the
	// file names and the requested season does not bound them; a single episode only
	// shares the show and locks its own key, so filing a season episode by episode
	// still runs in parallel.
	if kind == "tv" {
		show := "show:" + EpisodeKey(req.Title, 0, 0)
		if req.Episode > 0 {
			defer m.showLocks.RLock(show)()
			defer m.hashLocks.Lock("ep:" + EpisodeKey(req.Title, req.Season, req.Episode))()
		} else {
			defer m.showLocks.Lock(show)()
		}
	}

	// The stub already on disk is the cheap answer: it saves the metadata wait, and
	// re-adding would duplicate the title under a second name. For TV only an exact
	// episode counts, because one multi-season pack is a single hash behind several
	// seasons: matching by hash alone would report season 2 as already filed.
	if existing, err := m.alreadyPresent(kind, hash, req); err != nil {
		return nil, err
	} else if len(existing) > 0 {
		return &AddResponse{Hash: hash, Title: req.Title, Type: kind, Files: existing, AlreadyPresent: true}, nil
	}

	file, err := releaseFile(req.TorrentFile, hash)
	if err != nil {
		return nil, err
	}
	magnet := req.Magnet
	if magnet == "" {
		magnet = BuildMagnet(hash, req.Title, MergeTrackers(DefaultTrackers(), file.Trackers))
	}

	requestedHash := hash
	m.uploadReleaseFile(ctx, file, req.Title)
	addedHash, err := m.cfg.SwarmClient.AddTorrent(ctx, magnet, req.Title)
	if err != nil || addedHash == "" {
		// An interrupted request may still have been taken, and the engine saves it;
		// dropTorrentIfUnused spares a torrent another stub already uses.
		dropped[requestedHash] = true
		return nil, errf(http.StatusBadGateway, "swarm engine rejected the torrent: %v", err)
	}
	// The filename builders slice the hash, so a malformed answer must stop here.
	hash = strings.ToLower(strings.TrimSpace(addedHash))
	if !reInfoHash.MatchString(hash) {
		// The torrent is hydrated under the hash we asked for; drop it rather than
		// leaving it running with no stub pointing at it.
		dropped[requestedHash] = true
		return nil, errf(http.StatusBadGateway, "swarm engine returned a malformed info hash %q", addedHash)
	}
	// A base32 magnet comes back in hex: everything from here on is keyed on the
	// spelling the engine reported, so the lock has to cover it too, or a cleanup
	// elsewhere sees the hash free and removes the torrent from under this add.
	if hash != requestedHash {
		defer m.lockHash(hash)()
	}

	wait := req.MetadataWait
	if wait <= 0 {
		wait = defaultMetadataWait
	} else if wait > maxMetadataWait {
		wait = maxMetadataWait
	}

	info, err := m.cfg.SwarmClient.GetTorrentInfo(ctx, hash, wait)
	if err != nil || info == nil {
		dropped[hash] = true
		return nil, errf(http.StatusGatewayTimeout, "no metadata after %ds: %v", wait, err)
	}

	if req.AcceptFiles != nil {
		paths := make([]string, 0, len(info.FileStats))
		for _, f := range info.FileStats {
			paths = append(paths, f.Path)
		}
		if err := req.AcceptFiles(paths); err != nil {
			dropped[hash] = true
			return nil, &Error{Status: http.StatusUnprocessableEntity, Message: err.Error(), Err: err}
		}
	}

	var files []AddedFile
	if kind == "tv" {
		files, err = m.addEpisodes(ctx, req, hash, magnet, info, dropped)
	} else {
		files, err = m.addMovie(req, hash, magnet, info)
	}
	if err != nil {
		dropped[hash] = true
		return nil, err
	}

	m.scheduleRefresh(m.section(kind))
	m.cfg.Logger.Printf("[LibraryAPI] Added %s %q (%s): %d file(s)", kind, req.Title, hash[:8], len(files))
	return &AddResponse{Hash: hash, Title: req.Title, Type: kind, Files: files}, nil
}

// alreadyPresent reports the stubs this request would create that are already on disk.
// A TV pack is never short-circuited: which episodes it holds is only known once the
// file list arrives.
func (m *Manager) alreadyPresent(kind, hash string, req AddRequest) ([]AddedFile, error) {
	if kind != "tv" {
		return m.findByHash(kind, hash)
	}
	if req.Episode <= 0 {
		return nil, nil
	}
	path := filepath.Join(m.cfg.TVDir, ShowFolderName(req.Title, req.FirstAirDate),
		fmt.Sprintf("Season.%02d", req.Season),
		EpisodeFilename(req.Title, req.Season, req.Episode, hash[:8]))
	if _, err := os.Stat(path); err != nil {
		return nil, nil
	}
	st := readStub(path)
	return []AddedFile{{
		Path: path, FusePath: m.fusePath(path), Size: st.Size, FileIndex: st.FileIndex,
		Season: req.Season, Episode: req.Episode,
	}}, nil
}

// validate normalises the request and returns the content kind and the info hash.
func (m *Manager) validate(req *AddRequest) (string, string, error) {
	kind := strings.ToLower(strings.TrimSpace(req.Type))
	switch kind {
	case "", "movie", "movies", "film":
		kind = "movie"
	case "tv", "show", "series", "episode":
		kind = "tv"
	default:
		return "", "", errf(http.StatusBadRequest, "unknown type %q: use movie or tv", req.Type)
	}

	req.Title = strings.TrimSpace(req.Title)
	if req.Title == "" {
		return "", "", errf(http.StatusBadRequest, "title is required")
	}
	if req.ReleaseTitle == "" {
		req.ReleaseTitle = req.Title
	}
	if req.ReleaseDate == "" && req.Year > 0 {
		req.ReleaseDate = fmt.Sprintf("%d", req.Year)
	}

	hash := strings.ToLower(strings.TrimSpace(req.Hash))
	if req.Magnet != "" {
		if h := HashFromMagnet(req.Magnet); h != "" {
			hash = h
		} else if hash == "" {
			return "", "", errf(http.StatusBadRequest, "magnet carries no info hash")
		}
	}
	if hash == "" {
		return "", "", errf(http.StatusBadRequest, "hash or magnet is required")
	}
	if !reInfoHash.MatchString(hash) {
		return "", "", errf(http.StatusBadRequest, "malformed info hash %q", hash)
	}

	if kind == "tv" {
		if req.Episode <= 0 && req.FileIndex > 0 {
			return "", "", errf(http.StatusBadRequest,
				"file_index needs an episode: a season pack files every file it can name")
		}
		if req.Season <= 0 {
			return "", "", errf(http.StatusBadRequest, "season is required for tv")
		}
		if m.cfg.Registry == nil {
			return "", "", errf(http.StatusServiceUnavailable,
				"the episode registry is unavailable: a tv stub added now would be deleted by the next sync")
		}
		if m.cfg.TVDir == "" {
			return "", "", errf(http.StatusServiceUnavailable, "no tv directory configured")
		}
	} else if m.cfg.MoviesDir == "" {
		return "", "", errf(http.StatusServiceUnavailable, "no movies directory configured")
	}
	return kind, hash, nil
}

func (m *Manager) addMovie(req AddRequest, hash, magnet string, info *TorrentStats) ([]AddedFile, error) {
	file, err := m.pickFile(req.FileIndex, info.FileStats)
	if err != nil {
		return nil, err
	}

	is4K := ParseReleaseMeta(req.ReleaseTitle).Is4K
	if req.Is4K != nil {
		is4K = *req.Is4K
	}

	name := BuildMovieFilename(MovieName{
		Title: req.Title, ReleaseDate: req.ReleaseDate, ReleaseTitle: req.ReleaseTitle,
		Is4K: is4K, Hash: hash,
	})
	path := filepath.Join(m.cfg.MoviesDir, name)
	if err := WriteStub(path, m.streamURL(hash, file.ID), file.Length, magnet, req.IMDB); err != nil {
		return nil, errf(http.StatusInternalServerError, "cannot write %s: %v", name, err)
	}
	return []AddedFile{{
		Path: path, FusePath: m.fusePath(path), Size: file.Length, FileIndex: file.ID,
	}}, nil
}

// pickFile returns the requested file, or the largest video file when no index is given.
func (m *Manager) pickFile(index int, files []FileStat) (*FileStat, error) {
	if index > 0 {
		for i := range files {
			if files[i].ID == index {
				if !IsVideoFile(files[i].Path) {
					return nil, errf(http.StatusBadRequest, "file %d (%s) is not a video file", index, files[i].Path)
				}
				return &files[i], nil
			}
		}
		return nil, errf(http.StatusBadRequest, "the torrent has no file %d", index)
	}

	best := LargestVideoFile(files, 0)
	if best == nil {
		return nil, errf(http.StatusUnprocessableEntity, "the torrent holds no video file")
	}
	return best, nil
}

func (m *Manager) addEpisodes(ctx context.Context, req AddRequest, hash, magnet string, info *TorrentStats, dropped map[string]bool) ([]AddedFile, error) {
	type episodeFile struct {
		file    FileStat
		season  int
		episode int
	}
	var wanted []episodeFile

	if req.Episode > 0 {
		file, err := m.pickFileForEpisode(req, info.FileStats)
		if err != nil {
			return nil, err
		}
		wanted = append(wanted, episodeFile{*file, req.Season, req.Episode})
	} else {
		for _, f := range info.FileStats {
			if !IsVideoFile(f.Path) {
				continue
			}
			season, episode := ParseSeasonEpisode(filepath.Base(f.Path))
			if episode == 0 {
				continue
			}
			if season == 0 {
				season = req.Season
			}
			wanted = append(wanted, episodeFile{f, season, episode})
		}
		if len(wanted) == 0 {
			return nil, errf(http.StatusUnprocessableEntity, "no episode file could be named in this torrent")
		}
	}

	// One episode, one stub: a pack carrying a proper next to the original would
	// otherwise write the same path twice, and a rollback could only half-undo it.
	best := map[[2]int]episodeFile{}
	for _, w := range wanted {
		k := [2]int{w.season, w.episode}
		if cur, ok := best[k]; !ok || w.file.Length > cur.file.Length {
			best[k] = w
		}
	}
	wanted = wanted[:0]
	for _, w := range best {
		wanted = append(wanted, w)
	}

	sort.Slice(wanted, func(i, j int) bool {
		if wanted[i].season != wanted[j].season {
			return wanted[i].season < wanted[j].season
		}
		return wanted[i].episode < wanted[j].episode
	})

	showDir := filepath.Join(m.cfg.TVDir, ShowFolderName(req.Title, req.FirstAirDate))
	var out []AddedFile
	// What this call found already in place. The stubs it overwrote must survive a
	// rollback, and the episodes a previous release left elsewhere are only deleted
	// once the whole pack is written: doing it as we go would leave a failure halfway
	// with neither the old episode nor the new one.
	type previous struct {
		entry    metadb.EpisodeEntry
		hadEntry bool
		hadStub  bool
		path     string
	}
	var prior []previous

	rollback := func() {
		for i, f := range out {
			if !prior[i].hadStub {
				if err := m.deleteStub(ctx, f.Path); err != nil {
					m.cfg.Logger.Printf("[LibraryAPI] WARNING: cannot undo %s: %v", f.Path, err)
				}
			}
			key := EpisodeKey(req.Title, f.Season, f.Episode)
			var err error
			if prior[i].hadEntry {
				err = m.cfg.Registry.UpsertEpisode(key, prior[i].entry)
			} else {
				err = m.cfg.Registry.DeleteEpisode(key)
			}
			if err != nil {
				m.cfg.Logger.Printf("[LibraryAPI] WARNING: cannot undo the registry entry for %s: %v", key, err)
			}
		}
	}

	for _, w := range wanted {
		seasonDir := filepath.Join(showDir, fmt.Sprintf("Season.%02d", w.season))
		path := filepath.Join(seasonDir, EpisodeFilename(req.Title, w.season, w.episode, hash[:8]))
		key := EpisodeKey(req.Title, w.season, w.episode)

		// Read the previous state before touching anything: a registry we cannot read
		// is a registry we cannot restore, so the add stops here rather than
		// overwriting a row blind.
		p := previous{path: path}
		prev, ok, err := m.cfg.Registry.GetEpisode(key)
		if err != nil {
			rollback()
			return nil, errf(http.StatusServiceUnavailable, "cannot read the registry entry for %s: %v", key, err)
		}
		if ok && prev != nil {
			p.entry, p.hadEntry = *prev, true
		}
		if _, err := os.Stat(path); err == nil {
			p.hadStub = true
		}

		// Episode stubs carry no imdb id, as the TV sync writes them: the webhook
		// matcher pairs a Plex episode event with an open file by looking at states
		// whose id is empty, and a series id here takes the episode out of it.
		if err := WriteStub(path, m.streamURL(hash, w.file.ID), w.file.Length, magnet, ""); err != nil {
			rollback()
			return nil, errf(http.StatusInternalServerError, "cannot write the stub for S%02dE%02d: %v", w.season, w.episode, err)
		}
		out = append(out, AddedFile{
			Path: path, FusePath: m.fusePath(path), Size: w.file.Length,
			FileIndex: w.file.ID, Season: w.season, Episode: w.episode,
		})
		prior = append(prior, p)

		// UpsertEpisode replaces the row, so the show id a previous sync stored would
		// be wiped by an add through the API. It is carried over instead: the id is
		// how a dead release is traced back to TMDB, and this path has none of its own.
		// Reuse the row already read above: reading again would cost a query per
		// episode and, on error, blank the id this very block exists to preserve.
		showIMDB := p.entry.ShowIMDB
		if err := m.cfg.Registry.UpsertEpisode(key, metadb.EpisodeEntry{
			EpisodeKey: key, QualityScore: req.QualityScore, Hash: hash,
			FilePath: path, Source: "api", Created: time.Now().Unix(), ShowIMDB: showIMDB,
		}); err != nil {
			rollback()
			return nil, errf(http.StatusInternalServerError, "cannot register S%02dE%02d: %v", w.season, w.episode, err)
		}
		// The episode is back on disk: an open gap for it is stale, and a client that
		// read the gap list and added it here would otherwise keep seeing its own hole.
		if gc, ok := m.cfg.Registry.(interface{ ClearEpisodeGap(string) error }); ok {
			if err := gc.ClearEpisodeGap(key); err != nil {
				m.cfg.Logger.Printf("[LibraryAPI] WARNING: cannot clear the gap for %s: %v", key, err)
			}
		}
	}

	// The pack is complete: now the releases it replaced can go.
	for _, p := range prior {
		if !p.hadEntry || p.entry.FilePath == "" || p.entry.FilePath == p.path {
			continue
		}
		if err := m.deleteStub(ctx, p.entry.FilePath); err != nil {
			// Leaving it there keeps its torrent alive, which is the safe half of the
			// failure, but it is a leak either way.
			m.cfg.Logger.Printf("[LibraryAPI] WARNING: cannot remove the replaced stub %s: %v", p.entry.FilePath, err)
			continue
		}
		if p.entry.Hash != "" && p.entry.Hash != hash {
			dropped[p.entry.Hash] = true
		}
	}
	return out, nil
}

// pickFileForEpisode prefers the file whose name carries the requested episode number;
// a single-episode torrent that does not name it falls back to the largest video file.
func (m *Manager) pickFileForEpisode(req AddRequest, files []FileStat) (*FileStat, error) {
	if req.FileIndex > 0 {
		return m.pickFile(req.FileIndex, files)
	}
	for i := range files {
		if !IsVideoFile(files[i].Path) {
			continue
		}
		if season, episode := ParseSeasonEpisode(filepath.Base(files[i].Path)); episode == req.Episode &&
			(season == req.Season || season == 0) {
			return &files[i], nil
		}
	}
	return m.pickFile(0, files)
}
