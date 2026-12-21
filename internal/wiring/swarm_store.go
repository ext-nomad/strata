package wiring

import (
	"github.com/anacrolix/torrent/metainfo"

	"strata/internal/metadb"
	"strata/internal/swarm"
)

type sqliteTorrentStore struct {
	repo metadb.TorrentRepository
}

var _ swarm.TorrentStore = (*sqliteTorrentStore)(nil)

// NewSQLiteTorrentStore returns a swarm.TorrentStore backed by metadb.TorrentRepository.
func NewSQLiteTorrentStore(repo metadb.TorrentRepository) swarm.TorrentStore {
	return &sqliteTorrentStore{repo: repo}
}

func (s *sqliteTorrentStore) SaveTorrent(rec *swarm.TorrentRecord) error {
	if s == nil || s.repo == nil || rec == nil {
		return nil
	}
	dbRec := &metadb.TorrentDB{
		TorrentSpec: rec.TorrentSpec,
		Title:       rec.Title,
		Timestamp:   rec.Timestamp,
	}
	return s.repo.SaveTorrent(dbRec)
}

func (s *sqliteTorrentStore) GetTorrent(hash metainfo.Hash) (*swarm.TorrentRecord, error) {
	if s == nil || s.repo == nil {
		return nil, nil
	}
	dbRec, err := s.repo.GetTorrent(hash)
	if err != nil {
		return nil, err
	}
	if dbRec == nil {
		return nil, nil
	}
	return &swarm.TorrentRecord{
		TorrentSpec: dbRec.TorrentSpec,
		Title:       dbRec.Title,
		Timestamp:   dbRec.Timestamp,
	}, nil
}

func (s *sqliteTorrentStore) DeleteTorrent(hash metainfo.Hash) error {
	if s == nil || s.repo == nil {
		return nil
	}
	return s.repo.DeleteTorrent(hash)
}

func (s *sqliteTorrentStore) ListTorrents() ([]*swarm.TorrentRecord, error) {
	if s == nil || s.repo == nil {
		return nil, nil
	}
	dbRecs, err := s.repo.ListTorrents()
	if err != nil {
		return nil, err
	}
	res := make([]*swarm.TorrentRecord, 0, len(dbRecs))
	for _, r := range dbRecs {
		if r == nil {
			continue
		}
		res = append(res, &swarm.TorrentRecord{
			TorrentSpec: r.TorrentSpec,
			Title:       r.Title,
			Timestamp:   r.Timestamp,
		})
	}
	return res, nil
}
