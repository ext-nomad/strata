package e2e

import (
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

// mediaStorage implements storage.ClientImpl for test seeders.
// All piece bytes are generated deterministically on the fly via Media.FillRange
// with zero RAM or disk allocation.
type mediaStorage struct {
	mu     sync.RWMutex
	byHash map[metainfo.Hash]*Media
}

// NewMediaStorage creates a new storage.ClientImpl backed by the given Media instances.
func NewMediaStorage(medias ...*Media) storage.ClientImpl {
	s := &mediaStorage{
		byHash: make(map[metainfo.Hash]*Media),
	}
	for _, m := range medias {
		if m != nil {
			m.ensureInit()
			s.byHash[m.InfoHash()] = m
		}
	}
	return s
}

// AddMedia registers an additional Media in the storage.
func (s *mediaStorage) AddMedia(m *Media) {
	if m == nil {
		return
	}
	m.ensureInit()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.byHash[m.InfoHash()] = m
}

// OpenTorrent satisfies storage.ClientImpl.
func (s *mediaStorage) OpenTorrent(_ context.Context, info *metainfo.Info, infoHash metainfo.Hash) (storage.TorrentImpl, error) {
	s.mu.RLock()
	media, ok := s.byHash[infoHash]
	s.mu.RUnlock()

	if !ok || media == nil {
		return storage.TorrentImpl{}, fmt.Errorf("mediaStorage: unknown torrent infohash %s", infoHash.HexString())
	}

	return storage.TorrentImpl{
		Piece: func(p metainfo.Piece) storage.PieceImpl {
			return &pieceImpl{
				media: media,
				index: p.Index(),
			}
		},
		Close: func() error {
			return nil
		},
	}, nil
}

// Close satisfies io.Closer / storage.ClientImplCloser.
func (s *mediaStorage) Close() error {
	return nil
}

type pieceImpl struct {
	media *Media
	index int
}

func (pi *pieceImpl) ReadAt(b []byte, off int64) (int, error) {
	pieceLen := pi.media.PieceLen
	globalOff := int64(pi.index)*pieceLen + off
	totalTorrentSize := 2 * pi.media.FileSize
	n := fillMultiFileRange(b, globalOff, pi.media.FileSize, pi.media.FillRange)
	if n < len(b) {
		if globalOff+int64(n) >= totalTorrentSize {
			return n, io.EOF
		}
		return n, io.ErrUnexpectedEOF
	}
	return n, nil
}

func (pi *pieceImpl) WriteAt(b []byte, off int64) (int, error) {
	// Seeder is read-only
	return len(b), nil
}

func (pi *pieceImpl) MarkComplete() error {
	return nil
}

func (pi *pieceImpl) MarkNotComplete() error {
	return nil
}

func (pi *pieceImpl) Completion() storage.Completion {
	return storage.Completion{
		Complete: true,
		Ok:       true,
	}
}

func (pi *pieceImpl) Release() {}

// NewFilteredMediaStorage wraps storage.ClientImpl and reports Complete: true
// only for pieces where hasPiece(pieceIndex) returns true.
func NewFilteredMediaStorage(base storage.ClientImpl, hasPiece func(pieceIdx int) bool) storage.ClientImpl {
	if hasPiece == nil {
		return base
	}
	return &filteredMediaStorage{
		base:     base,
		hasPiece: hasPiece,
	}
}

type filteredMediaStorage struct {
	base     storage.ClientImpl
	hasPiece func(pieceIdx int) bool
}

func (f *filteredMediaStorage) AddMedia(m *Media) {
	if adder, ok := f.base.(interface{ AddMedia(*Media) }); ok {
		adder.AddMedia(m)
	}
}

func (f *filteredMediaStorage) Unwrap() storage.ClientImpl {
	return f.base
}

func (f *filteredMediaStorage) OpenTorrent(ctx context.Context, info *metainfo.Info, infoHash metainfo.Hash) (storage.TorrentImpl, error) {
	ti, err := f.base.OpenTorrent(ctx, info, infoHash)
	if err != nil {
		return ti, err
	}
	origPiece := ti.Piece
	ti.Piece = func(p metainfo.Piece) storage.PieceImpl {
		basePiece := origPiece(p)
		return &filteredPieceImpl{
			PieceImpl: basePiece,
			index:     p.Index(),
			hasPiece:  f.hasPiece,
		}
	}
	return ti, nil
}

func (f *filteredMediaStorage) Close() error {
	if closer, ok := f.base.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

type filteredPieceImpl struct {
	storage.PieceImpl
	index    int
	hasPiece func(pieceIdx int) bool
}

func (fp *filteredPieceImpl) Completion() storage.Completion {
	if fp.hasPiece != nil && !fp.hasPiece(fp.index) {
		return storage.Completion{Complete: false, Ok: true}
	}
	return fp.PieceImpl.Completion()
}
