package cache

import (
	"errors"
	"io"
	"sync/atomic"

	"strata/internal/policy"
)

const (
	DefaultChunkSize  int64 = 16 * 1024 * 1024
	DefaultHeadSize   int64 = 64 * 1024 * 1024
	DefaultTailSize   int64 = 16 * 1024 * 1024
	DefaultQuotaBytes int64 = 32 * 1024 * 1024 * 1024
)

var ErrCacheMiss = errors.New("cache miss")

type Source string

const (
	SourceRAM        Source = "RAM"
	SourceWarmupHead Source = "WARMUP_HEAD"
	SourceWarmupTail Source = "WARMUP_TAIL"
	SourceNone       Source = "NONE"
)

// Store combines in-memory RAM caching with persistent WarmStore SSD caching.
type Store struct {
	ram          *RAM
	warm         *WarmStore
	rewindPct    atomic.Int64
	rewindMargin atomic.Int64
}

// NewStore creates a two-level cache facade.
func NewStore(ram *RAM, warm *WarmStore) *Store {
	s := &Store{
		ram:  ram,
		warm: warm,
	}
	s.rewindPct.Store(policy.DefaultRewindProtectionPct)
	s.updateRewindMargin()
	return s
}

func (s *Store) updateRewindMargin() {
	if s.ram != nil {
		margin := policy.RewindWindow(s.ram.budget.Load(), s.ram.BaseChunkSize(), s.rewindPct.Load())
		s.rewindMargin.Store(margin)
		s.ram.SetRewindMargin(margin)
	}
}

// RAM returns the underlying in-memory cache instance.
func (s *Store) RAM() *RAM {
	if s == nil {
		return nil
	}
	return s.ram
}

// Warm returns the underlying SSD warmup cache instance (may be nil).
func (s *Store) Warm() *WarmStore {
	if s == nil {
		return nil
	}
	return s.warm
}

// SetRewindProtectionPct updates the rewind margin percentage and recalculates the window.
func (s *Store) SetRewindProtectionPct(pct int) {
	if s == nil {
		return
	}
	if pct <= 0 {
		pct = policy.DefaultRewindProtectionPct
	}
	s.rewindPct.Store(int64(pct))
	s.updateRewindMargin()
}

// RewindProtectionWindow returns the bytes reserved behind the playhead.
func (s *Store) RewindProtectionWindow() int64 {
	if s == nil {
		return 0
	}
	return s.rewindMargin.Load()
}

// SetPlayhead records the player position on the given path in RAM cache.
func (s *Store) SetPlayhead(path string, off int64) {
	if s != nil && s.ram != nil {
		s.ram.SetPlayhead(path, off)
	}
}

// UpdateConfig updates the RAM chunk and budget configuration and recalculates rewind margins.
func (s *Store) UpdateConfig(base, budget int64) {
	if s == nil {
		return
	}
	if s.ram != nil {
		effBase := base
		if effBase <= 0 {
			effBase = DefaultChunkSize
		}
		effBudget := budget
		if effBudget <= 0 {
			effBudget = 256 * 1024 * 1024
		}
		margin := policy.RewindWindow(effBudget, effBase, s.rewindPct.Load())
		s.rewindMargin.Store(margin)
		s.ram.SetRewindMargin(margin)
		s.ram.UpdateConfig(effBase, effBudget)
	}
	s.updateRewindMargin()
}

// ReadAt attempts to serve a read from RAM first, falling back to WarmStore SSD
// and stitching reads across WarmStore/RAM boundaries if eligible.
func (s *Store) ReadAt(path, hash string, fileID int, dest []byte, off, fileLen int64, usesWarmup bool) (int, Source, error) {
	if len(dest) == 0 {
		return 0, SourceNone, nil
	}
	if off < 0 {
		return 0, SourceNone, ErrCacheMiss
	}

	// Level 1: RAM (strictly all-or-nothing)
	if s != nil && s.ram != nil {
		end := off + int64(len(dest)) - 1
		if n := s.ram.CopyTo(path, off, end, dest); n == len(dest) {
			return n, SourceRAM, nil
		}
	}

	// Level 2: WarmStore (including Head->RAM and RAM->Tail boundary stitching)
	if usesWarmup && s != nil && s.warm != nil && hash != "" {
		reqEnd := off + int64(len(dest))

		// Head check and Head -> RAM seam
		if off < s.warm.HeadSize() {
			cov := s.warm.GetAvailableRange(hash, fileID)
			if off < cov {
				if reqEnd <= cov {
					n, err := s.warm.ReadAt(hash, fileID, dest, off)
					if n == len(dest) {
						return n, SourceWarmupHead, nil
					}
					if err != nil && !errors.Is(err, io.EOF) {
						return n, SourceWarmupHead, err
					}
				} else if s.ram != nil {
					headLen := int(cov - off)
					if s.ram.CopyTo(path, cov, reqEnd-1, dest[headLen:]) == len(dest)-headLen {
						nHead, err := s.warm.ReadAt(hash, fileID, dest[:headLen], off)
						if nHead == headLen {
							return len(dest), SourceWarmupHead, nil
						}
						if err != nil && !errors.Is(err, io.EOF) {
							return 0, SourceWarmupHead, err
						}
					}
				}
			}
		}

		// Tail check and RAM -> Tail seam
		if tailSize := s.warm.TailSize(); tailSize > 0 && fileLen > tailSize {
			tailStart := fileLen - tailSize
			if policy.ShouldServeTailFromSSD(off, fileLen, tailSize) {
				n, err := s.warm.ReadTail(hash, fileID, dest, off, fileLen)
				if n == len(dest) {
					return n, SourceWarmupTail, nil
				}
				if err != nil && !errors.Is(err, io.EOF) {
					return n, SourceWarmupTail, err
				}
			} else if s.ram != nil && off < tailStart && reqEnd > tailStart && reqEnd <= fileLen {
				ramLen := int(tailStart - off)
				if s.ram.CopyTo(path, off, tailStart-1, dest[:ramLen]) == ramLen {
					nTail, err := s.warm.ReadTail(hash, fileID, dest[ramLen:], tailStart, fileLen)
					if nTail == len(dest)-ramLen {
						return len(dest), SourceWarmupTail, nil
					}
					if err != nil && !errors.Is(err, io.EOF) {
						return 0, SourceWarmupTail, err
					}
				}
			}
		}
	}

	return 0, SourceNone, ErrCacheMiss
}

func (s *Store) maybePinEdges(path string, fileLen int64, usesWarmup bool) {
	if s == nil || s.ram == nil || fileLen <= 0 || (usesWarmup && s.warm != nil) {
		return
	}
	edgeBytes := min(s.ram.ChunkSize(path), DefaultChunkSize)
	if budget := s.ram.Budget(); budget > 0 && budget < 128<<20 {
		edgeBytes = min(edgeBytes, 8<<20)
	}
	s.ram.SetEdgePin(path, fileLen, edgeBytes)
}

// WriteThrough writes incoming data into RAM and WarmStore SSD if eligible.
func (s *Store) WriteThrough(path, hash string, fileID int, off int64, data []byte, fileLen int64, usesWarmup, verified bool) {
	if len(data) == 0 {
		return
	}

	// Always write to RAM
	if s != nil && s.ram != nil {
		s.maybePinEdges(path, fileLen, usesWarmup)
		s.ram.Put(path, off, off+int64(len(data))-1, data)
	}

	// Write to SSD WarmStore if eligible
	if usesWarmup && s != nil && s.warm != nil && hash != "" {
		if off < s.warm.HeadSize() {
			s.warm.WriteChunk(hash, fileID, data, off)
		}
		if !s.warm.TailReady(hash, fileID) && fileLen > s.warm.TailSize() && off+int64(len(data)) >= fileLen-s.warm.TailSize() {
			s.warm.WriteTail(hash, fileID, data, off, fileLen, verified)
		}
	}
}

// WriteThroughChecked writes incoming data into RAM and WarmStore SSD only if
// neither L1 corruption generation nor SSD warmup generation advanced since the read began.
func (s *Store) WriteThroughChecked(path, hash string, fileID int, off int64, data []byte, fileLen int64, usesWarmup, verified bool, expectedCorruptGen, expectedWarmGen uint64) {
	if len(data) == 0 || s == nil {
		return
	}
	if !verified && s.CorruptionGen() != expectedCorruptGen {
		return
	}

	if s.ram != nil {
		s.maybePinEdges(path, fileLen, usesWarmup)
		if verified {
			s.ram.Put(path, off, off+int64(len(data))-1, data)
		} else {
			s.ram.PutChecked(path, off, off+int64(len(data))-1, data, expectedCorruptGen)
		}
	}

	if usesWarmup && s.warm != nil && hash != "" {
		if off < s.warm.HeadSize() {
			if verified {
				s.warm.WriteChunk(hash, fileID, data, off)
			} else {
				s.warm.WriteChunkGen(hash, fileID, data, off, expectedWarmGen)
			}
		}
		if !s.warm.TailReady(hash, fileID) && fileLen > s.warm.TailSize() && off+int64(len(data)) >= fileLen-s.warm.TailSize() {
			s.warm.WriteTail(hash, fileID, data, off, fileLen, verified)
		}
	}
}

// CorruptionGen returns the generation counter for corruption-driven evictions.
func (s *Store) CorruptionGen() uint64 {
	if s == nil || s.ram == nil {
		return 0
	}
	return s.ram.CorruptionGen()
}

// WarmGen returns the current SSD warmup invalidation generation for hash.
func (s *Store) WarmGen(hash string) uint64 {
	if s == nil || s.warm == nil {
		return 0
	}
	return s.warm.HashGen(hash)
}

// Close terminates the SSD WarmStore and waits for background RAM evictions to finish.
func (s *Store) Close() {
	if s == nil {
		return
	}
	if s.warm != nil {
		s.warm.Close()
	}
	if s.ram != nil {
		s.ram.WaitEviction()
	}
}
