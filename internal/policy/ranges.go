package policy

import "sort"

// PieceRange describes an inclusive piece index interval [Start, End].
type PieceRange struct {
	Start, End int
}

// AbandonedPieceTTL is the minimum idle time in seconds before an incomplete
// piece outside all reader windows may be evicted and its partial chunk state
// discarded in anacrolix.
const AbandonedPieceTTL int64 = 3

// InPieceRanges reports whether ind falls inside any of the sorted ranges.
func InPieceRanges(ranges []PieceRange, ind int) bool {
	i := sort.Search(len(ranges), func(i int) bool {
		return ranges[i].End >= ind
	})
	return i < len(ranges) && ranges[i].Start <= ind
}

// MergePieceRanges combines overlapping and adjacent piece ranges into a sorted, minimal slice.
func MergePieceRanges(ranges []PieceRange) []PieceRange {
	if len(ranges) <= 1 {
		return ranges
	}
	merged := append([]PieceRange(nil), ranges...)

	sort.Slice(merged, func(i, j int) bool {
		if merged[i].Start < merged[j].Start {
			return true
		}
		if merged[i].Start == merged[j].Start && merged[i].End < merged[j].End {
			return true
		}
		return false
	})

	j := 0
	for i := 1; i < len(merged); i++ {
		if merged[j].End >= merged[i].Start {
			if merged[j].End < merged[i].End {
				merged[j].End = merged[i].End
			}
		} else {
			j++
			merged[j] = merged[i]
		}
	}
	return merged[:j+1]
}

// FillPieceInRange resets dst and marks the pieces covered by ranges.
func FillPieceInRange(dst []bool, ranges []PieceRange, pieceCount int) {
	for i := range dst {
		dst[i] = false
	}
	for _, rng := range ranges {
		start, end := rng.Start, rng.End
		if start < 0 {
			start = 0
		}
		if end >= pieceCount {
			end = pieceCount - 1
		}
		for i := start; i <= end; i++ {
			dst[i] = true
		}
	}
}

// PieceEvictable reports whether a cached piece may be dropped. Completed pieces
// outside the reader window are always evictable; incomplete pieces outside the
// reader window are evictable once they have been idle for AbandonedPieceTTL.
func PieceEvictable(size int64, complete, inReaderWindow, abandoned bool) bool {
	if size <= 0 || inReaderWindow {
		return false
	}
	if complete {
		return true
	}
	return abandoned
}

const prefetchBudgetPct = 40

// PieceBudgetCount caps a prefetch count by the bytes it pins rather than the pieces it names.
func PieceBudgetCount(count int, capacity, pieceLength int64) int {
	if count <= 1 || capacity <= 0 || pieceLength <= 0 {
		return count
	}
	max := int(capacity * prefetchBudgetPct / 100 / pieceLength)
	if max < 1 {
		max = 1
	}
	if max < count {
		return max
	}
	return count
}

const minPerReaderReadahead = 8 << 20

// PerReaderReadahead splits a whole-cache readahead across the active readers.
func PerReaderReadahead(total int64, readers int) int64 {
	if readers < 1 {
		readers = 1
	}
	ra := total / int64(readers)
	if ra < minPerReaderReadahead {
		ra = minPerReaderReadahead
	}
	if ra > total {
		ra = total
	}
	return ra
}

// CalculatePriorityRange computes the target byte range [begin, end) for torrent piece downloading
// given the player playhead position, SSD warmup coverage, pump offset, file length, piece length,
// rewind guard, and forward lead.
func CalculatePriorityRange(playhead, warmupCov, pumpOffset, fileLength, pieceLen, rewindGuard, forwardLead int64) (begin, end int64) {
	if pieceLen <= 0 {
		pieceLen = 4 * 1024 * 1024 // 4MB default fallback
	}

	if rewindGuard <= 0 {
		rewindGuard = 8 * pieceLen
	} else if rewindGuard < 3*pieceLen {
		rewindGuard = 3 * pieceLen
	}

	if forwardLead <= 0 {
		forwardLead = 32 * pieceLen
	} else if forwardLead < 8*pieceLen {
		forwardLead = 8 * pieceLen
	}

	if playhead >= 0 {
		begin = playhead - rewindGuard
		if warmupCov > begin {
			begin = warmupCov
		}
		if begin < 0 {
			begin = 0
		}
		leadAnchor := pumpOffset
		if playhead > leadAnchor {
			leadAnchor = playhead
		}
		end = leadAnchor + forwardLead
	} else {
		// No player active yet: prioritize around pump offset
		begin = pumpOffset - 2*pieceLen
		if warmupCov > begin {
			begin = warmupCov
		}
		if begin < 0 {
			begin = 0
		}
		end = pumpOffset + forwardLead
	}

	if fileLength > 0 {
		if begin > fileLength {
			begin = fileLength
		}
		if end > fileLength {
			end = fileLength
		}
	}
	return begin, end
}
