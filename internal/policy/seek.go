package policy

import (
	"errors"
	"io"
)

// SeekKind classifies a read against the previous read offset of the same handle.
type SeekKind uint8

const (
	// SeekNone means the read continues the current position.
	SeekNone SeekKind = iota
	// SeekForward means the player jumped forward beyond the read-ahead budget.
	SeekForward
	// SeekBackward means the player jumped backward beyond the read-ahead budget.
	SeekBackward
)

func (k SeekKind) String() string {
	switch k {
	case SeekForward:
		return "forward"
	case SeekBackward:
		return "backward"
	default:
		return "none"
	}
}

// ClassifySeek classifies a read at off relative to the previous read offset.
func ClassifySeek(prevOff, off, budget int64) SeekKind {
	if prevOff <= 0 || off == 0 {
		return SeekNone
	}
	if budget <= 0 {
		budget = DefaultReadAheadBudget
	}
	if off > prevOff+budget {
		return SeekForward
	}
	if prevOff > off+budget {
		return SeekBackward
	}
	return SeekNone
}

// ClassifyInitialRead classifies the first read of a fresh handle.
func ClassifyInitialRead(off, refOff, budget int64) SeekKind {
	if off <= 0 {
		// The header of the file is never a seek.
		return SeekNone
	}
	if budget <= 0 {
		budget = DefaultReadAheadBudget
	}
	if refOff < 0 {
		refOff = 0
	}
	if off > refOff+budget {
		return SeekForward
	}
	if refOff > off+budget {
		return SeekBackward
	}
	return SeekNone
}

// DecidePumpReanchor decides whether a pump at pumpOff should re-anchor to playerOff.
// pumpOff < 0 is treated as 0 (pump not started yet).
// cacheMiss == true means the player read missed cache and is blocked waiting for data at playerOff.
func DecidePumpReanchor(pumpOff, playerOff, warmupSkipOff, budget, chunkSize int64, cacheMiss bool) (jumpTo int64, kind SeekKind) {
	if playerOff < 0 {
		return 0, SeekNone
	}
	if budget <= 0 {
		budget = DefaultReadAheadBudget
	}
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}
	effPump := pumpOff
	if effPump < 0 {
		effPump = 0
	}
	forwardThreshold := min(chunkSize, budget)
	if playerOff >= effPump+forwardThreshold {
		return playerOff, SeekForward
	}
	if cacheMiss {
		if effPump >= playerOff+chunkSize {
			return playerOff, SeekBackward
		}
	} else {
		effBase := max(playerOff, warmupSkipOff)
		if effPump > effBase+budget {
			return playerOff, SeekBackward
		}
	}
	return 0, SeekNone
}

// ClassifyPumpEOF decides whether the error of a read is the end of the file.
func ClassifyPumpEOF(off, n, size int64, err error) bool {
	if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return false
	}
	if size <= 0 {
		// The length of the stream is unknown: the EOF is the only end there is.
		return true
	}
	return off+n >= size
}
