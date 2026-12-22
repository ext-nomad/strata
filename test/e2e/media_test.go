package e2e

import (
	"bytes"
	"crypto/sha1"
	"testing"
)

func naiveFillRange(m *Media, dest []byte, off int64) int {
	if off < 0 || off >= m.FileSize {
		return 0
	}
	n := len(dest)
	if off+int64(n) > m.FileSize {
		n = int(m.FileSize - off)
	}
	for i := 0; i < n; i++ {
		dest[i] = m.ByteAt(off + int64(i))
	}
	return n
}

func naivePieceHashes(m *Media) []byte {
	totalTorrentSize := 2 * m.FileSize
	numPieces := int((totalTorrentSize + m.PieceLen - 1) / m.PieceLen)
	pieces := make([]byte, numPieces*sha1.Size)
	buf := make([]byte, m.PieceLen)
	for idx := 0; idx < numPieces; idx++ {
		startOff := int64(idx) * m.PieceLen
		n := fillMultiFileRange(buf, startOff, m.FileSize, func(dest []byte, off int64) int {
			return naiveFillRange(m, dest, off)
		})
		sum := sha1.Sum(buf[:n])
		copy(pieces[idx*sha1.Size:(idx+1)*sha1.Size], sum[:])
	}
	return pieces
}

func TestMediaPatternEquivalence(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		fileSize int64
		pieceLen int64
	}{
		{"AlignedSmall_4MB_512KB", 4 * 1024 * 1024, 512 * 1024},
		{"AlignedNon256Pieces_12MB_2MB", 12 * 1024 * 1024, 2 * 1024 * 1024},
		{"AlignedLargePiece_8MB_4MB", 8 * 1024 * 1024, 4 * 1024 * 1024},
		{"UnalignedFileSize_5MB_2MB", 5 * 1024 * 1024, 2 * 1024 * 1024},
		{"UnalignedPieceLen_600KB_300B", 600 * 1024, 300},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := NewMedia("pattern_eq_"+tc.name, tc.fileSize, tc.pieceLen)

			// 1. Piece hashes match naive calculation byte-for-byte.
			gotHashes := m.ParsedInfo().Pieces
			wantHashes := naivePieceHashes(m)
			if !bytes.Equal(gotHashes, wantHashes) {
				t.Fatalf("piece hashes mismatch for %s (len got=%d want=%d)", tc.name, len(gotHashes), len(wantHashes))
			}

			// 2. FillRange and VerifyRange match naive ByteAt across aligned and unaligned slices.
			probeOffsets := []struct {
				off int64
				len int
			}{
				{0, 1},
				{0, 255},
				{0, 256},
				{0, 257},
				{137, 20000},
				{tc.pieceLen - 17, 17 + 16384 + 300},
				{tc.fileSize - 500, 500},
				{tc.fileSize - 128, 256}, // overruns EOF
			}
			for _, p := range probeOffsets {
				if p.off < 0 || p.off >= tc.fileSize {
					continue
				}
				gotBuf := make([]byte, p.len)
				wantBuf := make([]byte, p.len)
				gn := m.FillRange(gotBuf, p.off)
				wn := naiveFillRange(m, wantBuf, p.off)
				if gn != wn {
					t.Fatalf("FillRange(off=%d, len=%d) returned n=%d, want %d", p.off, p.len, gn, wn)
				}
				if !bytes.Equal(gotBuf[:gn], wantBuf[:wn]) {
					t.Fatalf("FillRange(off=%d, len=%d) bytes mismatch", p.off, p.len)
				}

				if p.off+int64(p.len) <= tc.fileSize {
					if badOff, ok := m.VerifyRange(gotBuf[:gn], p.off); !ok {
						t.Fatalf("VerifyRange(off=%d, len=%d) unexpectedly failed at %d", p.off, p.len, badOff)
					}
					// Inject single-byte corruption near start, middle, and end.
					for _, corruptIdx := range []int{0, gn / 2, gn - 1} {
						corrupt := append([]byte(nil), gotBuf[:gn]...)
						corrupt[corruptIdx] ^= 0x02
						badOff, ok := m.VerifyRange(corrupt, p.off)
						wantBad := p.off + int64(corruptIdx)
						if ok || badOff != wantBad {
							t.Fatalf("VerifyRange corruption at idx=%d: got (badOff=%d, ok=%v), want (%d, false)",
								corruptIdx, badOff, ok, wantBad)
						}
					}
				} else {
					badOff, ok := m.VerifyRange(gotBuf, p.off)
					if ok || badOff != tc.fileSize {
						t.Fatalf("VerifyRange EOF overrun (off=%d, len=%d): got (badOff=%d, ok=%v), want (%d, false)",
							p.off, p.len, badOff, ok, tc.fileSize)
					}
				}
			}

			if badOff, ok := m.VerifyRange([]byte{1}, -5); ok || badOff != -5 {
				t.Fatalf("VerifyRange negative offset: got (%d, %v), want (-5, false)", badOff, ok)
			}
		})
	}
}
