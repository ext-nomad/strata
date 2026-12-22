package e2e

import (
	"bytes"
	"crypto/sha1"
	"fmt"
	"strings"
	"sync"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

const (
	// DefaultFileID is the standard file index inside the simulated torrent.
	DefaultFileID = 1

	// DefaultFileSize is the default simulated file size: 512 MB.
	DefaultFileSize = int64(512 * 1024 * 1024)

	// DefaultPieceLen is the default torrent piece size: 4 MB.
	DefaultPieceLen = int64(4 * 1024 * 1024)

	// DefaultSeedVariant is the default seed alias when an empty string is passed to NewMedia.
	DefaultSeedVariant = "default"
)

type pieceCacheKey struct {
	fileSize int64
	pieceLen int64
}

type pieceHashesEntry struct {
	once   sync.Once
	pieces []byte
}

type metaCacheKey struct {
	fileSize    int64
	pieceLen    int64
	seedVariant string
}

type cachedMeta struct {
	once      sync.Once
	info      *metainfo.Info
	infoBytes bencode.Bytes
	infoHash  metainfo.Hash
	hashHex   string
}

const mediaPatternBlock = 16 * 1024

var mediaPatterns [256][mediaPatternBlock + 256]byte

func init() {
	for px := 0; px < 256; px++ {
		pieceXor := byte(px)
		buf := &mediaPatterns[px]
		for i := 0; i < 256; i++ {
			buf[i] = ((byte(i*31) ^ pieceXor) & 0xFF) | 0x01
		}
		for n := 256; n < len(buf); n *= 2 {
			copy(buf[n:], buf[:n])
		}
	}
}

type singlePieceHashKey struct {
	pieceLen int64
	pieceXor byte
}

type singlePieceHashEntry struct {
	once sync.Once
	sum  [sha1.Size]byte
}

var (
	pieceHashesCache     sync.Map
	singlePieceHashCache sync.Map
	metaCache            sync.Map
)

// Media represents a deterministic mathematical media file used in E2E testing.
// Every byte at any offset is computed deterministically, allowing verification of reads
// without storing multi-gigabyte files on disk or in memory.
// For realistic multi-episode/multi-file testing, Media generates a multi-file torrent
// containing 2 files ("e2e_<seed>_ep1.mkv" and "e2e_<seed>_ep2.mkv"),
// each of size FileSize (total torrent size = 2 * FileSize).
type Media struct {
	mu        sync.RWMutex
	Hash      string   // 40-char hex cryptographic SHA-1 infohash
	Alias     string   // human-readable seed/alias
	FileID    int      // file index in torrent (default 1)
	FileSize  int64    // total file size in bytes
	PieceLen  int64    // torrent piece length in bytes
	PeerAddrs []string // direct peer addresses for zero-tracker peer discovery (x.pe)

	initOnce  sync.Once
	info      *metainfo.Info
	infoBytes bencode.Bytes
	infoHash  metainfo.Hash
}

// NewMedia creates a Media with a real cryptographic InfoHash and precomputed piece SHA-1 hashes.
func NewMedia(name string, fileSize, pieceLen int64) *Media {
	if name == "" {
		name = DefaultSeedVariant
	}
	if fileSize <= 0 {
		fileSize = DefaultFileSize
	}
	if pieceLen <= 0 {
		pieceLen = DefaultPieceLen
	}
	m := &Media{
		Alias:    name,
		FileID:   DefaultFileID,
		FileSize: fileSize,
		PieceLen: pieceLen,
	}
	m.ensureInit()
	return m
}

// NewMultiFileMedia creates a Media with custom file sizes.
func NewMultiFileMedia(name string, fileSizes []int64, pieceLen int64) *Media {
	var totalSize int64
	if len(fileSizes) > 0 {
		totalSize = fileSizes[0]
	} else {
		totalSize = DefaultFileSize
	}
	return NewMedia(name, totalSize, pieceLen)
}

// SetPeerAddrs sets the direct peer addresses to be advertised via x.pe in magnet links.
func (m *Media) SetPeerAddrs(addrs []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.PeerAddrs = append([]string(nil), addrs...)
}

func (m *Media) getPeerAddrs() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]string(nil), m.PeerAddrs...)
}

// WithFileID returns a shallow copy of Media sharing the exact same InfoHash and MetaInfo,
// but targeting a different FileID (used in multi-episode/multi-file simulation tests).
func (m *Media) WithFileID(fileID int) *Media {
	m.ensureInit()
	return &Media{
		Hash:      m.Hash,
		Alias:     m.Alias,
		FileID:    fileID,
		FileSize:  m.FileSize,
		PieceLen:  m.PieceLen,
		PeerAddrs: m.getPeerAddrs(),
		info:      m.info,
		infoBytes: m.infoBytes,
		infoHash:  m.infoHash,
	}
}

func (m *Media) ensureInit() {
	m.initOnce.Do(func() {
		if m.info != nil && len(m.infoBytes) > 0 && m.Hash != "" {
			if m.FileID <= 0 {
				m.FileID = DefaultFileID
			}
			return
		}
		if m.FileSize <= 0 {
			m.FileSize = DefaultFileSize
		}
		if m.PieceLen <= 0 {
			m.PieceLen = DefaultPieceLen
		}
		if m.FileID <= 0 {
			m.FileID = DefaultFileID
		}
		seed := m.Alias
		if seed == "" {
			if m.Hash != "" {
				seed = m.Hash
			} else {
				seed = DefaultSeedVariant
			}
			m.Alias = seed
		}

		cm := getOrBuildCachedMeta(m.FileSize, m.PieceLen, seed, m.FillRange)
		m.info = cm.info
		m.infoBytes = cm.infoBytes
		m.infoHash = cm.infoHash
		m.Hash = cm.hashHex
	})
}

// fillMultiFileRange fills dest starting at torrent global offset off across two virtual files
// of size fileSize, where each file's bytes are generated via fillFn(dest, fileOffset).
func fillMultiFileRange(dest []byte, off, fileSize int64, fillFn func(dest []byte, off int64) int) int {
	totalTorrentSize := 2 * fileSize
	if off < 0 || off >= totalTorrentSize {
		return 0
	}
	n := len(dest)
	if off+int64(n) > totalTorrentSize {
		n = int(totalTorrentSize - off)
	}

	filled := 0
	currOff := off
	for filled < n {
		fileOff := currOff % fileSize
		remInFile := fileSize - fileOff
		chunk := n - filled
		if int64(chunk) > remInFile {
			chunk = int(remInFile)
		}
		k := fillFn(dest[filled:filled+chunk], fileOff)
		if k <= 0 {
			break
		}
		filled += k
		currOff += int64(k)
	}
	return filled
}

func getOrBuildSinglePieceHash(pieceLen int64, pieceXor byte) [sha1.Size]byte {
	key := singlePieceHashKey{pieceLen: pieceLen, pieceXor: pieceXor}
	val, _ := singlePieceHashCache.LoadOrStore(key, &singlePieceHashEntry{})
	entry := val.(*singlePieceHashEntry)
	entry.once.Do(func() {
		h := sha1.New()
		pat := &mediaPatterns[pieceXor]
		rem := pieceLen
		for rem > 0 {
			step := int64(mediaPatternBlock)
			if rem < step {
				step = rem
			}
			_, _ = h.Write(pat[:step])
			rem -= step
		}
		copy(entry.sum[:], h.Sum(nil))
	})
	return entry.sum
}

func getOrBuildPieceHashes(fileSize, pieceLen int64, fillFn func(dest []byte, off int64) int) []byte {
	key := pieceCacheKey{fileSize: fileSize, pieceLen: pieceLen}
	val, _ := pieceHashesCache.LoadOrStore(key, &pieceHashesEntry{})
	entry := val.(*pieceHashesEntry)
	entry.once.Do(func() {
		if fileSize > 0 && pieceLen > 0 && fileSize%pieceLen == 0 && pieceLen%256 == 0 {
			filePieces := int(fileSize / pieceLen)
			pieces := make([]byte, 2*filePieces*sha1.Size)
			for idx := 0; idx < filePieces; idx++ {
				sum := getOrBuildSinglePieceHash(pieceLen, byte(idx&0xFF))
				copy(pieces[idx*sha1.Size:(idx+1)*sha1.Size], sum[:])
			}
			copy(pieces[filePieces*sha1.Size:], pieces[:filePieces*sha1.Size])
			entry.pieces = pieces
			return
		}

		totalTorrentSize := 2 * fileSize
		numPieces := int((totalTorrentSize + pieceLen - 1) / pieceLen)
		pieces := make([]byte, numPieces*sha1.Size)
		buf := make([]byte, pieceLen)
		for idx := 0; idx < numPieces; idx++ {
			startOff := int64(idx) * pieceLen
			n := fillMultiFileRange(buf, startOff, fileSize, fillFn)
			sum := sha1.Sum(buf[:n])
			copy(pieces[idx*sha1.Size:(idx+1)*sha1.Size], sum[:])
		}
		entry.pieces = pieces
	})
	return entry.pieces
}

func getOrBuildCachedMeta(fileSize, pieceLen int64, seedVariant string, fillFn func(dest []byte, off int64) int) *cachedMeta {
	key := metaCacheKey{fileSize: fileSize, pieceLen: pieceLen, seedVariant: seedVariant}
	val, _ := metaCache.LoadOrStore(key, &cachedMeta{})
	cm := val.(*cachedMeta)
	cm.once.Do(func() {
		pieces := getOrBuildPieceHashes(fileSize, pieceLen, fillFn)
		info := &metainfo.Info{
			Name:        fmt.Sprintf("e2e_%s", seedVariant),
			PieceLength: pieceLen,
			Pieces:      pieces,
			Files: []metainfo.FileInfo{
				{
					Length: fileSize,
					Path:   []string{fmt.Sprintf("e2e_%s_ep1.mkv", seedVariant)},
				},
				{
					Length: fileSize,
					Path:   []string{fmt.Sprintf("e2e_%s_ep2.mkv", seedVariant)},
				},
			},
		}
		infoBytes, err := bencode.Marshal(info)
		if err != nil {
			panic(fmt.Sprintf("e2e: failed to bencode metainfo.Info: %v", err))
		}
		infoHash := metainfo.HashBytes(infoBytes)
		cm.info = info
		cm.infoBytes = infoBytes
		cm.infoHash = infoHash
		cm.hashHex = infoHash.HexString()
	})
	return cm
}

// InfoHash returns the 20-byte cryptographic SHA-1 InfoHash of the generated metainfo.Info.
func (m *Media) InfoHash() metainfo.Hash {
	m.ensureInit()
	return m.infoHash
}

// ParsedInfo returns the generated *metainfo.Info descriptor.
func (m *Media) ParsedInfo() *metainfo.Info {
	m.ensureInit()
	return m.info
}

// MetaInfo returns a complete *metainfo.MetaInfo containing the bencoded InfoBytes.
func (m *Media) MetaInfo() *metainfo.MetaInfo {
	m.ensureInit()
	cp := make(bencode.Bytes, len(m.infoBytes))
	copy(cp, m.infoBytes)
	return &metainfo.MetaInfo{
		InfoBytes: cp,
	}
}

// TorrentSpec returns a *torrent.TorrentSpec configured from this media's MetaInfo.
func (m *Media) TorrentSpec() *torrent.TorrentSpec {
	spec := torrent.TorrentSpecFromMetaInfo(m.MetaInfo())
	spec.DisableInitialPieceCheck = true
	addrs := m.getPeerAddrs()
	if len(addrs) > 0 {
		spec.PeerAddrs = addrs
	}
	return spec
}

// MagnetSpec returns a *torrent.TorrentSpec with ONLY InfoHash and DisplayName.
func (m *Media) MagnetSpec() *torrent.TorrentSpec {
	m.ensureInit()
	return &torrent.TorrentSpec{
		AddTorrentOpts: torrent.AddTorrentOpts{
			InfoHash:                 m.infoHash,
			DisableInitialPieceCheck: true,
		},
		DisplayName: fmt.Sprintf("e2e_%s.mkv", m.Alias),
		PeerAddrs:   m.getPeerAddrs(),
	}
}

// PieceHash returns the expected 20-byte SHA-1 digest for the specified piece index.
func (m *Media) PieceHash(pieceIdx int) [20]byte {
	m.ensureInit()
	var out [20]byte
	offset := pieceIdx * sha1.Size
	if offset >= 0 && offset+sha1.Size <= len(m.info.Pieces) {
		copy(out[:], m.info.Pieces[offset:offset+sha1.Size])
	}
	return out
}

// ByteAt computes the deterministic byte at a specific file offset.
// Formula: byte(((offset * 31) ^ (offset / pieceLen)) & 0xFF | 0x01)
// Bitwise OR with 0x01 guarantees the result is always odd (never 0x00).
func (m *Media) ByteAt(off int64) byte {
	pieceLen := m.PieceLen
	if pieceLen <= 0 {
		pieceLen = DefaultPieceLen
	}
	return byte(((off*31)^(off/pieceLen))&0xFF | 0x01)
}

// MagnetURL returns the standard magnet link for this virtual torrent.
func (m *Media) MagnetURL() string {
	m.ensureInit()
	base := fmt.Sprintf("magnet:?xt=urn:btih:%s&dn=e2e.mkv", m.Hash)
	addrs := m.getPeerAddrs()
	if len(addrs) > 0 {
		var sb strings.Builder
		sb.WriteString(base)
		for _, addr := range addrs {
			sb.WriteString("&x.pe=")
			sb.WriteString(addr)
		}
		return sb.String()
	}
	return base
}

// VirtualURL returns the engine streaming URL for this virtual file.
func (m *Media) VirtualURL() string {
	m.ensureInit()
	fileID := m.FileID
	if fileID <= 0 {
		fileID = DefaultFileID
	}
	return fmt.Sprintf("http://127.0.0.1:8090/stream/e2e.mkv?link=%s&index=%d&play", m.Hash, fileID)
}

// VirtualPath returns the virtual VFS path for this media.
func (m *Media) VirtualPath() string {
	m.ensureInit()
	shortHash := m.Hash
	if len(shortHash) > 8 {
		shortHash = shortHash[:8]
	}
	if m.FileID > 1 {
		return fmt.Sprintf("/movies/e2e_%s_%d.mkv", shortHash, m.FileID)
	}
	return fmt.Sprintf("/movies/e2e_%s.mkv", shortHash)
}

// FillRange fills dest with deterministic bytes starting from offset off up to FileSize.
func (m *Media) FillRange(dest []byte, off int64) int {
	if off < 0 || off >= m.FileSize {
		return 0
	}
	pieceLen := m.PieceLen
	if pieceLen <= 0 {
		pieceLen = DefaultPieceLen
	}
	n := len(dest)
	if off+int64(n) > m.FileSize {
		n = int(m.FileSize - off)
	}

	filled := 0
	currOff := off
	for filled < n {
		pieceIdx := currOff / pieceLen
		pieceEnd := (pieceIdx + 1) * pieceLen
		chunkLen := int(pieceEnd - currOff)
		if rem := n - filled; chunkLen > rem {
			chunkLen = rem
		}
		pieceXor := byte(pieceIdx & 0xFF)
		pat := &mediaPatterns[pieceXor]
		pos := 0
		for pos < chunkLen {
			phase := int(currOff & 0xFF)
			step := chunkLen - pos
			if step > mediaPatternBlock {
				step = mediaPatternBlock
			}
			copy(dest[filled+pos:filled+pos+step], pat[phase:phase+step])
			pos += step
			currOff += int64(step)
		}
		filled += chunkLen
	}
	return n
}

// VerifyRange checks that data matches the expected deterministic bytes starting at offset off.
func (m *Media) VerifyRange(data []byte, off int64) (badOff int64, ok bool) {
	if off < 0 {
		return off, false
	}
	pieceLen := m.PieceLen
	if pieceLen <= 0 {
		pieceLen = DefaultPieceLen
	}
	currOff := off
	pos := 0
	for pos < len(data) {
		if currOff >= m.FileSize {
			return currOff, false
		}
		pieceIdx := currOff / pieceLen
		pieceEnd := (pieceIdx + 1) * pieceLen
		step := len(data) - pos
		if step > mediaPatternBlock {
			step = mediaPatternBlock
		}
		if remInPiece := pieceEnd - currOff; int64(step) > remInPiece {
			step = int(remInPiece)
		}
		if remInFile := m.FileSize - currOff; int64(step) > remInFile {
			step = int(remInFile)
		}
		phase := int(currOff & 0xFF)
		pat := mediaPatterns[byte(pieceIdx&0xFF)][phase : phase+step]
		sub := data[pos : pos+step]
		if !bytes.Equal(sub, pat) {
			for i, b := range sub {
				if b != pat[i] {
					return currOff + int64(i), false
				}
			}
		}
		pos += step
		currOff += int64(step)
	}
	return -1, true
}

// PieceCount returns the number of pieces for a single file of FileSize.
func (m *Media) PieceCount() int {
	pieceLen := m.PieceLen
	if pieceLen <= 0 {
		pieceLen = DefaultPieceLen
	}
	if m.FileSize <= 0 {
		return 0
	}
	return int((m.FileSize + pieceLen - 1) / pieceLen)
}

// TorrentPieceCount returns the total number of pieces in the entire multi-file torrent (2 * FileSize).
func (m *Media) TorrentPieceCount() int {
	pieceLen := m.PieceLen
	if pieceLen <= 0 {
		pieceLen = DefaultPieceLen
	}
	if m.FileSize <= 0 {
		return 0
	}
	return int((2*m.FileSize + pieceLen - 1) / pieceLen)
}

// PieceIndex returns the piece index containing the given offset.
func (m *Media) PieceIndex(off int64) int {
	pieceLen := m.PieceLen
	if pieceLen <= 0 {
		pieceLen = DefaultPieceLen
	}
	if off < 0 {
		return 0
	}
	return int(off / pieceLen)
}

// PieceRange returns the byte range [startOff, endOff) within a single file for the given piece index.
func (m *Media) PieceRange(pieceIdx int) (startOff, endOff int64) {
	pieceLen := m.PieceLen
	if pieceLen <= 0 {
		pieceLen = DefaultPieceLen
	}
	startOff = int64(pieceIdx) * pieceLen
	if startOff >= m.FileSize {
		return m.FileSize, m.FileSize
	}
	endOff = startOff + pieceLen
	if endOff > m.FileSize {
		endOff = m.FileSize
	}
	return startOff, endOff
}

// TorrentPieceRange returns the byte range [startOff, endOff) within the whole torrent (2 * FileSize).
func (m *Media) TorrentPieceRange(pieceIdx int) (startOff, endOff int64) {
	pieceLen := m.PieceLen
	if pieceLen <= 0 {
		pieceLen = DefaultPieceLen
	}
	totalSize := 2 * m.FileSize
	startOff = int64(pieceIdx) * pieceLen
	if startOff >= totalSize {
		return totalSize, totalSize
	}
	endOff = startOff + pieceLen
	if endOff > totalSize {
		endOff = totalSize
	}
	return startOff, endOff
}
