package fuse

import (
	"fmt"
	"hash/fnv"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/cespare/xxhash/v2"

	"strata/internal/metadb"
)

// Inode allocation masks and constants
const (
	InodeRoot     uint64 = 1
	InodeDirMask  uint64 = 0x8000000000000000
	InodeFileMask uint64 = 0x7FFFFFFFFFFFFFFF
)

// Logger interface for compatibility
type Logger interface {
	Printf(format string, v ...interface{})
}

// InodeMap manages persistent content -> inode mapping backed by SQLite.
type InodeMap struct {
	shards         [32]*inodeShard
	shardMask      uint64
	db             *metadb.DB
	saveMu         sync.Mutex
	pendingMu      sync.Mutex
	pendingDeletes map[string]struct{}
	logger         *loggerWrapper
	dirty          int32 // atomic bool

	// Metrics
	hits   int64
	misses int64
}

type inodeShard struct {
	mu          sync.RWMutex
	fileMap     map[string]uint64 // "infohash:fileIdx" -> inode
	dirMap      map[string]uint64 // relativePath -> inode
	nameMap     map[string]string // fullPath -> "infohash:fileIdx"
	fastFileMap map[string]uint64 // "filename.mkv" -> inode
}

// NewInodeMap creates a new sharded inode map backed by SQLite.
func NewInodeMap(db *metadb.DB, logger Logger) *InodeMap {
	im := &InodeMap{
		shardMask:      31,
		db:             db,
		logger:         &loggerWrapper{logger},
		pendingDeletes: make(map[string]struct{}),
	}

	for i := range im.shards {
		im.shards[i] = &inodeShard{
			fileMap:     make(map[string]uint64),
			dirMap:      make(map[string]uint64),
			nameMap:     make(map[string]string),
			fastFileMap: make(map[string]uint64),
		}
	}

	// Pre-populate root inode in shard 0
	im.shards[0].dirMap["/"] = InodeRoot

	return im
}

func (im *InodeMap) getShard(key string) *inodeShard {
	return im.shards[xxhash.Sum64String(key)&im.shardMask]
}

func (im *InodeMap) setDirty(isDirty bool) {
	if isDirty {
		atomic.StoreInt32(&im.dirty, 1)
	} else {
		atomic.StoreInt32(&im.dirty, 0)
	}
}

// IsDirty returns whether the map has unsaved changes.
func (im *InodeMap) IsDirty() bool {
	return atomic.LoadInt32(&im.dirty) == 1
}

// loggerWrapper wraps the external logger.
type loggerWrapper struct {
	l Logger
}

func (w *loggerWrapper) Printf(format string, v ...interface{}) {
	if w.l != nil {
		w.l.Printf(format, v...)
	}
}

// LoadFromDisk loads the inode map and distributes entries across shards from SQLite.
func (im *InodeMap) LoadFromDisk() error {
	return im.loadFromDB()
}

// loadFromDB populates in-memory maps from SQLite.
func (im *InodeMap) loadFromDB() error {
	if im.db == nil {
		return nil
	}
	entries, err := im.db.LoadAll()
	if err != nil {
		return fmt.Errorf("inodemap: load from DB: %w", err)
	}

	var totalFiles, totalDirs int
	for _, e := range entries {
		switch e.Type {
		case "file":
			key := fmt.Sprintf("%s:%d", e.Infohash, e.FileIdx)
			sName := im.getShard(e.FullPath)
			sFile := im.getShard(key)
			sFast := im.getShard(e.Basename)

			sName.mu.Lock()
			sName.nameMap[e.FullPath] = key
			sName.mu.Unlock()

			sFile.mu.Lock()
			sFile.fileMap[key] = e.InodeValue
			sFile.mu.Unlock()

			sFast.mu.Lock()
			sFast.fastFileMap[e.Basename] = e.InodeValue
			sFast.mu.Unlock()

			totalFiles++
		case "dir":
			s := im.getShard(e.RelPath)
			s.mu.Lock()
			s.dirMap[e.RelPath] = e.InodeValue
			s.mu.Unlock()
			totalDirs++
		}
	}

	im.logger.Printf("InodeMap: Loaded %d files, %d dirs from StateDB", totalFiles, totalDirs)
	return nil
}

// SaveToDisk persists the inode map to SQLite.
func (im *InodeMap) SaveToDisk() error {
	if im.db == nil {
		return nil
	}
	im.saveMu.Lock()
	defer im.saveMu.Unlock()
	return im.saveToDB()
}

// saveToDB writes all shard entries to SQLite in a single transaction.
func (im *InodeMap) saveToDB() error {
	nameMap := make(map[string]string) // fullPath -> "infohash:fileIdx"
	fileMap := make(map[string]uint64) // "infohash:fileIdx" -> inode
	dirMap := make(map[string]uint64)  // relPath -> inode
	for _, s := range im.shards {
		s.mu.RLock()
		for k, v := range s.nameMap {
			nameMap[k] = v
		}
		for k, v := range s.fileMap {
			fileMap[k] = v
		}
		for k, v := range s.dirMap {
			dirMap[k] = v
		}
		s.mu.RUnlock()
	}

	im.pendingMu.Lock()
	var toDelete []string
	for p := range im.pendingDeletes {
		if _, exists := nameMap[p]; !exists {
			toDelete = append(toDelete, p)
		}
	}
	im.pendingMu.Unlock()

	tx, err := im.db.SQL().Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if len(toDelete) > 0 {
		stmtDel, err := tx.Prepare("DELETE FROM inodes WHERE type = 'file' AND full_path = ?")
		if err != nil {
			return err
		}
		defer stmtDel.Close()
		for _, fullPath := range toDelete {
			if _, err := stmtDel.Exec(fullPath); err != nil {
				return fmt.Errorf("inodemap: delete file %s: %w", fullPath, err)
			}
		}
	}

	stmtFile, err := tx.Prepare(
		"INSERT OR REPLACE INTO inodes (type, infohash, file_idx, full_path, basename, inode_value) VALUES (?, ?, ?, ?, ?, ?)")
	if err != nil {
		return err
	}
	defer stmtFile.Close()

	stmtDir, err := tx.Prepare(
		"INSERT OR REPLACE INTO inodes (type, full_path, rel_path, basename, inode_value) VALUES (?, ?, ?, ?, ?)")
	if err != nil {
		return err
	}
	defer stmtDir.Close()

	fileCount := 0
	dirCount := 0

	for fullPath, key := range nameMap {
		infohash, fileIdx := splitInodeKey(key)
		inode, ok := fileMap[key]
		if !ok {
			inode = GenerateFileInode(infohash, fileIdx)
		}
		if _, err := stmtFile.Exec("file", infohash, fileIdx, fullPath, pathBase(fullPath), int64(inode)); err != nil {
			return fmt.Errorf("inodemap: save file %s: %w", fullPath, err)
		}
		fileCount++
	}

	for relPath, inode := range dirMap {
		if _, err := stmtDir.Exec("dir", relPath, relPath, pathBase(relPath), int64(inode)); err != nil {
			return fmt.Errorf("inodemap: save dir %s: %w", relPath, err)
		}
		dirCount++
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	if len(toDelete) > 0 {
		im.pendingMu.Lock()
		for _, p := range toDelete {
			delete(im.pendingDeletes, p)
		}
		im.pendingMu.Unlock()
	}

	im.setDirty(false)
	im.logger.Printf("InodeMap: Saved %d files, %d dirs to StateDB", fileCount, dirCount)
	return nil
}

// splitInodeKey splits an "infohash:index" map key.
func splitInodeKey(key string) (string, int) {
	parts := strings.SplitN(key, ":", 2)
	if len(parts) != 2 {
		return key, 0
	}
	idx, err := strconv.Atoi(parts[1])
	if err != nil {
		return parts[0], 0
	}
	return parts[0], idx
}

// AddFile maps a virtual fullPath to an inode deterministically based on infohash and index.
func (im *InodeMap) AddFile(fullPath, infohash string, index int) uint64 {
	key := fmt.Sprintf("%s:%d", strings.ToLower(infohash), index)
	inode := GenerateFileInode(infohash, index)

	changed := false

	sFile := im.getShard(key)
	sFile.mu.Lock()
	if cur, ok := sFile.fileMap[key]; !ok || cur != inode {
		sFile.fileMap[key] = inode
		changed = true
	}
	sFile.mu.Unlock()

	sName := im.getShard(fullPath)
	sName.mu.Lock()
	if cur, ok := sName.nameMap[fullPath]; !ok || cur != key {
		sName.nameMap[fullPath] = key
		changed = true
	}
	sName.mu.Unlock()

	filename := filepath.Base(fullPath)
	sFast := im.getShard(filename)
	sFast.mu.Lock()
	if cur, ok := sFast.fastFileMap[filename]; !ok || cur != inode {
		sFast.fastFileMap[filename] = inode
		changed = true
	}
	sFast.mu.Unlock()

	im.pendingMu.Lock()
	delete(im.pendingDeletes, fullPath)
	im.pendingMu.Unlock()

	if changed {
		im.setDirty(true)
	}
	return inode
}

// AddDir allocates a deterministic inode for a directory based on its path.
func (im *InodeMap) AddDir(relativePath string) uint64 {
	if relativePath == "/" || relativePath == "" {
		return InodeRoot
	}

	s := im.getShard(relativePath)
	s.mu.Lock()
	defer s.mu.Unlock()

	if inode, ok := s.dirMap[relativePath]; ok {
		return inode
	}

	inode := GenerateDirInode(relativePath)
	s.dirMap[relativePath] = inode
	im.setDirty(true)
	return inode
}

// GetFileInode returns the inode mapped to fullPath, or 0.
func (im *InodeMap) GetFileInode(fullPath string) uint64 {
	sName := im.getShard(fullPath)
	sName.mu.RLock()
	key, ok := sName.nameMap[fullPath]
	sName.mu.RUnlock()

	if !ok {
		atomic.AddInt64(&im.misses, 1)
		return 0
	}

	sFile := im.getShard(key)
	sFile.mu.RLock()
	inode, ok := sFile.fileMap[key]
	sFile.mu.RUnlock()

	if ok {
		atomic.AddInt64(&im.hits, 1)
		return inode
	}

	atomic.AddInt64(&im.misses, 1)
	return 0
}

// GetFileInodeByName returns the inode mapped to a base filename, or 0.
func (im *InodeMap) GetFileInodeByName(filename string) uint64 {
	s := im.getShard(filename)
	s.mu.RLock()
	defer s.mu.RUnlock()

	if inode, ok := s.fastFileMap[filename]; ok {
		atomic.AddInt64(&im.hits, 1)
		return inode
	}
	atomic.AddInt64(&im.misses, 1)
	return 0
}

// GetDirInode returns the inode mapped to relativePath.
func (im *InodeMap) GetDirInode(relativePath string) uint64 {
	if relativePath == "/" || relativePath == "" {
		return InodeRoot
	}

	s := im.getShard(relativePath)
	s.mu.RLock()
	inode, ok := s.dirMap[relativePath]
	s.mu.RUnlock()

	if ok {
		return inode
	}
	return im.AddDir(relativePath)
}

// RemoveFile removes a file path mapping.
func (im *InodeMap) RemoveFile(fullPath string) {
	sName := im.getShard(fullPath)
	sName.mu.Lock()
	key, ok := sName.nameMap[fullPath]
	if ok {
		delete(sName.nameMap, fullPath)
		sName.mu.Unlock()

		sFile := im.getShard(key)
		sFile.mu.Lock()
		targetInode := sFile.fileMap[key]
		delete(sFile.fileMap, key)
		sFile.mu.Unlock()

		filename := filepath.Base(fullPath)
		sFast := im.getShard(filename)
		sFast.mu.Lock()
		if currentInode, exists := sFast.fastFileMap[filename]; exists && currentInode == targetInode {
			delete(sFast.fastFileMap, filename)
		}
		sFast.mu.Unlock()

		im.pendingMu.Lock()
		if im.pendingDeletes != nil {
			im.pendingDeletes[fullPath] = struct{}{}
		}
		im.pendingMu.Unlock()

		im.setDirty(true)
	} else {
		sName.mu.Unlock()
	}
}

// Stats returns inode mapping statistics.
func (im *InodeMap) Stats() (files, dirs, hits, misses int64) {
	for _, s := range im.shards {
		s.mu.RLock()
		files += int64(len(s.fileMap))
		dirs += int64(len(s.dirMap))
		s.mu.RUnlock()
	}
	hits = atomic.LoadInt64(&im.hits)
	misses = atomic.LoadInt64(&im.misses)
	return
}

// PruneMissing cleans up files not present in the foundFiles set.
func (im *InodeMap) PruneMissing(foundFiles map[string]bool) int {
	var toRemove []string

	for _, s := range im.shards {
		s.mu.RLock()
		for fullPath := range s.nameMap {
			if !foundFiles[fullPath] {
				toRemove = append(toRemove, fullPath)
			}
		}
		s.mu.RUnlock()
	}

	for _, path := range toRemove {
		im.RemoveFile(path)
	}

	if len(toRemove) > 0 && im.db != nil {
		pruned, err := im.db.DeleteFileInodes(toRemove)
		if err != nil {
			im.setDirty(true)
			im.logger.Printf("InodeMap: Warning - failed to prune from DB: %v", err)
		} else {
			im.pendingMu.Lock()
			for _, p := range toRemove {
				delete(im.pendingDeletes, p)
			}
			im.pendingMu.Unlock()
			if pruned > 0 {
				im.logger.Printf("InodeMap GC: Pruned %d entries from StateDB", pruned)
			}
		}
		im.logger.Printf("InodeMap GC: Pruned %d ghost entries from memory", len(toRemove))
	}
	return len(toRemove)
}

// GenerateFileInode calculates a deterministic 64-bit inode for a file.
func GenerateFileInode(infohash string, index int) uint64 {
	key := fmt.Sprintf("%s:%d", strings.ToLower(infohash), index)
	return xxhash.Sum64String(key) & InodeFileMask
}

// GenerateDirInode calculates a deterministic 64-bit inode for a directory.
func GenerateDirInode(relativePath string) uint64 {
	if relativePath == "/" || relativePath == "" {
		return InodeRoot
	}
	return xxhash.Sum64String(relativePath) | InodeDirMask
}

// HashPathToInode calculates an inode fallback from a path.
func HashPathToInode(path string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(path))
	val := h.Sum64()
	if val < 100 {
		val += 100
	}
	return val
}

func pathBase(p string) string {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' {
			return p[i+1:]
		}
	}
	return p
}

var (
	hashPattern  = regexp.MustCompile(`link=([a-fA-F0-9]{40})`)
	indexPattern = regexp.MustCompile(`index=(\d+)`)
)

// ExtractHashAndIndex extracts the torrent hash and file index from a stream URL.
func ExtractHashAndIndex(url string) (string, int) {
	hash := ""
	index := 0

	if matches := hashPattern.FindStringSubmatch(url); len(matches) > 1 {
		hash = strings.ToLower(matches[1])
	}

	if matches := indexPattern.FindStringSubmatch(url); len(matches) > 1 {
		if idx, err := strconv.Atoi(matches[1]); err == nil {
			index = idx
		}
	}

	return hash, index
}
