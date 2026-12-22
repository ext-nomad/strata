package fuse_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"

	"strata/internal/cache"
	"strata/internal/fuse"
	"strata/internal/metadb"
	"strata/internal/policy"
	"strata/internal/stream"
	"strata/internal/swarm"
	"strata/internal/telemetry"
)

// 1. TestFSIsolation: two independent *fuse.FS do not share active handles,
// ShortReadStats, InodeMap, and MetaCache.
func TestFSIsolation(t *testing.T) {
	dir := t.TempDir()

	db1, err := metadb.New(filepath.Join(dir, "db1.sqlite"), nil)
	if err != nil {
		t.Fatalf("failed to create db1: %v", err)
	}
	defer db1.Close()

	db2, err := metadb.New(filepath.Join(dir, "db2.sqlite"), nil)
	if err != nil {
		t.Fatalf("failed to create db2: %v", err)
	}
	defer db2.Close()

	fs1 := fuse.New(fuse.Config{
		SourcePath: filepath.Join(dir, "src1"),
		InodeMap:   fuse.NewInodeMap(db1, nil),
		MetaCache:  fuse.NewLRUCache(10*1024*1024, time.Hour),
		Telemetry:  telemetry.New(telemetry.Options{}),
	})
	defer fs1.Close()

	fs2 := fuse.New(fuse.Config{
		SourcePath: filepath.Join(dir, "src2"),
		InodeMap:   fuse.NewInodeMap(db2, nil),
		MetaCache:  fuse.NewLRUCache(10*1024*1024, time.Hour),
		Telemetry:  telemetry.New(telemetry.Options{}),
	})
	defer fs2.Close()

	// Inode isolation
	ino1 := fs1.Config().InodeMap.AddFile("/movies/test1.mkv", "0123456789abcdef0123456789abcdef01234567", 1)
	if ino2 := fs2.Config().InodeMap.GetFileInode("/movies/test1.mkv"); ino2 != 0 {
		t.Fatalf("expected fs2 to have 0 inode for test1.mkv, got %d", ino2)
	}
	if fs1.Config().InodeMap.GetFileInode("/movies/test1.mkv") != ino1 {
		t.Fatalf("expected fs1 to retain ino1")
	}

	// MetaCache isolation
	m1 := &fuse.Metadata{Path: "/movies/test1.mkv", URL: "http://127.0.0.1/stream?link=0123456789abcdef0123456789abcdef01234567&index=1", Size: 100 * 1024 * 1024}
	fs1.Config().MetaCache.Put(m1.Path, m1, 1000)
	if _, ok := fs2.Config().MetaCache.Get(m1.Path); ok {
		t.Fatalf("expected fs2 not to have entry in MetaCache")
	}

	// Handle and PathOpen isolation
	if fs1.IsPathOpen("/movies/test1.mkv") || fs2.IsPathOpen("/movies/test1.mkv") {
		t.Fatalf("expected neither to have open handles initially")
	}

	// ShortReadStats isolation
	c1, r1, f1 := fs1.ShortReadStats()
	c2, r2, f2 := fs2.ShortReadStats()
	if c1 != 0 || r1 != 0 || f1 != 0 || c2 != 0 || r2 != 0 || f2 != 0 {
		t.Fatalf("initial short read stats must be 0")
	}
}

// 2. TestFSCloseCancelsAsyncWake: reading on a cache miss triggers async wakeFn(ctx),
// and calling fsys.Close() cancels ctx inside wakeFn and returns without leaking goroutines.
func TestFSCloseCancelsAsyncWake(t *testing.T) {
	dir := t.TempDir()
	warmDir := filepath.Join(dir, "warm")
	if err := os.MkdirAll(warmDir, 0755); err != nil {
		t.Fatalf("failed to create warm dir: %v", err)
	}

	hash := "0123456789abcdef0123456789abcdef01234567"
	fileID := 1
	// Writing >= 1MB file directly to disk satisfies HeadReady floor (1MB)
	warmFilePath := filepath.Join(warmDir, hash+"-1.warmup")
	if err := os.WriteFile(warmFilePath, make([]byte, 1200*1024), 0644); err != nil {
		t.Fatalf("failed to write warm file: %v", err)
	}

	warm := cache.NewWarmStore(cache.WarmOptions{
		Dir:        warmDir,
		HeadSize:   2 * 1024 * 1024,
		QuotaBytes: 10 * 1024 * 1024,
	})
	defer warm.Close()

	if !warm.HeadReady(hash, fileID) {
		t.Fatalf("expected HeadReady to be true")
	}

	streamStore := cache.NewStore(nil, warm)
	mgr := stream.NewManager(stream.ManagerConfig{
		Cache:       streamStore,
		Concurrency: 2,
	})
	defer mgr.Close()

	tel := telemetry.New(telemetry.Options{})

	fsys := fuse.New(fuse.Config{
		SourcePath:     filepath.Join(dir, "movies"),
		StreamCache:    streamStore,
		Playback:       mgr.Playback(),
		SessionManager: mgr,
		Telemetry:      tel,
		SessionFactory: func(cfg stream.SessionConfig) stream.Session {
			return mgr.Open(cfg)
		},
	})

	wakeStarted := make(chan struct{})
	var wakeStartedOnce sync.Once
	var wakeCanceled atomic.Bool

	wakeFn := func(ctx context.Context, magnet string, idx int) error {
		wakeStartedOnce.Do(func() { close(wakeStarted) })
		<-ctx.Done()
		wakeCanceled.Store(true)
		return ctx.Err()
	}

	meta := &fuse.Metadata{
		Path:   filepath.Join(dir, "movies", "film.mkv"),
		URL:    "http://127.0.0.1/stream?link=" + hash + "&index=1",
		Size:   50 * 1024 * 1024,
		Magnet: "magnet:?xt=urn:btih:" + hash,
	}

	node := fsys.NewFileNode(meta, wakeFn)
	handle, _, errno := node.Open(context.Background(), syscall.O_RDONLY)
	if errno != 0 {
		t.Fatalf("Open failed: %v", errno)
	}
	fh, ok := handle.(*fuse.FileHandle)
	if !ok {
		t.Fatalf("expected *fuse.FileHandle, got %T", handle)
	}
	defer fh.Release(context.Background())

	// Open() must not trigger wakeFn.
	select {
	case <-wakeStarted:
		t.Fatalf("Open() unexpectedly triggered wakeFn")
	default:
	}

	// Trigger cache miss outside the 1200KB warm head to start lazy wake.
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		buf := make([]byte, 4096)
		_, _ = fh.Read(context.Background(), buf, 4*1024*1024)
	}()

	select {
	case <-wakeStarted:
	case <-time.After(2 * time.Second):
		t.Fatalf("async wake did not start on cache miss")
	}

	// Close fsys, which must cancel background context and wait for wake to exit
	closed := make(chan struct{})
	go func() {
		fsys.Close()
		close(closed)
	}()

	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatalf("fsys.Close() timed out waiting for async wake goroutine")
	}

	select {
	case <-readDone:
	case <-time.After(2 * time.Second):
		t.Fatalf("Read did not unblock after fsys.Close() canceled wake")
	}

	if !wakeCanceled.Load() {
		t.Fatalf("expected wakeFn to receive context cancellation on fsys.Close()")
	}
}

// 3. TestInodeMapPersistenceAndPrune: saving/loading inodes in temporary SQLite metadb.DB,
// AddFile/AddDir/RemoveFile/PruneMissing, ExtractHashAndIndex.
func TestInodeMapPersistenceAndPrune(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "inodes.db")
	db, err := metadb.New(dbPath, nil)
	if err != nil {
		t.Fatalf("failed to create metadb: %v", err)
	}
	defer db.Close()

	im := fuse.NewInodeMap(db, nil)

	hash := "0123456789abcdef0123456789abcdef01234567"
	file1Path := "/movies/Movie (2020)/movie.mkv"
	file2Path := "/movies/Other (2021)/other.mkv"
	dirPath := "/movies/Movie (2020)"

	ino1 := im.AddFile(file1Path, hash, 1)
	ino2 := im.AddFile(file2Path, hash, 2)
	dirIno := im.AddDir(dirPath)

	if ino1 == 0 || ino2 == 0 || dirIno == 0 {
		t.Fatalf("expected non-zero inodes: ino1=%d, ino2=%d, dirIno=%d", ino1, ino2, dirIno)
	}

	if err := im.SaveToDisk(); err != nil {
		t.Fatalf("failed to save inodemap to disk: %v", err)
	}

	// Load into a new InodeMap instance
	im2 := fuse.NewInodeMap(db, nil)
	if err := im2.LoadFromDisk(); err != nil {
		t.Fatalf("failed to load inodemap from disk: %v", err)
	}

	if got1 := im2.GetFileInode(file1Path); got1 != ino1 {
		t.Fatalf("loaded ino1 mismatch: got %d, want %d", got1, ino1)
	}
	if got2 := im2.GetFileInode(file2Path); got2 != ino2 {
		t.Fatalf("loaded ino2 mismatch: got %d, want %d", got2, ino2)
	}
	if gotDir := im2.GetDirInode(dirPath); gotDir != dirIno {
		t.Fatalf("loaded dirIno mismatch: got %d, want %d", gotDir, dirIno)
	}

	// Test ExtractHashAndIndex
	url := "http://127.0.0.1/stream?link=0123456789abcdef0123456789abcdef01234567&index=5&play"
	extractedHash, extractedIdx := fuse.ExtractHashAndIndex(url)
	if extractedHash != hash || extractedIdx != 5 {
		t.Fatalf("ExtractHashAndIndex failed: got (%s, %d), want (%s, 5)", extractedHash, extractedIdx, hash)
	}

	// Test PruneMissing
	found := map[string]bool{
		file1Path: true, // file2Path is missing
	}
	pruned := im2.PruneMissing(found)
	if pruned != 1 {
		t.Fatalf("expected 1 pruned file, got %d", pruned)
	}
	if im2.GetFileInode(file2Path) != 0 {
		t.Fatalf("file2Path should have been pruned from memory")
	}

	// Reload from DB and verify persistence of prune
	im3 := fuse.NewInodeMap(db, nil)
	if err := im3.LoadFromDisk(); err != nil {
		t.Fatalf("failed to reload inodemap: %v", err)
	}
	if im3.GetFileInode(file2Path) != 0 {
		t.Fatalf("file2Path should have been deleted from DB")
	}
	if im3.GetFileInode(file1Path) != ino1 {
		t.Fatalf("file1Path should remain in DB")
	}
}

// 4. TestLRUCacheAndDirCache: eviction by budget in LRUCache, TTL, generation protection PutIfGeneration in DirCache.
func TestLRUCacheAndDirCache(t *testing.T) {
	// Test LRUCache with 32 shards and small capacity to force eviction
	capBytes := int64(32 * 1024) // 32KB total => 1KB per shard
	lc := fuse.NewLRUCache(capBytes, 50*time.Millisecond)

	m1 := &fuse.Metadata{Path: "k1", URL: "http://test/1", Size: 100}
	lc.Put("k1", m1, 512)
	if got, ok := lc.Get("k1"); !ok || got.Path != "k1" {
		t.Fatalf("expected to get k1")
	}

	// Put enough unique keys of sufficient size to cause eviction
	for i := 0; i < 200; i++ {
		key := fmt.Sprintf("fill-%d", i)
		lc.Put(key, &fuse.Metadata{Path: key}, 400)
	}

	stats := lc.Stats()
	if stats.Size > stats.Capacity {
		t.Fatalf("cache size %d exceeds capacity %d", stats.Size, stats.Capacity)
	}

	// Verify that early keys were evicted
	evictedCount := 0
	for i := 0; i < 50; i++ {
		key := fmt.Sprintf("fill-%d", i)
		if _, ok := lc.Get(key); !ok {
			evictedCount++
		}
	}
	if evictedCount == 0 {
		t.Fatalf("expected some early fill-* keys to be evicted")
	}

	// Test TTL
	time.Sleep(70 * time.Millisecond)
	if _, ok := lc.Get("k1"); ok {
		t.Fatalf("k1 should have expired")
	}
	removed := lc.CleanupExpired()
	_ = removed

	// Test DirCache
	dc := fuse.NewDirCache(time.Hour)
	path := "/movies"
	gen := dc.Generation(path)

	entries := []gofuse.DirEntry{
		{Name: "film1.mkv", Mode: syscall.S_IFREG, Ino: 101, Off: 1},
	}

	if ok := dc.PutIfGeneration(path, entries, gen); !ok {
		t.Fatalf("expected PutIfGeneration to succeed")
	}

	gotEntries, ok := dc.Get(path)
	if !ok || len(gotEntries) != 1 || gotEntries[0].Name != "film1.mkv" {
		t.Fatalf("expected DirCache to return cached entries")
	}

	// Invalidation bumps generation
	dc.Delete(path)
	if _, ok := dc.Get(path); ok {
		t.Fatalf("expected path to be deleted from DirCache")
	}

	// Stale generation put should fail
	if ok := dc.PutIfGeneration(path, entries, gen); ok {
		t.Fatalf("expected PutIfGeneration with stale generation to fail")
	}
}

// 5. TestToErrno: check mapping of errors and flags.
func TestToErrno(t *testing.T) {
	if fuse.ToErrno(nil) != 0 {
		t.Fatalf("expected 0 for nil")
	}
	if fuse.ToErrno(context.Canceled) != syscall.EINTR {
		t.Fatalf("expected EINTR for context.Canceled, got %v", fuse.ToErrno(context.Canceled))
	}
	if fuse.ToErrno(context.DeadlineExceeded) != syscall.ETIMEDOUT {
		t.Fatalf("expected ETIMEDOUT for context.DeadlineExceeded, got %v", fuse.ToErrno(context.DeadlineExceeded))
	}
	if fuse.ToErrno(syscall.ENOENT) != syscall.ENOENT {
		t.Fatalf("expected ENOENT for syscall.ENOENT")
	}
	if fuse.ToErrno(os.ErrNotExist) != syscall.ENOENT {
		t.Fatalf("expected ENOENT for os.ErrNotExist")
	}
	if fuse.ToErrno(os.ErrPermission) != syscall.EPERM {
		t.Fatalf("expected EPERM for os.ErrPermission")
	}
	if fuse.ToErrno(io.EOF) != 0 {
		t.Fatalf("expected 0 for io.EOF")
	}
	if fuse.ToErrno(errors.New("arbitrary")) != syscall.EIO {
		t.Fatalf("expected EIO for arbitrary error")
	}
}

// 6. TestStartupCacheBuilderCancellation: StartupCacheBuilder.Start(ctx) + cancel() + Wait() completes cleanly.
func TestStartupCacheBuilderCancellation(t *testing.T) {
	dir := t.TempDir()
	moviesDir := filepath.Join(dir, "movies")
	if err := os.MkdirAll(moviesDir, 0755); err != nil {
		t.Fatalf("failed to create movies dir: %v", err)
	}

	builder := fuse.NewStartupCacheBuilder(dir, nil, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	builder.Start(ctx)

	done := make(chan struct{})
	go func() {
		builder.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("builder.Wait() did not complete after context cancellation")
	}
}

// 7. TestGetFileInodeFromMapFallback: with non-empty InodeMap without path, GetFileInodeFromMap returns non-zero fallback.
func TestGetFileInodeFromMapFallback(t *testing.T) {
	dir := t.TempDir()
	db, err := metadb.New(filepath.Join(dir, "inodes.db"), nil)
	if err != nil {
		t.Fatalf("failed to create metadb: %v", err)
	}
	defer db.Close()

	im := fuse.NewInodeMap(db, nil)
	im.AddFile("/existing.mkv", "0123456789abcdef0123456789abcdef01234567", 1)

	fsys := fuse.New(fuse.Config{
		InodeMap: im,
	})

	missingPath := "/missing.mkv"
	ino := fsys.GetFileInodeFromMap(missingPath)
	if ino == 0 {
		t.Fatalf("expected non-zero fallback inode for missing path, got 0")
	}
	expected := fuse.HashPathToInode(missingPath)
	if ino != expected {
		t.Fatalf("expected fallback inode %d, got %d", expected, ino)
	}

	missingDir := "/some/missing/dir"
	dirIno := fsys.GetDirInodeFromMap(missingDir)
	if dirIno == 0 {
		t.Fatalf("expected non-zero fallback dir inode, got 0")
	}
}

// 8. TestCacheConcurrentTTLAccess: concurrent Put and Get on LRUCache and DirCache with short TTL.
func TestCacheConcurrentTTLAccess(t *testing.T) {
	const (
		ttl      = 1 * time.Millisecond
		duration = 50 * time.Millisecond
		key      = "concurrent-key"
		dirPath  = "/concurrent-dir"
	)

	lc := fuse.NewLRUCache(1024*1024, ttl)
	dc := fuse.NewDirCache(ttl)

	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Workers for LRUCache
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			meta := &fuse.Metadata{Path: key, URL: fmt.Sprintf("http://stream/%d", id)}
			for {
				select {
				case <-stop:
					return
				default:
					lc.Put(key, meta, 100)
					time.Sleep(500 * time.Microsecond)
				}
			}
		}(i)

		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_, _ = lc.Get(key)
					time.Sleep(100 * time.Microsecond)
				}
			}
		}()
	}

	// Workers for DirCache
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			entries := []gofuse.DirEntry{
				{Name: fmt.Sprintf("file-%d.mkv", id), Mode: syscall.S_IFREG, Ino: uint64(100 + id)},
			}
			for {
				select {
				case <-stop:
					return
				default:
					dc.Put(dirPath, entries)
					time.Sleep(500 * time.Microsecond)
				}
			}
		}(i)

		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_, _ = dc.Get(dirPath)
					time.Sleep(100 * time.Microsecond)
				}
			}
		}()
	}

	time.Sleep(duration)
	close(stop)
	wg.Wait()

	// Synchronous Put and Get verification
	finalMeta := &fuse.Metadata{Path: key, URL: "http://stream/final"}
	lc.Put(key, finalMeta, 100)
	gotMeta, ok := lc.Get(key)
	if !ok || gotMeta == nil || gotMeta.URL != "http://stream/final" {
		t.Fatalf("expected to get final metadata from LRUCache, ok=%v, got=%+v", ok, gotMeta)
	}

	finalEntries := []gofuse.DirEntry{
		{Name: "final.mkv", Mode: syscall.S_IFREG, Ino: 999},
	}
	dc.Put(dirPath, finalEntries)
	gotEntries, ok := dc.Get(dirPath)
	if !ok || len(gotEntries) != 1 || gotEntries[0].Name != "final.mkv" {
		t.Fatalf("expected to get final entries from DirCache, ok=%v, got=%+v", ok, gotEntries)
	}
}

type mockStreamSession struct {
	fileSize    int64
	ensurePumps atomic.Int32
	shortOnce   atomic.Bool
}

func (m *mockStreamSession) ReadAt(p []byte, off int64) (int, error) {
	return m.ReadAtContext(context.Background(), p, off)
}

func (m *mockStreamSession) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	n, _, err := m.ReadAtWithSource(ctx, p, off)
	return n, err
}

func (m *mockStreamSession) ReadAtWithSource(ctx context.Context, p []byte, off int64) (int, stream.ReadSource, error) {
	if err := ctx.Err(); err != nil {
		return 0, stream.ReadSourceNetwork, err
	}
	if off >= m.fileSize {
		return 0, stream.ReadSourceRAM, io.EOF
	}
	avail := int(min(int64(len(p)), m.fileSize-off))
	if avail > 2 && m.shortOnce.CompareAndSwap(true, false) {
		avail /= 2
	}
	for i := 0; i < avail; i++ {
		p[i] = byte((off + int64(i)) & 0xff)
	}
	return avail, stream.ReadSourceRAM, nil
}

func (m *mockStreamSession) UpdateTarget(hash string, fileID int) {}

func (m *mockStreamSession) EnsurePump() {
	m.ensurePumps.Add(1)
}

func (m *mockStreamSession) Close() error { return nil }

// 9. TestFileNodeOpenReturnsDirectIO verifies FileNode.Open returns fuse.FOPEN_DIRECT_IO.
func TestFileNodeOpenReturnsDirectIO(t *testing.T) {
	fsys := fuse.New(fuse.Config{
		SourcePath: "/movies",
		Telemetry:  telemetry.New(telemetry.Options{}),
	})
	defer fsys.Close()

	meta := &fuse.Metadata{
		Path: "/movies/direct.mkv",
		URL:  "http://127.0.0.1/stream?link=0123456789abcdef0123456789abcdef01234567&index=1",
		Size: 64 * 1024 * 1024,
	}
	node := fsys.NewFileNode(meta, nil)
	handle, flags, errno := node.Open(context.Background(), syscall.O_RDONLY)
	if errno != 0 {
		t.Fatalf("Open failed: %v", errno)
	}
	if handle == nil {
		t.Fatalf("expected non-nil FileHandle")
	}
	defer func() {
		if r, ok := handle.(interface {
			Release(context.Context) syscall.Errno
		}); ok {
			_ = r.Release(context.Background())
		}
	}()

	if flags&gofuse.FOPEN_DIRECT_IO == 0 {
		t.Fatalf("expected FOPEN_DIRECT_IO flag (%#x), got %#x", gofuse.FOPEN_DIRECT_IO, flags)
	}
}

// 10. TestFileHandleConcurrentReads exercises concurrent Read(), PlayerSource getters,
// shortReadRefill, and promotion under -race on a single FileHandle.
func TestFileHandleConcurrentReads(t *testing.T) {
	const fileSize = int64(256 * 1024 * 1024)
	raCache := cache.NewRAM(16*1024*1024, 64*1024*1024, nil)
	store := cache.NewStore(raCache, nil)
	mgr := stream.NewManager(stream.ManagerConfig{
		Cache:       store,
		Concurrency: 2,
	})
	defer mgr.Close()

	sess := &mockStreamSession{fileSize: fileSize}
	sess.shortOnce.Store(true)

	fsys := fuse.New(fuse.Config{
		SourcePath:          "/movies",
		ReadAheadBudget:     64 * 1024 * 1024,
		StreamCache:         store,
		Playback:            mgr.Playback(),
		SessionManager:      mgr,
		Telemetry:           telemetry.New(telemetry.Options{}),
		SequentialTolerance: 512 * 1024,
		SessionFactory: func(cfg stream.SessionConfig) stream.Session {
			return sess
		},
	})
	defer fsys.Close()

	meta := &fuse.Metadata{
		Path:   "/movies/concurrent.mkv",
		URL:    "http://127.0.0.1/stream?link=0123456789abcdef0123456789abcdef01234567&index=1",
		Size:   fileSize,
		ImdbID: "tt1234567",
	}
	node := fsys.NewFileNode(meta, nil)
	rawHandle, flags, errno := node.Open(context.Background(), syscall.O_RDONLY)
	if errno != 0 {
		t.Fatalf("Open failed: %v", errno)
	}
	if flags&gofuse.FOPEN_DIRECT_IO == 0 {
		t.Fatalf("expected FOPEN_DIRECT_IO, got %#x", flags)
	}
	fh, ok := rawHandle.(*fuse.FileHandle)
	if !ok {
		t.Fatalf("expected *fuse.FileHandle, got %T", rawHandle)
	}
	defer fh.Release(context.Background())

	const (
		workers    = 16
		iterations = 50
		readSize   = 32 * 1024
	)

	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx := context.Background()
			buf := make([]byte, readSize)
			for i := 0; i < iterations; i++ {
				var off int64
				switch i % 4 {
				case 0:
					off = int64(i) * readSize
				case 1:
					off = int64(id*iterations+i) * 4096
				case 2:
					off = fileSize - int64((i%8+1)*readSize)
				case 3:
					off = int64(32*1024*1024) + int64(i)*readSize
				}
				res, rerr := fh.Read(ctx, buf, off)
				if rerr != 0 {
					errCh <- fmt.Errorf("worker %d iter %d Read(%d) errno=%v", id, i, off, rerr)
					return
				}
				data, status := res.Bytes(buf)
				if status != gofuse.OK {
					res.Done()
					errCh <- fmt.Errorf("worker %d iter %d Bytes status=%v", id, i, status)
					return
				}
				if len(data) != readSize {
					res.Done()
					errCh <- fmt.Errorf("worker %d iter %d short len=%d want=%d", id, i, len(data), readSize)
					return
				}
				res.Done()

				_ = fh.IsPlayer()
				_ = fh.PlayerOffset()
				_ = fh.SessionTier()
				_ = fh.LastActivity()
				_ = mgr.SessionTier(meta.Path)
				_, _ = mgr.PlayerOffset(meta.Path)
				_ = mgr.HasPlayer(meta.Path)

				if id == 0 && i == 10 {
					fh.PromoteToTier(policy.TierInferredWarm)
				}
				if id == 1 && i == 25 {
					fh.PromoteToPlayer()
				}
			}
		}(w)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatal(err)
	}

	if !fh.IsPlayer() {
		t.Fatalf("expected handle to be promoted to player")
	}
	if fh.SessionTier() < policy.TierInferredSteady {
		t.Fatalf("expected tier >= TierInferredSteady, got %v", fh.SessionTier())
	}
	if sess.ensurePumps.Load() == 0 {
		t.Fatalf("expected EnsurePump to be called upon promotion")
	}
	if ps, ok := mgr.Playback().Get(meta.Path); !ok || !ps.GetStatus() {
		t.Fatalf("expected PlaybackState to be active and healthy")
	}
}

// 11. TestOpenDoesNotCallWakeOnColdOrWarmFile verifies FileNode.Open() never invokes wakeFn
// synchronously or asynchronously on either cold or warmed files.
func TestOpenDoesNotCallWakeOnColdOrWarmFile(t *testing.T) {
	hash := "0123456789abcdef0123456789abcdef01234567"

	t.Run("ColdFile", func(t *testing.T) {
		fsys := fuse.New(fuse.Config{
			SourcePath: "/movies",
			Telemetry:  telemetry.New(telemetry.Options{}),
		})
		defer fsys.Close()

		var wakeCalls atomic.Int32
		wakeFn := func(ctx context.Context, magnet string, idx int) error {
			wakeCalls.Add(1)
			return nil
		}

		meta := &fuse.Metadata{
			Path:   "/movies/cold.mkv",
			URL:    "http://127.0.0.1/stream?link=" + hash + "&index=1",
			Size:   64 * 1024 * 1024,
			Magnet: "magnet:?xt=urn:btih:" + hash,
		}
		node := fsys.NewFileNode(meta, wakeFn)
		handle, _, errno := node.Open(context.Background(), syscall.O_RDONLY)
		if errno != 0 {
			t.Fatalf("Open failed: %v", errno)
		}
		defer func() {
			if r, ok := handle.(interface {
				Release(context.Context) syscall.Errno
			}); ok {
				_ = r.Release(context.Background())
			}
		}()

		time.Sleep(20 * time.Millisecond)
		if wakeCalls.Load() != 0 {
			t.Fatalf("expected wakeFn not to be called on cold Open(), got %d calls", wakeCalls.Load())
		}
	})

	t.Run("WarmFile", func(t *testing.T) {
		dir := t.TempDir()
		warmDir := filepath.Join(dir, "warm")
		if err := os.MkdirAll(warmDir, 0755); err != nil {
			t.Fatalf("failed to create warm dir: %v", err)
		}
		warmFilePath := filepath.Join(warmDir, hash+"-1.warmup")
		if err := os.WriteFile(warmFilePath, make([]byte, 1200*1024), 0644); err != nil {
			t.Fatalf("failed to write warm file: %v", err)
		}

		warm := cache.NewWarmStore(cache.WarmOptions{
			Dir:        warmDir,
			HeadSize:   2 * 1024 * 1024,
			QuotaBytes: 10 * 1024 * 1024,
		})
		defer warm.Close()

		if !warm.HeadReady(hash, 1) {
			t.Fatalf("expected HeadReady to be true")
		}

		fsys := fuse.New(fuse.Config{
			SourcePath:  filepath.Join(dir, "movies"),
			StreamCache: cache.NewStore(nil, warm),
			Telemetry:   telemetry.New(telemetry.Options{}),
		})
		defer fsys.Close()

		var wakeCalls atomic.Int32
		wakeFn := func(ctx context.Context, magnet string, idx int) error {
			wakeCalls.Add(1)
			return nil
		}

		meta := &fuse.Metadata{
			Path:   filepath.Join(dir, "movies", "warm.mkv"),
			URL:    "http://127.0.0.1/stream?link=" + hash + "&index=1",
			Size:   64 * 1024 * 1024,
			Magnet: "magnet:?xt=urn:btih:" + hash,
		}
		node := fsys.NewFileNode(meta, wakeFn)
		handle, _, errno := node.Open(context.Background(), syscall.O_RDONLY)
		if errno != 0 {
			t.Fatalf("Open failed: %v", errno)
		}
		defer func() {
			if r, ok := handle.(interface {
				Release(context.Context) syscall.Errno
			}); ok {
				_ = r.Release(context.Background())
			}
		}()

		time.Sleep(20 * time.Millisecond)
		if wakeCalls.Load() != 0 {
			t.Fatalf("expected wakeFn not to be called on warm Open(), got %d calls", wakeCalls.Load())
		}
	})
}

// 12. TestCacheMissSingleFlightWakeAndResolveTarget verifies that on a cache miss:
// - two concurrent Read() calls invoke wakeFn exactly once (single-flight),
// - canceling the first Read()'s context does not cancel wakeFn or fail the second Read(),
// - ResolveTargetFile re-resolves Hash and FileID and updates both FileHandle and Session.
func TestCacheMissSingleFlightWakeAndResolveTarget(t *testing.T) {
	const (
		fileSize       = int64(64 * 1024 * 1024)
		initialHash    = "0123456789abcdef0123456789abcdef01234567"
		resolvedHash   = "fedcba9876543210fedcba9876543210fedcba98"
		resolvedFileID = 7
		readSize       = 4096
	)

	raCache := cache.NewRAM(16*1024*1024, 64*1024*1024, nil)
	store := cache.NewStore(raCache, nil)
	mgr := stream.NewManager(stream.ManagerConfig{
		Cache:       store,
		Concurrency: 2,
	})
	defer mgr.Close()

	type fetchTarget struct {
		hash   string
		fileID int
	}
	var fetchMu sync.Mutex
	var fetched []fetchTarget

	var wakeCalls atomic.Int32
	wakeStarted := make(chan struct{})
	var wakeStartedOnce sync.Once
	releaseWake := make(chan struct{})

	wakeFn := func(ctx context.Context, magnet string, idx int) error {
		wakeCalls.Add(1)
		wakeStartedOnce.Do(func() { close(wakeStarted) })
		select {
		case <-releaseWake:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	fsys := fuse.New(fuse.Config{
		SourcePath:      "/movies",
		ReadAheadBudget: 64 * 1024 * 1024,
		StreamCache:     store,
		Playback:        mgr.Playback(),
		SessionManager:  mgr,
		Telemetry:       telemetry.New(telemetry.Options{}),
		SessionFactory: func(cfg stream.SessionConfig) stream.Session {
			cfg.FetchBlock = func(ctx context.Context, hash string, fileID int, off int64, buf []byte) (int, error) {
				fetchMu.Lock()
				fetched = append(fetched, fetchTarget{hash: hash, fileID: fileID})
				fetchMu.Unlock()
				for i := range buf {
					buf[i] = byte((off + int64(i)) & 0xff)
				}
				return len(buf), nil
			}
			return mgr.Open(cfg)
		},
		ResolveTargetFile: func(url string, size int64, path string) (string, int, error) {
			return resolvedHash, resolvedFileID, nil
		},
	})
	defer fsys.Close()

	meta := &fuse.Metadata{
		Path:   "/movies/singleflight.mkv",
		URL:    "http://127.0.0.1/stream?link=" + initialHash + "&index=1",
		Size:   fileSize,
		Magnet: "magnet:?xt=urn:btih:" + initialHash,
	}

	node := fsys.NewFileNode(meta, wakeFn)
	rawHandle, _, errno := node.Open(context.Background(), syscall.O_RDONLY)
	if errno != 0 {
		t.Fatalf("Open failed: %v", errno)
	}
	fh, ok := rawHandle.(*fuse.FileHandle)
	if !ok {
		t.Fatalf("expected *fuse.FileHandle, got %T", rawHandle)
	}
	defer fh.Release(context.Background())

	if wakeCalls.Load() != 0 {
		t.Fatalf("expected 0 wakeFn calls after Open(), got %d", wakeCalls.Load())
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()

	type readOutcome struct {
		errno syscall.Errno
		data  []byte
	}
	resCh1 := make(chan readOutcome, 1)
	resCh2 := make(chan readOutcome, 1)

	go func() {
		buf := make([]byte, readSize)
		res, rerr := fh.Read(ctx1, buf, 0)
		var out []byte
		if rerr == 0 && res != nil {
			d, st := res.Bytes(buf)
			if st == gofuse.OK {
				out = append([]byte(nil), d...)
			}
			res.Done()
		}
		resCh1 <- readOutcome{errno: rerr, data: out}
	}()

	go func() {
		buf := make([]byte, readSize)
		res, rerr := fh.Read(context.Background(), buf, 4*1024*1024)
		var out []byte
		if rerr == 0 && res != nil {
			d, st := res.Bytes(buf)
			if st == gofuse.OK {
				out = append([]byte(nil), d...)
			}
			res.Done()
		}
		resCh2 <- readOutcome{errno: rerr, data: out}
	}()

	select {
	case <-wakeStarted:
	case <-time.After(2 * time.Second):
		t.Fatalf("wakeFn did not start on cache miss")
	}

	// Give the second reader a moment to join the in-flight wake, then cancel the first reader.
	time.Sleep(20 * time.Millisecond)
	cancel1()

	select {
	case out1 := <-resCh1:
		if out1.errno != syscall.EINTR {
			t.Fatalf("expected EINTR for canceled first Read(), got %v", out1.errno)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("first Read() did not unblock on ctx cancellation")
	}

	// Release the shared wake call; the second Read() must succeed cleanly.
	close(releaseWake)

	select {
	case out2 := <-resCh2:
		if out2.errno != 0 {
			t.Fatalf("second Read() failed after first Read() canceled: errno=%v", out2.errno)
		}
		if len(out2.data) != readSize {
			t.Fatalf("expected %d bytes from second Read(), got %d", readSize, len(out2.data))
		}
		for i, b := range out2.data {
			want := byte((4*1024*1024 + int64(i)) & 0xff)
			if b != want {
				t.Fatalf("data mismatch at byte %d: got %d, want %d", i, b, want)
			}
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("second Read() did not complete after wake succeeded")
	}

	if calls := wakeCalls.Load(); calls != 1 {
		t.Fatalf("expected wakeFn to be called exactly once (single-flight), got %d", calls)
	}

	gotHash, gotFileID := fh.HashSnapshot()
	if gotHash != resolvedHash || gotFileID != resolvedFileID {
		t.Fatalf("expected handle target (%s, %d), got (%s, %d)", resolvedHash, resolvedFileID, gotHash, gotFileID)
	}

	fetchMu.Lock()
	defer fetchMu.Unlock()
	if len(fetched) == 0 {
		t.Fatalf("expected FetchBlock to be called for second Read()")
	}
	for i, ft := range fetched {
		if ft.hash != resolvedHash || ft.fileID != resolvedFileID {
			t.Fatalf("fetch[%d] used (%s, %d), want resolved (%s, %d)", i, ft.hash, ft.fileID, resolvedHash, resolvedFileID)
		}
	}
}

func TestEnsureWoken_SuppressesExpectedWakeFailureLogs(t *testing.T) {
	hash := "0123456789abcdef0123456789abcdef01234567"
	cases := []struct {
		name    string
		wakeErr error
		wantLog bool
	}{
		{name: "ContextCanceledSuppressed", wakeErr: context.Canceled, wantLog: false},
		{name: "ClosedWhileWakingSuppressed", wakeErr: swarm.ErrTorrentClosedWhileWaking, wantLog: false},
		{name: "MetadataTimeoutLogged", wakeErr: swarm.ErrMetadataTimeout, wantLog: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logBuf strings.Builder
			var mu sync.Mutex
			syncWriter := &lockedStringBuilder{mu: &mu, sb: &logBuf}
			stdLogger := log.New(syncWriter, "", 0)

			mgr := stream.NewManager(stream.ManagerConfig{})
			defer mgr.Close()

			fsys := fuse.New(fuse.Config{
				SourcePath:     "/movies",
				StdLogger:      stdLogger,
				SessionManager: mgr,
				Playback:       mgr.Playback(),
				Telemetry:      telemetry.New(telemetry.Options{}),
				SessionFactory: func(cfg stream.SessionConfig) stream.Session {
					return mgr.Open(cfg)
				},
			})
			defer fsys.Close()

			wakeFn := func(ctx context.Context, magnet string, idx int) error {
				return tc.wakeErr
			}

			meta := &fuse.Metadata{
				Path:   "/movies/" + tc.name + ".mkv",
				URL:    "http://127.0.0.1/stream?link=" + hash + "&index=1",
				Size:   64 * 1024 * 1024,
				Magnet: "magnet:?xt=urn:btih:" + hash,
			}
			node := fsys.NewFileNode(meta, wakeFn)
			rawFH, _, errno := node.Open(context.Background(), uint32(syscall.O_RDONLY))
			if errno != 0 {
				t.Fatalf("Open failed: errno=%v", errno)
			}
			fh := rawFH.(*fuse.FileHandle)
			defer fh.Release(context.Background())

			buf := make([]byte, 4096)
			_, rerr := fh.Read(context.Background(), buf, 0)
			if rerr == 0 {
				t.Fatalf("expected Read error on failed wake")
			}

			fsys.Close()
			mu.Lock()
			logged := logBuf.String()
			mu.Unlock()

			hasWakeFailed := strings.Contains(logged, "wake failed")
			if hasWakeFailed != tc.wantLog {
				t.Fatalf("wake failed logged=%v, want %v; log=%q", hasWakeFailed, tc.wantLog, logged)
			}
		})
	}
}

type lockedStringBuilder struct {
	mu *sync.Mutex
	sb *strings.Builder
}

func (w *lockedStringBuilder) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.sb.Write(p)
}
