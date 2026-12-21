package fuse

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// StartupCacheBuilder pre-populates metadata cache at startup.
type StartupCacheBuilder struct {
	sourcePath string
	metaCache  *LRUCache
	inodeMap   *InodeMap
	logger     *log.Logger

	mu             sync.Mutex
	filesProcessed int
	filesSkipped   int
	errors         int
	startTime      time.Time
	foundFiles     map[string]bool
	wg             sync.WaitGroup
}

// NewStartupCacheBuilder creates a new startup cache builder.
func NewStartupCacheBuilder(
	sourcePath string,
	metaCache *LRUCache,
	inodeMap *InodeMap,
	logger *log.Logger,
) *StartupCacheBuilder {
	return &StartupCacheBuilder{
		sourcePath: sourcePath,
		metaCache:  metaCache,
		inodeMap:   inodeMap,
		logger:     logger,
		startTime:  time.Now(),
		foundFiles: make(map[string]bool),
	}
}

// NewStartupCacheBuilderFromFS constructs a builder using the FS configuration.
func NewStartupCacheBuilderFromFS(fsys *FS) *StartupCacheBuilder {
	cfg := fsys.Config()
	return NewStartupCacheBuilder(
		cfg.SourcePath,
		cfg.MetaCache,
		cfg.InodeMap,
		fsys.stdLogger,
	)
}

// Start begins background cache population with support for cancellation.
func (b *StartupCacheBuilder) Start(ctx context.Context) {
	if b.logger != nil {
		b.logger.Printf("Starting cache pre-population from %s", b.sourcePath)
	}

	b.wg.Add(1)
	go func() {
		defer b.wg.Done()

		if ctx.Err() != nil {
			return
		}

		moviesPath := filepath.Join(b.sourcePath, "movies")
		if _, err := os.Stat(moviesPath); err == nil {
			b.processDirectory(ctx, moviesPath, false)
		}

		if ctx.Err() != nil {
			return
		}

		tvPath := filepath.Join(b.sourcePath, "tv")
		if _, err := os.Stat(tvPath); err == nil {
			b.processDirectory(ctx, tvPath, true)
		}

		if ctx.Err() != nil {
			return
		}

		duration := time.Since(b.startTime)
		b.mu.Lock()
		processed := b.filesProcessed
		skipped := b.filesSkipped
		errors := b.errors
		b.mu.Unlock()

		if b.logger != nil {
			b.logger.Printf("Cache pre-population complete: %d processed, %d skipped, %d errors in %v",
				processed, skipped, errors, duration)
		}

		if b.metaCache != nil && b.logger != nil {
			stats := b.metaCache.Stats()
			b.logger.Printf("Cache after startup: %d entries, %.2f MB used of %.2f MB capacity",
				stats.Entries, float64(stats.Size)/(1024*1024), float64(stats.Capacity)/(1024*1024))
		}

		if b.inodeMap != nil {
			b.mu.Lock()
			foundSet := b.foundFiles
			b.mu.Unlock()

			pruned := b.inodeMap.PruneMissing(foundSet)
			if pruned > 0 && b.logger != nil {
				b.logger.Printf("Startup GC: Pruned %d ghost inodes", pruned)
			}

			if b.inodeMap.IsDirty() {
				if err := b.inodeMap.SaveToDisk(); err != nil && b.logger != nil {
					b.logger.Printf("InodeMap: Post-startup save error: %v", err)
				}
			}
		}
	}()
}

// Wait blocks until the startup cache population completes.
func (b *StartupCacheBuilder) Wait() {
	b.wg.Wait()
}

func (b *StartupCacheBuilder) processDirectory(ctx context.Context, dirPath string, recursive bool) {
	sem := make(chan struct{}, 10)
	var wg sync.WaitGroup

	err := filepath.Walk(dirPath, func(path string, info os.FileInfo, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if b.logger != nil {
				b.logger.Printf("Startup cache: error accessing %s: %v", path, err)
			}
			b.incrementErrors()
			return nil
		}

		if info.IsDir() {
			if !recursive && path != dirPath {
				return filepath.SkipDir
			}
			if b.inodeMap != nil && path != b.sourcePath {
				b.inodeMap.GetDirInode(path)
			}
			return nil
		}

		if filepath.Ext(path) != ".mkv" {
			return nil
		}

		if b.metaCache != nil {
			if _, ok := b.metaCache.Get(path); ok {
				b.incrementSkipped(path)
				return nil
			}
		}

		wg.Add(1)
		sem <- struct{}{}

		go func(filePath string) {
			defer wg.Done()
			defer func() { <-sem }()
			if ctx.Err() != nil {
				return
			}
			b.processFile(filePath)
		}(path)

		return nil
	})

	if err != nil && b.logger != nil && ctx.Err() == nil {
		b.logger.Printf("Startup cache: error walking %s: %v", dirPath, err)
		b.incrementErrors()
	}

	wg.Wait()
}

func (b *StartupCacheBuilder) processFile(path string) {
	fileMeta, err := ReadMetadataFromFile(path)
	if err != nil {
		if b.logger != nil {
			b.logger.Printf("Startup cache: error reading metadata for %s: %v", path, err)
		}
		b.incrementErrors()
		return
	}

	meta := &Metadata{
		URL:    fileMeta.URL,
		Magnet: fileMeta.Magnet,
		Size:   fileMeta.Size,
		Mtime:  fileMeta.Mtime,
		Path:   fileMeta.Path,
		ImdbID: fileMeta.ImdbID,
	}

	size := ApproximateMetadataSize(meta)
	if b.metaCache != nil {
		b.metaCache.Put(path, meta, size)
	}

	if b.inodeMap != nil {
		hash, idx := ExtractHashAndIndex(fileMeta.URL)
		b.inodeMap.AddFile(path, hash, idx)
	}

	b.incrementProcessed(path)
}

func (b *StartupCacheBuilder) incrementProcessed(path string) {
	b.mu.Lock()
	b.filesProcessed++
	b.foundFiles[path] = true
	b.mu.Unlock()
}

func (b *StartupCacheBuilder) incrementSkipped(path string) {
	b.mu.Lock()
	b.filesSkipped++
	b.foundFiles[path] = true
	b.mu.Unlock()
}

func (b *StartupCacheBuilder) incrementErrors() {
	b.mu.Lock()
	b.errors++
	b.mu.Unlock()
}
