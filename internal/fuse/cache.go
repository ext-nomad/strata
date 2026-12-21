package fuse

import (
	"container/list"
	"sync"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/hanwen/go-fuse/v2/fuse"
)

// --- LRUCache (Metadata Cache) ---

const numLRUShards = 32

// LRUCache splits metadata cache into 32 shards to minimize mutex contention.
type LRUCache struct {
	shards    []*simpleLRUCache
	shardMask uint64
}

// CacheStats contains memory usage and entry metrics for LRUCache.
type CacheStats struct {
	Size     int64
	Capacity int64
	Entries  int
}

// NewLRUCache creates a new sharded LRUCache with given total capacity and TTL.
func NewLRUCache(capacity int64, ttl time.Duration) *LRUCache {
	shards := make([]*simpleLRUCache, numLRUShards)
	shardCap := capacity / numLRUShards
	if shardCap == 0 {
		shardCap = 1024 * 1024 // min 1MB per shard
	}

	for i := 0; i < numLRUShards; i++ {
		shards[i] = newSimpleLRUCache(shardCap, ttl)
	}

	return &LRUCache{
		shards:    shards,
		shardMask: numLRUShards - 1,
	}
}

func (c *LRUCache) getShard(key string) *simpleLRUCache {
	return c.shards[xxhash.Sum64String(key)&c.shardMask]
}

// Get retrieves metadata for a key from the cache.
func (c *LRUCache) Get(key string) (*Metadata, bool) {
	return c.getShard(key).Get(key)
}

// Put inserts or updates metadata for a key.
func (c *LRUCache) Put(key string, value *Metadata, size int64) {
	c.getShard(key).Put(key, value, size)
}

// Delete removes a key from the cache.
func (c *LRUCache) Delete(key string) bool {
	return c.getShard(key).Delete(key)
}

// Len returns the total number of entries in the cache.
func (c *LRUCache) Len() int {
	total := 0
	for _, s := range c.shards {
		total += s.Len()
	}
	return total
}

// CleanupExpired purges expired entries from all shards.
func (c *LRUCache) CleanupExpired() int {
	total := 0
	for _, s := range c.shards {
		total += s.CleanupExpired()
	}
	return total
}

// Stats returns combined size, capacity, and count statistics.
func (c *LRUCache) Stats() CacheStats {
	var totalSize, totalCap int64
	var totalEntries int
	for _, s := range c.shards {
		st := s.Stats()
		totalSize += st.Size
		totalCap += st.Capacity
		totalEntries += st.Entries
	}
	return CacheStats{
		Size:     totalSize,
		Capacity: totalCap,
		Entries:  totalEntries,
	}
}

type simpleLRUCache struct {
	capacity    int64
	currentSize int64
	ttl         time.Duration
	items       map[string]*list.Element
	order       *list.List
	mu          sync.RWMutex
}

func newSimpleLRUCache(capacity int64, ttl time.Duration) *simpleLRUCache {
	if capacity == 0 {
		capacity = 500 * 1024 * 1024
	}
	if ttl == 0 {
		ttl = 24 * time.Hour
	}

	return &simpleLRUCache{
		capacity: capacity,
		ttl:      ttl,
		items:    make(map[string]*list.Element),
		order:    list.New(),
	}
}

func (c *simpleLRUCache) Get(key string) (*Metadata, bool) {
	c.mu.RLock()
	elem, exists := c.items[key]
	if !exists {
		c.mu.RUnlock()
		return nil, false
	}

	entry := elem.Value.(*cacheEntry)

	if time.Now().After(entry.expiresAt) {
		c.mu.RUnlock()
		c.mu.Lock()
		if elem, exists := c.items[key]; exists {
			fresh := elem.Value.(*cacheEntry)
			if time.Now().After(fresh.expiresAt) {
				c.removeElement(elem)
				c.mu.Unlock()
				return nil, false
			}
			val := fresh.value
			c.mu.Unlock()
			return val, true
		}
		c.mu.Unlock()
		return nil, false
	}

	val := entry.value

	if time.Since(entry.lastPromoted) > 10*time.Second {
		c.mu.RUnlock()
		c.mu.Lock()
		if elem, exists := c.items[key]; exists {
			c.order.MoveToFront(elem)
			elem.Value.(*cacheEntry).lastPromoted = time.Now()
		}
		c.mu.Unlock()
	} else {
		c.mu.RUnlock()
	}

	return val, true
}

func (c *simpleLRUCache) Put(key string, value *Metadata, size int64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, exists := c.items[key]; exists {
		entry := elem.Value.(*cacheEntry)
		c.currentSize -= entry.size
		c.currentSize += size
		entry.value = value
		entry.size = size
		entry.expiresAt = time.Now().Add(c.ttl)
		entry.lastPromoted = time.Now()
		c.order.MoveToFront(elem)
		return
	}

	for c.currentSize+size > c.capacity && c.order.Len() > 0 {
		oldest := c.order.Back()
		if oldest != nil {
			c.removeElement(oldest)
		}
	}

	entry := &cacheEntry{
		key:          key,
		value:        value,
		size:         size,
		expiresAt:    time.Now().Add(c.ttl),
		lastPromoted: time.Now(),
	}

	elem := c.order.PushFront(entry)
	c.items[key] = elem
	c.currentSize += size
}

func (c *simpleLRUCache) Delete(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.items[key]
	if !ok {
		return false
	}
	c.removeElement(elem)
	return true
}

func (c *simpleLRUCache) removeElement(elem *list.Element) {
	if elem == nil {
		return
	}
	entry := elem.Value.(*cacheEntry)
	delete(c.items, entry.key)
	c.order.Remove(elem)
	c.currentSize -= entry.size
}

func (c *simpleLRUCache) CleanupExpired() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	removed := 0
	var toRemove []*list.Element

	for elem := c.order.Front(); elem != nil; elem = elem.Next() {
		entry := elem.Value.(*cacheEntry)
		if now.After(entry.expiresAt) {
			toRemove = append(toRemove, elem)
		}
	}

	for _, elem := range toRemove {
		c.removeElement(elem)
		removed++
	}

	return removed
}

func (c *simpleLRUCache) Stats() CacheStats {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return CacheStats{
		Size:     c.currentSize,
		Capacity: c.capacity,
		Entries:  c.order.Len(),
	}
}

func (c *simpleLRUCache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.order.Len()
}

type cacheEntry struct {
	key          string
	value        *Metadata
	size         int64
	expiresAt    time.Time
	lastPromoted time.Time
}

// --- DirCache (Directory Listings Cache) ---

// DirCacheEntry holds cached directory entries.
type DirCacheEntry struct {
	Entries   []fuse.DirEntry
	ExpiresAt time.Time
}

// DirCache provides a thread-safe cache for directory listings.
type DirCache struct {
	cache       map[string]DirCacheEntry
	generations map[string]uint64
	mu          sync.RWMutex
	ttl         time.Duration
}

// NewDirCache creates a new directory cache.
func NewDirCache(ttl time.Duration) *DirCache {
	return &DirCache{
		cache:       make(map[string]DirCacheEntry),
		generations: make(map[string]uint64),
		ttl:         ttl,
	}
}

// Get retrieves entries for a path if they exist and aren't expired.
func (dc *DirCache) Get(path string) ([]fuse.DirEntry, bool) {
	dc.mu.RLock()
	entry, exists := dc.cache[path]
	dc.mu.RUnlock()

	if !exists {
		return nil, false
	}

	if time.Now().After(entry.ExpiresAt) {
		dc.mu.Lock()
		if cur, ok := dc.cache[path]; ok {
			if time.Now().After(cur.ExpiresAt) {
				delete(dc.cache, path)
				dc.generations[path]++
				dc.mu.Unlock()
				return nil, false
			}
			entries := cur.Entries
			dc.mu.Unlock()
			return entries, true
		}
		dc.mu.Unlock()
		return nil, false
	}

	return entry.Entries, true
}

// Generation snapshots a path's invalidation counter.
func (dc *DirCache) Generation(path string) uint64 {
	dc.mu.RLock()
	defer dc.mu.RUnlock()
	return dc.generations[path]
}

// PutIfGeneration stores entries only when the path has not been invalidated since
// the generation was taken. Reports whether the listing was stored.
func (dc *DirCache) PutIfGeneration(path string, entries []fuse.DirEntry, generation uint64) bool {
	dc.mu.Lock()
	defer dc.mu.Unlock()

	if dc.generations[path] != generation {
		return false
	}
	dc.putLocked(path, entries)
	return true
}

// Put stores entries for a path.
func (dc *DirCache) Put(path string, entries []fuse.DirEntry) {
	dc.mu.Lock()
	defer dc.mu.Unlock()
	dc.putLocked(path, entries)
}

func (dc *DirCache) putLocked(path string, entries []fuse.DirEntry) {
	entriesCopy := make([]fuse.DirEntry, len(entries))
	copy(entriesCopy, entries)

	dc.cache[path] = DirCacheEntry{
		Entries:   entriesCopy,
		ExpiresAt: time.Now().Add(dc.ttl),
	}
}

// Delete removes an entry and bumps its generation.
func (dc *DirCache) Delete(path string) {
	dc.mu.Lock()
	delete(dc.cache, path)
	dc.generations[path]++
	dc.mu.Unlock()
}

// CleanupExpired purges expired entries.
func (dc *DirCache) CleanupExpired() {
	dc.mu.Lock()
	defer dc.mu.Unlock()

	now := time.Now()
	for path, entry := range dc.cache {
		if now.After(entry.ExpiresAt) {
			delete(dc.cache, path)
		}
	}
}
