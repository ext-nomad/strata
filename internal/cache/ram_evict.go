package cache

import (
	"cmp"
	"math"
	"slices"
	"sync/atomic"
	"time"

	"strata/internal/policy"
)

const (
	activeStaleThreshold = 60 * time.Second
	staleThreshold       = 120 * time.Second
)

type evictionGroup struct {
	path   string
	reason string
}

func (r *RAM) protectedWindow(path string, playheadCount int) (start, end int64, ok bool) {
	v, found := r.playheads.Load(path)
	if !found {
		return 0, 0, false
	}
	if playheadCount < 1 {
		playheadCount = 1
	}
	playhead := v.(*atomic.Int64).Load()
	effectiveBudget := r.budget.Load() / int64(playheadCount)
	chunkSize := r.effectiveChunkSize(path)
	margin := r.rewindMargin.Load()
	if playheadCount > 1 && margin > effectiveBudget/4 {
		margin = effectiveBudget / 4
	}
	if margin > effectiveBudget {
		margin = effectiveBudget
	}
	start = max(int64(0), playhead-margin)
	lead := policy.LeadWindowFromRewind(effectiveBudget, chunkSize, margin)
	return start, playhead + lead, true
}

func (r *RAM) isBufferProtected(key chunkKey, buf *raBuffer, playheadCount int) bool {
	if buf == nil {
		return false
	}
	p := key.path
	protStart, protEnd, hasPlayhead := r.protectedWindow(p, playheadCount)
	if !hasPlayhead {
		return false
	}
	return (buf.End >= protStart && buf.Start <= protEnd) || r.isBufferEdgePinned(p, buf)
}

func (r *RAM) evictShardBudget(shard *ramShard, newUsed, globalLimit int64, preserveKey chunkKey) (int64, map[string]int64, bool) {
	if newUsed <= globalLimit {
		return newUsed, nil, false
	}

	playheadCount := r.PlayheadCount()

	newOrder := shard.order[:0]
	var evictedByPath map[string]int64
	for _, v := range shard.order {
		buf, ok := shard.buffers[v]
		if !ok {
			continue
		}
		if newUsed > globalLimit && v != preserveKey && !r.isBufferProtected(v, buf, playheadCount) {
			evictedSize := int64(len(buf.Data))
			delete(shard.buffers, v)
			newUsed = r.used.Add(-evictedSize)
			r.recycle(buf.Data)
			if evictedByPath == nil {
				evictedByPath = make(map[string]int64)
			}
			evictedByPath[v.path] += evictedSize
		} else {
			newOrder = append(newOrder, v)
		}
	}
	clear(shard.order[len(newOrder):])
	shard.order = newOrder

	if newUsed > globalLimit {
		if buf, ok := shard.buffers[preserveKey]; ok {
			buf.preserveOnce = true
		}
		return newUsed, evictedByPath, true
	}

	return newUsed, evictedByPath, false
}

func (r *RAM) reportEviction(path, reason string, size int64) {
	r.evictedBytes.Add(size)
	r.evictedEvents.Add(1)
	if r.logger != nil {
		if reason == "budget" || reason == "stale" {
			r.logger.Debugf("[RaCache] Evicted %d bytes for %s (reason: %s)", size, path, reason)
		} else {
			r.logger.Infof("[RaCache] Evicted %d bytes for %s (reason: %s)", size, path, reason)
		}
	}
}

func (r *RAM) reportEvictions(evicted map[evictionGroup]int64) {
	for group, size := range evicted {
		r.reportEviction(group.path, group.reason, size)
	}
}

func (r *RAM) scheduleGlobalEviction() {
	r.evictMu.Lock()
	r.evictPending = true
	if r.evictRunning {
		r.evictMu.Unlock()
		return
	}
	r.evictRunning = true
	done := make(chan struct{})
	r.evictDone = done
	r.evictMu.Unlock()

	go func() {
		for {
			r.evictMu.Lock()
			r.evictPending = false
			r.evictMu.Unlock()

			r.runGlobalEviction()

			r.evictMu.Lock()
			if !r.evictPending {
				r.evictRunning = false
				close(done)
				r.evictMu.Unlock()
				return
			}
			r.evictMu.Unlock()
		}
	}()
}

type evictCandidate struct {
	key        chunkKey
	shard      *ramShard
	distance   int64
	tier       int // 0: no playhead or behind playhead (buf.End < playhead); 1: ahead of playhead (buf.Start > playhead)
	preserved  bool
	edgePinned bool
}

func (r *RAM) evictFurthestOverBudget(globalLimit int64, evicted map[evictionGroup]int64, preserved map[chunkKey]struct{}) {
	var candidates []evictCandidate
	for _, s := range r.shards {
		s.mu.Lock()
		for key, buf := range s.buffers {
			var playhead int64
			hasPlayhead := false
			if v, found := r.playheads.Load(key.path); found {
				playhead = v.(*atomic.Int64).Load()
				hasPlayhead = true
			}
			if hasPlayhead && buf.Start <= playhead && buf.End >= playhead {
				continue
			}

			isPreserved := buf.preserveOnce
			if buf.preserveOnce {
				buf.preserveOnce = false
			}
			if !isPreserved && len(preserved) > 0 {
				_, isPreserved = preserved[key]
			}

			var tier int
			var distance int64
			switch {
			case !hasPlayhead:
				tier = 0
				distance = math.MaxInt64
			case buf.End < playhead:
				tier = 0
				distance = playhead - buf.End
			default:
				tier = 1
				distance = buf.Start - playhead
			}

			candidates = append(candidates, evictCandidate{
				key:        key,
				shard:      s,
				distance:   distance,
				tier:       tier,
				preserved:  isPreserved,
				edgePinned: r.isBufferEdgePinned(key.path, buf),
			})
		}
		s.mu.Unlock()
	}

	slices.SortFunc(candidates, func(a, b evictCandidate) int {
		if a.edgePinned != b.edgePinned {
			if !a.edgePinned {
				return -1
			}
			return 1
		}
		if a.preserved != b.preserved {
			if !a.preserved {
				return -1
			}
			return 1
		}
		if a.tier != b.tier {
			return cmp.Compare(a.tier, b.tier)
		}
		if res := cmp.Compare(b.distance, a.distance); res != 0 {
			return res
		}
		if a.key.path != b.key.path {
			return cmp.Compare(a.key.path, b.key.path)
		}
		return cmp.Compare(a.key.idx, b.key.idx)
	})

	for _, c := range candidates {
		if r.used.Load() <= globalLimit {
			break
		}
		c.shard.mu.Lock()
		if r.used.Load() <= globalLimit {
			c.shard.mu.Unlock()
			break
		}
		buf, ok := c.shard.buffers[c.key]
		if !ok {
			c.shard.mu.Unlock()
			continue
		}

		if v, found := r.playheads.Load(c.key.path); found {
			currentPlayhead := v.(*atomic.Int64).Load()
			if buf.Start <= currentPlayhead && buf.End >= currentPlayhead {
				c.shard.mu.Unlock()
				continue
			}
		}

		delete(c.shard.buffers, c.key)
		r.removeOrder(c.shard, c.key)
		size := int64(len(buf.Data))
		r.used.Add(-size)
		r.recycle(buf.Data)
		evicted[evictionGroup{path: c.key.path, reason: "budget"}] += size
		c.shard.mu.Unlock()
	}
}

func (r *RAM) runGlobalEviction() {
	now := time.Now().UnixNano()
	playheadCount := r.PlayheadCount()
	hasActivePlayheads := playheadCount > 0
	globalLimit := r.budget.Load()

	evicted := map[evictionGroup]int64{}
	var preserved map[chunkKey]struct{}

	for _, s := range r.shards {
		s.mu.Lock()
		newOrder := s.order[:0]
		for _, key := range s.order {
			buf, ok := s.buffers[key]
			if !ok {
				continue
			}

			if buf.preserveOnce {
				buf.preserveOnce = false
				if preserved == nil {
					preserved = make(map[chunkKey]struct{})
				}
				preserved[key] = struct{}{}
				newOrder = append(newOrder, key)
				continue
			}

			p := key.path
			protStart, protEnd, hasPlayhead := r.protectedWindow(p, playheadCount)
			protected := hasPlayhead && ((buf.End >= protStart && buf.Start <= protEnd) || r.isBufferEdgePinned(p, buf))
			keep := true
			reason := ""
			switch {
			case protected:
				keep = true
			case hasActivePlayheads && !hasPlayhead:
				keep = false
				reason = "other-path"
			default:
				threshold := staleThreshold
				if hasPlayhead {
					threshold = activeStaleThreshold
				}
				lastAcc := buf.LastAccess.Load()
				if now-lastAcc > threshold.Nanoseconds() {
					keep = false
					reason = "stale"
				}
			}

			if !keep {
				size := int64(len(buf.Data))
				delete(s.buffers, key)
				r.used.Add(-size)
				r.recycle(buf.Data)
				evicted[evictionGroup{path: p, reason: reason}] += size
			} else {
				newOrder = append(newOrder, key)
			}
		}
		clear(s.order[len(newOrder):])
		s.order = newOrder
		s.mu.Unlock()
	}

	if r.used.Load() > globalLimit {
		r.evictFurthestOverBudget(globalLimit, evicted, preserved)
	}

	r.reportEvictions(evicted)
}
