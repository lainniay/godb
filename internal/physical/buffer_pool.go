package physical

import (
	"bytes"
	"math/bits"
	"sync"
	"sync/atomic"
)

const bufferCacheLineSize = 128

type bufferPool struct {
	shards         []bufferShard
	mask           PageID
	bypassedMisses atomic.Uint64
}

type cacheKey struct {
	id  PageID
	lsn uint64
}

type bufferShard struct {
	mu        sync.Mutex
	capacity  int
	entries   map[cacheKey]*lruEntry
	head      *lruEntry
	tail      *lruEntry
	hits      atomic.Uint64
	misses    atomic.Uint64
	evictions atomic.Uint64
	// 相邻分片的热字段至少相隔一个缓存行，无需依赖分片数组的起始地址对齐
	_ [bufferCacheLineSize]byte
}

type lruEntry struct {
	key        cacheKey
	data       []byte
	prev, next *lruEntry
}

func newBufferPool(pages, shardCount int) *bufferPool {
	pool := new(bufferPool)
	if pages == 0 {
		return pool
	}
	maxShards := 1 << (bits.Len(uint(pages)) - 1)
	shardCount = min(shardCount, maxShards)
	shardCount = 1 << bits.Len(uint(shardCount-1))
	pool.shards = make([]bufferShard, shardCount)
	pool.mask = PageID(shardCount - 1)
	for i := range pool.shards {
		shard := &pool.shards[i]
		shard.capacity = pages / shardCount
		if i < pages%shardCount {
			shard.capacity++
		}
		shard.entries = make(map[cacheKey]*lruEntry)
	}
	return pool
}

func (p *bufferPool) get(key cacheKey) ([]byte, bool) {
	if len(p.shards) == 0 {
		p.bypassedMisses.Add(1)
		return nil, false
	}
	shard := &p.shards[key.id&p.mask]
	shard.mu.Lock()
	entry := shard.entries[key]
	if entry == nil {
		shard.mu.Unlock()
		shard.misses.Add(1)
		return nil, false
	}
	shard.promote(entry)
	// 缓存中的页切片不可变，复制可在释放分片锁后完成
	data := entry.data
	shard.mu.Unlock()
	shard.hits.Add(1)
	return bytes.Clone(data), true
}

func (p *bufferPool) put(key cacheKey, data []byte) {
	if len(p.shards) == 0 {
		return
	}
	p.shards[key.id&p.mask].putOwned(key, bytes.Clone(data))
}

// putOwned 接管 data，调用方此后不得修改该切片
func (p *bufferPool) putOwned(key cacheKey, data []byte) {
	if len(p.shards) == 0 {
		return
	}
	p.shards[key.id&p.mask].putOwned(key, data)
}

func (s *bufferShard) putOwned(key cacheKey, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry := s.entries[key]; entry != nil {
		entry.data = data
		s.promote(entry)
		return
	}
	if len(s.entries) == s.capacity {
		s.remove(s.tail)
		s.evictions.Add(1)
	}
	entry := &lruEntry{
		key:  key,
		data: data,
	}
	s.entries[key] = entry
	s.pushFront(entry)
}

func (p *bufferPool) promoteToBase(id PageID, versions []pageVersion) {
	if len(p.shards) == 0 {
		return
	}
	shard := &p.shards[id&p.mask]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	base := cacheKey{
		id: id,
	}
	shard.invalidate(base)
	for _, version := range versions[:len(versions)-1] {
		shard.invalidate(cacheKey{
			id:  id,
			lsn: version.lsn,
		})
	}
	flushed := cacheKey{
		id:  id,
		lsn: versions[len(versions)-1].lsn,
	}
	if entry := shard.entries[flushed]; entry != nil {
		delete(shard.entries, flushed)
		entry.key = base
		shard.entries[base] = entry
	}
}

func (p *bufferPool) invalidateVersions(id PageID, versions []pageVersion) {
	if len(p.shards) == 0 {
		return
	}
	shard := &p.shards[id&p.mask]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	shard.invalidate(cacheKey{
		id: id,
	})
	for _, version := range versions {
		shard.invalidate(cacheKey{
			id:  id,
			lsn: version.lsn,
		})
	}
}

func (p *bufferPool) invalidateBaseFrom(minID PageID) {
	for i := range p.shards {
		shard := &p.shards[i]
		shard.mu.Lock()
		for key, entry := range shard.entries {
			if key.lsn == 0 && key.id >= minID {
				shard.remove(entry)
			}
		}
		shard.mu.Unlock()
	}
}

func (s *bufferShard) invalidate(key cacheKey) {
	if entry := s.entries[key]; entry != nil {
		s.remove(entry)
	}
}

func (p *bufferPool) stats() (hits, misses, evictions uint64) {
	misses = p.bypassedMisses.Load()
	for i := range p.shards {
		shard := &p.shards[i]
		hits += shard.hits.Load()
		misses += shard.misses.Load()
		evictions += shard.evictions.Load()
	}
	return hits, misses, evictions
}

func (s *bufferShard) pushFront(entry *lruEntry) {
	entry.prev, entry.next = nil, s.head
	if s.head == nil {
		s.tail = entry
	} else {
		s.head.prev = entry
	}
	s.head = entry
}

func (s *bufferShard) unlink(entry *lruEntry) {
	if entry.prev == nil {
		s.head = entry.next
	} else {
		entry.prev.next = entry.next
	}
	if entry.next == nil {
		s.tail = entry.prev
	} else {
		entry.next.prev = entry.prev
	}
}

func (s *bufferShard) promote(entry *lruEntry) {
	if s.head != entry {
		s.unlink(entry)
		s.pushFront(entry)
	}
}

func (s *bufferShard) remove(entry *lruEntry) {
	s.unlink(entry)
	delete(s.entries, entry.key)
}
