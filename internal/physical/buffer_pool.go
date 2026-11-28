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

type bufferShard struct {
	mu        sync.Mutex
	capacity  int
	entries   map[PageID]*lruEntry
	head      *lruEntry
	tail      *lruEntry
	hits      atomic.Uint64
	misses    atomic.Uint64
	evictions atomic.Uint64
	// 相邻分片的热字段至少相隔一个缓存行，无需依赖分片数组的起始地址对齐
	_ [bufferCacheLineSize]byte
}

type lruEntry struct {
	id         PageID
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
		shard.entries = make(map[PageID]*lruEntry)
	}
	return pool
}

func (p *bufferPool) get(id PageID) ([]byte, bool) {
	if len(p.shards) == 0 {
		p.bypassedMisses.Add(1)
		return nil, false
	}
	shard := &p.shards[id&p.mask]
	shard.mu.Lock()
	entry := shard.entries[id]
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

func (p *bufferPool) put(id PageID, data []byte) {
	if len(p.shards) == 0 {
		return
	}
	shard := &p.shards[id&p.mask]
	shard.putOwned(id, bytes.Clone(data))
}

// putOwned 接管 data，调用方此后不得修改该切片
func (p *bufferPool) putOwned(id PageID, data []byte) {
	if len(p.shards) == 0 {
		return
	}
	shard := &p.shards[id&p.mask]
	shard.putOwned(id, data)
}

func (s *bufferShard) putOwned(id PageID, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry := s.entries[id]; entry != nil {
		entry.data = data
		s.promote(entry)
		return
	}
	if len(s.entries) == s.capacity {
		s.remove(s.tail)
		s.evictions.Add(1)
	}
	entry := &lruEntry{
		id:   id,
		data: data,
	}
	s.entries[id] = entry
	s.pushFront(entry)
}

func (p *bufferPool) invalidate(id PageID) {
	if len(p.shards) == 0 {
		return
	}
	shard := &p.shards[id&p.mask]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if entry := shard.entries[id]; entry != nil {
		shard.remove(entry)
	}
}

func (p *bufferPool) invalidateFrom(minID PageID) {
	for i := range p.shards {
		shard := &p.shards[i]
		shard.mu.Lock()
		for id, entry := range shard.entries {
			if id >= minID {
				shard.remove(entry)
			}
		}
		shard.mu.Unlock()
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
	delete(s.entries, entry.id)
}
