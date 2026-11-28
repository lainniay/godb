package physical

import (
	"bytes"
	"fmt"
	"math"
	"sync"
	"testing"
)

func TestBufferPoolLRU(t *testing.T) {
	pool := newBufferPool(2, 1)
	var zero cacheKey
	one := cacheKey{
		id: 1,
	}
	two := cacheKey{
		id: 2,
	}
	three := cacheKey{
		id: 3,
	}
	pool.put(zero, []byte("zero"))
	pool.put(one, []byte("one"))
	if got, ok := pool.get(zero); !ok || !bytes.Equal(got, []byte("zero")) {
		t.Fatalf("get(0) = %q, %v", got, ok)
	}
	pool.put(two, []byte("two"))
	if got, ok := pool.get(one); ok {
		t.Fatalf("least recently used entry survived: %q", got)
	}
	pool.put(two, []byte("updated"))
	pool.put(three, []byte("three"))
	if got, ok := pool.get(zero); ok {
		t.Fatalf("least recently used entry survived: %q", got)
	}
	if got, ok := pool.get(two); !ok || !bytes.Equal(got, []byte("updated")) {
		t.Fatalf("get(2) = %q, %v", got, ok)
	}
	hits, misses, evictions := pool.stats()
	if hits != 2 || misses != 2 || evictions != 2 {
		t.Fatalf("stats = %d hits, %d misses, %d evictions", hits, misses, evictions)
	}
}

func TestBufferPoolCopiesPageData(t *testing.T) {
	pool := newBufferPool(1, 16)
	data := []byte("data")
	key := cacheKey{
		id: 17,
	}
	pool.put(key, data)
	data[0] = 'x'
	got, ok := pool.get(key)
	if !ok || !bytes.Equal(got, []byte("data")) {
		t.Fatalf("after input mutation: %q, %v", got, ok)
	}
	got[0] = 'x'
	if got, ok := pool.get(key); !ok || !bytes.Equal(got, []byte("data")) {
		t.Fatalf("after output mutation: %q, %v", got, ok)
	}
}

func TestBufferPoolTakesPageOwnership(t *testing.T) {
	pool := newBufferPool(1, 1)
	data := []byte("data")
	var key cacheKey
	pool.putOwned(key, data)
	shard := &pool.shards[0]
	shard.mu.Lock()
	shared := &shard.entries[key].data[0] == &data[0]
	shard.mu.Unlock()
	if !shared {
		t.Fatal("putOwned copied the buffer")
	}
	got, ok := pool.get(key)
	if !ok || !bytes.Equal(got, data) {
		t.Fatalf("get(0) = %q, %v", got, ok)
	}
	got[0] = 'x'
	if !bytes.Equal(data, []byte("data")) {
		t.Fatalf("mutating read buffer changed cached data: %q", data)
	}
}

func TestBufferPoolInvalidate(t *testing.T) {
	pool := newBufferPool(6, 3)
	for id := range 6 {
		pool.put(cacheKey{
			id: PageID(id),
		}, []byte{byte(id)})
	}
	pool.invalidateVersions(1, nil)
	pool.invalidateVersions(1, nil)
	pool.invalidateBaseFrom(4)
	for id := range 6 {
		got, ok := pool.get(cacheKey{
			id: PageID(id),
		})
		want := id < 4 && id != 1
		if ok != want || (ok && !bytes.Equal(got, []byte{byte(id)})) {
			t.Fatalf("get(%d) = %v, %v, want presence %v", id, got, ok, want)
		}
	}
	if _, _, evictions := pool.stats(); evictions != 0 {
		t.Fatalf("invalidation reported %d evictions", evictions)
	}
}

func TestBufferPoolPromotesFlushedVersion(t *testing.T) {
	pool := newBufferPool(8, 2)
	const id PageID = 5
	base := cacheKey{
		id: id,
	}
	older := cacheKey{
		id:  id,
		lsn: 7,
	}
	flushed := cacheKey{
		id:  id,
		lsn: 8,
	}
	newer := cacheKey{
		id:  id,
		lsn: 9,
	}
	pool.put(base, []byte("base"))
	pool.put(older, []byte("older"))
	pool.put(flushed, []byte("flushed"))
	pool.put(newer, []byte("newer"))
	if got, ok := pool.get(older); !ok || string(got) != "older" {
		t.Fatalf("older version = %q, %v", got, ok)
	}

	pool.promoteToBase(id, []pageVersion{
		{
			lsn: older.lsn,
		},
		{
			lsn: flushed.lsn,
		},
	})
	if got, ok := pool.get(base); !ok || string(got) != "flushed" {
		t.Fatalf("promoted base = %q, %v", got, ok)
	}
	for _, key := range []cacheKey{older, flushed} {
		if got, ok := pool.get(key); ok {
			t.Fatalf("obsolete key %v still caches %q", key, got)
		}
	}
	pool.invalidateBaseFrom(id)
	if got, ok := pool.get(base); ok {
		t.Fatalf("truncated base still caches %q", got)
	}
	if got, ok := pool.get(newer); !ok || string(got) != "newer" {
		t.Fatalf("newer version after truncation = %q, %v", got, ok)
	}

	pool.invalidateVersions(id, []pageVersion{
		{
			lsn: newer.lsn,
		},
	})
	if got, ok := pool.get(newer); ok {
		t.Fatalf("invalidated newer key still caches %q", got)
	}
}

func TestBufferPoolSmallCapacities(t *testing.T) {
	for _, capacity := range []int{0, 1, 2} {
		t.Run(fmt.Sprintf("%d pages", capacity), func(t *testing.T) {
			pool := newBufferPool(capacity, math.MaxInt)
			for i := range 8 {
				key := cacheKey{
					id: PageID(i),
				}
				pool.put(key, []byte{byte(i)})
				got, ok := pool.get(key)
				if ok != (capacity > 0) || (ok && !bytes.Equal(got, []byte{byte(i)})) {
					t.Fatalf("get(%d) = %v, %v", i, got, ok)
				}
			}
			if capacity == 0 {
				if hits, misses, evictions := pool.stats(); hits != 0 || misses != 8 || evictions != 0 {
					t.Fatalf("stats = %d hits, %d misses, %d evictions", hits, misses, evictions)
				}
				return
			}
			if len(pool.shards) != capacity {
				t.Fatalf("got %d shards, want %d", len(pool.shards), capacity)
			}
			for id := range 8 {
				if _, ok := pool.get(cacheKey{
					id: PageID(id),
				}); ok != (id >= 8-capacity) {
					t.Fatalf("unexpected presence of page %d in %d-page cache: %v", id, capacity, ok)
				}
			}
		})
	}
}

func TestBufferPoolConcurrentAccess(t *testing.T) {
	const capacity, workers, operations = 53, 12, 1000
	pool := newBufferPool(capacity, 7)
	var wg sync.WaitGroup
	for worker := range workers {
		wg.Go(func() {
			for i := range operations {
				id := PageID((worker*13 + i) % (2 * capacity))
				key := cacheKey{
					id:  id,
					lsn: uint64(i % 3),
				}
				data := []byte{byte(id), byte(key.lsn)}
				pool.put(key, data)
				data[0] ^= 0xff
				if got, ok := pool.get(key); ok {
					if !bytes.Equal(got, []byte{byte(id), byte(key.lsn)}) {
						t.Errorf("get(%v) = %v", key, got)
						return
					}
					got[1] ^= 0xff
				}
				if i%7 == 0 {
					pool.invalidateVersions(id, []pageVersion{
						{
							lsn: key.lsn,
						},
					})
				}
				if i%31 == 0 {
					pool.invalidateBaseFrom(capacity)
				}
			}
		})
	}
	wg.Wait()
	slots := 0
	for i := range pool.shards {
		shard := &pool.shards[i]
		slots += shard.capacity
		if len(shard.entries) > shard.capacity {
			t.Fatalf("shard %d holds %d entries, capacity is %d", i, len(shard.entries), shard.capacity)
		}
	}
	if slots != capacity {
		t.Fatalf("total capacity %d, want %d", slots, capacity)
	}
	if hits, misses, _ := pool.stats(); hits+misses != workers*operations {
		t.Fatalf("stats = %d hits, %d misses", hits, misses)
	}
}
