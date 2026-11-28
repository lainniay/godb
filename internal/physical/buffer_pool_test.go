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
	pool.put(0, []byte("zero"))
	pool.put(1, []byte("one"))
	if got, ok := pool.get(0); !ok || !bytes.Equal(got, []byte("zero")) {
		t.Fatalf("get(0) = %q, %v", got, ok)
	}
	pool.put(2, []byte("two"))
	if got, ok := pool.get(1); ok {
		t.Fatalf("least recently used entry survived: %q", got)
	}
	pool.put(2, []byte("updated"))
	pool.put(3, []byte("three"))
	if got, ok := pool.get(0); ok {
		t.Fatalf("least recently used entry survived: %q", got)
	}
	if got, ok := pool.get(2); !ok || !bytes.Equal(got, []byte("updated")) {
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
	pool.put(17, data)
	data[0] = 'x'
	got, ok := pool.get(17)
	if !ok || !bytes.Equal(got, []byte("data")) {
		t.Fatalf("after input mutation: %q, %v", got, ok)
	}
	got[0] = 'x'
	if got, ok := pool.get(17); !ok || !bytes.Equal(got, []byte("data")) {
		t.Fatalf("after output mutation: %q, %v", got, ok)
	}
}

func TestBufferPoolTakesPageOwnership(t *testing.T) {
	pool := newBufferPool(1, 1)
	data := []byte("data")
	pool.putOwned(0, data)
	shard := &pool.shards[0]
	shard.mu.Lock()
	shared := &shard.entries[0].data[0] == &data[0]
	shard.mu.Unlock()
	if !shared {
		t.Fatal("putOwned copied the buffer")
	}
	got, ok := pool.get(0)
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
		pool.put(PageID(id), []byte{byte(id)})
	}
	pool.invalidate(1)
	pool.invalidate(1)
	pool.invalidateFrom(4)
	for id := range 6 {
		got, ok := pool.get(PageID(id))
		want := id < 4 && id != 1
		if ok != want || (ok && !bytes.Equal(got, []byte{byte(id)})) {
			t.Fatalf("get(%d) = %v, %v, want presence %v", id, got, ok, want)
		}
	}
	if _, _, evictions := pool.stats(); evictions != 0 {
		t.Fatalf("invalidation reported %d evictions", evictions)
	}
}

func TestBufferPoolSmallCapacities(t *testing.T) {
	for _, capacity := range []int{0, 1, 2} {
		t.Run(fmt.Sprintf("%d pages", capacity), func(t *testing.T) {
			pool := newBufferPool(capacity, math.MaxInt)
			for i := range 8 {
				pool.put(PageID(i), []byte{byte(i)})
				got, ok := pool.get(PageID(i))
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
				if _, ok := pool.get(PageID(id)); ok != (id >= 8-capacity) {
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
				data := []byte{byte(id), byte(id)}
				pool.put(id, data)
				data[0] ^= 0xff
				if got, ok := pool.get(id); ok {
					if !bytes.Equal(got, []byte{byte(id), byte(id)}) {
						t.Errorf("get(%d) = %v", id, got)
						return
					}
					got[1] ^= 0xff
				}
				if i%7 == 0 {
					pool.invalidate(id)
				}
				if i%31 == 0 {
					pool.invalidateFrom(capacity)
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
