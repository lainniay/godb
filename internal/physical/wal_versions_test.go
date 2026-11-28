package physical

import (
	"bytes"
	"testing"
)

func TestCompactWALVersionsPreservesNewerViews(t *testing.T) {
	const (
		targetLSN = 12
		baseEnd   = 60
	)
	wal := walStore{
		base: walBase{
			lsn:       10,
			pageCount: 4,
			free: pageSet{
				2: {},
			},
		},
		committed: walBase{
			lsn:       13,
			pageCount: 4,
			free: pageSet{
				0: {},
			},
		},
		end: 260,
		frames: []walFrameMeta{
			{
				lsn:       11,
				pageCount: 4,
				endOffset: 140,
			},
			{
				lsn:       targetLSN,
				pageCount: 3,
				endOffset: 180,
			},
			{
				lsn:       13,
				pageCount: 4,
				endOffset: 260,
			},
		},
		freeHistory: map[PageID][]freeVersion{
			0: {
				{
					lsn:  targetLSN,
					free: true,
				},
			},
			1: {
				{
					lsn:  11,
					free: true,
				},
				{
					lsn: 13,
				},
			},
			2: {
				{
					lsn: 11,
				},
			},
		},
		versions: map[PageID][]pageVersion{
			0: {
				{
					lsn:    11,
					offset: 90,
				},
			},
			1: {
				{
					lsn:    13,
					offset: 220,
				},
			},
			2: {
				{
					lsn:    11,
					offset: 120,
				},
				{
					lsn:    13,
					offset: 236,
				},
			},
			3: {
				{
					lsn:    13,
					offset: 248,
				},
			},
		},
	}
	old := cacheKey{
		id:  0,
		lsn: 11,
	}
	flushed := cacheKey{
		id:  2,
		lsn: 11,
	}
	newer := cacheKey{
		id:  2,
		lsn: 13,
	}
	truncated := cacheKey{
		id: 3,
	}
	pool := newBufferPool(16, 1)
	pool.put(old, []byte("discard"))
	pool.put(flushed, []byte("flushed"))
	pool.put(newer, []byte("keep"))
	pool.put(truncated, []byte("truncate"))

	wal.mu.Lock()
	defer wal.mu.Unlock()
	state := wal.checkpointStateLocked(targetLSN)
	if state.pageCount != 3 || !state.free.contains(0) || !state.free.contains(1) || len(state.free) != 2 {
		t.Fatalf("historical layout = %+v", state.walBase)
	}
	if len(state.index) != 1 || state.index[2] != 120 {
		t.Fatalf("historical images = %v", state.index)
	}
	wal.compactLocked(state, baseEnd, pool)
	if wal.base.lsn != targetLSN || !wal.isFreeAtLocked(1, targetLSN) || wal.isFreeAtLocked(1, 13) {
		t.Fatal("compaction changed page visibility")
	}
	if len(wal.frames) != 1 || wal.frames[0].endOffset != 140 || wal.end != 140 {
		t.Fatalf("retained frame offsets = %+v, end = %d", wal.frames, wal.end)
	}
	if lsn, offset := wal.lookupVersionLocked(2, 13); lsn != 13 || offset != 116 {
		t.Fatalf("retained page reference = (%d, %d)", lsn, offset)
	}

	for _, key := range []cacheKey{old, flushed, truncated} {
		if _, ok := pool.get(key); ok {
			t.Fatalf("obsolete cache key remains: %+v", key)
		}
	}
	promoted := cacheKey{
		id: 2,
	}
	if got, ok := pool.get(promoted); !ok || !bytes.Equal(got, []byte("flushed")) {
		t.Fatalf("base cache = %q, found = %t", got, ok)
	}
	if got, ok := pool.get(newer); !ok || !bytes.Equal(got, []byte("keep")) {
		t.Fatalf("retained cache = %q, found = %t", got, ok)
	}
}
