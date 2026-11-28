package physical

import (
	"maps"
	"slices"
	"sort"
)

type pageVersion struct {
	lsn    uint64
	offset int64
}

type walFrameMeta struct {
	lsn         uint64
	pageCount   uint64
	endOffset   int64
	removedFree []PageID
	addedFree   []PageID
}

func versionBoundary(versions []pageVersion, lsn uint64) int {
	return sort.Search(len(versions), func(i int) bool {
		return versions[i].lsn > lsn
	})
}

func (w *walStore) lookupVersionLocked(id PageID, lsn uint64) (uint64, int64) {
	history := w.versions[id]
	count := versionBoundary(history, lsn)
	if count == 0 {
		return 0, 0
	}
	version := history[count-1]
	return version.lsn, version.offset
}

func (w *walStore) isFreeAtLocked(id PageID, readLSN uint64) bool {
	free := w.committed.free.contains(id)
	for _, frame := range slices.Backward(w.frames[readLSN-w.base.lsn:]) {
		switch {
		case slices.Contains(frame.addedFree, id):
			free = false
		case slices.Contains(frame.removedFree, id):
			free = true
		}
	}
	return free
}

func (w *walStore) checkpointStateLocked(target uint64) walState {
	frames := w.frames[:target-w.base.lsn]
	watermark := frames[len(frames)-1]
	var free pageSet
	if target == w.committed.lsn {
		free = maps.Clone(w.committed.free)
	} else {
		free = maps.Clone(w.base.free)
		for _, frame := range frames {
			for _, id := range frame.removedFree {
				delete(free, id)
			}
			for _, id := range frame.addedFree {
				free[id] = struct{}{}
			}
		}
	}
	state := walState{
		walBase: walBase{
			lsn:       watermark.lsn,
			pageCount: watermark.pageCount,
			free:      free,
		},
		index: make(map[PageID]int64),
		end:   watermark.endOffset,
	}
	for id, history := range w.versions {
		if uint64(id) >= state.pageCount || free.contains(id) {
			continue
		}
		if count := versionBoundary(history, target); count > 0 {
			state.index[id] = history[count-1].offset
		}
	}
	return state
}

func (w *walStore) compactLocked(state walState, baseEnd int64, pool *bufferPool) {
	trimmed := state.lsn - w.base.lsn
	for _, frame := range w.frames[:trimmed] {
		for _, id := range frame.addedFree {
			if state.free.contains(id) {
				pool.invalidateVersions(id, nil)
			}
		}
	}
	if state.pageCount < w.base.pageCount {
		pool.invalidateBaseFrom(PageID(state.pageCount))
	}
	var obsolete []uint64
	for id, history := range w.versions {
		cut := versionBoundary(history, state.lsn)
		if cut > 0 {
			obsolete = obsolete[:0]
			_, flushed := state.index[id]
			count := cut
			if flushed {
				count--
			}
			for _, version := range history[:count] {
				obsolete = append(obsolete, version.lsn)
			}
			if flushed {
				pool.promoteToBase(id, history[cut-1].lsn, obsolete)
			} else {
				pool.invalidateVersions(id, obsolete)
			}
		}
		remaining := history[cut:]
		if len(remaining) == 0 {
			delete(w.versions, id)
			continue
		}
		for i := range remaining {
			remaining[i].offset = baseEnd + (remaining[i].offset - state.end)
		}
		w.versions[id] = remaining
	}
	clear(w.frames[:trimmed])
	w.frames = w.frames[trimmed:]
	for i := range w.frames {
		w.frames[i].endOffset = baseEnd + (w.frames[i].endOffset - state.end)
	}
	if len(w.frames) == 0 {
		w.frames = nil
	}
	w.end = baseEnd + (w.end - state.end)
	w.base = state.walBase
}
