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

type freeVersion struct {
	lsn  uint64
	free bool
}

type walFrameMeta struct {
	lsn       uint64
	pageCount uint64
	endOffset int64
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
	if readLSN == w.committed.lsn {
		return w.committed.free.contains(id)
	}
	history := w.freeHistory[id]
	cut := freeVersionBoundary(history, readLSN)
	if cut == 0 {
		return w.base.free.contains(id)
	}
	return history[cut-1].free
}

func freeVersionBoundary(history []freeVersion, lsn uint64) int {
	return sort.Search(len(history), func(i int) bool {
		return history[i].lsn > lsn
	})
}

func (w *walStore) checkpointStateLocked(target uint64) walState {
	frames := w.frames[:target-w.base.lsn]
	watermark := frames[len(frames)-1]
	var free pageSet
	if target == w.committed.lsn {
		free = maps.Clone(w.committed.free)
	} else {
		free = maps.Clone(w.base.free)
		for id, history := range w.freeHistory {
			cut := freeVersionBoundary(history, target)
			if cut > 0 {
				if history[cut-1].free {
					free[id] = struct{}{}
				} else {
					delete(free, id)
				}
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
	if state.pageCount < w.base.pageCount {
		pool.invalidateBaseFrom(PageID(state.pageCount))
	}
	for id, history := range w.versions {
		cut := versionBoundary(history, state.lsn)
		if cut > 0 {
			if _, flushed := state.index[id]; flushed {
				pool.promoteToBase(id, history[:cut])
			} else {
				pool.invalidateVersions(id, history[:cut])
			}
		}
		remaining := retainedSuffix(history, cut)
		if len(remaining) == 0 {
			delete(w.versions, id)
			continue
		}
		for i := range remaining {
			remaining[i].offset = baseEnd + (remaining[i].offset - state.end)
		}
		w.versions[id] = remaining
	}
	for id, history := range w.freeHistory {
		cut := freeVersionBoundary(history, state.lsn)
		if cut > 0 && history[cut-1].free {
			pool.invalidateVersions(id, nil)
		}
		if cut == len(history) {
			delete(w.freeHistory, id)
		} else {
			w.freeHistory[id] = retainedSuffix(history, cut)
		}
	}
	w.frames = retainedSuffix(w.frames, int(trimmed))
	for i := range w.frames {
		w.frames[i].endOffset = baseEnd + (w.frames[i].endOffset - state.end)
	}
	w.end = baseEnd + (w.end - state.end)
	w.base = state.walBase
}

func retainedSuffix[T any](items []T, cut int) []T {
	tail := items[cut:]
	if len(tail) == 0 {
		return nil
	}
	if cut > len(tail) {
		return slices.Clone(tail)
	}
	clear(items[:cut])
	return tail
}
