package physical

import (
	"errors"
	"time"
)

type flushRequest struct {
	lsn       uint64
	pageCount uint64
	removed   []PageID
	added     []PageID
	dirty     map[PageID][]byte
	done      chan error
}

type appendedFrame struct {
	offsets map[PageID]int64
	end     int64
}

func (a *Arena) runWALFlusher() {
	defer close(a.flushDone)
	var batch []*flushRequest
	for {
		var first *flushRequest
		select {
		case first = <-a.flushCh:
		case <-a.flushStop:
			select {
			case first = <-a.flushCh:
			default:
				return
			}
		}
		batch = a.collectFlushBatch(append(batch[:0], first))
		err := a.flushBatch(batch)
		if err == nil {
			a.releaseStagedPages(batch)
		} else {
			a.logWALFailure()
		}
		for _, req := range batch {
			req.done <- err
			close(req.done)
		}
		clear(batch)
	}
}

func (a *Arena) collectFlushBatch(batch []*flushRequest) []*flushRequest {
	batch = a.drainFlushBatch(batch)
	limit, delay := a.opts.GroupCommitMaxBatch, a.opts.GroupCommitDelay
	if len(batch) == limit || delay == 0 || a.wal.failure.Load() != nil {
		return batch
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for len(batch) < limit {
		select {
		case req := <-a.flushCh:
			batch = append(batch, req)
		case <-timer.C:
			return a.drainFlushBatch(batch)
		case <-a.flushStop:
			return a.drainFlushBatch(batch)
		}
	}
	return batch
}

func (a *Arena) drainFlushBatch(batch []*flushRequest) []*flushRequest {
	for len(batch) < a.opts.GroupCommitMaxBatch {
		select {
		case req := <-a.flushCh:
			batch = append(batch, req)
		default:
			return batch
		}
	}
	return batch
}

func (a *Arena) flushBatch(batch []*flushRequest) error {
	a.wal.writeMu.Lock()
	defer a.wal.writeMu.Unlock()
	a.wal.mu.RLock()
	wal, start := a.wal.file, a.wal.end
	lsn, needsDir := a.wal.committed.lsn, a.wal.needsDir
	a.wal.mu.RUnlock()
	if failure := a.wal.failure.Load(); failure != nil {
		return failure.err
	}
	if needsDir {
		if err := a.syncWALDirectory(); err != nil {
			return a.wal.markBroken(err)
		}
	}
	current := walState{
		walBase: walBase{
			lsn: lsn,
		},
		end: start,
	}
	frames := make([]appendedFrame, len(batch))
	for i, req := range batch {
		if req.lsn != current.lsn+1 {
			panic("WAL flush request LSN is out of order")
		}
		offsets, end, err := appendWALFrame(wal, a.pageSize, current, req.pageCount, req.removed, req.added, req.dirty)
		if err != nil {
			return a.wal.markBroken(errors.Join(err, truncateWAL(wal, start)))
		}
		frames[i] = appendedFrame{
			offsets: offsets,
			end:     end,
		}
		current.lsn, current.end = req.lsn, end
	}
	if err := a.syncWAL(wal); err != nil {
		return a.wal.markBroken(err)
	}
	a.publishFlushBatch(batch, frames)
	return nil
}

func (a *Arena) publishFlushBatch(batch []*flushRequest, frames []appendedFrame) {
	w := &a.wal
	w.mu.Lock()
	defer w.mu.Unlock()
	for i, req := range batch {
		for _, id := range req.removed {
			delete(w.committed.free, id)
			w.freeHistory[id] = append(w.freeHistory[id], freeVersion{
				lsn: req.lsn,
			})
		}
		for _, id := range req.added {
			w.committed.free[id] = struct{}{}
			w.freeHistory[id] = append(w.freeHistory[id], freeVersion{
				lsn:  req.lsn,
				free: true,
			})
		}
		frame := frames[i]
		for id, offset := range frame.offsets {
			w.versions[id] = append(w.versions[id], pageVersion{
				lsn:    req.lsn,
				offset: offset,
			})
			a.pool.putOwned(cacheKey{
				id:  id,
				lsn: req.lsn,
			}, req.dirty[id])
		}
		w.frames = append(w.frames, walFrameMeta{
			lsn:       req.lsn,
			pageCount: req.pageCount,
			endOffset: frame.end,
		})
	}
	last := batch[len(batch)-1]
	w.committed.lsn, w.committed.pageCount = last.lsn, last.pageCount
	w.end = frames[len(frames)-1].end
	a.durableLSN.Store(last.lsn)
	w.flushBatches++
	w.flushedCommits += uint64(len(batch))
	a.signalCheckpointLocked()
}

func (a *Arena) releaseStagedPages(batch []*flushRequest) {
	a.stagedMu.Lock()
	defer a.stagedMu.Unlock()
	for _, req := range batch {
		for id := range req.dirty {
			if a.stagedPages[id].lsn == req.lsn {
				delete(a.stagedPages, id)
			}
		}
	}
}
