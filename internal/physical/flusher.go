package physical

import (
	"errors"
	"time"

	"github.com/lainniay/godb/internal/dberr"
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
		if a.flushErr == nil {
			a.flushErr = a.flushBatch(batch)
		}
		for _, req := range batch {
			req.done <- a.flushErr
			close(req.done)
		}
		clear(batch)
	}
}

func (a *Arena) collectFlushBatch(batch []*flushRequest) []*flushRequest {
	batch = a.drainFlushBatch(batch)
	limit, delay := a.opts.GroupCommitMaxBatch, a.opts.GroupCommitDelay
	if len(batch) == limit || delay == 0 || a.flushErr != nil {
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
	lsn, broken, needsDir := a.wal.committed.lsn, a.wal.broken, a.wal.needsDir
	a.wal.mu.RUnlock()
	if broken {
		return dberr.ErrCommitUncertain
	}
	if needsDir {
		if err := a.syncWALDirectory(); err != nil {
			return a.failWALFlush(err)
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
			return a.failWALFlush(errors.Join(err, truncateWAL(wal, start)))
		}
		frames[i] = appendedFrame{
			offsets: offsets,
			end:     end,
		}
		current.lsn, current.end = req.lsn, end
	}
	if err := a.syncWAL(wal); err != nil {
		return a.failWALFlush(err)
	}
	a.publishFlushBatch(batch, frames)
	return nil
}

func (a *Arena) failWALFlush(err error) error {
	a.markWALBroken()
	return errors.Join(dberr.ErrCommitUncertain, err)
}

func (a *Arena) publishFlushBatch(batch []*flushRequest, frames []appendedFrame) {
	w := &a.wal
	w.mu.Lock()
	defer w.mu.Unlock()
	for i, req := range batch {
		for _, id := range req.removed {
			delete(w.committed.free, id)
		}
		for _, id := range req.added {
			w.committed.free[id] = struct{}{}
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
			lsn:         req.lsn,
			pageCount:   req.pageCount,
			endOffset:   frame.end,
			removedFree: req.removed,
			addedFree:   req.added,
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
