package physical

import (
	"sync/atomic"

	"github.com/lainniay/godb/internal/dberr"
)

// Snapshot 是 Arena 在某一已提交 LSN 上的不可变只读页视图
type Snapshot struct {
	view *snapshotView
}

type snapshotView struct {
	arena     *Arena
	lsn       uint64
	pageCount uint64
	closed    atomic.Bool
}

// SnapshotPage 是只读快照中的单页句柄
type SnapshotPage struct {
	id   PageID
	view *snapshotView
}

// Snapshot 捕获最新已提交的页视图
func (a *Arena) Snapshot() (*Snapshot, error) {
	a.wal.mu.Lock()
	defer a.wal.mu.Unlock()
	if a.wal.closed || a.stop == nil {
		return nil, dberr.ErrArenaClosed
	}
	lsn := a.wal.committed.lsn
	a.wal.readers[lsn]++
	a.wal.readerCount++
	return &Snapshot{
		view: &snapshotView{
			arena:     a,
			lsn:       lsn,
			pageCount: a.wal.committed.pageCount,
		},
	}, nil
}

// LSN 返回此快照捕获的提交 LSN
func (s *Snapshot) LSN() uint64 {
	if s.view == nil {
		return 0
	}
	return s.view.lsn
}

// PageSize 返回快照的页字节数
func (s *Snapshot) PageSize() uint64 {
	if s.view == nil {
		return 0
	}
	return s.view.arena.pageSize
}

// Page 取得此快照中一个活跃页的只读句柄
func (s *Snapshot) Page(id PageID) (SnapshotPage, error) {
	var page SnapshotPage
	view := s.view
	if view == nil {
		return page, dberr.ErrArenaClosed
	}
	w := &view.arena.wal
	w.mu.RLock()
	defer w.mu.RUnlock()
	if view.closed.Load() || w.closed {
		return page, dberr.ErrArenaClosed
	}
	if uint64(id) >= view.pageCount || w.isFreeAtLocked(id, view.lsn) {
		return page, dberr.ErrInvalidPage
	}
	return SnapshotPage{
		id:   id,
		view: view,
	}, nil
}

// Close 释放快照的版本引用，可重复调用
func (s *Snapshot) Close() error {
	view := s.view
	if view == nil || !view.closed.CompareAndSwap(false, true) {
		return nil
	}
	a := view.arena
	a.wal.mu.Lock()
	defer a.wal.mu.Unlock()
	if a.wal.closed {
		return nil
	}
	count := a.wal.readers[view.lsn]
	if count == 0 {
		panic("snapshot missing its reader registration")
	}
	if count == 1 {
		delete(a.wal.readers, view.lsn)
	} else {
		a.wal.readers[view.lsn] = count - 1
	}
	a.wal.readerCount--
	a.signalCheckpointLocked()
	return nil
}

// ID 返回此页在快照所属文件中的页号
func (p SnapshotPage) ID() PageID {
	return p.id
}

// Read 返回快照页内容的独立副本
func (p SnapshotPage) Read() ([]byte, error) {
	if p.view == nil {
		return nil, dberr.ErrInvalidPage
	}
	a := p.view.arena
	a.wal.mu.RLock()
	defer a.wal.mu.RUnlock()
	if p.view.closed.Load() || a.wal.closed {
		return nil, dberr.ErrArenaClosed
	}
	return a.readCommittedLocked(p.id, p.view.lsn)
}
