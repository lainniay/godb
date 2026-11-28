package physical

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/lainniay/godb/internal/dberr"
)

type checkpointSnapshot struct {
	super superblock
	state walState
	wal   *os.File
}

// Checkpoint 将调用时已提交的变更刷入主文件
func (a *Arena) Checkpoint() error {
	if a.stop == nil {
		return dberr.ErrArenaClosed
	}
	result := make(chan error, 1)
	select {
	case <-a.stop:
		return dberr.ErrArenaClosed
	case a.syncReq <- result:
		return <-result
	}
}

func (a *Arena) runCheckpointer() {
	defer close(a.ckptDone)
	var tick <-chan time.Time
	if !a.opts.DisableAutoCheckpoint && !a.opts.DisableTimerCheckpoint {
		ticker := time.NewTicker(a.opts.CheckpointInterval)
		defer ticker.Stop()
		tick = ticker.C
	}
	for {
		select {
		case <-a.stop:
			a.ckptError = a.checkpoint(true)
			return
		case <-a.trigger:
			_ = a.checkpoint(false)
		case reply := <-a.syncReq:
			reply <- a.checkpoint(false)
		case <-tick:
			_ = a.checkpoint(false)
		}
	}
}

func (a *Arena) snapshotCheckpoint() (checkpointSnapshot, bool, error) {
	a.wal.mu.RLock()
	defer a.wal.mu.RUnlock()
	var empty checkpointSnapshot
	if a.wal.broken {
		return empty, false, dberr.ErrCommitUncertain
	}
	if a.wal.committed.lsn == a.wal.super.checkpointLSN {
		return empty, false, nil
	}
	state := a.wal.committed
	state.free = maps.Clone(state.free)
	state.index = maps.Clone(state.index)
	sb := a.wal.super
	sb.checkpointLSN = state.lsn
	sb.pageCount = state.pageCount
	sb.freeCount = uint64(len(state.free))
	sb.generation = a.wal.diskGen + 1
	return checkpointSnapshot{
		super: sb,
		state: state,
		wal:   a.wal.file,
	}, true, nil
}

func (a *Arena) checkpoint(closing bool) error {
	snap, needed, err := a.snapshotCheckpoint()
	if err != nil {
		if closing {
			return nil
		}
		return err
	}
	if !needed {
		if closing {
			return a.removeCheckpointWAL()
		}
		return nil
	}
	if err := a.flushSnapshot(snap); err != nil {
		return err
	}
	if closing {
		a.wal.mu.Lock()
		a.wal.super = snap.super
		a.wal.mu.Unlock()
		return a.removeCheckpointWAL()
	}
	return a.rotateCheckpoint(snap)
}

func (a *Arena) flushSnapshot(snap checkpointSnapshot) error {
	if err := a.checkCurrentFile(); err != nil {
		return err
	}
	if err := flushCheckpoint(a.file, snap.super, snap.state, snap.wal); err != nil {
		return err
	}
	a.wal.mu.Lock()
	a.wal.diskGen = snap.super.generation
	a.wal.mu.Unlock()
	return nil
}

func flushCheckpoint(file *os.File, sb superblock, state walState, wal *os.File) error {
	var page []byte
	if len(state.index) != 0 {
		page = make([]byte, sb.pageSize)
	}
	for _, id := range slices.Sorted(maps.Keys(state.index)) {
		if uint64(id) >= state.pageCount || state.free.contains(id) {
			panic("checkpoint index refers to an inactive page")
		}
		if _, err := wal.ReadAt(page, state.index[id]); err != nil {
			return err
		}
		if _, err := file.WriteAt(page, pageOffset(id, sb.pageSize)); err != nil {
			return err
		}
	}
	dataEnd := pageOffset(PageID(state.pageCount), sb.pageSize)
	if err := writeFreeList(file, dataEnd, state.free); err != nil {
		return err
	}
	if err := file.Truncate(dataEnd + int64(len(state.free))*8); err != nil {
		return err
	}
	// 先持久化页和目录，再发布引用它们的 Superblock
	if err := file.Sync(); err != nil {
		return err
	}
	if err := writeSuperblock(file, sb); err != nil {
		return err
	}
	return file.Sync()
}

func (a *Arena) ensureWAL() error {
	if a.wal.file == nil {
		if err := a.checkCurrentFile(); err != nil {
			return err
		}
		path := a.path + "-wal"
		next, err := newWALTemp(path)
		if err != nil {
			return err
		}
		defer os.Remove(next.Name())
		end, err := writeWALHeader(next, a.pageSize, a.wal.committed.walBase)
		if err == nil {
			err = next.Sync()
		}
		if err == nil {
			err = os.Rename(next.Name(), path)
		}
		if err != nil {
			return errors.Join(err, next.Close())
		}
		a.wal.file, a.wal.committed.end = next, end
		a.wal.needsDir = true
	}
	return a.syncWALDirectory()
}

func newWALTemp(path string) (*os.File, error) {
	next := path + ".next"
	if err := os.Remove(next); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return os.OpenFile(next, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
}

func (a *Arena) syncWALDirectory() error {
	if !a.wal.needsDir {
		return nil
	}
	if err := syncDirectory(filepath.Dir(a.path)); err != nil {
		return err
	}
	a.wal.needsDir = false
	return nil
}

func (a *Arena) rotateCheckpoint(snap checkpointSnapshot) error {
	path := a.path + "-wal"
	next, err := newWALTemp(path)
	if err != nil {
		return err
	}
	defer os.Remove(next.Name())
	installed := false
	defer func() {
		if !installed {
			next.Close()
		}
	}()
	baseEnd, err := writeWALHeader(next, a.pageSize, snap.state.walBase)
	if err != nil {
		return err
	}
	a.wal.mu.RLock()
	copied := a.wal.committed.end
	a.wal.mu.RUnlock()
	if err := copyWALSuffix(next, baseEnd, snap.wal, snap.state.end, copied); err != nil {
		return err
	}
	if err := next.Sync(); err != nil {
		return err
	}
	synced := copied
	for {
		a.wal.mu.Lock()
		if a.wal.broken {
			a.wal.mu.Unlock()
			return dberr.ErrCommitUncertain
		}
		end := a.wal.committed.end
		if end-copied <= 1<<20 {
			break
		}
		a.wal.mu.Unlock()
		if err := copyWALSuffix(next, baseEnd+(copied-snap.state.end), snap.wal, copied, end); err != nil {
			return err
		}
		copied = end
	}
	defer a.wal.mu.Unlock()
	if err := copyWALSuffix(next, baseEnd+(copied-snap.state.end), snap.wal, copied, a.wal.committed.end); err != nil {
		return err
	}
	if synced != a.wal.committed.end {
		if err := next.Sync(); err != nil {
			return err
		}
	}
	if err := a.checkCurrentFile(); err != nil {
		return err
	}

	renameErr := os.Rename(next.Name(), path)
	if renameErr != nil {
		current, statErr := os.Stat(path)
		replacement, infoErr := next.Stat()
		if statErr != nil || infoErr != nil {
			a.wal.broken = true
			return errors.Join(renameErr, statErr, infoErr)
		}
		if !os.SameFile(current, replacement) {
			old, oldErr := snap.wal.Stat()
			if oldErr != nil || !os.SameFile(current, old) {
				a.wal.broken = true
			}
			return errors.Join(renameErr, oldErr)
		}
	}
	installed = true
	for id, offset := range a.wal.committed.index {
		if offset < snap.state.end {
			delete(a.wal.committed.index, id)
		} else {
			a.wal.committed.index[id] = baseEnd + (offset - snap.state.end)
		}
	}
	a.wal.committed.end = baseEnd + (a.wal.committed.end - snap.state.end)
	a.wal.super = snap.super
	a.wal.file = next
	a.wal.needsDir = true
	return errors.Join(renameErr, a.syncWALDirectory(), snap.wal.Close())
}

func copyWALSuffix(dst *os.File, dstOffset int64, src *os.File, start, end int64) error {
	if start == end {
		return nil
	}
	_, err := io.CopyN(io.NewOffsetWriter(dst, dstOffset), io.NewSectionReader(src, start, end-start), end-start)
	return err
}

func (a *Arena) removeCheckpointWAL() error {
	a.wal.mu.RLock()
	wal, sb := a.wal.file, a.wal.super
	sb.generation = a.wal.diskGen + 1
	a.wal.mu.RUnlock()
	if wal == nil {
		return nil
	}
	if err := a.checkCurrentFile(); err != nil {
		return err
	}
	if err := writeSuperblock(a.file, sb); err != nil {
		return err
	}
	if err := a.file.Sync(); err != nil {
		return err
	}
	a.wal.mu.Lock()
	a.wal.diskGen = sb.generation
	a.wal.mu.Unlock()
	if err := os.Remove(a.path + "-wal"); err != nil {
		return err
	}
	a.wal.mu.Lock()
	a.wal.super = sb
	a.wal.file = nil
	a.wal.committed.end = 0
	clear(a.wal.committed.index)
	a.wal.mu.Unlock()
	return errors.Join(syncDirectory(filepath.Dir(a.path)), wal.Close())
}

func recoverWAL(file *os.File, path string, sb *superblock) (pageSet, error) {
	walPath := path + "-wal"
	wal, err := os.Open(walPath)
	if errors.Is(err, os.ErrNotExist) {
		return readFreeList(file, *sb)
	}
	if err != nil {
		return nil, err
	}
	defer wal.Close()
	state, err := scanWAL(wal, *sb)
	if err != nil {
		return nil, fmt.Errorf("recover WAL: %w", err)
	}
	if err := checkUnmodifiedPages(file, sb.pageSize, state); err != nil {
		return nil, err
	}
	next := *sb
	next.pageCount, next.freeCount, next.checkpointLSN = state.pageCount, uint64(len(state.free)), state.lsn
	next.generation++
	if err := flushCheckpoint(file, next, state, wal); err != nil {
		return nil, err
	}
	next.generation++
	if err := writeSuperblock(file, next); err != nil {
		return nil, err
	}
	if err := file.Sync(); err != nil {
		return nil, err
	}
	if err := os.Remove(walPath); err != nil {
		return nil, err
	}
	if err := syncDirectory(filepath.Dir(path)); err != nil {
		return nil, err
	}
	*sb = next
	return state.free, nil
}

func checkUnmodifiedPages(file *os.File, pageSize uint64, state walState) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	for end := state.pageCount; end > 0 && pageOffset(PageID(end), pageSize) > info.Size(); end-- {
		id := PageID(end - 1)
		if _, hasImage := state.index[id]; !hasImage && !state.free.contains(id) {
			return fmt.Errorf("main file truncated before live page %d without a WAL image", id)
		}
	}
	return nil
}
