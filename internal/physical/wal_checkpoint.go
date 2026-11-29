package physical

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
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

// Checkpoint 将不晚于最老活动快照的已提交变更刷入主文件，水位未推进时直接返回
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

func (a *Arena) snapshotCheckpoint(closing bool) (checkpointSnapshot, bool, error) {
	a.wal.mu.RLock()
	defer a.wal.mu.RUnlock()
	var empty checkpointSnapshot
	if failure := a.wal.failure.Load(); failure != nil {
		return empty, false, failure.err
	}
	target := a.wal.committed.lsn
	if !closing {
		for lsn := range a.wal.readers {
			target = min(target, lsn)
		}
	}
	if target <= a.wal.super.checkpointLSN {
		return empty, false, nil
	}
	state := a.wal.checkpointStateLocked(target)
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

func (a *Arena) checkpoint(closing bool) (err error) {
	defer func() {
		if err != nil {
			a.logWALFailure()
			a.opts.Logger.LogAttrs(context.Background(), slog.LevelWarn, "checkpoint failed",
				slog.String("path", a.path),
				slog.Bool("closing", closing),
				slog.Any("error", err),
			)
		}
	}()
	snap, needed, err := a.snapshotCheckpoint(closing)
	if err != nil {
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
		err = a.removeCheckpointWAL()
	} else {
		err = a.rotateCheckpoint(snap)
	}
	if err == nil {
		a.opts.Logger.LogAttrs(context.Background(), slog.LevelInfo, "checkpoint completed",
			slog.String("path", a.path),
			slog.Bool("closing", closing),
			slog.Uint64("checkpoint_lsn", snap.super.checkpointLSN),
		)
	}
	return err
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

func (a *Arena) ensureWAL() (*os.File, int64, error) {
	a.wal.mu.RLock()
	file, end, base := a.wal.file, a.wal.end, a.wal.base
	a.wal.mu.RUnlock()
	if file == nil {
		if err := a.checkCurrentFile(); err != nil {
			return nil, 0, err
		}
		path := a.path + "-wal"
		next, err := newWALTemp(path)
		if err != nil {
			return nil, 0, err
		}
		defer os.Remove(next.Name())
		end, err = writeWALHeader(next, a.pageSize, base)
		if err == nil {
			err = next.Sync()
		}
		if err == nil {
			err = os.Rename(next.Name(), path)
		}
		if err != nil {
			return nil, 0, errors.Join(err, next.Close())
		}
		file = next
		a.wal.mu.Lock()
		a.wal.file, a.wal.end = file, end
		a.wal.needsDir = true
		a.wal.mu.Unlock()
	}
	return file, end, a.syncWALDirectory()
}

func newWALTemp(path string) (*os.File, error) {
	next := path + ".next"
	if err := os.Remove(next); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return os.OpenFile(next, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
}

func (a *Arena) syncWALDirectory() error {
	a.wal.mu.RLock()
	needsDir := a.wal.needsDir
	a.wal.mu.RUnlock()
	if !needsDir {
		return nil
	}
	if err := syncDirectory(filepath.Dir(a.path)); err != nil {
		return err
	}
	a.wal.mu.Lock()
	a.wal.needsDir = false
	a.wal.mu.Unlock()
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
	copied := a.wal.end
	a.wal.mu.RUnlock()
	if err := copyWALSuffix(next, baseEnd, snap.wal, snap.state.end, copied); err != nil {
		return err
	}
	if err := next.Sync(); err != nil {
		return err
	}
	synced := copied
	var end int64
	for {
		a.wal.writeMu.Lock()
		a.wal.mu.RLock()
		end = a.wal.end
		a.wal.mu.RUnlock()
		if failure := a.wal.failure.Load(); failure != nil {
			a.wal.writeMu.Unlock()
			return failure.err
		}
		if end-copied <= 1<<20 {
			break
		}
		a.wal.writeMu.Unlock()
		if err := copyWALSuffix(next, baseEnd+(copied-snap.state.end), snap.wal, copied, end); err != nil {
			return err
		}
		copied = end
	}
	defer a.wal.writeMu.Unlock()
	if err := copyWALSuffix(next, baseEnd+(copied-snap.state.end), snap.wal, copied, end); err != nil {
		return err
	}
	if synced != end {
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
			return a.wal.markBroken(errors.Join(renameErr, statErr, infoErr))
		}
		if !os.SameFile(current, replacement) {
			old, oldErr := snap.wal.Stat()
			if oldErr != nil || !os.SameFile(current, old) {
				return a.wal.markBroken(errors.Join(renameErr, oldErr))
			}
			return renameErr
		}
	}
	installed = true
	a.wal.mu.Lock()
	a.wal.compactLocked(snap.state, baseEnd, a.pool)
	a.wal.super = snap.super
	a.wal.file = next
	a.wal.needsDir = true
	a.wal.mu.Unlock()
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
	a.wal.end = 0
	a.wal.frames = nil
	clear(a.wal.versions)
	clear(a.wal.freeHistory)
	a.wal.mu.Unlock()
	return errors.Join(syncDirectory(filepath.Dir(a.path)), wal.Close())
}

func recoverWAL(file *os.File, path string, sb *superblock) (pageSet, recoveryStats, error) {
	var empty recoveryStats
	walPath := path + "-wal"
	wal, err := os.Open(walPath)
	if errors.Is(err, os.ErrNotExist) {
		free, err := readFreeList(file, *sb)
		return free, empty, err
	}
	if err != nil {
		return nil, empty, err
	}
	defer wal.Close()
	state, stats, err := scanWAL(wal, *sb)
	if err != nil {
		return nil, empty, fmt.Errorf("recover WAL: %w", err)
	}
	if err := checkUnmodifiedPages(file, sb.pageSize, state); err != nil {
		return nil, empty, err
	}
	next := *sb
	next.pageCount, next.freeCount, next.checkpointLSN = state.pageCount, uint64(len(state.free)), state.lsn
	next.generation++
	if err := flushCheckpoint(file, next, state, wal); err != nil {
		return nil, empty, err
	}
	next.generation++
	if err := writeSuperblock(file, next); err != nil {
		return nil, empty, err
	}
	if err := file.Sync(); err != nil {
		return nil, empty, err
	}
	if err := os.Remove(walPath); err != nil {
		return nil, empty, err
	}
	if err := syncDirectory(filepath.Dir(path)); err != nil {
		return nil, empty, err
	}
	*sb = next
	return state.free, stats, nil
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
