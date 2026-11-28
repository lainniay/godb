package physical

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/lainniay/godb/internal/dberr"
)

// Options 配置缓存和自动 Checkpoint，零值使用默认配置
type Options struct {
	// BufferPoolPages 为缓存页数，0 使用 1024 页
	BufferPoolPages int
	// DisableBufferPool 禁用页缓存
	DisableBufferPool bool
	// BufferPoolShards 为缓存分片数，0 使用 16 个分片
	BufferPoolShards int
	// WALCheckpointBytes 为触发 Checkpoint 的 WAL 字节数，0 使用 16 MiB
	WALCheckpointBytes int64
	// CheckpointInterval 为周期 Checkpoint 间隔，0 使用 30 秒
	CheckpointInterval time.Duration
	// DisableTimerCheckpoint 禁用定时触发
	DisableTimerCheckpoint bool
	// DisableAutoCheckpoint 禁用阈值和定时触发
	DisableAutoCheckpoint bool
}

// Stats 是 Arena 当前缓存和 WAL 的统计快照
type Stats struct {
	Hits, Misses, Evictions     uint64
	CommittedLSN, CheckpointLSN uint64
	WALBytes                    int64
}

// Arena 管理同一磁盘文件中的定长页及当前待提交的批次
type Arena struct {
	mu             sync.RWMutex
	file           *os.File
	path           string
	pageSize       uint64
	pageCount      uint64
	pending        map[PageID][]byte
	free           pageSet
	generations    map[PageID]uint64
	nextGeneration uint64
	before         map[PageID]pageSlot
	closed         bool
	closeDone      chan struct{}

	wal  walStore
	pool *bufferPool

	opts      Options
	trigger   chan struct{}
	syncReq   chan chan error
	stop      chan struct{}
	ckptDone  chan struct{}
	ckptError error
}

type walStore struct {
	mu        sync.RWMutex
	file      *os.File
	committed walState
	super     superblock
	diskGen   uint64
	needsDir  bool
	broken    bool
}

type pageSlot struct {
	generation uint64
	free       bool
}

func normalizeOptions(opts Options) (Options, error) {
	if opts.BufferPoolPages < 0 || opts.BufferPoolShards < 0 || opts.WALCheckpointBytes < 0 || opts.CheckpointInterval < 0 {
		return opts, fmt.Errorf("invalid Arena options: %w", os.ErrInvalid)
	}
	if opts.BufferPoolPages == 0 {
		opts.BufferPoolPages = 1024
	}
	if opts.BufferPoolShards == 0 {
		opts.BufferPoolShards = 16
	}
	if opts.WALCheckpointBytes == 0 {
		opts.WALCheckpointBytes = 16 << 20
	}
	if opts.CheckpointInterval == 0 {
		opts.CheckpointInterval = 30 * time.Second
	}
	return opts, nil
}

func newArena(file *os.File, path string, sb superblock, free pageSet, opts Options) *Arena {
	pages := opts.BufferPoolPages
	if opts.DisableBufferPool {
		pages = 0
	}
	a := &Arena{
		file:        file,
		path:        path,
		pageSize:    sb.pageSize,
		pageCount:   sb.pageCount,
		pending:     make(map[PageID][]byte),
		free:        free,
		generations: make(map[PageID]uint64),
		before:      make(map[PageID]pageSlot),
		closeDone:   make(chan struct{}),
		wal: walStore{
			committed: walState{
				walBase: walBase{
					lsn:       sb.checkpointLSN,
					pageCount: sb.pageCount,
					free:      maps.Clone(free),
				},
				index: make(map[PageID]int64),
			},
			super:   sb,
			diskGen: sb.generation,
		},
		pool:     newBufferPool(pages, opts.BufferPoolShards),
		opts:     opts,
		trigger:  make(chan struct{}, 1),
		syncReq:  make(chan chan error),
		stop:     make(chan struct{}),
		ckptDone: make(chan struct{}),
	}
	go a.runCheckpointer()
	return a
}

// PageSize 返回创建时指定的单页字节数
func (a *Arena) PageSize() uint64 {
	return a.pageSize
}

// Create 排他创建数据库并使用默认缓存与 Checkpoint 配置
func Create(path string, pageSize uint64) (*Arena, error) {
	var opts Options
	return CreateWithOptions(path, pageSize, opts)
}

// CreateWithOptions 排他创建数据库并初始化两个 Superblock 槽位
func CreateWithOptions(path string, pageSize uint64, opts Options) (*Arena, error) {
	if err := validatePageSize(pageSize); err != nil {
		return nil, err
	}
	opts, err := normalizeOptions(opts)
	if err != nil {
		return nil, err
	}
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	resolved, sb, err := initializeFile(file, path, pageSize)
	if err != nil {
		return nil, errors.Join(err, os.Remove(path), file.Close())
	}
	return newArena(file, resolved, sb, make(pageSet), opts), nil
}

func initializeFile(file *os.File, path string, size uint64) (string, superblock, error) {
	sb := superblock{
		pageSize:   size,
		generation: 1,
	}
	if err := lockFile(file); err != nil {
		return "", sb, err
	}
	resolved, err := arenaPath(path)
	if err != nil {
		return "", sb, err
	}
	if _, err := os.Lstat(resolved + "-wal"); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = fmt.Errorf("WAL already exists for %s: %w", resolved, os.ErrExist)
		}
		return "", sb, err
	}
	if err := mirrorSuperblock(file, &sb); err != nil {
		return "", sb, err
	}
	if err := syncDirectory(filepath.Dir(resolved)); err != nil {
		return "", sb, err
	}
	return resolved, sb, nil
}

func mirrorSuperblock(file *os.File, sb *superblock) error {
	if err := writeSuperblock(file, *sb); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	sb.generation++
	if err := writeSuperblock(file, *sb); err != nil {
		return err
	}
	return file.Sync()
}

// Open 打开已有数据库并恢复 WAL 中可重放的提交
func Open(path string) (*Arena, error) {
	var opts Options
	return OpenWithOptions(path, opts)
}

// OpenWithOptions 打开已有数据库，恢复完成后启动 Checkpointer
func OpenWithOptions(path string, opts Options) (*Arena, error) {
	opts, err := normalizeOptions(opts)
	if err != nil {
		return nil, err
	}
	resolved, err := arenaPath(path)
	if err != nil {
		return nil, err
	}
	file, err := os.OpenFile(resolved, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	if err := lockFile(file); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	sb, err := readSuperblock(file)
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	free, err := recoverWAL(file, resolved, &sb)
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return newArena(file, resolved, sb, free, opts), nil
}

func lockFile(file *os.File) error {
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("lock arena %s: %w", file.Name(), err)
	}
	info, err := file.Stat()
	if err != nil {
		return err
	}
	return checkFileLinks(info)
}

func checkFileLinks(info os.FileInfo) error {
	if info.Sys().(*syscall.Stat_t).Nlink != 1 {
		return fmt.Errorf("arena requires one link to its main file: %w", os.ErrInvalid)
	}
	return nil
}

func arenaPath(path string) (string, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	return filepath.Abs(resolved)
}

// Alloc 分配一个初始内容全为零的未提交页
func (a *Arena) Alloc() (Page, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var page Page
	if a.closed || a.stop == nil {
		return page, dberr.ErrArenaClosed
	}
	id := PageID(a.pageCount)
	for available := range a.free {
		id = available
		break
	}
	if uint64(id) == a.pageCount {
		if _, err := checkedLayoutSize(a.pageSize, a.pageCount+1, 0); err != nil {
			return page, err
		}
		a.pageCount++
	}
	a.remember(id)
	delete(a.free, id)
	a.nextGeneration++
	if a.nextGeneration == 0 {
		panic("page handle generation exhausted")
	}
	a.generations[id] = a.nextGeneration
	a.pending[id] = nil
	return Page{
		id:         id,
		arena:      a,
		generation: a.nextGeneration,
	}, nil
}

func (a *Arena) remember(id PageID) {
	if _, ok := a.before[id]; !ok {
		a.before[id] = pageSlot{
			generation: a.generations[id],
			free:       a.free.contains(id),
		}
	}
}

// Page 取得当前批次中对应页号的句柄
func (a *Arena) Page(id PageID) (Page, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	var page Page
	if a.closed || a.stop == nil {
		return page, dberr.ErrArenaClosed
	}
	if uint64(id) >= a.pageCount || a.free.contains(id) {
		return page, dberr.ErrInvalidPage
	}
	return Page{
		id:         id,
		arena:      a,
		generation: a.generations[id],
	}, nil
}

// Rollback 撤销当前未提交批次，恢复已提交页及其句柄
func (a *Arena) Rollback() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || a.stop == nil {
		return dberr.ErrArenaClosed
	}
	for id, old := range a.before {
		if old.free {
			a.free[id] = struct{}{}
		} else {
			delete(a.free, id)
		}
		if old.generation != 0 {
			a.generations[id] = old.generation
		} else {
			delete(a.generations, id)
		}
	}
	a.wal.mu.RLock()
	a.pageCount = a.wal.committed.pageCount
	a.wal.mu.RUnlock()
	clear(a.before)
	clear(a.pending)
	return nil
}

// Commit 持久化当前批次，结果未知时关闭 Arena 并返回 ErrCommitUncertain
func (a *Arena) Commit() error {
	a.mu.Lock()
	if a.closed || a.stop == nil {
		a.mu.Unlock()
		return dberr.ErrArenaClosed
	}
	err := a.commitBatch()
	if errors.Is(err, dberr.ErrCommitUncertain) {
		a.beginClose()
		a.mu.Unlock()
		return errors.Join(err, a.finishClose())
	}
	a.mu.Unlock()
	return err
}

func (a *Arena) commitBatch() error {
	if len(a.pending) == 0 && len(a.before) == 0 {
		return nil
	}
	a.wal.mu.Lock()
	defer a.wal.mu.Unlock()
	if a.wal.broken {
		return dberr.ErrCommitUncertain
	}
	dirty := make(map[PageID][]byte, len(a.pending))
	for id, data := range a.pending {
		if !a.free.contains(id) {
			dirty[id] = data
		}
	}
	var removed, added []PageID
	for id := range a.before {
		wasFree, isFree := a.wal.committed.free.contains(id), a.free.contains(id)
		switch {
		case wasFree && !isFree:
			removed = append(removed, id)
		case !wasFree && isFree:
			added = append(added, id)
		}
	}
	if len(dirty) == 0 && len(removed) == 0 && len(added) == 0 && a.pageCount == a.wal.committed.pageCount {
		clear(a.pending)
		clear(a.before)
		return nil
	}
	if _, err := checkedLayoutSize(a.pageSize, a.pageCount, uint64(len(a.free))); err != nil {
		return err
	}
	if err := a.ensureWAL(); err != nil {
		return err
	}
	offsets, end, err := appendWALFrame(a.wal.file, a.pageSize, a.wal.committed, a.pageCount, removed, added, dirty)
	if err != nil {
		if cleanup := a.truncateWAL(); cleanup != nil {
			a.wal.broken = true
			return errors.Join(dberr.ErrCommitUncertain, err, cleanup)
		}
		return err
	}
	if err := a.wal.file.Sync(); err != nil {
		a.wal.broken = true
		return errors.Join(dberr.ErrCommitUncertain, err)
	}
	a.publishCommit(dirty, offsets, end, removed, added)
	if !a.opts.DisableAutoCheckpoint && end >= a.opts.WALCheckpointBytes {
		select {
		case a.trigger <- struct{}{}:
		default:
		}
	}
	return nil
}

func (a *Arena) truncateWAL() error {
	if err := a.wal.file.Truncate(a.wal.committed.end); err != nil {
		return err
	}
	return a.wal.file.Sync()
}

func (a *Arena) publishCommit(dirty map[PageID][]byte, offsets map[PageID]int64, end int64, removed, added []PageID) {
	for _, id := range removed {
		delete(a.wal.committed.free, id)
	}
	for _, id := range added {
		a.wal.committed.free[id] = struct{}{}
		delete(a.wal.committed.index, id)
		a.pool.invalidate(id)
	}
	if a.pageCount < a.wal.committed.pageCount {
		for id := range a.wal.committed.index {
			if uint64(id) >= a.pageCount {
				delete(a.wal.committed.index, id)
			}
		}
		a.pool.invalidateFrom(PageID(a.pageCount))
	}
	for id, offset := range offsets {
		a.wal.committed.index[id] = offset
		if !a.opts.DisableBufferPool {
			data := dirty[id]
			if uint64(len(data)) < a.pageSize {
				data = a.fullPage(data)
			}
			a.pool.putOwned(id, data)
		}
	}
	a.wal.committed.pageCount = a.pageCount
	a.wal.committed.end = end
	a.wal.committed.lsn++
	clear(a.pending)
	clear(a.before)
}

func (a *Arena) fullPage(data []byte) []byte {
	page := make([]byte, a.pageSize)
	copy(page, data)
	return page
}

// Close 丢弃待提交批次，刷盘后释放文件和后台协程，可重复调用
func (a *Arena) Close() error {
	if a.stop == nil {
		return nil
	}
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		<-a.closeDone
		return nil
	}
	a.beginClose()
	a.mu.Unlock()
	return a.finishClose()
}

func (a *Arena) beginClose() {
	a.closed = true
	a.pending = nil
	a.before = nil
	a.generations = nil
	a.free = nil
	close(a.stop)
}

func (a *Arena) finishClose() error {
	<-a.ckptDone
	a.wal.mu.Lock()
	defer a.wal.mu.Unlock()
	defer close(a.closeDone)
	err := a.ckptError
	if a.wal.file != nil {
		err = errors.Join(err, a.wal.file.Close())
	}
	return errors.Join(err, a.file.Close())
}

// Stats 返回缓存计数和已提交的 WAL 位置
func (a *Arena) Stats() Stats {
	if a.stop == nil {
		var empty Stats
		return empty
	}
	a.wal.mu.RLock()
	defer a.wal.mu.RUnlock()
	hits, misses, evictions := a.pool.stats()
	return Stats{
		Hits:          hits,
		Misses:        misses,
		Evictions:     evictions,
		CommittedLSN:  a.wal.committed.lsn,
		CheckpointLSN: a.wal.super.checkpointLSN,
		WALBytes:      a.wal.committed.end,
	}
}

func (a *Arena) checkCurrentFile() error {
	current, err := os.Stat(a.path)
	if err != nil {
		return err
	}
	opened, err := a.file.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(current, opened) {
		return fmt.Errorf("arena file replaced: %s", a.path)
	}
	return checkFileLinks(opened)
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
