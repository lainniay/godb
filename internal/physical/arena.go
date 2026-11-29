package physical

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lainniay/godb/internal/dberr"
)

// Options 配置缓存、组提交、自动 Checkpoint 和日志，零值使用默认配置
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
	// GroupCommitMaxBatch 为单次 WAL 同步的最大提交数，0 使用 64
	GroupCommitMaxBatch int
	// GroupCommitDelay 为收到首笔提交后的合批等待时间，0 表示立即处理
	GroupCommitDelay time.Duration
	// Logger 记录存储生命周期事件，nil 丢弃日志
	Logger *slog.Logger
}

// Stats 是 Arena 当前缓存和 WAL 的统计快照
type Stats struct {
	Hits, Misses, Evictions     uint64
	CommittedLSN, CheckpointLSN uint64
	WALBytes                    int64
	// StagedLSN 为最近入队的提交 LSN
	StagedLSN uint64
	// ActiveReaders 为尚未关闭的快照数
	ActiveReaders int
	// FlushBatches 为成功同步的 WAL 批次数
	FlushBatches uint64
	// FlushedCommits 为已通过 WAL 批次同步的提交数
	FlushedCommits uint64
}

// Arena 管理同一磁盘文件中的定长页及当前待提交的批次
type Arena struct {
	mu             sync.RWMutex
	file           *os.File
	path           string
	pageSize       uint64
	pageCount      uint64
	pending        map[PageID][]byte
	staged         stagedState
	stagedMu       sync.RWMutex
	stagedPages    map[PageID]stagedPage
	free           pageSet
	generations    map[PageID]uint64
	nextGeneration uint64
	before         map[PageID]pageSlot
	closed         bool
	closeDone      chan struct{}

	wal  walStore
	pool *bufferPool

	walReady   atomic.Bool
	durableLSN atomic.Uint64
	flushCh    chan *flushRequest
	flushStop  chan struct{}
	flushDone  chan struct{}
	syncWAL    func(*os.File) error

	opts      Options
	trigger   chan struct{}
	syncReq   chan chan error
	stop      chan struct{}
	ckptDone  chan struct{}
	ckptError error
}

type walStore struct {
	writeMu        sync.Mutex
	mu             sync.RWMutex
	file           *os.File
	base           walBase
	committed      walBase
	end            int64
	versions       map[PageID][]pageVersion
	freeHistory    map[PageID][]freeVersion
	frames         []walFrameMeta
	readers        map[uint64]int
	readerCount    int
	closed         bool
	super          superblock
	diskGen        uint64
	needsDir       bool
	failure        atomic.Pointer[walFailure]
	flushBatches   uint64
	flushedCommits uint64
}

type walFailure struct {
	err    error
	logged atomic.Bool
}

type stagedState struct {
	lsn       atomic.Uint64
	pageCount uint64
}

type stagedPage struct {
	lsn  uint64
	data []byte
}

type pageSlot struct {
	generation uint64
	free       bool
}

var discardLogger = slog.New(slog.DiscardHandler)

func normalizeOptions(opts Options) (Options, error) {
	if opts.BufferPoolPages < 0 || opts.BufferPoolShards < 0 || opts.WALCheckpointBytes < 0 || opts.CheckpointInterval < 0 {
		return opts, fmt.Errorf("invalid Arena options: %w", os.ErrInvalid)
	}
	if opts.GroupCommitMaxBatch < 0 || opts.GroupCommitMaxBatch > math.MaxInt/2 || opts.GroupCommitDelay < 0 {
		return opts, fmt.Errorf("invalid group commit options: %w", os.ErrInvalid)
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
	if opts.GroupCommitMaxBatch == 0 {
		opts.GroupCommitMaxBatch = 64
	}
	if opts.Logger == nil {
		opts.Logger = discardLogger
	}
	return opts, nil
}

func newArena(file *os.File, path string, sb superblock, free pageSet, opts Options) *Arena {
	pages := opts.BufferPoolPages
	if opts.DisableBufferPool {
		pages = 0
	}
	a := &Arena{
		file:      file,
		path:      path,
		pageSize:  sb.pageSize,
		pageCount: sb.pageCount,
		pending:   make(map[PageID][]byte),
		staged: stagedState{
			pageCount: sb.pageCount,
		},
		stagedPages: make(map[PageID]stagedPage),
		free:        free,
		generations: make(map[PageID]uint64),
		before:      make(map[PageID]pageSlot),
		closeDone:   make(chan struct{}),
		wal: walStore{
			base: walBase{
				lsn:       sb.checkpointLSN,
				pageCount: sb.pageCount,
				free:      maps.Clone(free),
			},
			committed: walBase{
				lsn:       sb.checkpointLSN,
				pageCount: sb.pageCount,
				free:      maps.Clone(free),
			},
			versions:    make(map[PageID][]pageVersion),
			freeHistory: make(map[PageID][]freeVersion),
			readers:     make(map[uint64]int),
			super:       sb,
			diskGen:     sb.generation,
		},
		pool:      newBufferPool(pages, opts.BufferPoolShards),
		flushCh:   make(chan *flushRequest, max(2*opts.GroupCommitMaxBatch, 128)),
		flushStop: make(chan struct{}),
		flushDone: make(chan struct{}),
		syncWAL:   (*os.File).Sync,
		opts:      opts,
		trigger:   make(chan struct{}, 1),
		syncReq:   make(chan chan error),
		stop:      make(chan struct{}),
		ckptDone:  make(chan struct{}),
	}
	a.staged.lsn.Store(sb.checkpointLSN)
	a.durableLSN.Store(sb.checkpointLSN)
	go a.runWALFlusher()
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

// OpenWithOptions 打开已有数据库，恢复完成后启动 WAL Flusher 和 Checkpointer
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
	free, recovery, err := recoverWAL(file, resolved, &sb)
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	if recovery.walFound {
		opts.Logger.LogAttrs(context.Background(), slog.LevelInfo, "WAL recovered",
			slog.String("path", resolved),
			slog.Uint64("checkpoint_lsn", sb.checkpointLSN),
			slog.Uint64("replayed_frames", recovery.replayedFrames),
			slog.Int64("ignored_tail_bytes", recovery.ignoredTailBytes),
		)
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

// Rollback 撤销当前未入队批次，恢复上次入队后的页及其句柄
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
	a.pageCount = a.staged.pageCount
	clear(a.before)
	clear(a.pending)
	return nil
}

// Commit 持久化当前批次，结果未知时关闭 Arena 并返回 ErrCommitUncertain
func (a *Arena) Commit() error {
	done, err := a.CommitAsync()
	if err == nil {
		err = <-done
	}
	if errors.Is(err, dberr.ErrCommitUncertain) {
		return errors.Join(err, a.Close())
	}
	return err
}

// CommitAsync 将当前批次交给 WAL Flusher，返回的通道报告持久化结果
// 入队后下一批写者可见本次变更，快照只在同步成功后可见
func (a *Arena) CommitAsync() (<-chan error, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || a.stop == nil {
		return nil, dberr.ErrArenaClosed
	}
	if failure := a.wal.failure.Load(); failure != nil {
		return nil, failure.err
	}
	if len(a.pending) == 0 && len(a.before) == 0 {
		return emptyCommitResult, nil
	}
	var removed, added []PageID
	for id, old := range a.before {
		isFree := a.free.contains(id)
		switch {
		case old.free && !isFree:
			removed = append(removed, id)
		case !old.free && isFree:
			added = append(added, id)
		}
	}
	if len(a.pending) == 0 && len(removed) == 0 && len(added) == 0 && a.pageCount == a.staged.pageCount {
		clear(a.pending)
		clear(a.before)
		return emptyCommitResult, nil
	}
	if _, err := checkedLayoutSize(a.pageSize, a.pageCount, uint64(len(a.free))); err != nil {
		return nil, err
	}
	stagedLSN := a.staged.lsn.Load()
	if stagedLSN == math.MaxUint64 {
		return nil, errors.New("WAL LSN exhausted")
	}
	if !a.walReady.Load() {
		a.wal.writeMu.Lock()
		_, _, err := a.ensureWAL()
		a.wal.writeMu.Unlock()
		if err != nil {
			return nil, err
		}
		a.walReady.Store(true)
	}
	req := &flushRequest{
		lsn:       stagedLSN + 1,
		pageCount: a.pageCount,
		removed:   removed,
		added:     added,
		dirty:     a.pending,
		done:      make(chan error, 1),
	}
	a.stageCommit(req)
	// 锁内入队保持 LSN 顺序，并确保 Close 不会越过正在入队的提交
	a.flushCh <- req
	return req.done, nil
}

var emptyCommitResult = func() <-chan error {
	done := make(chan error)
	close(done)
	return done
}()

func (a *Arena) stageCommit(req *flushRequest) {
	for id, data := range req.dirty {
		if uint64(len(data)) < a.pageSize {
			req.dirty[id] = a.fullPage(data)
		}
	}
	a.stagedMu.Lock()
	for id, data := range req.dirty {
		a.stagedPages[id] = stagedPage{
			lsn:  req.lsn,
			data: data,
		}
	}
	a.stagedMu.Unlock()
	a.staged.pageCount = req.pageCount
	a.staged.lsn.Store(req.lsn)
	a.pending = make(map[PageID][]byte)
	clear(a.before)
}

func truncateWAL(wal *os.File, end int64) error {
	if err := wal.Truncate(end); err != nil {
		return err
	}
	return wal.Sync()
}

func (w *walStore) markBroken(cause error) error {
	failure := &walFailure{
		err: errors.Join(dberr.ErrCommitUncertain, cause),
	}
	if w.failure.CompareAndSwap(nil, failure) {
		return failure.err
	}
	return w.failure.Load().err
}

func (a *Arena) logWALFailure() {
	// Flusher 和 Checkpointer 在释放 WAL 写锁后记录故障
	if failure := a.wal.failure.Load(); failure != nil && failure.logged.CompareAndSwap(false, true) {
		a.opts.Logger.LogAttrs(context.Background(), slog.LevelError, "WAL marked broken",
			slog.String("path", a.path),
			slog.Any("error", failure.err),
		)
	}
}

func (a *Arena) signalCheckpointLocked() {
	if !a.opts.DisableAutoCheckpoint && a.wal.end >= a.opts.WALCheckpointBytes &&
		a.wal.committed.lsn > a.wal.super.checkpointLSN {
		select {
		case a.trigger <- struct{}{}:
		default:
		}
	}
}

func (a *Arena) fullPage(data []byte) []byte {
	page := make([]byte, a.pageSize)
	copy(page, data)
	return page
}

// Close 丢弃未入队批次，等待已入队批次落盘后释放文件和后台协程，可重复调用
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
	err := a.finishClose()
	if err != nil {
		a.opts.Logger.LogAttrs(context.Background(), slog.LevelError, "arena close failed",
			slog.String("path", a.path),
			slog.Any("error", err),
		)
		return err
	}
	a.opts.Logger.LogAttrs(context.Background(), slog.LevelDebug, "arena closed",
		slog.String("path", a.path),
	)
	return nil
}

func (a *Arena) beginClose() {
	a.closed = true
	a.pending = nil
	a.before = nil
	a.generations = nil
	a.free = nil
	a.stagedMu.Lock()
	a.stagedPages = nil
	a.stagedMu.Unlock()
	close(a.flushStop)
}

func (a *Arena) finishClose() error {
	<-a.flushDone
	a.wal.mu.Lock()
	a.wal.closed = true
	clear(a.wal.readers)
	a.wal.readerCount = 0
	a.wal.mu.Unlock()
	close(a.stop)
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

// StagedLSN 返回写者可见的最新入队提交 LSN
func (a *Arena) StagedLSN() uint64 {
	return a.staged.lsn.Load()
}

// Stats 返回缓存计数和 WAL 位置
func (a *Arena) Stats() Stats {
	if a.stop == nil {
		var empty Stats
		return empty
	}
	a.wal.mu.RLock()
	defer a.wal.mu.RUnlock()
	hits, misses, evictions := a.pool.stats()
	return Stats{
		Hits:           hits,
		Misses:         misses,
		Evictions:      evictions,
		CommittedLSN:   a.wal.committed.lsn,
		CheckpointLSN:  a.wal.super.checkpointLSN,
		WALBytes:       a.wal.end,
		StagedLSN:      a.StagedLSN(),
		ActiveReaders:  a.wal.readerCount,
		FlushBatches:   a.wal.flushBatches,
		FlushedCommits: a.wal.flushedCommits,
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
