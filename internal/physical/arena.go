package physical

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"syscall"

	"github.com/lainniay/godb/internal/dberr"
)

// Arena 管理同一磁盘文件中的定长页
type Arena struct {
	file           *os.File
	path           string
	pageSize       uint64
	pageCount      uint64
	committedCount uint64
	pending        map[PageID][]byte
	free           map[PageID]bool
	generations    map[PageID]uint64
	nextGeneration uint64
	before         map[PageID]pageSlot
}

type pageSlot struct {
	generation uint64
	free       bool
}

func newArena(file *os.File, path string, size, count uint64, free map[PageID]bool) *Arena {
	return &Arena{
		file:           file,
		path:           path,
		pageSize:       size,
		pageCount:      count,
		committedCount: count,
		free:           free,
		pending:        make(map[PageID][]byte),
		generations:    make(map[PageID]uint64),
		before:         make(map[PageID]pageSlot),
	}
}

// PageSize 返回文件头中约定的单页字节数
func (a *Arena) PageSize() uint64 {
	return a.pageSize
}

// Create 新建数据库并写入固定页大小，路径已存在时返回错误
func Create(path string, pageSize uint64) (*Arena, error) {
	if err := validatePageSize(pageSize); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	header := encodeHeader(pageSize, 0)
	if _, err = file.WriteAt(header[:], 0); err == nil {
		err = file.Sync()
	}
	if err != nil {
		return nil, errors.Join(err, file.Close(), os.Remove(path))
	}
	resolved, err := arenaPath(path)
	if err == nil {
		err = syncDirectory(filepath.Dir(resolved))
	}
	if err != nil {
		return nil, errors.Join(err, file.Close(), os.Remove(path))
	}
	return newArena(file, resolved, pageSize, 0, make(map[PageID]bool)), nil
}

// Open 以读写方式打开已有数据库并从文件头读取页大小
func Open(path string) (*Arena, error) {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	pageSize, freeCount, err := readHeader(file)
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	info, err := file.Stat()
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	count, free, err := readPageLayout(file, info.Size(), pageSize, freeCount)
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	resolved, err := arenaPath(path)
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return newArena(file, resolved, pageSize, count, free), nil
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
	var page Page
	if a.file == nil {
		return page, dberr.ErrArenaClosed
	}
	id := PageID(a.pageCount)
	for available := range a.free {
		id = available
		break
	}
	if uint64(id) == a.pageCount {
		if a.pageCount >= (math.MaxInt64-headerSize)/a.pageSize {
			return page, errors.New("arena page exceeds file offset limit")
		}
		a.pageCount++
	}
	a.remember(id)
	delete(a.free, id)
	a.nextGeneration++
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
			free:       a.free[id],
		}
	}
}

// Page 按页号取得当前占用该槽位的页句柄，空闲与越界页号返回 dberr.ErrInvalidPage
func (a *Arena) Page(id PageID) (Page, error) {
	var page Page
	if a.file == nil {
		return page, dberr.ErrArenaClosed
	}
	if uint64(id) >= a.pageCount || a.free[id] {
		return page, dberr.ErrInvalidPage
	}
	return Page{
		id:         id,
		arena:      a,
		generation: a.generations[id],
	}, nil
}

// Rollback 撤销本轮页修改、分配和回收，本轮新页的句柄永久失效
func (a *Arena) Rollback() error {
	if a.file == nil {
		return dberr.ErrArenaClosed
	}
	for id, old := range a.before {
		if old.free {
			a.free[id] = true
		} else {
			delete(a.free, id)
		}
		if old.generation != 0 {
			a.generations[id] = old.generation
		} else {
			delete(a.generations, id)
		}
	}
	a.pageCount = a.committedCount
	clear(a.before)
	clear(a.pending)
	return nil
}

// Close 丢弃未提交的页变更并释放数据库文件句柄，可重复调用
func (a *Arena) Close() error {
	if a.file == nil {
		return nil
	}
	err := a.file.Close()
	a.file = nil
	a.pending = nil
	a.before = nil
	a.generations = nil
	a.free = nil
	return err
}

// Commit 原子持久化本轮全部页变更。结果未知时关闭 Arena 并返回 dberr.ErrCommitUncertain
func (a *Arena) Commit() error {
	if a.file == nil {
		return dberr.ErrArenaClosed
	}
	if len(a.pending) == 0 && len(a.before) == 0 {
		return nil
	}
	dir := filepath.Dir(a.path)
	snapshot, err := os.CreateTemp(dir, ".godb-commit-*")
	if err != nil {
		return err
	}
	if err = a.writeSnapshot(snapshot); err == nil {
		err = a.checkCurrentFile()
	}
	if err != nil {
		return errors.Join(err, snapshot.Close(), os.Remove(snapshot.Name()))
	}
	if err = os.Rename(snapshot.Name(), a.path); err != nil {
		cleanup := errors.Join(snapshot.Close(), os.Remove(snapshot.Name()))
		if errors.Is(err, syscall.EIO) {
			return errors.Join(dberr.ErrCommitUncertain, err, cleanup, a.Close())
		}
		return errors.Join(err, cleanup)
	}
	old := a.file
	a.file = snapshot
	clear(a.pending)
	old.Close()
	if err = syncDirectory(dir); err != nil {
		return errors.Join(dberr.ErrCommitUncertain, err, a.Close())
	}
	a.committedCount = a.pageCount
	clear(a.before)
	return nil
}

func (a *Arena) writeSnapshot(snapshot *os.File) error {
	info, err := a.file.Stat()
	if err != nil {
		return err
	}
	size := int64(a.pageSize)
	if err = snapshot.Truncate(headerSize + int64(a.pageCount)*size); err != nil {
		return err
	}
	header := encodeHeader(a.pageSize, uint64(len(a.free)))
	if _, err = snapshot.WriteAt(header[:], 0); err != nil {
		return err
	}
	cursor := int64(headerSize)
	oldDataEnd := headerSize + int64(a.committedCount)*size
	copyThrough := func(end int64) error {
		length := min(end, oldDataEnd) - cursor
		if length <= 0 {
			return nil
		}
		_, err := io.CopyN(io.NewOffsetWriter(snapshot, cursor), io.NewSectionReader(a.file, cursor, length), length)
		return err
	}
	for _, id := range slices.Sorted(maps.Keys(a.pending)) {
		offset := headerSize + int64(id)*size
		if err = copyThrough(offset); err != nil {
			return err
		}
		if _, err = snapshot.WriteAt(a.pending[id], offset); err != nil {
			return err
		}
		cursor = offset + size
	}
	dataEnd := headerSize + int64(a.pageCount)*size
	if err = copyThrough(dataEnd); err != nil {
		return err
	}
	if err = writeFreeList(snapshot, dataEnd, a.free); err != nil {
		return err
	}
	if err = snapshot.Chmod(info.Mode().Perm()); err != nil {
		return err
	}
	return snapshot.Sync()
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
	return nil
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
