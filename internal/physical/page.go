package physical

import (
	"bytes"
	"fmt"
	"os"

	"github.com/lainniay/godb/internal/dberr"
)

// PageID 是从零开始的文件内页号，页提交后可在重开同一数据库时解析
type PageID uint64

// Page 是引用所属 Arena 中单个页的不透明句柄
type Page struct {
	id         PageID
	arena      *Arena
	generation uint64
}

// ID 返回页句柄对应的文件内页号
func (p Page) ID() PageID {
	return p.id
}

// Read 返回整页内容的独立副本，包含当前 Arena 中尚未提交的写入
func (p Page) Read() ([]byte, error) {
	if p.arena == nil {
		return nil, dberr.ErrInvalidPage
	}
	a := p.arena
	a.mu.RLock()
	defer a.mu.RUnlock()
	if err := p.validate(); err != nil {
		return nil, err
	}
	if pending, ok := a.pending[p.id]; ok {
		return a.fullPage(pending), nil
	}
	if a.staged.lsn.Load() != a.durableLSN.Load() {
		a.stagedMu.RLock()
		staged, ok := a.stagedPages[p.id]
		a.stagedMu.RUnlock()
		if ok {
			return bytes.Clone(staged.data), nil
		}
	}
	a.wal.mu.RLock()
	defer a.wal.mu.RUnlock()
	return a.readCommittedLocked(p.id, a.wal.committed.lsn)
}

func (a *Arena) readCommittedLocked(id PageID, lsn uint64) ([]byte, error) {
	verLSN, walOffset := a.wal.lookupVersionLocked(id, lsn)
	key := cacheKey{
		id:  id,
		lsn: verLSN,
	}
	if data, ok := a.pool.get(key); ok {
		return data, nil
	}
	data := make([]byte, a.pageSize)
	file, offset := a.file, pageOffset(id, a.pageSize)
	if verLSN != 0 {
		file, offset = a.wal.file, walOffset
	}
	if _, err := file.ReadAt(data, offset); err != nil {
		return nil, err
	}
	a.pool.put(key, data)
	return data, nil
}

// Write 替换当前页的待提交内容，短数据在页尾补零，超长写入返回错误
func (p Page) Write(data []byte) error {
	if p.arena == nil {
		return dberr.ErrInvalidPage
	}
	p.arena.mu.Lock()
	defer p.arena.mu.Unlock()
	if err := p.validate(); err != nil {
		return err
	}
	if uint64(len(data)) > p.arena.pageSize {
		return fmt.Errorf("write size %d exceeds page size %d: %w", len(data), p.arena.pageSize, os.ErrInvalid)
	}
	p.arena.pending[p.id] = bytes.Clone(data)
	return nil
}

// Free 回收指定页，空间在本批次即可复用；回滚恢复此前已提交的页和句柄
func (p Page) Free() error {
	if p.arena == nil {
		return dberr.ErrInvalidPage
	}
	p.arena.mu.Lock()
	defer p.arena.mu.Unlock()
	if err := p.validate(); err != nil {
		return err
	}
	a := p.arena
	a.remember(p.id)
	a.free[p.id] = struct{}{}
	delete(a.generations, p.id)
	delete(a.pending, p.id)
	for a.pageCount > 0 {
		tail := PageID(a.pageCount - 1)
		if !a.free.contains(tail) {
			break
		}
		a.remember(tail)
		delete(a.free, tail)
		delete(a.pending, tail)
		a.pageCount--
	}
	return nil
}

func (p Page) validate() error {
	if p.arena.closed {
		return dberr.ErrArenaClosed
	}
	if uint64(p.id) >= p.arena.pageCount || p.arena.free.contains(p.id) || p.generation != p.arena.generations[p.id] {
		return dberr.ErrInvalidPage
	}
	return nil
}
