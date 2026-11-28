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
	if err := p.validate(); err != nil {
		return nil, err
	}
	data := make([]byte, p.arena.pageSize)
	if pending, ok := p.arena.pending[p.id]; ok {
		copy(data, pending)
		return data, nil
	}
	offset := headerSize + int64(p.id)*int64(p.arena.pageSize)
	if _, err := p.arena.file.ReadAt(data, offset); err != nil {
		return nil, err
	}
	return data, nil
}

// Write 替换当前页的待提交内容，短数据在页尾补零，超长写入返回错误
func (p Page) Write(data []byte) error {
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
	if err := p.validate(); err != nil {
		return err
	}
	a := p.arena
	a.remember(p.id)
	a.free[p.id] = true
	delete(a.generations, p.id)
	a.pending[p.id] = nil
	for a.pageCount > 0 {
		tail := PageID(a.pageCount - 1)
		if !a.free[tail] {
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
	if p.arena == nil {
		return dberr.ErrInvalidPage
	}
	if p.arena.file == nil {
		return dberr.ErrArenaClosed
	}
	if uint64(p.id) >= p.arena.pageCount || p.arena.free[p.id] || p.generation != p.arena.generations[p.id] {
		return dberr.ErrInvalidPage
	}
	return nil
}
