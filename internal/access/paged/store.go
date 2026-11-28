package paged

import (
	"errors"
	"iter"
	"sync"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
)

var _ access.DataAccess = (*Store)(nil)

// Store 为分页数据库提供一次一个活动事务的 Data Access Interface
type Store struct {
	mu        sync.Mutex
	db        *Database
	nextTxnID access.TxnID
	activeTxn *pagedTxn
	closed    bool
}

type pagedTxn struct {
	id      access.TxnID
	cursors map[*cursorState]struct{}
}

func (t *pagedTxn) ID() access.TxnID {
	return t.id
}

// CreateStore 创建并打开空的分页数据库
func CreateStore(path string) (*Store, error) {
	db, err := Create(path)
	if err != nil {
		return nil, err
	}
	return &Store{
		db: db,
	}, nil
}

// OpenStore 打开已有分页数据库
func OpenStore(path string) (*Store, error) {
	db, err := Open(path)
	if err != nil {
		return nil, err
	}
	return &Store{
		db: db,
	}, nil
}

// Close 关闭数据库并撤销未提交批次
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.endTxn()
	s.closed = true
	return s.db.Close()
}

func (s *Store) Begin() (access.Txn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, dberr.ErrArenaClosed
	}
	if s.activeTxn != nil {
		return nil, dberr.ErrTxnConflict
	}
	s.nextTxnID++
	s.activeTxn = &pagedTxn{
		id:      s.nextTxnID,
		cursors: make(map[*cursorState]struct{}),
	}
	return s.activeTxn, nil
}

func (s *Store) requireActiveTxn(txn access.Txn) error {
	current, ok := txn.(*pagedTxn)
	if !ok || current == nil || s.activeTxn != current {
		return dberr.ErrTxnClosed
	}
	return nil
}

func (s *Store) endTxn() {
	if s.activeTxn != nil {
		for c := range s.activeTxn.cursors {
			c.release()
		}
		s.activeTxn = nil
	}
}

func (s *Store) Commit(txn access.Txn) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireActiveTxn(txn); err != nil {
		return err
	}
	err := s.db.Commit()
	if errors.Is(err, dberr.ErrCommitUncertain) {
		s.closed = true
		s.endTxn()
	} else if err == nil {
		s.endTxn()
	}
	return err
}

func (s *Store) Rollback(txn access.Txn) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireActiveTxn(txn); err != nil {
		return err
	}
	err := s.db.Rollback()
	s.endTxn()
	return err
}

type cursorState struct {
	stop func()
}

func (c *cursorState) release() {
	if c.stop != nil {
		c.stop()
		c.stop = nil
	}
}

type storeCursor[T any] struct {
	store  *Store
	txn    *pagedTxn
	state  cursorState
	next   func() (T, error, bool)
	closed bool
}

func newStoreCursor[T any](s *Store, seq iter.Seq2[T, error]) *storeCursor[T] {
	c := &storeCursor[T]{
		store: s,
		txn:   s.activeTxn,
	}
	if seq != nil {
		next, stop := iter.Pull2(seq)
		c.next = next
		c.state.stop = func() {
			stop()
			c.next = nil
		}
		c.txn.cursors[&c.state] = struct{}{}
	}
	return c
}

func (c *storeCursor[T]) Next() (T, bool, error) {
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	var zero T
	if c.closed {
		return zero, false, nil
	}
	if err := c.store.requireActiveTxn(c.txn); err != nil {
		return zero, false, err
	}
	if c.next == nil {
		return zero, false, nil
	}
	entry, err, ok := c.next()
	if err != nil || !ok {
		c.release()
		return zero, false, err
	}
	return entry, true, nil
}

func (c *storeCursor[T]) release() {
	c.state.release()
	delete(c.txn.cursors, &c.state)
}

func (c *storeCursor[T]) Close() error {
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	c.release()
	c.closed = true
	return nil
}

func (s *Store) GetTableByID(txn access.Txn, id access.TableID) (*access.TableSchema, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireActiveTxn(txn); err != nil {
		return nil, err
	}
	return s.db.GetTableByID(id)
}

func (s *Store) GetTableByName(txn access.Txn, name string) (*access.TableSchema, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireActiveTxn(txn); err != nil {
		return nil, err
	}
	return s.db.GetTableByName(name)
}

func (s *Store) ListTables(txn access.Txn) ([]*access.TableSchema, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireActiveTxn(txn); err != nil {
		return nil, err
	}
	return s.db.ListTables()
}

func (s *Store) CreateTable(txn access.Txn, schema *access.TableSchema) (*access.TableSchema, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireActiveTxn(txn); err != nil {
		return nil, err
	}
	return s.db.CreateTable(schema)
}

func (s *Store) DropTable(txn access.Txn, id access.TableID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireActiveTxn(txn); err != nil {
		return err
	}
	return s.db.DropTable(id)
}

func (s *Store) AlterTable(txn access.Txn, id access.TableID, action access.AlterAction) (*access.TableSchema, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireActiveTxn(txn); err != nil {
		return nil, err
	}
	return s.db.AlterTable(id, action)
}

func (s *Store) CreateIndex(txn access.Txn, schema *access.IndexSchema) (*access.IndexSchema, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireActiveTxn(txn); err != nil {
		return nil, err
	}
	return s.db.CreateIndex(schema)
}

func (s *Store) DropIndex(txn access.Txn, tableID access.TableID, indexID access.IndexID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireActiveTxn(txn); err != nil {
		return err
	}
	return s.db.DropIndex(tableID, indexID)
}
