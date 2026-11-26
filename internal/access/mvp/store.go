package mvp

import (
	"sync"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
)

var _ access.DataAccess = (*Store)(nil)

type Store struct {
	mu        sync.Mutex
	committed *dbState
	nextTxnID access.TxnID
	activeTxn *mvpTxn
}

type dbState struct {
	nextTableID access.TableID
	nextIndexID access.IndexID
	tables      map[access.TableID]*tableData
}

type tableData struct {
	schema       *access.TableSchema
	nextColumnID access.ColumnID
	nextRowID    uint64
	rows         map[uint64]datum.Row
	indexes      map[access.IndexID]*indexData
}

type mvpTxn struct {
	id     access.TxnID
	state  *dbState
	closed bool
}

func NewStore() *Store {
	return &Store{
		committed: newDBState(),
	}
}

func newDBState() *dbState {
	return &dbState{
		tables: make(map[access.TableID]*tableData),
	}
}

func (t *mvpTxn) ID() access.TxnID {
	return t.id
}

func (s *Store) Begin() (access.Txn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.activeTxn != nil {
		return nil, dberr.ErrTxnConflict
	}

	s.nextTxnID++
	txn := &mvpTxn{
		id:    s.nextTxnID,
		state: s.committed.clone(),
	}
	s.activeTxn = txn
	return txn, nil
}

func (s *Store) Commit(txn access.Txn) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	mt, err := s.requireActiveTxn(txn)
	if err != nil {
		return err
	}

	s.committed = mt.state
	mt.closed = true
	mt.state = nil
	s.activeTxn = nil
	return nil
}

func (s *Store) Rollback(txn access.Txn) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	mt, err := s.requireActiveTxn(txn)
	if err != nil {
		return err
	}

	mt.closed = true
	mt.state = nil
	s.activeTxn = nil
	return nil
}

func (s *Store) requireActiveTxn(txn access.Txn) (*mvpTxn, error) {
	mt, ok := txn.(*mvpTxn)
	if !ok || mt == nil || mt.closed || s.activeTxn != mt || mt.state == nil {
		return nil, dberr.ErrTxnClosed
	}
	return mt, nil
}

func (st *dbState) clone() *dbState {
	cp := &dbState{
		nextTableID: st.nextTableID,
		nextIndexID: st.nextIndexID,
		tables:      make(map[access.TableID]*tableData, len(st.tables)),
	}
	for id, tbl := range st.tables {
		cp.tables[id] = tbl.clone()
	}
	return cp
}

func (t *tableData) clone() *tableData {
	rowsCopy := make(map[uint64]datum.Row, len(t.rows))
	for rowID, row := range t.rows {
		rowsCopy[rowID] = row.Clone()
	}
	indexesCopy := make(map[access.IndexID]*indexData, len(t.indexes))
	for idxID, idx := range t.indexes {
		indexesCopy[idxID] = idx.clone()
	}
	return &tableData{
		schema:       cloneTableSchema(t.schema),
		nextColumnID: t.nextColumnID,
		nextRowID:    t.nextRowID,
		rows:         rowsCopy,
		indexes:      indexesCopy,
	}
}

func cloneTableSchema(src *access.TableSchema) *access.TableSchema {
	if src == nil {
		return nil
	}
	cols := make([]access.ColumnSchema, len(src.Columns))
	for i, col := range src.Columns {
		cols[i] = cloneColumnSchema(col)
	}
	indexes := make([]access.IndexSchema, len(src.Indexes))
	for i, idx := range src.Indexes {
		colIDs := make([]access.ColumnID, len(idx.ColumnIDs))
		copy(colIDs, idx.ColumnIDs)
		indexes[i] = access.IndexSchema{
			ID:           idx.ID,
			TableID:      idx.TableID,
			Name:         idx.Name,
			ColumnIDs:    colIDs,
			Primary:      idx.Primary,
			Capabilities: idx.Capabilities,
		}
	}
	return &access.TableSchema{
		ID:      src.ID,
		Name:    src.Name,
		Version: src.Version,
		Columns: cols,
		Indexes: indexes,
	}
}

func cloneColumnSchema(src access.ColumnSchema) access.ColumnSchema {
	cp := src
	if src.Default != nil {
		val := *src.Default
		cp.Default = &val
	}
	return cp
}
