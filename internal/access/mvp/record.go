package mvp

import (
	"encoding/binary"
	"slices"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
)

type recordIterator struct {
	txn     *mvpTxn
	entries []access.RecordEntry
	pos     int
	closed  bool
}

func (it *recordIterator) Next() (access.RecordEntry, bool, error) {
	var zero access.RecordEntry
	if it.closed {
		return zero, false, nil
	}
	if it.txn == nil || it.txn.closed {
		return zero, false, dberr.ErrTxnClosed
	}
	if it.pos >= len(it.entries) {
		return zero, false, nil
	}
	entry := it.entries[it.pos]
	it.pos++
	return entry, true, nil
}

func (it *recordIterator) Close() error {
	it.closed = true
	it.entries = nil
	return nil
}

func (s *Store) Scan(txn access.Txn, tableID access.TableID) (access.RecordIterator, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mt, err := s.requireActiveTxn(txn)
	if err != nil {
		return nil, err
	}

	tbl, ok := mt.state.tables[tableID]
	if !ok {
		return nil, dberr.ErrTableNotFound
	}

	rowIDs := make([]uint64, 0, len(tbl.rows))
	for id := range tbl.rows {
		rowIDs = append(rowIDs, id)
	}
	slices.Sort(rowIDs)

	entries := make([]access.RecordEntry, 0, len(rowIDs))
	for _, id := range rowIDs {
		entries = append(entries, access.RecordEntry{
			Key: encodeRowKey(id),
			Row: tbl.rows[id].Clone(),
		})
	}

	return &recordIterator{
		txn:     mt,
		entries: entries,
	}, nil
}

func (s *Store) Get(txn access.Txn, tableID access.TableID, key access.RowKey) (datum.Row, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mt, err := s.requireActiveTxn(txn)
	if err != nil {
		return nil, false, err
	}

	tbl, ok := mt.state.tables[tableID]
	if !ok {
		return nil, false, dberr.ErrTableNotFound
	}

	rowID, err := decodeRowKey(key)
	if err != nil {
		return nil, false, nil
	}

	row, ok := tbl.rows[rowID]
	if !ok {
		return nil, false, nil
	}
	return row.Clone(), true, nil
}

func (s *Store) Insert(txn access.Txn, tableID access.TableID, row datum.Row) (access.RowKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mt, err := s.requireActiveTxn(txn)
	if err != nil {
		return nil, err
	}

	tbl, ok := mt.state.tables[tableID]
	if !ok {
		return nil, dberr.ErrTableNotFound
	}

	normalized := normalizeRow(row)
	if err := validateRow(tbl, 0, normalized); err != nil {
		return nil, err
	}
	if err := validateUniqueIndexes(tbl, 0, normalized); err != nil {
		return nil, err
	}

	tbl.nextRowID++
	tbl.rows[tbl.nextRowID] = normalized
	insertIntoIndexes(tbl, tbl.nextRowID, normalized)
	return encodeRowKey(tbl.nextRowID), nil
}

func (s *Store) Update(txn access.Txn, tableID access.TableID, key access.RowKey, newRow datum.Row) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	mt, err := s.requireActiveTxn(txn)
	if err != nil {
		return err
	}

	tbl, ok := mt.state.tables[tableID]
	if !ok {
		return dberr.ErrTableNotFound
	}

	rowID, err := decodeRowKey(key)
	if err != nil {
		return dberr.ErrRowNotFound
	}
	if _, ok := tbl.rows[rowID]; !ok {
		return dberr.ErrRowNotFound
	}

	normalized := normalizeRow(newRow)
	if err := validateRow(tbl, rowID, normalized); err != nil {
		return err
	}
	if err := validateUniqueIndexes(tbl, rowID, normalized); err != nil {
		return err
	}

	tbl.rows[rowID] = normalized
	updateIndexes(tbl, rowID, normalized)
	return nil
}

func (s *Store) Delete(txn access.Txn, tableID access.TableID, key access.RowKey) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	mt, err := s.requireActiveTxn(txn)
	if err != nil {
		return err
	}

	tbl, ok := mt.state.tables[tableID]
	if !ok {
		return dberr.ErrTableNotFound
	}

	rowID, err := decodeRowKey(key)
	if err != nil {
		return dberr.ErrRowNotFound
	}
	if _, ok := tbl.rows[rowID]; !ok {
		return dberr.ErrRowNotFound
	}

	delete(tbl.rows, rowID)
	deleteFromIndexes(tbl, rowID)
	return nil
}

func encodeRowKey(id uint64) access.RowKey {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, id)
	return access.RowKey(buf)
}

func decodeRowKey(key access.RowKey) (uint64, error) {
	if len(key) != 8 {
		return 0, dberr.ErrRowNotFound
	}
	return binary.BigEndian.Uint64(key), nil
}

func normalizeValue(val datum.Value) datum.Value {
	if val.IsNil || val.Type == datum.TypeNull {
		return datum.NullValue()
	}
	return val
}

func normalizeRow(row datum.Row) datum.Row {
	cp := make(datum.Row, len(row))
	for i, val := range row {
		cp[i] = normalizeValue(val)
	}
	return cp
}

func validateRow(tbl *tableData, skipRowID uint64, row datum.Row) error {
	if len(row) != len(tbl.schema.Columns) {
		return dberr.ErrSchemaMismatch
	}
	for i, col := range tbl.schema.Columns {
		val := row[i]
		isNull := val.IsNil || val.Type == datum.TypeNull
		if (col.NotNull || col.PrimaryKey) && isNull {
			return dberr.ErrNotNullViolation
		}
		if !isNull && val.Type != col.Type {
			return dberr.ErrTypeMismatch
		}
		if (col.PrimaryKey || col.Unique) && !isNull {
			for existingID, existingRow := range tbl.rows {
				if skipRowID != 0 && existingID == skipRowID {
					continue
				}
				if valuesEqual(existingRow[i], val) {
					return dberr.ErrDuplicateKey
				}
			}
		}
	}
	return nil
}

func valuesEqual(a, b datum.Value) bool {
	if a.IsNil || b.IsNil || a.Type == datum.TypeNull || b.Type == datum.TypeNull {
		return false
	}
	if a.Type != b.Type {
		return false
	}
	switch a.Type {
	case datum.TypeInt:
		return a.Int == b.Int
	case datum.TypeFloat:
		return a.Float == b.Float
	case datum.TypeText:
		return a.Text == b.Text
	case datum.TypeBool:
		return a.Bool == b.Bool
	default:
		return false
	}
}
