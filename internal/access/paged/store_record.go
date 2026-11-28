package paged

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
)

func parseTreeKey(key access.RowKey) (TreeKey, bool) {
	var empty TreeKey
	if len(key) != rowKeySize {
		return empty, false
	}
	return TreeKey(key), true
}

func rowKeyBytes(key TreeKey) access.RowKey {
	return key[:]
}

func (s *Store) Scan(txn access.Txn, tableID access.TableID) (access.RecordIterator, error) {
	t, db, err := s.lockRead(txn)
	if err != nil {
		return nil, err
	}
	defer t.unlockRead()
	m, tree, err := db.readTableRecords(tableID)
	if err != nil {
		return nil, err
	}
	schema := access.TableSchema{
		Columns: m.columns,
	}
	return newStoreCursor(t, func(yield func(access.RecordEntry, error) bool) {
		for entry, err := range tree.Scan(nil, nil) {
			var record access.RecordEntry
			if err == nil {
				record.Row, err = DecodeRow(schema, entry.Row)
				record.Key = rowKeyBytes(entry.Key)
			}
			if !yield(record, err) || err != nil {
				return
			}
		}
	}), nil
}

func (s *Store) tableRecords(id access.TableID) (tableMeta, *BTree, error) {
	m, err := s.db.table(id)
	if err != nil {
		return m, nil, err
	}
	tree, err := s.db.TableTree(id)
	return m, tree, err
}

func (db *readDatabase) readTableRecords(id access.TableID) (tableMeta, *readBTree, error) {
	m, err := db.table(id)
	if err != nil {
		return m, nil, err
	}
	tree, err := db.readTableTree(id)
	return m, tree, err
}

func readRecord(tree *readBTree, schema access.TableSchema, key TreeKey) (datum.Row, bool, error) {
	data, found, err := tree.Find(key)
	if err != nil || !found {
		return nil, false, err
	}
	row, err := DecodeRow(schema, data)
	return row, err == nil, err
}

func (s *Store) Get(txn access.Txn, tableID access.TableID, key access.RowKey) (datum.Row, bool, error) {
	t, db, err := s.lockRead(txn)
	if err != nil {
		return nil, false, err
	}
	defer t.unlockRead()
	m, tree, err := db.readTableRecords(tableID)
	if err != nil {
		return nil, false, err
	}
	rowKey, ok := parseTreeKey(key)
	if !ok {
		return nil, false, nil
	}
	return readRecord(tree, access.TableSchema{
		Columns: m.columns,
	}, rowKey)
}

func (s *Store) Insert(txn access.Txn, tableID access.TableID, row datum.Row) (access.RowKey, error) {
	t, err := s.lockWrite(txn)
	if err != nil {
		return nil, err
	}
	defer t.unlockWrite()
	m, tree, err := s.tableRecords(tableID)
	if err != nil {
		return nil, err
	}
	schema := access.TableSchema{
		Columns: m.columns,
	}
	data, err := EncodeRow(schema, row)
	if err != nil {
		return nil, err
	}
	if err := checkRowSize(data); err != nil {
		return nil, err
	}
	var key TreeKey
	changes, err := s.prepareIndexChanges(m, tree, key, nil, row)
	if err != nil {
		return nil, err
	}
	key, err = s.db.allocateRowKey(m)
	if err != nil {
		return nil, err
	}
	if err := tree.add(key, data); err != nil {
		return nil, err
	}
	for _, change := range changes {
		copy(change.after[len(change.after)-rowKeySize:], key[:])
		if err := change.tree.add(change.after); err != nil {
			return nil, err
		}
	}
	return rowKeyBytes(key), nil
}

func (s *Store) Update(txn access.Txn, tableID access.TableID, key access.RowKey, row datum.Row) error {
	t, err := s.lockWrite(txn)
	if err != nil {
		return err
	}
	defer t.unlockWrite()
	m, tree, err := s.tableRecords(tableID)
	if err != nil {
		return err
	}
	rowKey, ok := parseTreeKey(key)
	if !ok {
		return dberr.ErrRowNotFound
	}
	schema := access.TableSchema{
		Columns: m.columns,
	}
	old, found, err := readRecord(&tree.readBTree, schema, rowKey)
	if err != nil {
		return err
	}
	if !found {
		return dberr.ErrRowNotFound
	}
	data, err := EncodeRow(schema, row)
	if err != nil {
		return err
	}
	if err := checkRowSize(data); err != nil {
		return err
	}
	changes, err := s.prepareIndexChanges(m, tree, rowKey, old, row)
	if err != nil {
		return err
	}
	if err := tree.update(rowKey, data); err != nil {
		return err
	}
	for _, change := range changes {
		if err := change.tree.Delete(change.before); err != nil {
			return err
		}
		if err := change.tree.add(change.after); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) Delete(txn access.Txn, tableID access.TableID, key access.RowKey) error {
	t, err := s.lockWrite(txn)
	if err != nil {
		return err
	}
	defer t.unlockWrite()
	m, tree, err := s.tableRecords(tableID)
	if err != nil {
		return err
	}
	rowKey, ok := parseTreeKey(key)
	if !ok {
		return dberr.ErrRowNotFound
	}
	old, found, err := readRecord(&tree.readBTree, access.TableSchema{
		Columns: m.columns,
	}, rowKey)
	if err != nil {
		return err
	}
	if !found {
		return dberr.ErrRowNotFound
	}
	changes, err := s.prepareIndexChanges(m, tree, rowKey, old, nil)
	if err != nil {
		return err
	}
	if err := tree.Delete(rowKey); err != nil {
		return err
	}
	for _, change := range changes {
		if err := change.tree.Delete(change.before); err != nil {
			return err
		}
	}
	return nil
}

type indexChange struct {
	tree   *IndexTree
	before []byte
	after  []byte
}

func (m tableMeta) indexPositions(idx access.IndexSchema) []int {
	positions := make([]int, len(idx.ColumnIDs))
	for i, id := range idx.ColumnIDs {
		positions[i] = slices.IndexFunc(m.columns, func(col access.ColumnSchema) bool {
			return col.ID == id
		})
	}
	return positions
}

func (s *Store) prepareIndexChanges(m tableMeta, records *BTree, key TreeKey, before, after datum.Row) ([]indexChange, error) {
	var changes []indexChange
	for _, idx := range m.indexes {
		positions := m.indexPositions(idx.schema)
		var change indexChange
		if before != nil {
			change.before = append(encodeIndexPrefix(indexValues(before, positions)), key[:]...)
		}
		var nonNull bool
		if after != nil {
			values := indexValues(after, positions)
			var err error
			change.after, err = encodeIndexKey(values, key)
			if err != nil {
				return nil, err
			}
			nonNull = !hasNullIndexValue(values)
		}
		if bytes.Equal(change.before, change.after) {
			continue
		}
		tree, err := OpenIndexTree(s.db.arena, idx.root)
		if err != nil {
			return nil, err
		}
		if idx.schema.Capabilities.Unique && nonNull {
			if err := requireUniqueIndexKey(tree, change.after[:len(change.after)-rowKeySize], key); err != nil {
				return nil, err
			}
		}
		change.tree = tree
		changes = append(changes, change)
	}
	if after != nil {
		if err := checkUnindexedConstraints(m, records, key, after); err != nil {
			return nil, err
		}
	}
	return changes, nil
}

func requireUniqueIndexKey(tree *IndexTree, prefix []byte, self TreeKey) error {
	for raw, err := range tree.Scan(prefix, prefixEnd(prefix)) {
		if err != nil {
			return err
		}
		if len(raw) != len(prefix)+rowKeySize {
			return fmt.Errorf("invalid index key for unique lookup")
		}
		if TreeKey(raw[len(prefix):]) != self {
			return dberr.ErrDuplicateKey
		}
	}
	return nil
}

func checkUnindexedConstraints(m tableMeta, tree *BTree, self TreeKey, row datum.Row) error {
	type constraintCheck struct {
		positions []int
		key       []byte
	}
	var checks []constraintCheck
	var primaryPositions []int
	for i, col := range m.columns {
		if col.PrimaryKey {
			primaryPositions = append(primaryPositions, i)
		}
		if !col.Unique || row[i].IsNull() || m.hasUniqueCover([]int{i}) {
			continue
		}
		checks = append(checks, constraintCheck{
			positions: []int{i},
			key:       encodeIndexPrefix(row[i : i+1]),
		})
	}
	if len(primaryPositions) > 0 && (len(primaryPositions) > 1 || !m.columns[primaryPositions[0]].Unique) &&
		!m.hasUniqueCover(primaryPositions) {
		checks = append(checks, constraintCheck{
			positions: primaryPositions,
			key:       encodeIndexPrefix(indexValues(row, primaryPositions)),
		})
	}
	if len(checks) == 0 {
		return nil
	}
	schema := access.TableSchema{
		Columns: m.columns,
	}
	for entry, err := range tree.Scan(nil, nil) {
		if err != nil {
			return err
		}
		if entry.Key == self {
			continue
		}
		other, err := DecodeRow(schema, entry.Row)
		if err != nil {
			return err
		}
		for _, check := range checks {
			if bytes.Equal(check.key, encodeIndexPrefix(indexValues(other, check.positions))) {
				return dberr.ErrDuplicateKey
			}
		}
	}
	return nil
}

func (m tableMeta) hasUniqueCover(positions []int) bool {
	for _, idx := range m.indexes {
		if !idx.schema.Capabilities.Unique || len(idx.schema.ColumnIDs) != len(positions) {
			continue
		}
		matches := true
		for _, pos := range positions {
			if !slices.Contains(idx.schema.ColumnIDs, m.columns[pos].ID) {
				matches = false
				break
			}
		}
		if matches {
			return true
		}
	}
	return false
}

func (s *Store) IndexScan(txn access.Txn, tableID access.TableID, indexID access.IndexID, bounds access.KeyRange) (access.IndexIterator, error) {
	t, db, err := s.lockRead(txn)
	if err != nil {
		return nil, err
	}
	defer t.unlockRead()
	m, err := db.table(tableID)
	if err != nil {
		return nil, err
	}
	at := slices.IndexFunc(m.indexes, func(idx tableIndex) bool {
		return idx.schema.ID == indexID
	})
	if at < 0 {
		return nil, dberr.ErrIndexNotFound
	}
	idx := m.indexes[at]
	positions := m.indexPositions(idx.schema)
	types := make([]datum.DataType, len(positions))
	for i, pos := range positions {
		types[i] = m.columns[pos].Type
	}
	start, end := bounds.Start.Key(), bounds.End.Key()
	if err := validateIndexBound(bounds.Start, start, types); err != nil {
		return nil, err
	}
	if err := validateIndexBound(bounds.End, end, types); err != nil {
		return nil, err
	}
	if hasNullIndexValue(start) || hasNullIndexValue(end) {
		return newStoreCursor[access.IndexEntry](t, nil), nil
	}
	var lower, upper []byte
	if !bounds.Start.IsUnbounded() {
		lower = encodeIndexPrefix(start)
		if !bounds.Start.Inclusive() {
			lower = prefixEnd(lower)
		}
	}
	if !bounds.End.IsUnbounded() {
		upper = encodeIndexPrefix(end)
		if bounds.End.Inclusive() {
			upper = prefixEnd(upper)
		}
	}
	if lower != nil && upper != nil && bytes.Compare(lower, upper) >= 0 {
		return newStoreCursor[access.IndexEntry](t, nil), nil
	}
	tree, err := db.readIndexTree(idx.root)
	if err != nil {
		return nil, err
	}
	bounded := lower != nil || upper != nil
	return newStoreCursor(t, func(yield func(access.IndexEntry, error) bool) {
		for raw, err := range tree.Scan(lower, upper) {
			var entry access.IndexEntry
			if err == nil {
				var key TreeKey
				entry.IndexKey, key, err = decodeIndexKey(types, raw)
				entry.RowKey = rowKeyBytes(key)
			}
			if err == nil && bounded && hasNullIndexValue(entry.IndexKey) {
				continue
			}
			if !yield(entry, err) || err != nil {
				return
			}
		}
	}), nil
}

func validateIndexBound(bound access.KeyBound, values []datum.Value, types []datum.DataType) error {
	if bound.IsUnbounded() {
		return nil
	}
	if len(values) == 0 || len(values) > len(types) {
		return dberr.ErrSchemaMismatch
	}
	for i, value := range values {
		if !value.IsNull() && value.Type != types[i] {
			return dberr.ErrTypeMismatch
		}
	}
	return nil
}
