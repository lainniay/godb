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
	table, tree, err := t.readRecords(db, tableID)
	if err != nil {
		return nil, err
	}
	schema := access.TableSchema{
		Columns: table.meta.columns,
	}
	writer, epoch := t.writer, t.writeEpoch
	return newStoreCursor(t, func(yield func(access.RecordEntry, error) bool) {
		if writer && t.writeEpoch != epoch {
			tree.rootNode = nil
		}
		for entry, err := range tree.scan(nil, nil) {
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

func (t *pagedTxn) readRecords(db *readDatabase, id access.TableID) (*txnTable, *readBTree, error) {
	table, err := t.table(db, id)
	if err != nil {
		return nil, nil, err
	}
	tree, err := table.readTree(db, !t.writer)
	return table, tree, err
}

func (t *pagedTxn) editRecords(id access.TableID) (*txnTable, *BTree, error) {
	db := t.store.db
	table, err := t.table(&db.readDatabase, id)
	if err != nil {
		return nil, nil, err
	}
	tree, err := table.editTree(db)
	return table, tree, err
}

func readRecord(tree *readBTree, schema access.TableSchema, key TreeKey) (datum.Row, bool, error) {
	data, found, err := tree.find(key)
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
	table, tree, err := t.readRecords(db, tableID)
	if err != nil {
		return nil, false, err
	}
	rowKey, ok := parseTreeKey(key)
	if !ok {
		return nil, false, nil
	}
	return readRecord(tree, access.TableSchema{
		Columns: table.meta.columns,
	}, rowKey)
}

func (s *Store) Insert(txn access.Txn, tableID access.TableID, row datum.Row) (access.RowKey, error) {
	t, err := s.lockWrite(txn)
	if err != nil {
		return nil, err
	}
	defer t.unlockWrite()
	table, tree, err := t.editRecords(tableID)
	if err != nil {
		return nil, err
	}
	schema := access.TableSchema{
		Columns: table.meta.columns,
	}
	data, err := EncodeRow(schema, row)
	if err != nil {
		return nil, err
	}
	if err := checkRowSize(data); err != nil {
		return nil, err
	}
	changes, err := s.prepareIndexChanges(table, tree, nil, nil, row)
	if err != nil {
		return nil, err
	}
	key, err := s.db.allocateRowKey(&table.meta)
	if err != nil {
		return nil, err
	}
	if err := tree.add(key, data); err != nil {
		return nil, err
	}
	for _, change := range changes {
		if err := change.tree.add(change.after.withRowKey(key)); err != nil {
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
	table, tree, err := t.editRecords(tableID)
	if err != nil {
		return err
	}
	rowKey, ok := parseTreeKey(key)
	if !ok {
		return dberr.ErrRowNotFound
	}
	schema := access.TableSchema{
		Columns: table.meta.columns,
	}
	loc, err := tree.locateRecord(rowKey)
	if err != nil {
		return err
	}
	old, err := DecodeRow(schema, loc.row())
	if err != nil {
		return err
	}
	data, err := EncodeRow(schema, row)
	if err != nil {
		return err
	}
	if err := checkRowSize(data); err != nil {
		return err
	}
	changes, err := s.prepareIndexChanges(table, tree, &rowKey, old, row)
	if err != nil {
		return err
	}
	if err := tree.updateAt(loc, data); err != nil {
		return err
	}
	for _, change := range changes {
		if err := change.tree.Delete(change.before); err != nil {
			return err
		}
		if err := change.tree.add(change.after.withRowKey(rowKey)); err != nil {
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
	table, tree, err := t.editRecords(tableID)
	if err != nil {
		return err
	}
	rowKey, ok := parseTreeKey(key)
	if !ok {
		return dberr.ErrRowNotFound
	}
	loc, err := tree.locateRecord(rowKey)
	if err != nil {
		return err
	}
	old, err := DecodeRow(access.TableSchema{
		Columns: table.meta.columns,
	}, loc.row())
	if err != nil {
		return err
	}
	changes, err := s.prepareIndexChanges(table, tree, &rowKey, old, nil)
	if err != nil {
		return err
	}
	if err := tree.deleteAt(loc); err != nil {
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
	before encodedIndexKey
	after  indexPrefix
}

func (s *Store) prepareIndexChanges(table *txnTable, records *BTree, key *TreeKey, before, after datum.Row) ([]indexChange, error) {
	var changes []indexChange
	for _, idx := range table.indexes {
		if before != nil && after != nil && idx.columns.equal(before, after) {
			continue
		}
		var change indexChange
		if before != nil {
			change.before = idx.columns.prefix(before).withRowKey(*key)
		}
		if after != nil {
			change.after = idx.columns.prefix(after)
			if err := checkIndexKeyLength(len(change.after) + rowKeySize); err != nil {
				return nil, err
			}
		}
		tree, err := openIndexTreeForEdit(s.db.arena, idx.root)
		if err != nil {
			return nil, err
		}
		if after != nil && idx.schema.Capabilities.Unique && !idx.columns.hasNull(after) {
			if err := requireUniqueIndexKey(tree, change.after, key); err != nil {
				return nil, err
			}
		}
		change.tree = tree
		changes = append(changes, change)
	}
	if after != nil {
		if err := table.checkUnindexedConstraints(records, key, before, after); err != nil {
			return nil, err
		}
	}
	return changes, nil
}

func requireUniqueIndexKey(tree *IndexTree, prefix indexPrefix, self *TreeKey) error {
	for raw, err := range tree.scan(prefix, prefixEnd(prefix)) {
		if err != nil {
			return err
		}
		if len(raw) != len(prefix)+rowKeySize {
			return fmt.Errorf("invalid index key for unique lookup")
		}
		if self == nil || encodedIndexKey(raw).rowKey() != *self {
			return dberr.ErrDuplicateKey
		}
	}
	return nil
}

func (table *txnTable) checkUnindexedConstraints(tree *BTree, self *TreeKey, before, after datum.Row) error {
	var checks []indexColumns
	for _, cols := range table.constraints {
		if cols.hasNull(after) || before != nil && cols.equal(before, after) {
			continue
		}
		checks = append(checks, cols)
	}
	if len(checks) == 0 {
		return nil
	}
	schema := access.TableSchema{
		Columns: table.meta.columns,
	}
	for entry, err := range tree.scan(nil, nil) {
		if err != nil {
			return err
		}
		if self != nil && entry.Key == *self {
			continue
		}
		other, err := DecodeRow(schema, entry.Row)
		if err != nil {
			return err
		}
		for _, cols := range checks {
			if cols.equal(other, after) {
				return dberr.ErrDuplicateKey
			}
		}
	}
	return nil
}

func (s *Store) IndexScan(txn access.Txn, tableID access.TableID, indexID access.IndexID, bounds access.KeyRange) (access.IndexIterator, error) {
	t, db, err := s.lockRead(txn)
	if err != nil {
		return nil, err
	}
	defer t.unlockRead()
	table, err := t.table(db, tableID)
	if err != nil {
		return nil, err
	}
	at := slices.IndexFunc(table.indexes, func(idx txnIndex) bool {
		return idx.schema.ID == indexID
	})
	if at < 0 {
		return nil, dberr.ErrIndexNotFound
	}
	idx := &table.indexes[at]
	types := idx.types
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
	tree, err := idx.readTree(db, !t.writer)
	if err != nil {
		return nil, err
	}
	if lower != nil && upper == nil {
		upper = []byte{indexNullTag}
	}
	bounded := lower != nil || upper != nil
	writer, epoch := t.writer, t.writeEpoch
	return newStoreCursor(t, func(yield func(access.IndexEntry, error) bool) {
		if writer && t.writeEpoch != epoch {
			tree.rootNode = nil
		}
		for raw, err := range tree.scan(lower, upper) {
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
