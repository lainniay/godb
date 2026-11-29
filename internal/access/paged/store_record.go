package paged

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/paged/btree"
	"github.com/lainniay/godb/internal/access/paged/catalog"
	"github.com/lainniay/godb/internal/access/paged/codec"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
)

func parseTreeKey(key access.RowKey) (btree.TreeKey, bool) {
	var empty btree.TreeKey
	if len(key) != btree.RowKeySize {
		return empty, false
	}
	return btree.TreeKey(key), true
}

func rowKeyBytes(key btree.TreeKey) access.RowKey {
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
		Columns: table.meta.Columns,
	}
	writer, epoch := t.writer, t.writeEpoch
	return newStoreCursor(t, func(yield func(access.RecordEntry, error) bool) {
		if writer && t.writeEpoch != epoch {
			tree.InvalidateRootCache()
		}
		for entry, err := range tree.ScanBorrowed(nil, nil) {
			var record access.RecordEntry
			if err == nil {
				record.Row, err = codec.DecodeRow(schema, entry.Row)
				record.Key = rowKeyBytes(entry.Key)
			}
			if !yield(record, err) || err != nil {
				return
			}
		}
	}), nil
}

func (t *pagedTxn) readRecords(db *catalog.ReadDatabase, id access.TableID) (*txnTable, *btree.ReadBTree, error) {
	table, err := t.table(db, id)
	if err != nil {
		return nil, nil, err
	}
	tree, err := table.readTree(db, !t.writer)
	return table, tree, err
}

func (t *pagedTxn) editRecords(id access.TableID) (*txnTable, *btree.BTree, error) {
	db := t.store.db
	table, err := t.table(db.ReadView(), id)
	if err != nil {
		return nil, nil, err
	}
	tree, err := table.editTree(db)
	return table, tree, err
}

func readRecord(tree *btree.ReadBTree, schema access.TableSchema, key btree.TreeKey) (datum.Row, bool, error) {
	data, found, err := tree.FindBorrowed(key)
	if err != nil || !found {
		return nil, false, err
	}
	row, err := codec.DecodeRow(schema, data)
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
		Columns: table.meta.Columns,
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
		Columns: table.meta.Columns,
	}
	data, err := codec.EncodeRow(schema, row)
	if err != nil {
		return nil, err
	}
	if err := btree.CheckRowSize(data); err != nil {
		return nil, err
	}
	changes, err := s.prepareIndexChanges(table, tree, nil, nil, row)
	if err != nil {
		return nil, err
	}
	key, err := s.db.AllocateRowKeyForMeta(&table.meta)
	if err != nil {
		return nil, err
	}
	if err := tree.AddRaw(key, data); err != nil {
		return nil, err
	}
	for _, change := range changes {
		if err := change.tree.AddRaw(change.after.WithRowKey(key)); err != nil {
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
		Columns: table.meta.Columns,
	}
	loc, err := tree.LocateRecord(rowKey)
	if err != nil {
		return err
	}
	old, err := codec.DecodeRow(schema, loc.Row())
	if err != nil {
		return err
	}
	data, err := codec.EncodeRow(schema, row)
	if err != nil {
		return err
	}
	if err := btree.CheckRowSize(data); err != nil {
		return err
	}
	changes, err := s.prepareIndexChanges(table, tree, &rowKey, old, row)
	if err != nil {
		return err
	}
	if err := tree.UpdateAt(loc, data); err != nil {
		return err
	}
	for _, change := range changes {
		if err := change.tree.Delete(change.before); err != nil {
			return err
		}
		if err := change.tree.AddRaw(change.after.WithRowKey(rowKey)); err != nil {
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
	loc, err := tree.LocateRecord(rowKey)
	if err != nil {
		return err
	}
	old, err := codec.DecodeRow(access.TableSchema{
		Columns: table.meta.Columns,
	}, loc.Row())
	if err != nil {
		return err
	}
	changes, err := s.prepareIndexChanges(table, tree, &rowKey, old, nil)
	if err != nil {
		return err
	}
	if err := tree.DeleteAt(loc); err != nil {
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
	tree   *btree.IndexTree
	before codec.EncodedIndexKey
	after  codec.IndexPrefix
}

func (s *Store) prepareIndexChanges(table *txnTable, records *btree.BTree, key *btree.TreeKey, before, after datum.Row) ([]indexChange, error) {
	var changes []indexChange
	for _, idx := range table.indexes {
		if before != nil && after != nil && idx.columns.Equal(before, after) {
			continue
		}
		var change indexChange
		if before != nil {
			change.before = idx.columns.Prefix(before).WithRowKey(*key)
		}
		if after != nil {
			change.after = idx.columns.Prefix(after)
			if err := btree.CheckIndexKeyLength(len(change.after) + btree.RowKeySize); err != nil {
				return nil, err
			}
		}
		tree, err := btree.OpenIndexTreeForEdit(s.db.Arena(), idx.Root)
		if err != nil {
			return nil, err
		}
		if after != nil && idx.Schema.Capabilities.Unique && !idx.columns.HasNull(after) {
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

func requireUniqueIndexKey(tree *btree.IndexTree, prefix codec.IndexPrefix, self *btree.TreeKey) error {
	for raw, err := range tree.ScanBorrowed(prefix, codec.PrefixEnd(prefix)) {
		if err != nil {
			return err
		}
		if len(raw) != len(prefix)+btree.RowKeySize {
			return fmt.Errorf("invalid index key for unique lookup")
		}
		if self == nil || codec.EncodedIndexKey(raw).RowKey() != *self {
			return dberr.ErrDuplicateKey
		}
	}
	return nil
}

func (table *txnTable) checkUnindexedConstraints(tree *btree.BTree, self *btree.TreeKey, before, after datum.Row) error {
	var checks []codec.IndexColumns
	for _, cols := range table.constraints {
		if cols.HasNull(after) || before != nil && cols.Equal(before, after) {
			continue
		}
		checks = append(checks, cols)
	}
	if len(checks) == 0 {
		return nil
	}
	schema := access.TableSchema{
		Columns: table.meta.Columns,
	}
	for entry, err := range tree.ScanBorrowed(nil, nil) {
		if err != nil {
			return err
		}
		if self != nil && entry.Key == *self {
			continue
		}
		other, err := codec.DecodeRow(schema, entry.Row)
		if err != nil {
			return err
		}
		for _, cols := range checks {
			if cols.Equal(other, after) {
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
		return idx.Schema.ID == indexID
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
	if codec.HasNullIndexValue(start) || codec.HasNullIndexValue(end) {
		return newStoreCursor[access.IndexEntry](t, nil), nil
	}
	var lower, upper []byte
	if !bounds.Start.IsUnbounded() {
		lower = codec.EncodeIndexPrefix(start)
		if !bounds.Start.Inclusive() {
			lower = codec.PrefixEnd(lower)
		}
	}
	if !bounds.End.IsUnbounded() {
		upper = codec.EncodeIndexPrefix(end)
		if bounds.End.Inclusive() {
			upper = codec.PrefixEnd(upper)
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
		upper = []byte{codec.IndexNullTag}
	}
	bounded := lower != nil || upper != nil
	writer, epoch := t.writer, t.writeEpoch
	return newStoreCursor(t, func(yield func(access.IndexEntry, error) bool) {
		if writer && t.writeEpoch != epoch {
			tree.InvalidateRootCache()
		}
		for raw, err := range tree.ScanBorrowed(lower, upper) {
			var entry access.IndexEntry
			if err == nil {
				var key btree.TreeKey
				entry.IndexKey, key, err = codec.DecodeIndexKey(types, raw)
				entry.RowKey = rowKeyBytes(key)
			}
			if err == nil && bounded && codec.HasNullIndexValue(entry.IndexKey) {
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
