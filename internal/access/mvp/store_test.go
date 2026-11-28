package mvp

import (
	"errors"
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
)

func createStudentsTable(t *testing.T, store *Store, txn access.Txn) *access.TableSchema {
	t.Helper()
	schema, err := store.CreateTable(txn, &access.TableSchema{
		Name: "students",
		Columns: []access.ColumnSchema{
			{
				Name:       "id",
				Type:       datum.TypeInt,
				PrimaryKey: true,
			},
			{
				Name:    "name",
				Type:    datum.TypeText,
				NotNull: true,
			},
			{
				Name: "age",
				Type: datum.TypeInt,
			},
			{
				Name:   "email",
				Type:   datum.TypeText,
				Unique: true,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateTable failed: %v", err)
	}
	return schema
}

func TestStoreCRUDAndStableRowKey(t *testing.T) {
	store := NewStore()
	txn, err := store.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}

	tbl := createStudentsTable(t, store, txn)

	key1, err := store.Insert(txn, tbl.ID, datum.Row{
		datum.IntValue(1),
		datum.TextValue("Alice"),
		datum.IntValue(20),
		datum.NullValue(),
	})
	if err != nil {
		t.Fatalf("Insert row1 failed: %v", err)
	}

	key2, err := store.Insert(txn, tbl.ID, datum.Row{
		datum.IntValue(2),
		datum.TextValue("Bob"),
		datum.NullValue(),
		datum.NullValue(),
	})
	if err != nil {
		t.Fatalf("Insert row2 with second NULL unique email failed: %v", err)
	}

	err = store.Update(txn, tbl.ID, key1, datum.Row{
		datum.IntValue(100),
		datum.TextValue("Alice"),
		datum.IntValue(21),
		datum.TextValue("alice@example.com"),
	})
	if err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	got, found, err := store.Get(txn, tbl.ID, key1)
	if err != nil || !found {
		t.Fatalf("Get with original Stable RowKey failed: found=%v err=%v", found, err)
	}
	if got[0].Int != 100 || got[2].Int != 21 || got[3].Text != "alice@example.com" {
		t.Fatalf("unexpected row after update: %+v", got)
	}

	iter, err := store.Scan(txn, tbl.ID)
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	count := 0
	for {
		_, ok, err := iter.Next()
		if err != nil {
			t.Fatalf("Next failed: %v", err)
		}
		if !ok {
			break
		}
		count++
	}
	if err := iter.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected 2 rows, got %d", count)
	}

	if err := store.Delete(txn, tbl.ID, key2); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	_, found, err = store.Get(txn, tbl.ID, key2)
	if err != nil || found {
		t.Fatalf("expected deleted row not found: found=%v err=%v", found, err)
	}

	if err := store.Commit(txn); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
}

func TestStoreConstraints(t *testing.T) {
	store := NewStore()
	txn, err := store.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}

	tbl := createStudentsTable(t, store, txn)

	_, err = store.Insert(txn, tbl.ID, datum.Row{
		datum.IntValue(1),
		datum.TextValue("Alice"),
	})
	if !errors.Is(err, dberr.ErrSchemaMismatch) {
		t.Fatalf("expected ErrSchemaMismatch, got %v", err)
	}

	_, err = store.Insert(txn, tbl.ID, datum.Row{
		datum.IntValue(1),
		datum.NullValue(),
		datum.IntValue(20),
		datum.NullValue(),
	})
	if !errors.Is(err, dberr.ErrNotNullViolation) {
		t.Fatalf("expected ErrNotNullViolation, got %v", err)
	}

	_, err = store.Insert(txn, tbl.ID, datum.Row{
		datum.IntValue(1),
		datum.TextValue("Alice"),
		datum.TextValue("bad"),
		datum.NullValue(),
	})
	if !errors.Is(err, dberr.ErrTypeMismatch) {
		t.Fatalf("expected ErrTypeMismatch, got %v", err)
	}

	if _, err := store.Insert(txn, tbl.ID, datum.Row{
		datum.IntValue(1),
		datum.TextValue("Alice"),
		datum.IntValue(20),
		datum.NullValue(),
	}); err != nil {
		t.Fatalf("valid Insert failed: %v", err)
	}

	_, err = store.Insert(txn, tbl.ID, datum.Row{
		datum.IntValue(1),
		datum.TextValue("Dup"),
		datum.IntValue(22),
		datum.NullValue(),
	})
	if !errors.Is(err, dberr.ErrDuplicateKey) {
		t.Fatalf("expected ErrDuplicateKey, got %v", err)
	}

	if err := store.Rollback(txn); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}
}

func TestStoreAlterAndDropTable(t *testing.T) {
	store := NewStore()
	txn, err := store.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}

	tbl := createStudentsTable(t, store, txn)
	key, err := store.Insert(txn, tbl.ID, datum.Row{
		datum.IntValue(1),
		datum.TextValue("Alice"),
		datum.IntValue(20),
		datum.NullValue(),
	})
	if err != nil {
		t.Fatalf("Insert failed: %v", err)
	}

	for _, action := range []access.AlterAction{
		nil,
		(*access.AddColumnAction)(nil),
		(*access.DropColumnAction)(nil),
		(*access.RenameTableAction)(nil),
		(*access.RenameColumnAction)(nil),
	} {
		if _, err := store.AlterTable(txn, tbl.ID, action); !errors.Is(err, dberr.ErrUnsupportedOp) {
			t.Fatalf("nil action %T: got %v", action, err)
		}
	}

	defScore := datum.IntValue(60)
	updated, err := store.AlterTable(txn, tbl.ID, &access.AddColumnAction{
		Column: access.ColumnSchema{
			Name:    "score",
			Type:    datum.TypeInt,
			NotNull: true,
			Default: &defScore,
		},
	})
	if err != nil {
		t.Fatalf("AlterAddColumn failed: %v", err)
	}
	if updated.Version != 2 || len(updated.Columns) != 5 {
		t.Fatalf("unexpected schema after add column: %+v", updated)
	}

	row, found, err := store.Get(txn, tbl.ID, key)
	if err != nil || !found || len(row) != 5 || row[4].Int != 60 {
		t.Fatalf("unexpected row after add column: found=%v row=%+v err=%v", found, row, err)
	}

	updated, err = store.AlterTable(txn, tbl.ID, &access.DropColumnAction{
		ColumnName: "age",
	})
	if err != nil {
		t.Fatalf("AlterDropColumn failed: %v", err)
	}
	if updated.Version != 3 || len(updated.Columns) != 4 {
		t.Fatalf("unexpected schema after drop column: %+v", updated)
	}

	updated, err = store.AlterTable(txn, tbl.ID, &access.RenameTableAction{
		NewName: "pupils",
	})
	if err != nil || updated.Name != "pupils" || updated.Version != 4 {
		t.Fatalf("AlterRenameTable failed: schema=%+v err=%v", updated, err)
	}

	if err := store.DropTable(txn, tbl.ID); err != nil {
		t.Fatalf("DropTable failed: %v", err)
	}
	if _, err := store.GetTableByName(txn, "pupils"); !errors.Is(err, dberr.ErrTableNotFound) {
		t.Fatalf("expected ErrTableNotFound after drop, got %v", err)
	}

	if err := store.Commit(txn); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
}

func TestStoreTxnRollbackAndVisibility(t *testing.T) {
	store := NewStore()

	txn1, err := store.Begin()
	if err != nil {
		t.Fatalf("Begin txn1 failed: %v", err)
	}
	if _, err := store.Begin(); !errors.Is(err, dberr.ErrTxnConflict) {
		t.Fatalf("expected ErrTxnConflict for concurrent active txn, got %v", err)
	}

	tbl := createStudentsTable(t, store, txn1)
	if _, err := store.GetTableByName(txn1, "students"); err != nil {
		t.Fatalf("expected read-your-own-writes table visible in txn1: %v", err)
	}

	iter, err := store.Scan(txn1, tbl.ID)
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	if err := store.Rollback(txn1); err != nil {
		t.Fatalf("Rollback txn1 failed: %v", err)
	}

	if _, _, err := iter.Next(); !errors.Is(err, dberr.ErrTxnClosed) {
		t.Fatalf("expected ErrTxnClosed after txn rollback, got %v", err)
	}

	txn2, err := store.Begin()
	if err != nil {
		t.Fatalf("Begin txn2 failed: %v", err)
	}
	if _, err := store.GetTableByName(txn2, "students"); !errors.Is(err, dberr.ErrTableNotFound) {
		t.Fatalf("expected rolled-back table not visible in txn2, got %v", err)
	}

	if err := store.Commit(txn2); err != nil {
		t.Fatalf("Commit txn2 failed: %v", err)
	}
}

func collectIndexEntries(t *testing.T, iter access.IndexIterator) []access.IndexEntry {
	t.Helper()
	var entries []access.IndexEntry
	for {
		entry, ok, err := iter.Next()
		if err != nil {
			t.Fatalf("IndexIterator.Next failed: %v", err)
		}
		if !ok {
			break
		}
		entries = append(entries, entry)
	}
	if err := iter.Close(); err != nil {
		t.Fatalf("IndexIterator.Close failed: %v", err)
	}
	return entries
}

func TestStoreIndexCreateScanMaintainAndDrop(t *testing.T) {
	store := NewStore()
	txn, err := store.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}

	tbl := createStudentsTable(t, store, txn)
	if len(tbl.Indexes) != 2 {
		t.Fatalf("expected auto PK and UNIQUE indexes on CreateTable, got %+v", tbl.Indexes)
	}
	pkIdx := tbl.Indexes[0]
	if !pkIdx.Primary || !pkIdx.Capabilities.Unique || !pkIdx.Capabilities.OrderedScan {
		t.Fatalf("unexpected primary index metadata: %+v", pkIdx)
	}

	key1, err := store.Insert(txn, tbl.ID, datum.Row{
		datum.IntValue(1),
		datum.TextValue("Alice"),
		datum.IntValue(20),
		datum.TextValue("alice@example.com"),
	})
	if err != nil {
		t.Fatalf("Insert row1 failed: %v", err)
	}
	key2, err := store.Insert(txn, tbl.ID, datum.Row{
		datum.IntValue(2),
		datum.TextValue("Bob"),
		datum.IntValue(17),
		datum.NullValue(),
	})
	if err != nil {
		t.Fatalf("Insert row2 failed: %v", err)
	}
	key3, err := store.Insert(txn, tbl.ID, datum.Row{
		datum.IntValue(3),
		datum.TextValue("Carol"),
		datum.NullValue(),
		datum.NullValue(),
	})
	if err != nil {
		t.Fatalf("Insert row3 failed: %v", err)
	}
	key4, err := store.Insert(txn, tbl.ID, datum.Row{
		datum.IntValue(4),
		datum.TextValue("Dave"),
		datum.IntValue(25),
		datum.TextValue("dave@example.com"),
	})
	if err != nil {
		t.Fatalf("Insert row4 failed: %v", err)
	}

	pkIter, err := store.IndexScan(txn, tbl.ID, pkIdx.ID, access.PointRange(datum.IntValue(4)))
	if err != nil {
		t.Fatalf("PK PointRange IndexScan failed: %v", err)
	}
	pkEntries := collectIndexEntries(t, pkIter)
	if len(pkEntries) != 1 || !pkEntries[0].RowKey.Equal(key4) {
		t.Fatalf("unexpected PK PointRange entries: %+v", pkEntries)
	}

	ageIdx, err := store.CreateIndex(txn, &access.IndexSchema{
		TableID: tbl.ID,
		Name:    "idx_students_age",
		ColumnIDs: []access.ColumnID{
			tbl.Columns[2].ID,
		},
	})
	if err != nil {
		t.Fatalf("CreateIndex failed: %v", err)
	}

	if _, err := store.CreateIndex(txn, &access.IndexSchema{
		TableID: tbl.ID,
		Name:    "idx_students_age",
		ColumnIDs: []access.ColumnID{
			tbl.Columns[2].ID,
		},
	}); !errors.Is(err, dberr.ErrIndexAlreadyExists) {
		t.Fatalf("expected ErrIndexAlreadyExists, got %v", err)
	}

	rangeIter, err := store.IndexScan(txn, tbl.ID, ageIdx.ID, access.KeyRange{
		Start: access.InclusiveBound(datum.IntValue(18)),
		End:   access.InclusiveBound(datum.IntValue(25)),
	})
	if err != nil {
		t.Fatalf("Range IndexScan failed: %v", err)
	}
	rangeEntries := collectIndexEntries(t, rangeIter)
	if len(rangeEntries) != 2 || !rangeEntries[0].RowKey.Equal(key1) || !rangeEntries[1].RowKey.Equal(key4) {
		t.Fatalf("expected ordered [Alice(20), Dave(25)], got %+v", rangeEntries)
	}

	nullPointIter, err := store.IndexScan(txn, tbl.ID, ageIdx.ID, access.PointRange(datum.NullValue()))
	if err != nil {
		t.Fatalf("NULL PointRange IndexScan failed: %v", err)
	}
	if len(collectIndexEntries(t, nullPointIter)) != 0 {
		t.Fatalf("expected empty result for PointRange(NULL)")
	}

	var all access.KeyRange
	allIter, err := store.IndexScan(txn, tbl.ID, ageIdx.ID, all)
	if err != nil {
		t.Fatalf("UnboundedRange IndexScan failed: %v", err)
	}
	allEntries := collectIndexEntries(t, allIter)
	if len(allEntries) != 4 || !allEntries[0].RowKey.Equal(key2) || !allEntries[3].RowKey.Equal(key3) {
		t.Fatalf("expected ordered [17, 20, 25, NULL], got %+v", allEntries)
	}

	if _, err := store.IndexScan(txn, tbl.ID, ageIdx.ID, access.KeyRange{
		Start: access.InclusiveBound(),
	}); !errors.Is(err, dberr.ErrSchemaMismatch) {
		t.Fatalf("expected ErrSchemaMismatch for a bounded endpoint without a key, got %v", err)
	}
	if _, err := store.IndexScan(txn, tbl.ID, ageIdx.ID, access.PointRange(datum.TextValue("bad"))); !errors.Is(err, dberr.ErrTypeMismatch) {
		t.Fatalf("expected ErrTypeMismatch for wrong bound type, got %v", err)
	}

	if err := store.Update(txn, tbl.ID, key1, datum.Row{
		datum.IntValue(1),
		datum.TextValue("Alice"),
		datum.IntValue(30),
		datum.TextValue("alice@example.com"),
	}); err != nil {
		t.Fatalf("Update failed: %v", err)
	}
	if err := store.Delete(txn, tbl.ID, key4); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	afterIter, err := store.IndexScan(txn, tbl.ID, ageIdx.ID, access.KeyRange{
		Start: access.InclusiveBound(datum.IntValue(18)),
		End:   access.InclusiveBound(datum.IntValue(25)),
	})
	if err != nil {
		t.Fatalf("Range IndexScan after mutation failed: %v", err)
	}
	if len(collectIndexEntries(t, afterIter)) != 0 {
		t.Fatalf("expected 0 entries in [18, 25] after update and delete")
	}

	nameIdx, err := store.CreateIndex(txn, &access.IndexSchema{
		TableID: tbl.ID,
		Name:    "idx_students_name",
		ColumnIDs: []access.ColumnID{
			tbl.Columns[1].ID,
		},
		Capabilities: access.IndexCapabilities{
			Unique: true,
		},
	})
	if err != nil {
		t.Fatalf("CreateIndex unique name failed: %v", err)
	}

	if _, err := store.Insert(txn, tbl.ID, datum.Row{
		datum.IntValue(5),
		datum.TextValue("Alice"),
		datum.IntValue(22),
		datum.TextValue("alice2@example.com"),
	}); !errors.Is(err, dberr.ErrDuplicateKey) {
		t.Fatalf("expected ErrDuplicateKey from unique secondary index, got %v", err)
	}

	if _, err := store.AlterTable(txn, tbl.ID, &access.DropColumnAction{
		ColumnName: "age",
	}); err != nil {
		t.Fatalf("AlterDropColumn failed: %v", err)
	}
	if _, err := store.IndexScan(txn, tbl.ID, ageIdx.ID, access.UnboundedRange()); !errors.Is(err, dberr.ErrIndexNotFound) {
		t.Fatalf("expected index on dropped column to be removed, got %v", err)
	}

	if err := store.DropIndex(txn, tbl.ID, nameIdx.ID); err != nil {
		t.Fatalf("DropIndex failed: %v", err)
	}
	if err := store.DropIndex(txn, tbl.ID, nameIdx.ID); !errors.Is(err, dberr.ErrIndexNotFound) {
		t.Fatalf("expected ErrIndexNotFound on second DropIndex, got %v", err)
	}

	if err := store.Commit(txn); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
}

func TestStoreUniqueIndexBackfillConflictAndRollback(t *testing.T) {
	store := NewStore()
	txn, err := store.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}

	tbl := createStudentsTable(t, store, txn)
	if _, err := store.Insert(txn, tbl.ID, datum.Row{
		datum.IntValue(1),
		datum.TextValue("Alice"),
		datum.IntValue(20),
		datum.NullValue(),
	}); err != nil {
		t.Fatalf("Insert row1 failed: %v", err)
	}
	if _, err := store.Insert(txn, tbl.ID, datum.Row{
		datum.IntValue(2),
		datum.TextValue("Bob"),
		datum.IntValue(20),
		datum.NullValue(),
	}); err != nil {
		t.Fatalf("Insert row2 failed: %v", err)
	}

	if _, err := store.CreateIndex(txn, &access.IndexSchema{
		TableID: tbl.ID,
		Name:    "idx_dup_age",
		ColumnIDs: []access.ColumnID{
			tbl.Columns[2].ID,
		},
		Capabilities: access.IndexCapabilities{
			Unique: true,
		},
	}); !errors.Is(err, dberr.ErrDuplicateKey) {
		t.Fatalf("expected ErrDuplicateKey when building unique index on duplicate data, got %v", err)
	}

	ageIdx, err := store.CreateIndex(txn, &access.IndexSchema{
		TableID: tbl.ID,
		Name:    "idx_students_age",
		ColumnIDs: []access.ColumnID{
			tbl.Columns[2].ID,
		},
	})
	if err != nil {
		t.Fatalf("CreateIndex failed: %v", err)
	}

	iter, err := store.IndexScan(txn, tbl.ID, ageIdx.ID, access.UnboundedRange())
	if err != nil {
		t.Fatalf("IndexScan failed: %v", err)
	}

	if err := store.Rollback(txn); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}
	if _, _, err := iter.Next(); !errors.Is(err, dberr.ErrTxnClosed) {
		t.Fatalf("expected ErrTxnClosed from IndexIterator after Rollback, got %v", err)
	}
}
