package paged

import (
	"encoding/binary"
	"errors"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/accesstest"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
)

func TestStoreDataAccess(t *testing.T) {
	accesstest.RunDataAccessSuite(t, func(t *testing.T) access.DataAccess {
		store, err := CreateStore(filepath.Join(t.TempDir(), "store.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
		})
		return store
	})
}

func TestStoreReopensRowsIndexesAndDDL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	store, err := CreateStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	txn := beginStoreTest(t, store)
	table, err := store.CreateTable(txn, &access.TableSchema{
		Name: "metrics",
		Columns: []access.ColumnSchema{
			{
				Name:       "id",
				Type:       datum.TypeInt,
				PrimaryKey: true,
			},
			{
				Name:   "label",
				Type:   datum.TypeText,
				Unique: true,
			},
			{
				Name: "score",
				Type: datum.TypeFloat,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(table.Indexes) != 2 {
		t.Fatalf("automatic indexes: %+v", table.Indexes)
	}
	primary, unique := table.Indexes[0].ID, table.Indexes[1].ID
	negZero := datum.FloatValue(math.Copysign(0, -1))
	zero := datum.FloatValue(0)
	nul := datum.TextValue("\x00")
	rows := []datum.Row{
		{datum.IntValue(-4), datum.TextValue("负"), datum.FloatValue(-4)},
		{datum.IntValue(1), nul, negZero},
		{datum.IntValue(2), datum.TextValue(""), zero},
		{datum.IntValue(3), datum.TextValue("后"), datum.NullValue()},
	}
	keys := make([]access.RowKey, 0, len(rows))
	for _, row := range rows {
		key, err := store.Insert(txn, table.ID, row)
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	secondary, err := store.CreateIndex(txn, &access.IndexSchema{
		Name:      "score_label",
		TableID:   table.ID,
		ColumnIDs: []access.ColumnID{table.Columns[2].ID, table.Columns[1].ID},
	})
	if err != nil {
		t.Fatal(err)
	}
	store = reopenStoreTest(t, path, store, txn)
	defer store.Close()
	txn = beginStoreTest(t, store)

	gotTable, err := store.GetTableByName(txn, "metrics")
	if err != nil || gotTable.ID != table.ID || len(gotTable.Indexes) != 3 {
		t.Fatalf("reopened table = %+v, %v", gotTable, err)
	}
	for i, want := range rows {
		got, found, err := store.Get(txn, table.ID, keys[i])
		if err != nil || !found || !slices.Equal(got, want) {
			t.Fatalf("reopened row %d = %+v, %v, %v", i, got, found, err)
		}
		if i == 1 && !math.Signbit(got[2].Float) {
			t.Fatal("row lost signed zero")
		}
	}
	checkStoreTestIndex(t, store, txn, table.ID, primary, access.PointRange(datum.IntValue(-4)), keys[0])
	checkStoreTestIndex(t, store, txn, table.ID, unique, access.PointRange(nul), keys[1])
	checkStoreTestIndex(t, store, txn, table.ID, secondary.ID, access.PointRange(zero), keys[2], keys[1])
	checkStoreTestIndex(t, store, txn, table.ID, secondary.ID, access.PointRange(negZero, nul), keys[1])
	checkStoreTestIndex(t, store, txn, table.ID, secondary.ID, access.KeyRange{
		Start: access.InclusiveBound(zero, nul),
		End:   access.InclusiveBound(zero),
	}, keys[1])
	checkStoreTestIndex(t, store, txn, table.ID, secondary.ID, access.KeyRange{
		Start: access.ExclusiveBound(datum.FloatValue(-5)),
	}, keys[0], keys[2], keys[1])
	checkStoreTestIndex(t, store, txn, table.ID, secondary.ID, access.KeyRange{
		Start: access.ExclusiveBound(zero),
		End:   access.InclusiveBound(zero, nul),
	})
	checkStoreTestIndex(t, store, txn, table.ID, secondary.ID, access.UnboundedRange(), keys[0], keys[2], keys[1], keys[3])

	changed := rows[1].Clone()
	changed[2] = datum.FloatValue(-2)
	if err := store.Update(txn, table.ID, keys[1], changed); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(txn, table.ID, keys[2]); err != nil {
		t.Fatal(err)
	}
	checkStoreTestIndex(t, store, txn, table.ID, secondary.ID, access.PointRange(zero))
	if err := store.Rollback(txn); err != nil {
		t.Fatal(err)
	}
	txn = beginStoreTest(t, store)
	checkStoreTestIndex(t, store, txn, table.ID, secondary.ID, access.PointRange(zero), keys[2], keys[1])
	checkStoreTestIndex(t, store, txn, table.ID, secondary.ID, access.PointRange(changed[2]))

	_, err = store.Insert(txn, table.ID, datum.Row{datum.IntValue(10), nul, zero})
	if !errors.Is(err, dberr.ErrDuplicateKey) {
		t.Fatalf("unique index lost on reopen: %v", err)
	}
	_, err = store.Insert(txn, table.ID, datum.Row{datum.IntValue(10), datum.TextValue(strings.Repeat("x", 1100)), zero})
	if err == nil {
		t.Fatal("accepted oversized index key")
	}
	checkStoreTestIndex(t, store, txn, table.ID, primary, access.PointRange(datum.IntValue(10)))

	newKey, err := store.Insert(txn, table.ID, datum.Row{datum.IntValue(10), datum.TextValue("新"), zero})
	if err != nil {
		t.Fatal(err)
	}
	if len(newKey) != 8 || binary.BigEndian.Uint64(newKey) != binary.BigEndian.Uint64(keys[len(keys)-1])+1 {
		t.Fatalf("RowKey did not resume after reopen and rejected writes: %x", newKey)
	}
	if _, err := store.AlterTable(txn, table.ID, &access.AddColumnAction{
		Column: access.ColumnSchema{
			Name:   "optional",
			Type:   datum.TypeBool,
			Unique: true,
		},
	}); err != nil {
		t.Fatal(err)
	}
	evolved, err := store.AlterTable(txn, table.ID, &access.RenameColumnAction{
		ColumnName: "label",
		NewName:    "caption",
	})
	if err != nil || len(evolved.Indexes) != 4 || evolved.Version != table.Version+2 {
		t.Fatalf("evolved table = %+v, %v", evolved, err)
	}
	optional := evolved.Indexes[3].ID

	store = reopenStoreTest(t, path, store, txn)
	defer store.Close()
	txn = beginStoreTest(t, store)
	gotTable, err = store.GetTableByID(txn, table.ID)
	if err != nil || gotTable.Version != evolved.Version || gotTable.Columns[1].Name != "caption" {
		t.Fatalf("reopened evolved table = %+v, %v", gotTable, err)
	}
	checkStoreTestIndex(t, store, txn, table.ID, optional, access.UnboundedRange(), keys[0], keys[1], keys[2], keys[3], newKey)
	checkStoreTestIndex(t, store, txn, table.ID, secondary.ID, access.PointRange(negZero, nul), keys[1])
	got, found, err := store.Get(txn, table.ID, keys[0])
	if want := append(slices.Clone(rows[0]), datum.NullValue()); err != nil || !found || !slices.Equal(got, want) {
		t.Fatalf("row after DDL and reopen = %+v, %v, %v", got, found, err)
	}
	if err := store.Commit(txn); err != nil {
		t.Fatal(err)
	}
}

func beginStoreTest(t *testing.T, store *Store) access.Txn {
	t.Helper()
	txn, err := store.Begin()
	if err != nil {
		t.Fatal(err)
	}
	return txn
}

func reopenStoreTest(t *testing.T, path string, store *Store, txn access.Txn) *Store {
	t.Helper()
	if err := store.Commit(txn); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	return reopened
}

func checkStoreTestIndex(t *testing.T, store *Store, txn access.Txn, table access.TableID, index access.IndexID, bounds access.KeyRange, keys ...access.RowKey) {
	t.Helper()
	it, err := store.IndexScan(txn, table, index, bounds)
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	for i, key := range keys {
		entry, ok, err := it.Next()
		if err != nil || !ok || !entry.RowKey.Equal(key) {
			t.Fatalf("index %d entry %d = %+v, %v, %v want key %x", index, i, entry, ok, err, key)
		}
	}
	if extra, ok, err := it.Next(); err != nil || ok {
		t.Fatalf("index %d extra entry = %+v, %v, %v", index, extra, ok, err)
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStoreTableCacheSchemaOwnership(t *testing.T) {
	f := seedStoreSnapshot(t, 1, 0)
	s := f.store
	txn := beginStoreTest(t, s)
	if _, err := s.AlterTable(txn, f.table.ID, &access.AddColumnAction{
		Column: access.ColumnSchema{
			Name:    "visible",
			Type:    datum.TypeBool,
			Default: new(datum.BoolValue(true)),
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(txn); err != nil {
		t.Fatal(err)
	}

	txn = beginStoreTest(t, s)
	for range 2 {
		schema, err := s.GetTableByID(txn, f.table.ID)
		if err != nil {
			t.Fatal(err)
		}
		schema.Columns[0].Name = "changed by caller"
		*schema.Columns[2].Default = datum.BoolValue(false)
		schema.Indexes[0].ColumnIDs[0] = 0
		again, err := s.GetTableByID(txn, f.table.ID)
		if err != nil {
			t.Fatal(err)
		}
		if again.Columns[0].Name != "id" || !again.Columns[2].Default.Bool || again.Indexes[0].ColumnIDs[0] != again.Columns[0].ID {
			t.Fatalf("caller changed the cached schema: %+v", again)
		}
		if err := s.Update(txn, f.table.ID, f.keys[0], append(slices.Clone(f.rows[0]), datum.BoolValue(false))); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Rollback(txn); err != nil {
		t.Fatal(err)
	}
}

func TestStoreWriterCursorValidatesDroppedRoots(t *testing.T) {
	f := seedStoreSnapshot(t, 1, 0)
	s := f.store
	txn := beginStoreTest(t, s)
	if err := s.Update(txn, f.table.ID, f.keys[0], f.rows[0]); err != nil {
		t.Fatal(err)
	}
	records, err := s.Scan(txn, f.table.ID)
	if err != nil {
		t.Fatal(err)
	}
	index, err := s.IndexScan(txn, f.table.ID, f.index.ID, access.UnboundedRange())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.DropTable(txn, f.table.ID); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := records.Next(); ok || !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("record cursor retained freed root: %v, %v", ok, err)
	}
	if _, ok, err := index.Next(); ok || !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("index cursor retained freed root: %v, %v", ok, err)
	}
	if err := s.Rollback(txn); err != nil {
		t.Fatal(err)
	}
}

func TestStoreLowerBoundSkipsNullsInCompositeIndex(t *testing.T) {
	f := seedStoreSnapshot(t, 0, 0)
	s := f.store
	txn := beginStoreTest(t, s)
	table, err := s.CreateTable(txn, &access.TableSchema{
		Name: "pairs",
		Columns: []access.ColumnSchema{
			{
				Name: "a",
				Type: datum.TypeInt,
			},
			{
				Name: "b",
				Type: datum.TypeInt,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	idx, err := s.CreateIndex(txn, &access.IndexSchema{
		Name:      "ab",
		TableID:   table.ID,
		ColumnIDs: []access.ColumnID{table.Columns[0].ID, table.Columns[1].ID},
	})
	if err != nil {
		t.Fatal(err)
	}
	one, two, null := datum.IntValue(1), datum.IntValue(2), datum.NullValue()
	var keys []access.RowKey
	for _, row := range []datum.Row{{one, one}, {one, null}, {two, one}, {null, one}} {
		key, err := s.Insert(txn, table.ID, row)
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	checkStoreTestIndex(t, s, txn, table.ID, idx.ID, access.KeyRange{
		Start: access.InclusiveBound(one),
	}, keys[0], keys[2])
	checkStoreTestIndex(t, s, txn, table.ID, idx.ID, access.UnboundedRange(), keys...)
	if err := s.Commit(txn); err != nil {
		t.Fatal(err)
	}
}

func TestStoreUnindexedFloatConstraint(t *testing.T) {
	f := seedStoreSnapshot(t, 0, 0)
	s := f.store
	txn := beginStoreTest(t, s)
	table, err := s.CreateTable(txn, &access.TableSchema{
		Name: "scores",
		Columns: []access.ColumnSchema{
			{
				Name:   "value",
				Type:   datum.TypeFloat,
				Unique: true,
			},
			{
				Name: "number",
				Type: datum.TypeInt,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.DropIndex(txn, table.ID, table.Indexes[0].ID); err != nil {
		t.Fatal(err)
	}
	nan := datum.FloatValue(math.NaN())
	otherNaN := datum.FloatValue(math.Float64frombits(0xfff8000000000001))
	zero := datum.FloatValue(0)
	negativeZero := datum.FloatValue(math.Copysign(0, -1))
	key, err := s.Insert(txn, table.ID, datum.Row{nan, datum.IntValue(0)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Insert(txn, table.ID, datum.Row{zero, datum.IntValue(1)}); err != nil {
		t.Fatal(err)
	}
	if err := s.Update(txn, table.ID, key, datum.Row{otherNaN, datum.IntValue(2)}); err != nil {
		t.Fatalf("unchanged logical NaN: %v", err)
	}
	if err := s.Update(txn, table.ID, key, datum.Row{negativeZero, datum.IntValue(3)}); !errors.Is(err, dberr.ErrDuplicateKey) {
		t.Fatalf("changed key conflicts with +0: %v", err)
	}
	if _, err := s.Insert(txn, table.ID, datum.Row{otherNaN, datum.IntValue(4)}); !errors.Is(err, dberr.ErrDuplicateKey) {
		t.Fatalf("noncanonical NaN duplicates existing logical key: %v", err)
	}
	if err := s.Rollback(txn); err != nil {
		t.Fatal(err)
	}
}

func TestStoreMaxExclusiveBoundValidatesIndexRoot(t *testing.T) {
	f := seedStoreSnapshot(t, 1, 0)
	s := f.store
	m, err := s.db.Table(f.table.ID)
	if err != nil {
		t.Fatal(err)
	}
	idx := m.Indexes[0]
	page, err := s.db.Arena().Page(idx.Root)
	if err != nil {
		t.Fatal(err)
	}
	if err := page.Write(nil); err != nil {
		t.Fatal(err)
	}
	if err := s.db.Commit(); err != nil {
		t.Fatal(err)
	}
	txn := beginStoreTest(t, s)
	start := access.ExclusiveBound(datum.IntValue(math.MaxInt64))
	checkStoreTestIndex(t, s, txn, f.table.ID, idx.Schema.ID, access.KeyRange{
		Start: start,
		End:   access.InclusiveBound(datum.IntValue(0)),
	})
	it, err := s.IndexScan(txn, f.table.ID, idx.Schema.ID, access.KeyRange{
		Start: start,
	})
	if err == nil {
		it.Close()
		t.Fatal("IndexScan accepted damaged root for exclusive maximum with unbounded end")
	}
	if err := s.Commit(txn); err != nil {
		t.Fatal(err)
	}
}
