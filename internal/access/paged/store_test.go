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
