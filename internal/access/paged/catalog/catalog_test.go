package catalog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/paged/btree"
	"github.com/lainniay/godb/internal/access/paged/codec"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/physical"
)

func checkMetaCodec(t *testing.T, want TableMeta, decode func([]byte) (TableMeta, error)) []byte {
	t.Helper()
	data, err := encodeTableMeta(want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decode(data)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("decoded = %#v, want %#v, err=%v", got, want, err)
	}
	for end := range len(data) {
		if _, err := decode(data[:end]); err == nil {
			t.Fatalf("accepted truncated metadata at %d", end)
		}
	}
	if _, err := decode(append(bytes.Clone(data), 0)); err == nil {
		t.Fatal("accepted metadata with trailing byte")
	}
	return data
}

func testTableMeta() TableMeta {
	return TableMeta{
		ID:      513,
		Version: 3,
		Name:    "observations",
		Columns: []access.ColumnSchema{
			{
				ID:   7,
				Name: "count",
				Type: datum.TypeInt,
			},
			{
				ID:      2,
				Name:    "tag",
				Type:    datum.TypeText,
				Default: new(datum.TextValue("sample")),
			},
		},
		Indexes: []TableIndex{
			{
				Schema: access.IndexSchema{
					ID:        13,
					TableID:   513,
					Name:      "tag_count",
					ColumnIDs: []access.ColumnID{2, 7},
				},
				Root: math.MaxUint64,
			},
			{
				Schema: access.IndexSchema{
					ID:        8,
					TableID:   513,
					Name:      "count",
					ColumnIDs: []access.ColumnID{7},
				},
				Root: 837,
			},
		},
		NextColumnID: 10,
		NextRowID:    math.MaxUint64,
	}
}

func TestTableMetaRecord(t *testing.T) {
	m := testTableMeta()
	key := tableMetaKey(m.ID)
	if want := (btree.TreeKey{0, 0, 0, 0, 0, 0, 2, 1}); key != want {
		t.Fatalf("encoded table key %x, want %x", key, want)
	}
	read := func(data []byte) (TableMeta, error) {
		return decodeTableMeta(key, data)
	}
	data := checkMetaCodec(t, m, read)
	prefix, err := codec.EncodeTableSchema(m.TableSchema())
	if err != nil {
		t.Fatal(err)
	}
	want := append(prefix,
		0, 0, 0, 10,
		0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
		0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
		0, 0, 0, 0, 0, 0, 3, 0x45,
	)
	if !bytes.Equal(data, want) {
		t.Fatalf("encoded table metadata %x, want %x", data, want)
	}
	if _, err := decodeTableMeta(tableMetaKey(m.ID+1), data); err == nil {
		t.Fatal("decoded a schema with a different key")
	}
	m.Indexes = nil
	checkMetaCodec(t, m, read)
}

func TestTableMetaInvalidReferences(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*TableMeta)
	}{
		{"table ID zero", func(m *TableMeta) {
			m.ID = 0
		}},
		{"unsupported table ID", func(m *TableMeta) {
			m.ID = maxTableID + 1
		}},
		{"unissued column ID", func(m *TableMeta) {
			m.NextColumnID = 6
		}},
		{"duplicate column ID", func(m *TableMeta) {
			m.Columns[0].ID = 2
		}},
		{"missing column", func(m *TableMeta) {
			m.Indexes[0].Schema.ColumnIDs[0] = 3
		}},
		{"duplicate index column", func(m *TableMeta) {
			m.Indexes[0].Schema.ColumnIDs[0] = 7
		}},
		{"wrong index owner", func(m *TableMeta) {
			m.Indexes[0].Schema.TableID++
		}},
		{"duplicate index ID", func(m *TableMeta) {
			m.Indexes[1].Schema.ID = 13
		}},
		{"duplicate index root", func(m *TableMeta) {
			m.Indexes[1].Root = m.Indexes[0].Root
		}},
		{"meta page as index root", func(m *TableMeta) {
			m.Indexes[1].Root = 0
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := testTableMeta()
			tc.edit(&m)
			data, err := codec.EncodeTableSchema(m.TableSchema())
			if err != nil {
				t.Fatal(err)
			}
			data = binary.BigEndian.AppendUint32(data, uint32(m.NextColumnID))
			data = binary.BigEndian.AppendUint64(data, m.NextRowID)
			for _, index := range m.Indexes {
				data = binary.BigEndian.AppendUint64(data, uint64(index.Root))
			}
			if _, err := decodeTableMeta(tableMetaKey(m.ID), data); err == nil {
				t.Fatal("accepted corrupt schema tree record")
			}
		})
	}
}

func createCatalogTestDB(t *testing.T) (*Database, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "catalog.db")
	db, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		db.Close()
	})
	return db, path
}

func reopenCatalogTestDB(t *testing.T, db *Database, path string) *Database {
	t.Helper()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		db.Close()
	})
	return db
}

func createCatalogTestTable(t *testing.T, db *Database, name string) *access.TableSchema {
	t.Helper()
	schema, err := db.CreateTable(&access.TableSchema{
		Name: name,
		Columns: []access.ColumnSchema{
			{
				Name:       "id",
				Type:       datum.TypeInt,
				PrimaryKey: true,
			},
			{
				Name:   "name",
				Type:   datum.TypeText,
				Unique: true,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(schema.Indexes) != 2 || !schema.Indexes[0].Primary || !schema.Indexes[1].Capabilities.Unique {
		t.Fatalf("unexpected constraint indexes: %+v", schema.Indexes)
	}
	return schema
}

func writeCatalogTestRow(t *testing.T, db *Database, schema *access.TableSchema, row datum.Row) btree.TreeKey {
	t.Helper()
	tree, err := db.TableTree(schema.ID)
	if err != nil {
		t.Fatal(err)
	}
	data, err := codec.EncodeRow(*schema, row)
	if err != nil {
		t.Fatal(err)
	}
	key, err := db.AllocateRowKey(schema.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := tree.Add(key, data); err != nil {
		t.Fatal(err)
	}
	return key
}

func checkCatalogTestRow(t *testing.T, db *Database, id access.TableID, key btree.TreeKey, want datum.Row) {
	t.Helper()
	schema, err := db.GetTableByID(id)
	if err != nil {
		t.Fatal(err)
	}
	tree, err := db.TableTree(id)
	if err != nil {
		t.Fatal(err)
	}
	data, found, err := tree.Find(key)
	if !found || err != nil {
		t.Fatalf("lookup table %d key %x: found %v, err %v", id, key, found, err)
	}
	got, err := codec.DecodeRow(*schema, data)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("row in table %d: got %v, want %v, err %v", id, got, want, err)
	}
}

func TestCatalogDropCommitAndRollback(t *testing.T) {
	db, path := createCatalogTestDB(t)
	a := createCatalogTestTable(t, db, "a")
	b := createCatalogTestTable(t, db, "b")
	rowA := datum.Row{datum.IntValue(23), datum.TextValue("first")}
	rowB := datum.Row{datum.IntValue(42), datum.TextValue("second")}
	keyA := writeCatalogTestRow(t, db, a, rowA)
	keyB := writeCatalogTestRow(t, db, b, rowB)
	if err := db.Commit(); err != nil {
		t.Fatal(err)
	}
	db = reopenCatalogTestDB(t, db, path)
	secondKey, err := db.AllocateRowKey(a.ID)
	if err != nil || binary.BigEndian.Uint64(secondKey[:]) != binary.BigEndian.Uint64(keyA[:])+1 {
		t.Fatalf("row counter after reopen: %x, %v", secondKey, err)
	}
	tree, err := db.TableTree(a.ID)
	if err != nil {
		t.Fatal(err)
	}
	m, err := db.Table(a.ID)
	if err != nil {
		t.Fatal(err)
	}
	roots := []physical.PageID{tree.RootPageID()}
	for _, index := range m.Indexes {
		roots = append(roots, index.Root)
	}
	verifyDrop := func() {
		t.Helper()
		if _, err := db.TableTree(a.ID); !errors.Is(err, dberr.ErrTableNotFound) {
			t.Fatalf("dropped directory mapping: %v", err)
		}
		if _, err := db.GetTableByName(a.Name); !errors.Is(err, dberr.ErrTableNotFound) {
			t.Fatalf("dropped schema name: %v", err)
		}
		list, err := db.ListTables()
		if err != nil || len(list) != 1 || list[0].ID != b.ID {
			t.Fatalf("list after drop: %+v, %v", list, err)
		}
		for _, id := range roots {
			if _, err := db.arena.Page(id); !errors.Is(err, dberr.ErrInvalidPage) {
				t.Fatalf("dropped root page %d: %v", id, err)
			}
		}
		checkCatalogTestRow(t, db, b.ID, keyB, rowB)
	}
	if err := db.DropTable(a.ID); err != nil {
		t.Fatal(err)
	}
	verifyDrop()
	if err := db.Rollback(); err != nil {
		t.Fatal(err)
	}
	list, err := db.ListTables()
	if err != nil || len(list) != 2 || list[0].ID != a.ID || list[1].ID != b.ID {
		t.Fatalf("list after rollback: %+v, %v", list, err)
	}
	checkCatalogTestRow(t, db, a.ID, keyA, rowA)
	if _, err := btree.OpenBTree(db.arena, roots[0]); err != nil {
		t.Fatalf("restored record tree: %v", err)
	}
	for _, id := range roots[1:] {
		if _, err := btree.OpenIndexTree(db.arena, id); err != nil {
			t.Fatalf("restored index tree root %d: %v", id, err)
		}
	}
	if err := db.DropTable(a.ID); err != nil {
		t.Fatal(err)
	}
	if err := db.Commit(); err != nil {
		t.Fatal(err)
	}
	db = reopenCatalogTestDB(t, db, path)
	verifyDrop()
	newA := createCatalogTestTable(t, db, "a")
	if newA.ID <= b.ID || newA.Indexes[0].ID <= b.Indexes[1].ID {
		t.Fatalf("table or index ID reused: %+v", newA)
	}
}

func TestCatalogAlterPreservesIdentityAndRows(t *testing.T) {
	db, path := createCatalogTestDB(t)
	schema := createCatalogTestTable(t, db, "users")
	row := datum.Row{datum.IntValue(1), datum.TextValue("Ada")}
	key := writeCatalogTestRow(t, db, schema, row)
	m, err := db.Table(schema.ID)
	if err != nil {
		t.Fatal(err)
	}
	alter := func(action access.AlterAction) {
		t.Helper()
		updated, err := db.AlterTable(schema.ID, action)
		if err != nil {
			t.Fatal(err)
		}
		if updated.ID != schema.ID || updated.Version != schema.Version+1 {
			t.Fatalf("schema identity/version: got %d, %d", updated.ID, updated.Version)
		}
		schema = updated
	}
	alter(&access.RenameColumnAction{
		ColumnName: "name",
		NewName:    "label",
	})
	alter(&access.RenameTableAction{
		NewName: "accounts",
	})
	if _, err := db.GetTableByName("users"); !errors.Is(err, dberr.ErrTableNotFound) {
		t.Fatalf("old name lookup: %v", err)
	}
	byName, err := db.GetTableByName("accounts")
	if err != nil || byName.ID != m.ID || byName.Columns[1].ID != m.Columns[1].ID || byName.Columns[1].Name != "label" {
		t.Fatalf("renamed schema: %+v, %v", byName, err)
	}
	checkCatalogTestRow(t, db, schema.ID, key, row)
	alter(&access.DropColumnAction{
		ColumnName: "label",
	})
	if len(schema.Indexes) != 1 || schema.Indexes[0].ID != m.Indexes[0].Schema.ID {
		t.Fatalf("indexes after dropping column: %+v", schema.Indexes)
	}
	if _, err := db.arena.Page(m.Indexes[1].Root); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("removed index root: %v", err)
	}
	if err := db.Commit(); err != nil {
		t.Fatal(err)
	}
	db = reopenCatalogTestDB(t, db, path)
	checkCatalogTestRow(t, db, schema.ID, key, row[:1])
	v := datum.BoolValue(true)
	alter(&access.AddColumnAction{
		Column: access.ColumnSchema{
			Name:    "active",
			Type:    datum.TypeBool,
			Default: &v,
			NotNull: true,
		},
	})
	if got := schema.Columns[1].ID; got <= m.Columns[1].ID {
		t.Fatalf("added column reused dropped ID %d", got)
	}
	checkCatalogTestRow(t, db, schema.ID, key, datum.Row{row[0], v})
	if err := db.Commit(); err != nil {
		t.Fatal(err)
	}
	db = reopenCatalogTestDB(t, db, path)
	checkCatalogTestRow(t, db, schema.ID, key, datum.Row{row[0], v})
}

func TestCatalogCreateValidationWithoutRollback(t *testing.T) {
	db, path := createCatalogTestDB(t)
	first := createCatalogTestTable(t, db, "kept")
	if err := db.Commit(); err != nil {
		t.Fatal(err)
	}
	huge := strings.Repeat("z", pageSize)
	_, err := db.CreateTable(&access.TableSchema{
		Name: huge,
		Columns: []access.ColumnSchema{
			{
				Name:       "id",
				Type:       datum.TypeInt,
				PrimaryKey: true,
			},
		},
	})
	if err == nil {
		t.Fatal("oversized system schema record succeeded")
	}
	_, err = db.CreateTable(&access.TableSchema{
		Name: "invalid",
		Columns: []access.ColumnSchema{
			{
				Name:       "id",
				Type:       datum.TypeInt,
				PrimaryKey: true,
			},
		},
		Indexes: []access.IndexSchema{
			{
				Name:      "missing_column",
				ColumnIDs: []access.ColumnID{2},
			},
		},
	})
	if !errors.Is(err, dberr.ErrColumnNotFound) {
		t.Fatalf("invalid index column: %v", err)
	}
	tables, err := db.ListTables()
	if err != nil || len(tables) != 1 || tables[0].ID != first.ID {
		t.Fatalf("tables after failed creation: %+v, %v", tables, err)
	}
	if _, err := db.TableTree(first.ID + 1); !errors.Is(err, dberr.ErrTableNotFound) {
		t.Fatalf("directory after failed creation: %v", err)
	}
	next := createCatalogTestTable(t, db, "next")
	if next.ID != first.ID+1 || next.Indexes[0].ID != first.Indexes[1].ID+1 {
		t.Fatalf("counters after validation failures: %+v", next)
	}
	if err := db.Commit(); err != nil {
		t.Fatal(err)
	}
	db = reopenCatalogTestDB(t, db, path)
	tables, err = db.ListTables()
	if err != nil || len(tables) != 2 || tables[0].ID != first.ID || tables[1].ID != next.ID {
		t.Fatalf("tables after reopen: %+v, %v", tables, err)
	}
}

func TestCatalogCreateCounterExhaustionWithoutRollback(t *testing.T) {
	db, path := createCatalogTestDB(t)
	meta, err := db.meta.Read()
	if err != nil {
		t.Fatal(err)
	}
	binary.BigEndian.PutUint64(meta[nextIndexOffset:], math.MaxUint64)
	if err := db.meta.Write(meta); err != nil {
		t.Fatal(err)
	}
	spec := access.TableSchema{
		Name: "limits",
		Columns: []access.ColumnSchema{
			{
				Name:       "id",
				Type:       datum.TypeInt,
				PrimaryKey: true,
			},
			{
				Name:   "code",
				Type:   datum.TypeText,
				Unique: true,
			},
		},
	}
	if _, err := db.CreateTable(&spec); err == nil {
		t.Fatal("created table with two indexes and only one remaining index ID")
	}
	spec.Columns[1].Unique = false
	table, err := db.CreateTable(&spec)
	if err != nil || table.ID != 1 || len(table.Indexes) != 1 || table.Indexes[0].ID != math.MaxUint64 {
		t.Fatalf("final index ID: %+v, %v", table, err)
	}
	if err := db.Commit(); err != nil {
		t.Fatal(err)
	}
	db = reopenCatalogTestDB(t, db, path)
	tables, err := db.ListTables()
	if err != nil || len(tables) != 1 || tables[0].Name != spec.Name {
		t.Fatalf("tables after counter exhaustion: %+v, %v", tables, err)
	}
}

func TestListTablesAcrossSchemaTreePages(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tables.db")
	db, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	spec := access.TableSchema{
		Columns: []access.ColumnSchema{
			{
				Name:    "payload",
				Type:    datum.TypeText,
				Default: new(datum.TextValue(strings.Repeat("x", 1600))),
			},
		},
	}
	var ids []access.TableID
	for i := range 8 {
		spec.Name = fmt.Sprintf("t%d", i)
		schema, err := db.CreateTable(&spec)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, schema.ID)
	}
	if err := db.DropTable(ids[2]); err != nil {
		t.Fatal(err)
	}
	if err := db.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tables, err := db.ListTables()
	if err != nil || len(tables) != len(ids)-1 {
		t.Fatalf("ListTables returned %d tables, err %v", len(tables), err)
	}
	for i, table := range tables {
		want := i
		if want >= 2 {
			want++
		}
		if table.ID != ids[want] || table.Name != fmt.Sprintf("t%d", want) {
			t.Fatalf("table %d = (%d, %q)", i, table.ID, table.Name)
		}
		if _, err := db.TableTree(table.ID); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCatalogCreateIndexBackfillAndPreflight(t *testing.T) {
	db, path := createCatalogTestDB(t)
	schema, err := db.CreateTable(&access.TableSchema{
		Name: "backfill",
		Columns: []access.ColumnSchema{
			{
				Name: "a",
				Type: datum.TypeInt,
			},
			{
				Name: "b",
				Type: datum.TypeText,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var rowKeys []btree.TreeKey
	for _, row := range []datum.Row{
		{datum.IntValue(-7), datum.NullValue()},
		{datum.IntValue(-7), datum.NullValue()},
		{datum.IntValue(2), datum.TextValue("a\x00b")},
	} {
		rowKeys = append(rowKeys, writeCatalogTestRow(t, db, schema, row))
	}
	spec := access.IndexSchema{
		TableID:   schema.ID,
		Name:      "idx_a",
		ColumnIDs: []access.ColumnID{schema.Columns[0].ID},
		Capabilities: access.IndexCapabilities{
			Unique: true,
		},
	}
	if _, err := db.CreateIndex(&spec); !errors.Is(err, dberr.ErrDuplicateKey) {
		t.Fatalf("duplicate backfill: %v", err)
	}
	spec.Capabilities.Unique = false
	first, err := db.CreateIndex(&spec)
	if err != nil || first.ID != 1 {
		t.Fatalf("first index: %+v, %v", first, err)
	}
	if _, err := db.CreateIndex(&spec); !errors.Is(err, dberr.ErrIndexAlreadyExists) {
		t.Fatalf("duplicate index name: %v", err)
	}
	spec.Name = "idx_b"
	spec.ColumnIDs[0] = schema.Columns[1].ID
	spec.Capabilities.Unique = true
	second, err := db.CreateIndex(&spec)
	if err != nil || second.ID != first.ID+1 {
		t.Fatalf("second index with NULL values: %+v, %v", second, err)
	}
	spec.ColumnIDs[0] = schema.Columns[0].ID
	if second.ColumnIDs[0] != schema.Columns[1].ID {
		t.Fatal("returned index shares the caller's column IDs")
	}
	if err := db.Commit(); err != nil {
		t.Fatal(err)
	}
	db = reopenCatalogTestDB(t, db, path)
	m, err := db.Table(schema.ID)
	if err != nil || len(m.Indexes) != 2 {
		t.Fatalf("reopened indexes: %+v, %v", m.Indexes, err)
	}
	tree, err := btree.OpenIndexTree(db.arena, m.Indexes[1].Root)
	if err != nil {
		t.Fatal(err)
	}
	wantKeys := []btree.TreeKey{rowKeys[2], rowKeys[0], rowKeys[1]}
	var gotKeys []btree.TreeKey
	for raw, err := range tree.Scan(nil, nil) {
		if err != nil {
			t.Fatal(err)
		}
		_, key, err := codec.DecodeIndexKey([]datum.DataType{datum.TypeText}, raw)
		if err != nil {
			t.Fatal(err)
		}
		gotKeys = append(gotKeys, key)
	}
	if !slices.Equal(gotKeys, wantKeys) {
		t.Fatalf("index keys: %x, want %x", gotKeys, wantKeys)
	}
	if err := db.DropIndex(schema.ID, second.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.arena.Page(tree.RootPageID()); !errors.Is(err, dberr.ErrInvalidPage) {
		t.Fatalf("dropped root page: %v", err)
	}
	if err := db.DropIndex(schema.ID, second.ID); !errors.Is(err, dberr.ErrIndexNotFound) {
		t.Fatalf("drop already removed index: %v", err)
	}
	if err := db.Commit(); err != nil {
		t.Fatal(err)
	}
	db = reopenCatalogTestDB(t, db, path)
	current, err := db.GetTableByID(schema.ID)
	if err != nil || len(current.Indexes) != 1 || current.Indexes[0].ID != first.ID {
		t.Fatalf("indexes after dropping: %+v, %v", current, err)
	}
}

func TestCatalogAddColumnPreflightAndBackfill(t *testing.T) {
	db, path := createCatalogTestDB(t)
	schema, err := db.CreateTable(&access.TableSchema{
		Name: "evolve",
		Columns: []access.ColumnSchema{
			{
				Name: "payload",
				Type: datum.TypeText,
			},
			{
				Name: "tag",
				Type: datum.TypeInt,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	row := datum.Row{
		datum.TextValue(strings.Repeat("s", btree.MaxRowSize-14)),
		datum.IntValue(1),
	}
	key := writeCatalogTestRow(t, db, schema, row)
	first, err := db.CreateIndex(&access.IndexSchema{
		TableID:   schema.ID,
		Name:      "uq_evolve_taken",
		ColumnIDs: []access.ColumnID{schema.Columns[1].ID},
	})
	if err != nil {
		t.Fatal(err)
	}
	change := access.AddColumnAction{
		Column: access.ColumnSchema{
			Name:    "taken",
			Type:    datum.TypeBool,
			Unique:  true,
			Default: new(datum.BoolValue(true)),
		},
	}
	if _, err := db.AlterTable(schema.ID, &change); !errors.Is(err, dberr.ErrIndexAlreadyExists) {
		t.Fatalf("index name collision: %v", err)
	}
	change.Column = access.ColumnSchema{
		Name:    "too_big",
		Type:    datum.TypeText,
		Default: new(datum.TextValue("x")),
	}
	if _, err := db.AlterTable(schema.ID, &change); err == nil {
		t.Fatal("oversized rewritten row succeeded")
	}
	checkCatalogTestRow(t, db, schema.ID, key, row)
	change.Column = access.ColumnSchema{
		Name:    "flag",
		Type:    datum.TypeBool,
		Unique:  true,
		Default: new(datum.BoolValue(true)),
	}
	altered, err := db.AlterTable(schema.ID, &change)
	if err != nil {
		t.Fatal(err)
	}
	*change.Column.Default = datum.BoolValue(false)
	if altered.Columns[2].ID != 3 || !altered.Columns[2].Default.Bool ||
		altered.Indexes[1].ID != first.ID+1 {
		t.Fatalf("altered schema: %+v", altered)
	}
	if err := db.Commit(); err != nil {
		t.Fatal(err)
	}
	db = reopenCatalogTestDB(t, db, path)
	checkCatalogTestRow(t, db, schema.ID, key, append(row, datum.BoolValue(true)))
	m, err := db.Table(schema.ID)
	if err != nil {
		t.Fatal(err)
	}
	tree, err := btree.OpenIndexTree(db.arena, m.Indexes[1].Root)
	if err != nil {
		t.Fatal(err)
	}
	var keys []btree.TreeKey
	for raw, err := range tree.Scan(nil, nil) {
		if err != nil {
			t.Fatal(err)
		}
		values, rowKey, err := codec.DecodeIndexKey([]datum.DataType{datum.TypeBool}, raw)
		if err != nil || !slices.Equal(values, []datum.Value{datum.BoolValue(true)}) {
			t.Fatalf("added index entry: %v, %v", values, err)
		}
		keys = append(keys, rowKey)
	}
	if !slices.Equal(keys, []btree.TreeKey{key}) {
		t.Fatalf("index backfill row keys: %x", keys)
	}
}

func TestTableMetaSizeMatchesEncoding(t *testing.T) {
	m := testTableMeta()
	for _, v := range []datum.Value{
		datum.NullValue(), datum.IntValue(42), datum.FloatValue(1.5),
		datum.TextValue("x\x00y"), datum.BoolValue(true),
	} {
		col := &m.Columns[0]
		col.Default = &v
		if !v.IsNull() {
			col.Type = v.Type
		}
		data, err := encodeTableMeta(m)
		if err != nil {
			t.Fatal(err)
		}
		var size codec.BinaryWriter
		if err := writeTableMeta(&size, m); err != nil || size.Size != uint64(len(data)) || size.Data != nil {
			t.Fatalf("size with %v = %d, want %d, error %v", v, size.Size, len(data), err)
		}
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if err := checkTableMetaSize(m); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("checking metadata size allocated %.1f objects", allocs)
	}
}
