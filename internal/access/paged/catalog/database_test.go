package catalog

import (
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/physical"
)

func TestDatabaseMetaBatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.db")
	db, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := Create(path); !errors.Is(err, os.ErrExist) {
		t.Fatalf("creating existing database: %v", err)
	}
	checkIDs := func(db *Database, table access.TableID, index access.IndexID) {
		t.Helper()
		gotTable, err := db.allocateTableID()
		if err != nil || gotTable != table {
			t.Fatalf("allocate table = %d, %v, want %d", gotTable, err, table)
		}
		gotIndex, err := db.allocateIndexID()
		if err != nil || gotIndex != index {
			t.Fatalf("allocate index = %d, %v, want %d", gotIndex, err, index)
		}
	}
	checkIDs(db, 1, 1)
	if err := db.Commit(); err != nil {
		t.Fatal(err)
	}
	checkIDs(db, 2, 2)
	if err := db.Rollback(); err != nil {
		t.Fatal(err)
	}
	checkIDs(db, 2, 2)
	if _, err := db.allocateIndexID(); err != nil {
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
	checkIDs(db, 3, 4)
}

func TestDatabaseMetaIDLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalog.db")
	db, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	data, err := db.meta.Read()
	if err != nil {
		t.Fatal(err)
	}
	binary.BigEndian.PutUint64(data[nextTableOffset:], maxTableID)
	binary.BigEndian.PutUint64(data[nextIndexOffset:], math.MaxUint64)
	if err := db.meta.Write(data); err != nil {
		t.Fatal(err)
	}
	if id, err := db.allocateTableID(); id != maxTableID || err != nil {
		t.Fatalf("last table ID = %d, %v", id, err)
	}
	if id, err := db.allocateIndexID(); id != math.MaxUint64 || err != nil {
		t.Fatalf("last index ID = %d, %v", id, err)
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
	if _, err := db.allocateTableID(); err == nil {
		t.Fatal("table ID wrapped after exhaustion")
	}
	if _, err := db.allocateIndexID(); err == nil {
		t.Fatal("index ID wrapped after exhaustion")
	}
}

func TestOpenDatabaseRejectsWrongPageSize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wrong.db")
	arena, err := physical.Create(path, pageSize*2)
	if err != nil {
		t.Fatal(err)
	}
	if err := arena.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err := Open(path); !errors.Is(err, os.ErrInvalid) {
		if db != nil {
			db.Close()
		}
		t.Fatalf("Open on wrong page size = %v", err)
	}
}

func TestOpenDatabaseRejectsDamagedMeta(t *testing.T) {
	for _, test := range []struct {
		name   string
		offset int
		value  uint64
	}{
		{
			name: "signature",
		},
		{
			name:   "invalid table sequence",
			offset: nextTableOffset,
			value:  maxTableID + 1,
		},
		{
			name:   "meta used as directory",
			offset: tableDirOffset,
		},
		{
			name:   "directory used as schema tree",
			offset: schemaTreeOffset,
			value:  1,
		},
		{
			name:   "unallocated directory root",
			offset: tableDirOffset,
			value:  500,
		},
		{
			name:   "unallocated schema tree",
			offset: schemaTreeOffset,
			value:  500,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "corrupt.db")
			db, err := Create(path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			data, err := db.meta.Read()
			if err != nil {
				t.Fatal(err)
			}
			binary.BigEndian.PutUint64(data[test.offset:], test.value)
			if err := db.meta.Write(data); err != nil {
				t.Fatal(err)
			}
			if err := db.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			if reopened, err := Open(path); err == nil {
				reopened.Close()
				t.Fatal("opened database with invalid meta")
			}
		})
	}
}

func TestDatabaseSnapshotRejectsDamagedMeta(t *testing.T) {
	path := filepath.Join(t.TempDir(), "corrupt.db")
	db, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.meta.Write(nil); err != nil {
		t.Fatal(err)
	}
	if err := db.Commit(); err != nil {
		t.Fatal(err)
	}
	if snap, err := db.Snapshot(); err == nil {
		snap.Close()
		t.Fatal("opened a snapshot with invalid meta")
	}
	if readers := db.arena.Stats().ActiveReaders; readers != 0 {
		t.Fatalf("failed snapshot left %d active readers", readers)
	}
}

func newTestDirectory(t *testing.T) (*physical.Arena, tableDirectory) {
	t.Helper()
	a, err := physical.Create(filepath.Join(t.TempDir(), "directory.db"), pageSize)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		a.Close()
	})
	allocDirectoryTestPage(t, a)
	root := allocDirectoryTestPage(t, a)
	schema := allocDirectoryTestPage(t, a)
	return a, newTableDirectory(a, root, schema.ID())
}

func allocDirectoryTestPage(t *testing.T, a *physical.Arena) physical.Page {
	t.Helper()
	p, err := a.Alloc()
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestDirEntryLayout(t *testing.T) {
	const id = 0x0123456789abcdef
	var slot [catalogSlotSize]byte
	makeDirEntry(id).put(slot[:])
	want := [catalogSlotSize]byte{0x81, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef}
	if slot != want {
		t.Fatalf("directory slot = %x, want %x", slot, want)
	}
	entry := makeDirEntry(math.MaxInt64)
	if entry.isEmpty() || !entry.isValid() || entry.pageID() != math.MaxInt64 {
		t.Fatalf("invalid directory entry at maximum page ID: %#x", entry)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("directory accepted a page ID exceeding 63 bits")
		}
	}()
	makeDirEntry(1 << 63)
}

func TestTableDirectoryRoutesAndReclaims(t *testing.T) {
	a, dir := newTestDirectory(t)
	ids := []access.TableID{1, 511, 512, maxTableID}
	roots := make([]physical.PageID, len(ids))
	for i, id := range ids {
		if _, ok, err := dir.lookup(id); ok || err != nil {
			t.Fatalf("empty lookup(%d): found %v, err %v", id, ok, err)
		}
		roots[i] = allocDirectoryTestPage(t, a).ID()
		if err := dir.insert(id, roots[i]); err != nil {
			t.Fatal(err)
		}
		if err := dir.insert(id, roots[i]); !errors.Is(err, dberr.ErrTableAlreadyExists) {
			t.Fatalf("duplicate insert(%d): %v", id, err)
		}
	}
	if err := dir.validateRoot(); err != nil {
		t.Fatal(err)
	}
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	first, err := dir.path(1)
	if err != nil {
		t.Fatal(err)
	}
	firstL2 := first.level2Page.ID()
	for i, id := range ids {
		if err := dir.remove(id); err != nil {
			t.Fatal(err)
		}
		if err := dir.remove(id); !errors.Is(err, dberr.ErrTableNotFound) {
			t.Fatalf("second remove(%d): %v", id, err)
		}
		_, err := a.Page(firstL2)
		if i == 0 && err != nil || i >= 1 && !errors.Is(err, dberr.ErrInvalidPage) {
			t.Fatalf("first L2 after removing %d: %v", id, err)
		}
		if _, err := a.Page(roots[i]); err != nil {
			t.Fatalf("removing mapping freed table root %d: %v", roots[i], err)
		}
	}
	if err := a.Rollback(); err != nil {
		t.Fatal(err)
	}
	for i, id := range ids {
		if got, found, err := dir.lookup(id); got != roots[i] || !found || err != nil {
			t.Fatalf("rollback lookup(%d): %d, %v, %v", id, got, found, err)
		}
	}
	for _, id := range []access.TableID{0, maxTableID + 1, 1 << 63} {
		if err := dir.insert(id, roots[0]); err == nil {
			t.Fatalf("insert accepted table ID %d", id)
		}
	}
}

func TestTableDirectoryRejectsCorruptReferences(t *testing.T) {
	a, dir := newTestDirectory(t)
	root := allocDirectoryTestPage(t, a)
	if err := dir.insert(1, root.ID()); err != nil {
		t.Fatal(err)
	}
	path, err := dir.path(1)
	if err != nil {
		t.Fatal(err)
	}
	l2 := path.level2Page
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		page physical.Page
		slot access.TableID
		raw  uint64
	}{
		{"unmarked L1", dir.root, 0, uint64(l2.ID())},
		{"L1 points to L1", dir.root, 0, catalogValidMask | uint64(dir.root.ID())},
		{"L1 points to missing page", dir.root, 0, catalogValidMask | 1000},
		{"unmarked L2", l2, 1, uint64(root.ID())},
		{"L2 points to meta", l2, 1, catalogValidMask},
		{"L2 points to L1", l2, 1, catalogValidMask | uint64(dir.root.ID())},
		{"L2 points to itself", l2, 1, catalogValidMask | uint64(l2.ID())},
		{"L2 points to schema tree", l2, 1, catalogValidMask | uint64(dir.schemaRoot)},
		{"two slots point to same L2", dir.root, 1, catalogValidMask | uint64(l2.ID())},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := tc.page.Read()
			if err != nil {
				t.Fatal(err)
			}
			binary.BigEndian.PutUint64(directorySlot(data, tc.slot), tc.raw)
			if err := tc.page.Write(data); err != nil {
				t.Fatal(err)
			}
			if tc.page.ID() == dir.root.ID() {
				err = dir.validateRoot()
			} else {
				_, _, err = dir.lookup(1)
			}
			if !errors.Is(err, dberr.ErrInvalidPage) {
				t.Fatalf("corrupt reference: %v", err)
			}
			if err := a.Rollback(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSnapshotBindsCachedRootsToEachReader(t *testing.T) {
	db, _ := createCatalogTestDB(t)
	table := createCatalogTestTable(t, db, "items")
	if err := db.Commit(); err != nil {
		t.Fatal(err)
	}
	first, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	before := db.arena.Stats()
	second, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	after := db.arena.Stats()
	if after.Hits+after.Misses != before.Hits+before.Misses {
		t.Fatal("second reader re-read a validated page at the same LSN")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	rootPage, err := second.Pages().Page(second.schemas.RootPageID())
	if err != nil {
		t.Fatalf("second reader lost its schema root handle: %v", err)
	}
	if _, err := rootPage.Read(); err != nil {
		t.Fatalf("second reader lost its schema root: %v", err)
	}
	if _, err := second.TableRoot(table.ID); err != nil {
		t.Fatalf("second reader lost its table directory: %v", err)
	}
	schemaPage, err := db.arena.Page(db.schemas.RootPageID())
	if err != nil {
		t.Fatal(err)
	}
	if err := schemaPage.Write(nil); err != nil {
		t.Fatal(err)
	}
	if err := db.Commit(); err != nil {
		t.Fatal(err)
	}
	if snap, err := db.Snapshot(); err == nil {
		snap.Close()
		t.Fatal("reused a schema root from an older LSN")
	}
	if db.arena.Stats().ActiveReaders != 1 {
		t.Fatal("failed snapshot leaked a reader")
	}
	if _, err := second.GetTableByID(table.ID); err != nil {
		t.Fatalf("new commit changed the old reader: %v", err)
	}
}
