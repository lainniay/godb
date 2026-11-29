package paged

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
)

type storeSnapshotFixture struct {
	store *Store
	table *access.TableSchema
	index *access.IndexSchema
	rows  []datum.Row
	keys  []access.RowKey
}

func seedStoreSnapshot(t testing.TB, count, labelSize int) storeSnapshotFixture {
	t.Helper()
	store, err := CreateStore(filepath.Join(t.TempDir(), "snapshot.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	txn, err := store.Begin()
	if err != nil {
		t.Fatal(err)
	}
	table, err := store.CreateTable(txn, &access.TableSchema{
		Name: "entries",
		Columns: []access.ColumnSchema{
			{
				Name:       "id",
				Type:       datum.TypeInt,
				PrimaryKey: true,
			},
			{
				Name: "label",
				Type: datum.TypeText,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.CreateIndex(txn, &access.IndexSchema{
		Name:      "entries_label",
		TableID:   table.ID,
		ColumnIDs: []access.ColumnID{table.Columns[1].ID},
	})
	if err != nil {
		t.Fatal(err)
	}
	fixture := storeSnapshotFixture{
		store: store,
		table: table,
		index: index,
		rows:  make([]datum.Row, count),
		keys:  make([]access.RowKey, count),
	}
	suffix := strings.Repeat("x", labelSize)
	for i := range count {
		fixture.rows[i] = datum.Row{
			datum.IntValue(int64(i)),
			datum.TextValue(fmt.Sprintf("%04d:%s", i, suffix)),
		}
		key, err := store.Insert(txn, table.ID, fixture.rows[i])
		if err != nil {
			t.Fatal(err)
		}
		fixture.keys[i] = key
	}
	if err := store.Commit(txn); err != nil {
		t.Fatal(err)
	}
	return fixture
}

func requireSnapshotRow(t *testing.T, s *Store, txn access.Txn, table access.TableID, key access.RowKey, want datum.Row) {
	t.Helper()
	row, found, err := s.Get(txn, table, key)
	if err != nil || found != (want != nil) || !slices.Equal(row, want) {
		t.Fatalf("Get(%d, %x) = %v, %v, %v, want %v", table, key, row, found, err, want)
	}
}

func TestStoreSnapshotDDLAndRows(t *testing.T) {
	f := seedStoreSnapshot(t, 2, 0)
	s := f.store
	setup := beginStoreTest(t, s)
	gone, err := s.CreateTable(setup, &access.TableSchema{
		Name:    "gone",
		Columns: f.table.Columns,
	})
	if err != nil {
		t.Fatal(err)
	}
	goneKey, err := s.Insert(setup, gone.ID, f.rows[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(setup); err != nil {
		t.Fatal(err)
	}
	old := beginStoreTest(t, s)
	writer := beginStoreTest(t, s)
	value := datum.BoolValue(true)
	added, err := s.AlterTable(writer, f.table.ID, &access.AddColumnAction{
		Column: access.ColumnSchema{
			Name:    "enabled",
			Type:    datum.TypeBool,
			Default: &value,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.AlterTable(writer, f.table.ID, &access.RenameTableAction{
		NewName: "renamed",
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.DropIndex(writer, f.table.ID, f.index.ID); err != nil {
		t.Fatal(err)
	}
	replacementIndex, err := s.CreateIndex(writer, &access.IndexSchema{
		Name:      "entries_enabled",
		TableID:   f.table.ID,
		ColumnIDs: []access.ColumnID{added.Columns[2].ID},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.DropTable(writer, gone.ID); err != nil {
		t.Fatal(err)
	}
	newTable, err := s.CreateTable(writer, &access.TableSchema{
		Name:    "created",
		Columns: f.table.Columns,
	})
	if err != nil {
		t.Fatal(err)
	}
	updated := datum.Row{
		datum.IntValue(0),
		datum.TextValue("new"),
		value,
	}
	if err := s.Update(writer, f.table.ID, f.keys[0], updated); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(writer, f.table.ID, f.keys[1]); err != nil {
		t.Fatal(err)
	}
	inserted := datum.Row{
		datum.IntValue(2),
		datum.TextValue("inserted"),
		datum.BoolValue(false),
	}
	insertedKey, err := s.Insert(writer, f.table.ID, inserted)
	if err != nil {
		t.Fatal(err)
	}
	during := beginStoreTest(t, s)
	checkOld := func(txn access.Txn) {
		t.Helper()
		meta, err := s.GetTableByName(txn, "entries")
		if err != nil || meta.ID != f.table.ID || len(meta.Columns) != 2 || len(meta.Indexes) != 2 {
			t.Fatalf("old metadata = %+v, %v", meta, err)
		}
		for _, name := range []string{"renamed", newTable.Name} {
			if _, err := s.GetTableByName(txn, name); !errors.Is(err, dberr.ErrTableNotFound) {
				t.Fatalf("old metadata can see %q: %v", name, err)
			}
		}
		requireSnapshotRow(t, s, txn, f.table.ID, f.keys[0], f.rows[0])
		requireSnapshotRow(t, s, txn, f.table.ID, f.keys[1], f.rows[1])
		requireSnapshotRow(t, s, txn, f.table.ID, insertedKey, nil)
		requireSnapshotRow(t, s, txn, gone.ID, goneKey, f.rows[0])
		checkStoreTestIndex(t, s, txn, f.table.ID, f.index.ID, access.UnboundedRange(), f.keys...)
		if _, err := s.IndexScan(txn, f.table.ID, replacementIndex.ID, access.UnboundedRange()); !errors.Is(err, dberr.ErrIndexNotFound) {
			t.Fatalf("old metadata can see new index: %v", err)
		}
	}
	checkNew := func(txn access.Txn) {
		t.Helper()
		meta, err := s.GetTableByID(txn, f.table.ID)
		if err != nil || meta.Name != "renamed" || len(meta.Columns) != 3 {
			t.Fatalf("new metadata = %+v, %v", meta, err)
		}
		tables, err := s.ListTables(txn)
		if err != nil || len(tables) != 2 {
			t.Fatalf("ListTables = %v, %v", tables, err)
		}
		meta, err = s.GetTableByName(txn, newTable.Name)
		if err != nil || meta.ID != newTable.ID {
			t.Fatalf("new table = %+v, %v", meta, err)
		}
		if _, err := s.GetTableByID(txn, gone.ID); !errors.Is(err, dberr.ErrTableNotFound) {
			t.Fatalf("old table remains visible: %v", err)
		}
		requireSnapshotRow(t, s, txn, f.table.ID, f.keys[0], updated)
		requireSnapshotRow(t, s, txn, f.table.ID, f.keys[1], nil)
		requireSnapshotRow(t, s, txn, f.table.ID, insertedKey, inserted)
		checkStoreTestIndex(t, s, txn, f.table.ID, replacementIndex.ID, access.PointRange(value), f.keys[0])
		checkStoreTestIndex(t, s, txn, f.table.ID, replacementIndex.ID, access.PointRange(datum.BoolValue(false)), insertedKey)
		if _, err := s.IndexScan(txn, f.table.ID, f.index.ID, access.UnboundedRange()); !errors.Is(err, dberr.ErrIndexNotFound) {
			t.Fatalf("dropped index remains visible: %v", err)
		}
	}

	checkOld(old)
	checkOld(during)
	checkNew(writer)
	if err := s.Commit(writer); err != nil {
		t.Fatal(err)
	}
	if err := s.db.Arena().Checkpoint(); err != nil {
		t.Fatal(err)
	}
	latest := beginStoreTest(t, s)
	checkOld(old)
	checkOld(during)
	checkNew(latest)
	for _, txn := range []access.Txn{old, during, latest} {
		if err := s.Commit(txn); err != nil {
			t.Fatal(err)
		}
	}
	if got := s.db.Arena().Stats().ActiveReaders; got != 0 {
		t.Fatalf("finished transactions retained %d snapshots", got)
	}
}

func TestStoreSnapshotWriteUpgrade(t *testing.T) {
	f := seedStoreSnapshot(t, 1, 0)
	s := f.store
	first, second := beginStoreTest(t, s), beginStoreTest(t, s)
	requireSnapshotRow(t, s, first, f.table.ID, f.keys[0], f.rows[0])
	firstRow := slices.Clone(f.rows[0])
	firstRow[1] = datum.TextValue("first")
	if err := s.Update(first, f.table.ID, f.keys[0], firstRow); err != nil {
		t.Fatal(err)
	}
	requireSnapshotRow(t, s, first, f.table.ID, f.keys[0], firstRow)
	requireSnapshotRow(t, s, second, f.table.ID, f.keys[0], f.rows[0])
	secondRow := slices.Clone(f.rows[0])
	secondRow[1] = datum.TextValue("second")
	upgrade := func() error {
		return s.Update(second, f.table.ID, f.keys[0], secondRow)
	}
	if err := upgrade(); !errors.Is(err, dberr.ErrTxnConflict) {
		t.Fatalf("upgrade while another writer is active: %v", err)
	}
	if err := s.Commit(first); err != nil {
		t.Fatal(err)
	}
	if err := upgrade(); !errors.Is(err, dberr.ErrTxnConflict) {
		t.Fatalf("upgrade after another transaction committed: %v", err)
	}
	requireSnapshotRow(t, s, second, f.table.ID, f.keys[0], f.rows[0])
	if err := s.Rollback(second); err != nil {
		t.Fatal(err)
	}
	fresh := beginStoreTest(t, s)
	requireSnapshotRow(t, s, fresh, f.table.ID, f.keys[0], firstRow)
	if err := s.Update(fresh, f.table.ID, f.keys[0], secondRow); err != nil {
		t.Fatal(err)
	}
	requireSnapshotRow(t, s, fresh, f.table.ID, f.keys[0], secondRow)
	if err := s.Commit(fresh); err != nil {
		t.Fatal(err)
	}
	latest := beginStoreTest(t, s)
	requireSnapshotRow(t, s, latest, f.table.ID, f.keys[0], secondRow)
	if err := s.Commit(latest); err != nil {
		t.Fatal(err)
	}
}

func TestStoreSnapshotCursorSurvivesWriteUpgrade(t *testing.T) {
	for _, finish := range []string{"commit", "rollback"} {
		t.Run(finish, func(t *testing.T) {
			f := seedStoreSnapshot(t, 24, 400)
			s := f.store
			txn := beginStoreTest(t, s)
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
			if _, err := s.GetTableByID(txn, f.table.ID); !errors.Is(err, dberr.ErrTableNotFound) {
				t.Fatalf("transaction does not see its own drop: %v", err)
			}
			if got := s.db.Arena().Stats().ActiveReaders; got != 1 {
				t.Fatalf("upgraded writer retained %d snapshots, want 1 for its old cursors", got)
			}
			checkSnapshotCursors(t, f, records, index)
			if got := s.db.Arena().Stats().ActiveReaders; got != 0 {
				t.Fatalf("exhausted cursors retained %d snapshots", got)
			}
			if finish == "commit" {
				err = s.Commit(txn)
			} else {
				err = s.Rollback(txn)
			}
			if err != nil {
				t.Fatal(err)
			}
			requireSnapshotCursorsClosed(t, records, index)
			if got := s.db.Arena().Stats().ActiveReaders; got != 0 {
				t.Fatalf("finished writer retained %d snapshots", got)
			}
			latest := beginStoreTest(t, s)
			if finish == "commit" {
				if _, err := s.GetTableByID(latest, f.table.ID); !errors.Is(err, dberr.ErrTableNotFound) {
					t.Fatalf("committed table drop is not visible: %v", err)
				}
			} else {
				requireSnapshotRow(t, s, latest, f.table.ID, f.keys[0], f.rows[0])
			}
			if err := s.Commit(latest); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func checkSnapshotCursors(t *testing.T, f storeSnapshotFixture, records access.RecordIterator, index access.IndexIterator) {
	t.Helper()
	seen := make(map[string]datum.Row, len(f.rows))
	for range f.rows {
		entry, ok, err := records.Next()
		if err != nil || !ok {
			t.Fatalf("old record cursor: found %v, %v", ok, err)
		}
		seen[string(entry.Key)] = entry.Row
	}
	for i, key := range f.keys {
		if got := seen[string(key)]; !slices.Equal(got, f.rows[i]) {
			t.Fatalf("old record cursor row %d = %v, want %v", i, got, f.rows[i])
		}
		entry, ok, err := index.Next()
		if err != nil || !ok || !entry.RowKey.Equal(key) || !slices.Equal(entry.IndexKey, f.rows[i][1:]) {
			t.Fatalf("old index cursor row %d = %v, %v, %v", i, entry, ok, err)
		}
	}
	if _, ok, err := records.Next(); ok || err != nil {
		t.Fatalf("old record cursor end: found %v, %v", ok, err)
	}
	if _, ok, err := index.Next(); ok || err != nil {
		t.Fatalf("old index cursor end: found %v, %v", ok, err)
	}
}

func requireSnapshotCursorsClosed(t *testing.T, records access.RecordIterator, index access.IndexIterator) {
	t.Helper()
	if _, _, err := records.Next(); !errors.Is(err, dberr.ErrTxnClosed) {
		t.Fatalf("record cursor after transaction end: %v", err)
	}
	if _, _, err := index.Next(); !errors.Is(err, dberr.ErrTxnClosed) {
		t.Fatalf("index cursor after transaction end: %v", err)
	}
	for range 2 {
		if err := errors.Join(records.Close(), index.Close()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStoreSnapshotLongCursorsWhileCheckpointing(t *testing.T) {
	f := seedStoreSnapshot(t, 32, 512)
	s := f.store
	reader := beginStoreTest(t, s)
	records, err := s.Scan(reader, f.table.ID)
	if err != nil {
		t.Fatal(err)
	}
	index, err := s.IndexScan(reader, f.table.ID, f.index.ID, access.UnboundedRange())
	if err != nil {
		t.Fatal(err)
	}
	snapshotLSN := s.db.Arena().Stats().CommittedLSN
	done := make(chan error, 1)
	progress := make(chan struct{})
	go func() {
		for i := range 24 {
			if err := writeSnapshotFixture(f, i); err != nil {
				done <- err
				close(progress)
				return
			}
			if err := s.db.Arena().Checkpoint(); err != nil {
				done <- err
				close(progress)
				return
			}
			progress <- struct{}{}
		}
		done <- nil
		close(progress)
	}()
	defer func() {
		for range progress {
		}
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()

	for range 8 {
		if _, ok := <-progress; !ok {
			t.Fatal("writer stopped before reaching expected commit count")
		}
	}
	if stats := s.db.Arena().Stats(); stats.CheckpointLSN != snapshotLSN || stats.CommittedLSN <= snapshotLSN {
		t.Fatalf("checkpoint crossed snapshot boundary: %+v, want LSN %d", stats, snapshotLSN)
	}
	checkSnapshotCursors(t, f, records, index)
	for range progress {
	}
	if err := s.Rollback(reader); err != nil {
		t.Fatal(err)
	}
	requireSnapshotCursorsClosed(t, records, index)
	if err := s.db.Arena().Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if stats := s.db.Arena().Stats(); stats.CheckpointLSN != stats.CommittedLSN || stats.ActiveReaders != 0 {
		t.Fatalf("checkpoint did not catch up after ending reader: %+v", stats)
	}
}

func writeSnapshotFixture(f storeSnapshotFixture, version int) error {
	s := f.store
	txn, err := s.Begin()
	if err != nil {
		return err
	}
	defer s.Rollback(txn)
	row := slices.Clone(f.rows[0])
	row[1] = datum.TextValue(fmt.Sprintf("version-%06d:%s", version, strings.Repeat("y", len(row[1].Text))))
	if err := s.Update(txn, f.table.ID, f.keys[0], row); err != nil {
		return err
	}
	inserted, err := s.Insert(txn, f.table.ID, datum.Row{
		datum.IntValue(-1),
		datum.TextValue("transient"),
	})
	if err != nil {
		return err
	}
	if err := s.Delete(txn, f.table.ID, inserted); err != nil {
		return err
	}
	return s.Commit(txn)
}

func TestStoreSnapshotConcurrentReadWrite(t *testing.T) {
	f := seedStoreSnapshot(t, 8, 256)
	done := make(chan struct{})
	start := make(chan struct{})
	failures := make(chan error, 17)
	var wg sync.WaitGroup
	wg.Go(func() {
		defer close(done)
		<-start
		for i := range 32 {
			if err := writeSnapshotFixture(f, i); err != nil {
				failures <- err
				return
			}
			if i%4 == 0 {
				if err := f.store.db.Arena().Checkpoint(); err != nil {
					failures <- err
					return
				}
			}
		}
	})
	for range 16 {
		wg.Go(func() {
			<-start
			for {
				if err := checkSnapshotFixtureConsistency(f); err != nil {
					failures <- err
					return
				}
				select {
				case <-done:
					return
				default:
				}
			}
		})
	}
	close(start)
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
}

func checkSnapshotFixtureConsistency(f storeSnapshotFixture) error {
	s := f.store
	txn, err := s.Begin()
	if err != nil {
		return err
	}
	defer s.Rollback(txn)
	row, found, err := s.Get(txn, f.table.ID, f.keys[0])
	if err != nil || !found || len(row) != 2 || row[0] != f.rows[0][0] {
		return fmt.Errorf("Get in reader: %+v, %v, %v", row, found, err)
	}
	iterator, err := s.IndexScan(txn, f.table.ID, f.index.ID, access.PointRange(row[1]))
	if err != nil {
		return err
	}
	defer iterator.Close()
	entry, ok, err := iterator.Next()
	if err != nil || !ok || !entry.RowKey.Equal(f.keys[0]) || !slices.Equal(entry.IndexKey, row[1:]) {
		return fmt.Errorf("snapshot row %v disagrees with index: %v, %v, %v", row, entry, ok, err)
	}
	if entry, ok, err := iterator.Next(); err != nil || ok {
		return fmt.Errorf("snapshot had extra index entry %v: %v, %v", entry, ok, err)
	}
	return s.Commit(txn)
}

func TestStoreSnapshotReadAvoidsGlobalLocks(t *testing.T) {
	f := seedStoreSnapshot(t, 2, 0)
	s := f.store
	txn := beginStoreTest(t, s)
	records, err := s.Scan(txn, f.table.ID)
	if err != nil {
		t.Fatal(err)
	}

	readWhileStoreLocked(t, s, func() error {
		if _, found, err := s.Get(txn, f.table.ID, f.keys[0]); err != nil || !found {
			return fmt.Errorf("Get = %v, %v", found, err)
		}
		if _, found, err := records.Next(); err != nil || !found {
			return fmt.Errorf("Next = %v, %v", found, err)
		}
		return nil
	})
	if err := s.DropTable(txn, f.table.ID); err != nil {
		t.Fatal(err)
	}
	readWhileStoreLocked(t, s, func() error {
		if _, found, err := records.Next(); err != nil || !found {
			return fmt.Errorf("snapshot Next after write upgrade = %v, %v", found, err)
		}
		return records.Close()
	})
	if err := s.Rollback(txn); err != nil {
		t.Fatal(err)
	}
}

func readWhileStoreLocked(t *testing.T, s *Store, read func() error) {
	t.Helper()
	done := make(chan error, 1)
	s.writeMu.Lock()
	s.mu.Lock()
	go func() {
		done <- read()
	}()
	var err error
	select {
	case err = <-done:
	case <-time.After(3 * time.Second):
		err = errors.New("read-only operations waited for store locks")
	}
	s.mu.Unlock()
	s.writeMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
}

func TestStoreSnapshotCloseRace(t *testing.T) {
	f := seedStoreSnapshot(t, 24, 400)
	s := f.store
	writer := beginStoreTest(t, s)
	writerRecords, err := s.Scan(writer, f.table.ID)
	if err != nil {
		t.Fatal(err)
	}
	row := slices.Clone(f.rows[0])
	row[1] = datum.TextValue("uncommitted")
	if err := s.Update(writer, f.table.ID, f.keys[0], row); err != nil {
		t.Fatal(err)
	}
	const readers = 16
	ready := make(chan struct{}, readers)
	failures := make(chan error, readers+2)
	var wg sync.WaitGroup
	for range readers {
		txn := beginStoreTest(t, s)
		records, err := s.Scan(txn, f.table.ID)
		if err != nil {
			t.Fatal(err)
		}
		wg.Go(func() {
			ready <- struct{}{}
			for {
				entry, ok, err := records.Next()
				if errors.Is(err, dberr.ErrTxnClosed) {
					return
				}
				if err != nil || (ok && len(entry.Row) != 2) {
					failures <- fmt.Errorf("Next during Close = %v, %v, %v", entry, ok, err)
					return
				}
			}
		})
	}
	for range readers {
		<-ready
	}
	for range 2 {
		wg.Go(func() {
			if err := s.Close(); err != nil {
				failures <- err
			}
		})
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	if _, err := s.Begin(); !errors.Is(err, dberr.ErrArenaClosed) {
		t.Fatalf("Begin after Close = %v", err)
	}
	if err := s.Commit(writer); !errors.Is(err, dberr.ErrTxnClosed) {
		t.Fatalf("Commit after Close = %v", err)
	}
	if _, _, err := writerRecords.Next(); !errors.Is(err, dberr.ErrTxnClosed) {
		t.Fatalf("writer cursor after Close = %v", err)
	}
	if got := s.db.Arena().Stats().ActiveReaders; got != 0 {
		t.Fatalf("closed store retained %d snapshots", got)
	}
}
