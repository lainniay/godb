package paged

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/physical"
)

type storeBatchFixture struct {
	store *Store
	path  string
	table access.TableID
	index access.IndexID
	seed  access.RowKey
}

func seedStoreBatch(t testing.TB, opts physical.Options) storeBatchFixture {
	t.Helper()
	path := filepath.Join(t.TempDir(), "batch.db")
	arena, err := physical.CreateWithOptions(path, pageSize, opts)
	if err != nil {
		t.Fatal(err)
	}
	db, err := initializeDatabase(arena)
	if err != nil {
		arena.Close()
		t.Fatal(err)
	}
	s := newStore(db)
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	txn, err := s.Begin()
	if err != nil {
		t.Fatal(err)
	}
	table, err := s.CreateTable(txn, &access.TableSchema{
		Name: "batch_entries",
		Columns: []access.ColumnSchema{
			{
				Name:       "id",
				Type:       datum.TypeInt,
				PrimaryKey: true,
			},
			{
				Name:    "label",
				Type:    datum.TypeText,
				NotNull: true,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	index, err := s.CreateIndex(txn, &access.IndexSchema{
		Name:      "batch_entries_label",
		TableID:   table.ID,
		ColumnIDs: []access.ColumnID{table.Columns[1].ID},
	})
	if err != nil {
		t.Fatal(err)
	}
	key, err := s.Insert(txn, table.ID, batchRow(0, "0"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(txn); err != nil {
		t.Fatal(err)
	}
	return storeBatchFixture{
		store: s,
		path:  path,
		table: table.ID,
		index: index.ID,
		seed:  key,
	}
}

func batchRow(id int, label string) datum.Row {
	return datum.Row{datum.IntValue(int64(id)), datum.TextValue(label)}
}

func TestStoreBatchCoalescesIndexedWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const writers = 64
		f := seedStoreBatch(t, physical.Options{
			DisableAutoCheckpoint: true,
			GroupCommitMaxBatch:   writers,
			GroupCommitDelay:      time.Second,
		})
		s := f.store
		before := s.db.arena.Stats()
		type result struct {
			key access.RowKey
			err error
		}
		var results [writers]result
		var wg sync.WaitGroup
		for i := range writers {
			wg.Go(func() {
				results[i].err = s.Batch(func(txn access.Txn) error {
					key, err := s.Insert(txn, f.table, batchRow(i+1, strconv.Itoa(i+1)))
					results[i].key = key
					return err
				})
			})
		}
		wg.Wait()
		after := s.db.arena.Stats()
		if commits, batches := after.FlushedCommits-before.FlushedCommits, after.FlushBatches-before.FlushBatches; commits != writers || batches != 1 {
			t.Fatalf("flushed %d commits in %d batches, want %d commits in one batch", commits, batches, writers)
		}

		reader := beginStoreTest(t, s)
		for i, result := range results {
			if result.err != nil {
				t.Fatalf("Batch %d: %v", i, result.err)
			}
			row := batchRow(i+1, strconv.Itoa(i+1))
			requireSnapshotRow(t, s, reader, f.table, result.key, row)
			checkStoreTestIndex(t, s, reader, f.table, f.index, access.PointRange(row[1]), result.key)
		}
		if err := s.Rollback(reader); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStoreBatchConstraintFailuresRollbackOnlyTheirOwnWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const writers = 24
		f := seedStoreBatch(t, physical.Options{
			DisableAutoCheckpoint: true,
			GroupCommitDelay:      time.Second,
		})
		s := f.store
		before := s.db.arena.Stats()
		var (
			wg   sync.WaitGroup
			keys [writers]access.RowKey
			errs [writers]error
		)
		for i := range writers {
			wg.Go(func() {
				errs[i] = s.Batch(func(txn access.Txn) error {
					key, err := s.Insert(txn, f.table, batchRow(i+1, strconv.Itoa(i+1)))
					if err != nil {
						return err
					}
					keys[i] = key
					switch i % 3 {
					case 0:
						_, err = s.Insert(txn, f.table, batchRow(0, "duplicate"))
					case 1:
						_, err = s.Insert(txn, f.table, datum.Row{datum.IntValue(-1), datum.NullValue()})
					}
					return err
				})
			})
		}
		wg.Wait()
		after := s.db.arena.Stats()
		if commits, batches := after.FlushedCommits-before.FlushedCommits, after.FlushBatches-before.FlushBatches; commits != writers/3 || batches != 1 {
			t.Fatalf("flushed %d commits in %d batches, want %d commits in one batch", commits, batches, writers/3)
		}

		reader := beginStoreTest(t, s)
		defer s.Rollback(reader)
		requireSnapshotRow(t, s, reader, f.table, f.seed, batchRow(0, "0"))
		for i, err := range errs {
			row := batchRow(i+1, strconv.Itoa(i+1))
			switch i % 3 {
			case 0, 1:
				want := dberr.ErrDuplicateKey
				if i%3 == 1 {
					want = dberr.ErrNotNullViolation
				}
				if !errors.Is(err, want) || len(keys[i]) == 0 {
					t.Fatalf("Batch %d: got key %x and %v, want an insert followed by %v", i, keys[i], err, want)
				}
				checkStoreTestIndex(t, s, reader, f.table, f.index, access.PointRange(row[1]))
			case 2:
				if err != nil {
					t.Fatalf("Batch %d: %v", i, err)
				}
				requireSnapshotRow(t, s, reader, f.table, keys[i], row)
				checkStoreTestIndex(t, s, reader, f.table, f.index, access.PointRange(row[1]), keys[i])
			}
		}
		records, err := s.Scan(reader, f.table)
		if err != nil {
			t.Fatal(err)
		}
		defer records.Close()
		count := 0
		for {
			_, found, err := records.Next()
			if err != nil {
				t.Fatal(err)
			}
			if !found {
				break
			}
			count++
		}
		if want := 1 + writers/3; count != want {
			t.Fatalf("scan has %d rows, want %d", count, want)
		}
	})
}

func TestStoreCommitRejectsWriteUpgradePastStagedLSN(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := seedStoreBatch(t, physical.Options{
			DisableAutoCheckpoint: true,
			GroupCommitDelay:      time.Second,
		})
		s := f.store
		before := s.db.arena.Stats()
		stale := beginStoreTest(t, s)
		defer s.Rollback(stale)
		writer := beginStoreTest(t, s)
		if err := s.Update(writer, f.table, f.seed, batchRow(0, "first")); err != nil {
			t.Fatal(err)
		}
		if err := s.Batch(func(access.Txn) error {
			return errors.New("ran Batch while interactive writer was active")
		}); !errors.Is(err, dberr.ErrTxnConflict) {
			t.Fatalf("Batch with active interactive writer: %v", err)
		}
		committed := make(chan error, 1)
		go func() {
			committed <- s.Commit(writer)
		}()
		synctest.Wait()
		stats := s.db.arena.Stats()
		if stats.StagedLSN != before.CommittedLSN+1 || stats.CommittedLSN != before.CommittedLSN {
			t.Fatalf("Commit should be staged while awaiting WAL sync: %+v", stats)
		}
		requireBatchWaiting(t, committed)
		if err := s.Update(stale, f.table, f.seed, batchRow(0, "stale")); !errors.Is(err, dberr.ErrTxnConflict) {
			t.Fatalf("update with stale snapshot during staged Commit: %v", err)
		}
		reader := beginStoreTest(t, s)
		requireSnapshotRow(t, s, reader, f.table, f.seed, batchRow(0, "0"))
		checkStoreTestIndex(t, s, reader, f.table, f.index, access.PointRange(datum.TextValue("first")))
		if err := s.Rollback(reader); err != nil {
			t.Fatal(err)
		}

		batched := make(chan error, 1)
		go func() {
			batched <- s.Batch(func(txn access.Txn) error {
				row, found, err := s.Get(txn, f.table, f.seed)
				if err != nil || !found || !slices.Equal(row, batchRow(0, "first")) {
					return fmt.Errorf("Batch did not read its staged predecessor: %v, %v, %v", row, found, err)
				}
				return s.Update(txn, f.table, f.seed, batchRow(0, "second"))
			})
		}()
		synctest.Wait()
		stats = s.db.arena.Stats()
		if stats.StagedLSN != before.CommittedLSN+2 || stats.CommittedLSN != before.CommittedLSN {
			t.Fatalf("Batch did not enter the commit pipeline: %+v", stats)
		}
		requireBatchWaiting(t, batched)
		waitStoreBatch(t, committed)
		waitStoreBatch(t, batched)

		requireSnapshotRow(t, s, stale, f.table, f.seed, batchRow(0, "0"))
		fresh := beginStoreTest(t, s)
		defer s.Rollback(fresh)
		requireSnapshotRow(t, s, fresh, f.table, f.seed, batchRow(0, "second"))
		checkStoreTestIndex(t, s, fresh, f.table, f.index, access.PointRange(datum.TextValue("second")), f.seed)
		if err := s.Update(fresh, f.table, f.seed, batchRow(0, "fresh")); err != nil {
			t.Fatalf("fresh snapshot could not upgrade: %v", err)
		}
	})
}

func requireBatchWaiting(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("commit returned before WAL sync: %v", err)
	default:
	}
}

func waitStoreBatch(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Batch")
	}
}

func TestStoreBatchConcurrentSnapshotsAndCheckpoint(t *testing.T) {
	const writers, readers, commitsPerWriter = 16, 16, 8
	f := seedStoreBatch(t, physical.Options{
		WALCheckpointBytes:     1,
		DisableTimerCheckpoint: true,
	})
	s := f.store
	baseline := s.db.arena.Stats().CommittedLSN
	start, done := make(chan struct{}), make(chan struct{})
	failures := make(chan error, readers+writers)
	var writes, reads sync.WaitGroup
	for range writers {
		writes.Go(func() {
			<-start
			for range commitsPerWriter {
				if err := s.Batch(func(txn access.Txn) error {
					version, err := f.version(txn)
					if err != nil {
						return err
					}
					return s.Update(txn, f.table, f.seed, batchRow(0, strconv.Itoa(version+1)))
				}); err != nil {
					failures <- err
					return
				}
			}
		})
	}
	for range readers {
		reads.Go(func() {
			<-start
			for {
				if err := f.checkSnapshotVersion(baseline); err != nil {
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
	writes.Wait()
	close(done)
	reads.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	want := baseline + writers*commitsPerWriter
	if err := f.checkSnapshotVersion(baseline); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		stats := s.db.arena.Stats()
		if stats.CommittedLSN != want || stats.ActiveReaders != 0 {
			t.Fatalf("after concurrent transactions: %+v, want LSN %d and no readers", stats, want)
		}
		if stats.CheckpointLSN == want {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("automatic checkpoint did not reach LSN %d: %+v", want, stats)
		}
		time.Sleep(time.Millisecond)
	}
}

func (f storeBatchFixture) version(txn access.Txn) (int, error) {
	row, found, err := f.store.Get(txn, f.table, f.seed)
	if err != nil || !found || len(row) != 2 || row[0] != datum.IntValue(0) {
		return 0, fmt.Errorf("read version row: %v, %v, %v", row, found, err)
	}
	return strconv.Atoi(row[1].Text)
}

func (f storeBatchFixture) checkSnapshotVersion(baseline uint64) error {
	s := f.store
	txn, err := s.Begin()
	if err != nil {
		return err
	}
	defer s.Rollback(txn)
	version, err := f.version(txn)
	if err != nil {
		return err
	}
	if lsn := txn.(*pagedTxn).snap.lsn(); lsn != baseline+uint64(version) {
		return fmt.Errorf("snapshot at LSN %d read version %d, want version %d", lsn, version, lsn-baseline)
	}
	label := datum.TextValue(strconv.Itoa(version))
	iter, err := s.IndexScan(txn, f.table, f.index, access.UnboundedRange())
	if err != nil {
		return err
	}
	defer iter.Close()
	entry, found, err := iter.Next()
	if err != nil || !found || !entry.RowKey.Equal(f.seed) || !slices.Equal(entry.IndexKey, []datum.Value{label}) {
		return fmt.Errorf("snapshot version %d disagrees with index: %v, %v, %v", version, entry, found, err)
	}
	if entry, found, err := iter.Next(); err != nil || found {
		return fmt.Errorf("extra index entry for version %d: %v, %v, %v", version, entry, found, err)
	}
	return s.Commit(txn)
}

func TestStoreBatchCloseDrainsStagedWritesAndDiscardsActiveWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := seedStoreBatch(t, physical.Options{
			DisableAutoCheckpoint: true,
			GroupCommitDelay:      time.Hour,
		})
		s := f.store
		before := s.db.arena.Stats()
		reader := beginStoreTest(t, s)
		batched := make(chan error, 1)
		var stagedKey access.RowKey
		go func() {
			batched <- s.Batch(func(txn access.Txn) error {
				var err error
				stagedKey, err = s.Insert(txn, f.table, batchRow(1, "staged"))
				return err
			})
		}()
		synctest.Wait()
		if stats := s.db.arena.Stats(); stats.StagedLSN != before.CommittedLSN+1 || stats.CommittedLSN != before.CommittedLSN {
			t.Fatalf("expected a staged commit before Close: %+v", stats)
		}
		requireBatchWaiting(t, batched)

		active := make(chan error, 1)
		resume := make(chan struct{})
		release := sync.OnceFunc(func() {
			close(resume)
		})
		defer release()
		go func() {
			active <- s.Batch(func(txn access.Txn) error {
				if _, err := s.Insert(txn, f.table, batchRow(2, "discarded")); err != nil {
					return err
				}
				<-resume
				return nil
			})
		}()
		synctest.Wait()
		requireBatchWaiting(t, active)
		queued := make(chan error, 1)
		go func() {
			queued <- s.Batch(func(access.Txn) error {
				return errors.New("queued callback ran after Close started")
			})
		}()
		closed := make(chan error, 1)
		go func() {
			closed <- s.Close()
		}()
		waitStoreBatch(t, closed)
		waitStoreBatch(t, batched)
		release()
		select {
		case err := <-active:
			if !errors.Is(err, dberr.ErrTxnClosed) {
				t.Fatalf("active Batch after Close: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("active Batch did not finish after Close")
		}
		select {
		case err := <-queued:
			if !errors.Is(err, dberr.ErrArenaClosed) {
				t.Fatalf("queued Batch after Close: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("queued Batch did not finish after Close")
		}
		if _, _, err := s.Get(reader, f.table, f.seed); !errors.Is(err, dberr.ErrTxnClosed) {
			t.Fatalf("snapshot remained usable after Close: %v", err)
		}
		if stats := s.db.arena.Stats(); stats.ActiveReaders != 0 || stats.CommittedLSN != before.CommittedLSN+1 {
			t.Fatalf("after Close: %+v", stats)
		}

		reopened, err := OpenStore(f.path)
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		txn := beginStoreTest(t, reopened)
		requireSnapshotRow(t, reopened, txn, f.table, stagedKey, batchRow(1, "staged"))
		checkStoreTestIndex(t, reopened, txn, f.table, f.index, access.PointRange(datum.TextValue("staged")), stagedKey)
		checkStoreTestIndex(t, reopened, txn, f.table, f.index, access.PointRange(datum.TextValue("discarded")))
	})
}

func TestStoreBatchCallbackPanicRollsBackAndPropagates(t *testing.T) {
	f := seedStoreBatch(t, physical.Options{})
	s := f.store
	marker := errors.New("Batch callback panic")
	result := func() (caught any) {
		defer func() {
			caught = recover()
		}()
		if err := s.Batch(func(txn access.Txn) error {
			if _, err := s.Insert(txn, f.table, batchRow(1, "discarded")); err != nil {
				return err
			}
			panic(marker)
		}); err != nil {
			t.Fatal(err)
		}
		return nil
	}()
	if result != marker {
		t.Fatalf("recovered %v, want callback panic", result)
	}
	if err := s.Batch(func(txn access.Txn) error {
		_, err := s.Insert(txn, f.table, batchRow(1, "kept"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	reader := beginStoreTest(t, s)
	checkStoreTestIndex(t, s, reader, f.table, f.index, access.PointRange(datum.TextValue("discarded")))
}

func TestStoreBatchCallbackCanEndItsTransaction(t *testing.T) {
	f := seedStoreBatch(t, physical.Options{})
	s := f.store
	before := s.db.arena.Stats().CommittedLSN
	kept, discarded := batchRow(1, "kept"), batchRow(2, "discarded")
	var key access.RowKey
	if err := s.Batch(func(txn access.Txn) error {
		var err error
		key, err = s.Insert(txn, f.table, kept)
		if err != nil {
			return err
		}
		return s.Commit(txn)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Batch(func(txn access.Txn) error {
		if _, err := s.Insert(txn, f.table, discarded); err != nil {
			return err
		}
		return s.Rollback(txn)
	}); err != nil {
		t.Fatal(err)
	}
	if lsn := s.db.arena.Stats().CommittedLSN; lsn != before+1 {
		t.Fatalf("callback ended its own txn at LSN %d, want %d", lsn, before+1)
	}
	reader := beginStoreTest(t, s)
	defer s.Rollback(reader)
	requireSnapshotRow(t, s, reader, f.table, key, kept)
	checkStoreTestIndex(t, s, reader, f.table, f.index, access.PointRange(discarded[1]))
}

func TestStoreWALStageFailureRetriesCommitAndRollsBackBatch(t *testing.T) {
	f := seedStoreBatch(t, physical.Options{})
	if err := f.store.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := OpenStore(f.path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	block := f.path + "-wal.next"
	if err := os.Mkdir(block, 0o700); err != nil {
		t.Fatal(err)
	}
	blocker := filepath.Join(block, "blocker")
	if err := os.WriteFile(blocker, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	var inserted bool
	err = s.Batch(func(txn access.Txn) error {
		_, err := s.Insert(txn, f.table, batchRow(1, "discarded"))
		inserted = err == nil
		return err
	})
	if !inserted || err == nil || errors.Is(err, dberr.ErrCommitUncertain) {
		t.Fatalf("Batch with blocked WAL: inserted %v, got %v, want a definite stage failure", inserted, err)
	}
	writer := beginStoreTest(t, s)
	row := batchRow(1, "kept")
	key, err := s.Insert(writer, f.table, row)
	if err != nil {
		t.Fatal(err)
	}
	checkStoreTestIndex(t, s, writer, f.table, f.index, access.PointRange(datum.TextValue("discarded")))
	if err := s.Commit(writer); err == nil || errors.Is(err, dberr.ErrCommitUncertain) {
		t.Fatalf("Commit with blocked WAL: got %v, want a definite stage failure", err)
	}
	requireSnapshotRow(t, s, writer, f.table, key, row)
	reader := beginStoreTest(t, s)
	defer s.Rollback(reader)
	requireSnapshotRow(t, s, reader, f.table, key, nil)
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(writer); err != nil {
		t.Fatalf("Commit retry after unblocking WAL: %v", err)
	}
	fresh := beginStoreTest(t, s)
	defer s.Rollback(fresh)
	requireSnapshotRow(t, s, fresh, f.table, key, row)
	checkStoreTestIndex(t, s, fresh, f.table, f.index, access.PointRange(row[1]), key)
}

func TestStoreUncertainCommitClosesActiveTransactions(t *testing.T) {
	f := seedStoreBatch(t, physical.Options{})
	s := f.store
	reader, writer := beginStoreTest(t, s), beginStoreTest(t, s)
	records, err := s.Scan(reader, f.table)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(writer, f.table, f.seed, batchRow(0, "discarded")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	done <- dberr.ErrCommitUncertain
	if err := s.waitCommit(done, nil); !errors.Is(err, dberr.ErrCommitUncertain) {
		t.Fatalf("WAL result: %v", err)
	}
	if _, err := s.Begin(); !errors.Is(err, dberr.ErrArenaClosed) {
		t.Fatalf("Begin after uncertain commit: %v", err)
	}
	if err := s.Commit(writer); !errors.Is(err, dberr.ErrTxnClosed) {
		t.Fatalf("active writer after uncertain commit: %v", err)
	}
	if _, _, err := records.Next(); !errors.Is(err, dberr.ErrTxnClosed) {
		t.Fatalf("snapshot cursor after uncertain commit: %v", err)
	}
	if n := s.db.arena.Stats().ActiveReaders; n != 0 {
		t.Fatalf("%d snapshots retained after uncertain commit", n)
	}
}

func TestBatchCallbackUncertainErrorRollsBack(t *testing.T) {
	f := seedStoreSnapshot(t, 0, 0)
	var key access.RowKey
	err := f.store.Batch(func(txn access.Txn) error {
		var err error
		key, err = f.store.Insert(txn, f.table.ID, datum.Row{datum.IntValue(1), datum.TextValue("callback")})
		if err != nil {
			return err
		}
		return dberr.ErrCommitUncertain
	})
	if !errors.Is(err, dberr.ErrCommitUncertain) {
		t.Fatalf("callback error = %v", err)
	}
	reader := beginStoreTest(t, f.store)
	requireSnapshotRow(t, f.store, reader, f.table.ID, key, nil)
	if err := f.store.Commit(reader); err != nil {
		t.Fatal(err)
	}
}
