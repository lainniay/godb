package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/access/paged"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/physical"
)

type ledgerFixture struct {
	store    *paged.Store
	path     string
	table    *access.TableSchema
	keys     []access.RowKey
	initial  map[string]datum.Row
	balances int64
}

func newLedger(t *testing.T, accounts int, opts physical.Options) ledgerFixture {
	t.Helper()
	f := ledgerFixture{
		path:    filepath.Join(t.TempDir(), "ledger.db"),
		keys:    make([]access.RowKey, accounts),
		initial: make(map[string]datum.Row, accounts),
	}
	var err error
	f.store, err = paged.CreateStoreWithOptions(f.path, opts)
	mustOK(t, err)
	t.Cleanup(func() {
		if err := f.store.Close(); err != nil {
			t.Error(err)
		}
	})
	tx := beginLedgerTxn(t, f.store)
	f.table, err = f.store.CreateTable(tx, &access.TableSchema{
		Name: "concurrent_accounts",
		Columns: []access.ColumnSchema{
			{Name: "id", Type: datum.TypeInt, PrimaryKey: true},
			{Name: "balance", Type: datum.TypeInt, NotNull: true},
			{Name: "revision", Type: datum.TypeInt, NotNull: true},
		},
	})
	mustOK(t, err)
	_, err = f.store.CreateIndex(tx, indexSpec(f.table, "accounts_by_balance", false, 1))
	mustOK(t, err)
	_, err = f.store.CreateIndex(tx, indexSpec(f.table, "accounts_by_revision", false, 2, 1))
	mustOK(t, err)
	f.table, err = f.store.GetTableByID(tx, f.table.ID)
	mustOK(t, err)
	const initialBalance = 1000
	for i := range accounts {
		row := ledgerRow(int64(i), initialBalance, 0)
		key, err := f.store.Insert(tx, f.table.ID, row)
		mustOK(t, err)
		f.keys[i] = key
		f.initial[string(key)] = row
		f.balances += initialBalance
	}
	mustOK(t, f.store.Commit(tx))
	return f
}

func beginLedgerTxn(t *testing.T, store *paged.Store) access.Txn {
	t.Helper()
	tx, err := store.Begin()
	mustOK(t, err)
	return tx
}

func ledgerRow(id, balance, revision int64) datum.Row {
	return datum.Row{datum.IntValue(id), datum.IntValue(balance), datum.IntValue(revision)}
}

func checkLedger(store *paged.Store, tx access.Txn, table *access.TableSchema, want map[string]datum.Row, wantTotal int64) error {
	rows, err := records(store, tx, table.ID)
	if err != nil {
		return err
	}
	if len(rows) != len(want) {
		return fmt.Errorf("account count = %d, want %d", len(rows), len(want))
	}
	seen := make(map[string]struct{}, len(rows))
	var total int64
	for _, entry := range rows {
		key := string(entry.Key)
		_, duplicate := seen[key]
		if duplicate || !sameRow(entry.Row, want[key]) {
			return fmt.Errorf("account %x = %v (duplicate %v), want %v", entry.Key, entry.Row, duplicate, want[key])
		}
		seen[key] = struct{}{}
		total += entry.Row[1].Int
	}
	if total != wantTotal {
		return fmt.Errorf("account total = %d, want %d", total, wantTotal)
	}
	return assertIndexConsistency(store, tx, table, rows)
}

func TestConcurrentSWMRSnapshotIsolation(t *testing.T) {
	const readers, rounds = 8, 24
	f := newLedger(t, 24, physical.Options{DisableAutoCheckpoint: true})
	snapshotLSN := f.store.Stats().CommittedLSN
	ctx, cancel := context.WithCancel(t.Context())
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()

	initialChecks := make(chan error, readers)
	debitChecks := make(chan error, readers)
	finalChecks := make(chan error, 2*readers)
	halfTransfer := make(chan struct{})
	resumeTransfer := make(chan struct{})
	checkpointed := make(chan struct{})
	for i := range readers {
		tx := beginLedgerTxn(t, f.store)
		workers.Go(func() {
			check := func() error {
				if err := checkLedger(f.store, tx, f.table, f.initial, f.balances); err != nil {
					return fmt.Errorf("snapshot %d: %w", i, err)
				}
				return nil
			}
			initialChecks <- check()
			select {
			case <-ctx.Done():
				return
			case <-halfTransfer:
			}
			debitChecks <- check()
			for {
				select {
				case <-ctx.Done():
					return
				case <-checkpointed:
					finalChecks <- check()
					finalChecks <- f.store.Commit(tx)
					return
				default:
				}
				if err := check(); err != nil {
					finalChecks <- err
					return
				}
			}
		})
	}
	for range readers {
		mustOK(t, <-initialChecks)
	}

	expected := maps.Clone(f.initial)
	writerDone := make(chan error, 1)
	workers.Go(func() {
		rotateKey := f.keys[len(f.keys)-1]
		for round := range rounds {
			fromKey, toKey := f.keys[round%8], f.keys[8+round%8]
			from, to := expected[string(fromKey)].Clone(), expected[string(toKey)].Clone()
			amount, revision := int64(1+round%5), int64(round+1)
			from[1], from[2] = datum.IntValue(from[1].Int-amount), datum.IntValue(revision)
			to[1], to[2] = datum.IntValue(to[1].Int+amount), datum.IntValue(revision)
			replacement := ledgerRow(1000+revision, expected[string(rotateKey)][1].Int, revision)
			var replacementKey access.RowKey
			if err := f.store.Batch(func(tx access.Txn) error {
				if err := f.store.Update(tx, f.table.ID, fromKey, from); err != nil {
					return err
				}
				if round == 0 {
					close(halfTransfer)
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-resumeTransfer:
					}
				}
				if err := f.store.Update(tx, f.table.ID, toKey, to); err != nil {
					return err
				}
				if err := f.store.Delete(tx, f.table.ID, rotateKey); err != nil {
					return err
				}
				var err error
				replacementKey, err = f.store.Insert(tx, f.table.ID, replacement)
				return err
			}); err != nil {
				writerDone <- fmt.Errorf("transfer %d: %w", round, err)
				return
			}
			expected[string(fromKey)], expected[string(toKey)] = from, to
			delete(expected, string(rotateKey))
			expected[string(replacementKey)] = replacement
			rotateKey = replacementKey
			if round%8 == 7 {
				if err := f.store.Checkpoint(); err != nil {
					writerDone <- fmt.Errorf("checkpoint after transfer %d: %w", round, err)
					return
				}
			}
		}
		writerDone <- nil
	})

	select {
	case <-halfTransfer:
	case err := <-writerDone:
		t.Fatalf("writer finished before the first debit: %v", err)
	}
	for range readers {
		mustOK(t, <-debitChecks)
	}
	duringDebit := beginLedgerTxn(t, f.store)
	mustOK(t, checkLedger(f.store, duringDebit, f.table, f.initial, f.balances))
	mustOK(t, f.store.Commit(duringDebit))
	close(resumeTransfer)
	mustOK(t, <-writerDone)
	if stats := f.store.Stats(); stats.CheckpointLSN != snapshotLSN || stats.CommittedLSN != snapshotLSN+rounds || stats.ActiveReaders != readers {
		t.Fatalf("after concurrent transfers: %+v, want checkpoint %d, %d commits and %d active readers", stats, snapshotLSN, rounds, readers)
	}
	close(checkpointed)
	for range 2 * readers {
		mustOK(t, <-finalChecks)
	}

	fresh := beginLedgerTxn(t, f.store)
	mustOK(t, checkLedger(f.store, fresh, f.table, expected, f.balances))
	mustOK(t, f.store.Commit(fresh))
	mustOK(t, f.store.Checkpoint())
	if stats := f.store.Stats(); stats.CheckpointLSN != stats.CommittedLSN || stats.ActiveReaders != 0 {
		t.Fatalf("checkpoint did not catch up after all snapshots ended: %+v", stats)
	}
}

func TestConcurrentDeferredWriteUpgrade(t *testing.T) {
	const contenders = 16
	f := newLedger(t, 1, physical.Options{DisableAutoCheckpoint: true})
	key := f.keys[0]
	initial := f.initial[string(key)]
	interactiveRow, batchRow := ledgerRow(0, 1000, 1), ledgerRow(0, 1000, 2)

	txns := concurrentLedgerTxns(t, f.store, contenders)
	winner := raceLedgerUpgrades(t, f, txns, interactiveRow, initial, true)
	if err := f.store.Batch(func(access.Txn) error {
		return errors.New("batch callback ran while interactive writer was active")
	}); !errors.Is(err, dberr.ErrTxnConflict) {
		t.Fatalf("batch with an active interactive writer = %v, want %v", err, dberr.ErrTxnConflict)
	}
	mustOK(t, f.store.Commit(txns[winner]))
	for i, tx := range txns {
		if i == winner {
			continue
		}
		err := f.store.Update(tx, f.table.ID, key, batchRow)
		if !errors.Is(err, dberr.ErrTxnConflict) {
			t.Fatalf("stale contender %d write = %v, want %v", i, err, dberr.ErrTxnConflict)
		}
		mustOK(t, checkLedger(f.store, tx, f.table, f.initial, f.balances))
		mustOK(t, f.store.Commit(tx))
	}

	txns = concurrentLedgerTxns(t, f.store, contenders)
	started := make(chan struct{})
	release := make(chan struct{})
	batchDone := make(chan error, 1)
	var worker sync.WaitGroup
	defer worker.Wait()
	releaseBatch := sync.OnceFunc(func() {
		close(release)
	})
	defer releaseBatch()
	worker.Go(func() {
		batchDone <- f.store.Batch(func(tx access.Txn) error {
			if err := f.store.Update(tx, f.table.ID, key, batchRow); err != nil {
				return err
			}
			close(started)
			<-release
			return nil
		})
	})
	select {
	case <-started:
	case err := <-batchDone:
		t.Fatalf("batch finished before the contention phase: %v", err)
	}
	raceLedgerUpgrades(t, f, txns, initial, interactiveRow, false)
	releaseBatch()
	mustOK(t, <-batchDone)
	for _, tx := range txns {
		mustOK(t, checkLedger(f.store, tx, f.table, map[string]datum.Row{string(key): interactiveRow}, f.balances))
		mustOK(t, f.store.Rollback(tx))
	}
	fresh := beginLedgerTxn(t, f.store)
	mustOK(t, checkLedger(f.store, fresh, f.table, map[string]datum.Row{string(key): batchRow}, f.balances))
	mustOK(t, f.store.Commit(fresh))
	if got := f.store.Stats().ActiveReaders; got != 0 {
		t.Fatalf("%d readers still active after contention", got)
	}
}

func concurrentLedgerTxns(t *testing.T, store *paged.Store, count int) []access.Txn {
	t.Helper()
	txns := make([]access.Txn, count)
	for i := range txns {
		txns[i] = beginLedgerTxn(t, store)
	}
	return txns
}

func raceLedgerUpgrades(t *testing.T, f ledgerFixture, txns []access.Txn, write, snapshot datum.Row, wantWinner bool) int {
	t.Helper()
	key := f.keys[0]
	start := make(chan struct{})
	failures := make([]error, len(txns))
	var workers sync.WaitGroup
	for i, tx := range txns {
		workers.Go(func() {
			<-start
			failures[i] = f.store.Update(tx, f.table.ID, key, write)
		})
	}
	close(start)
	workers.Wait()

	winner := -1
	for i, err := range failures {
		want := snapshot
		switch {
		case err == nil:
			if winner != -1 || !wantWinner {
				t.Fatalf("unexpected successful upgrade by contender %d, previous winner %d", i, winner)
			}
			winner, want = i, write
		case !errors.Is(err, dberr.ErrTxnConflict):
			t.Fatalf("contender %d: Update = %v, want %v", i, err, dberr.ErrTxnConflict)
		}
		got, found, err := f.store.Get(txns[i], f.table.ID, key)
		if err != nil || !found || !sameRow(got, want) {
			t.Fatalf("contender %d: Get after Update = %v, %t, %v, want %v", i, got, found, err, want)
		}
	}
	if wantWinner && winner == -1 {
		t.Fatal("no contender upgraded from the current snapshot")
	}
	return winner
}

func TestConcurrentGroupCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const writers, commitsPerWriter, rowsPerCommit = 24, 8, 3
		f := newLedger(t, 0, physical.Options{
			DisableAutoCheckpoint: true,
			GroupCommitDelay:      2 * time.Millisecond,
			GroupCommitMaxBatch:   writers,
		})
		before := f.store.Stats()
		var (
			workers  sync.WaitGroup
			failures [writers]error
			keys     [writers][commitsPerWriter][rowsPerCommit]access.RowKey
		)
		start := make(chan struct{})
		rowFor := func(writer, batch, row int) datum.Row {
			id := int64((writer*commitsPerWriter+batch)*rowsPerCommit + row + 1)
			return ledgerRow(id, 2*id, int64(writer))
		}
		for writer := range writers {
			workers.Go(func() {
				<-start
				for batch := range commitsPerWriter {
					if err := f.store.Batch(func(tx access.Txn) error {
						for row := range rowsPerCommit {
							key, err := f.store.Insert(tx, f.table.ID, rowFor(writer, batch, row))
							if err != nil {
								return err
							}
							keys[writer][batch][row] = key
						}
						return nil
					}); err != nil {
						failures[writer] = fmt.Errorf("writer %d batch %d: %w", writer, batch, err)
						return
					}
				}
			})
		}
		close(start)
		workers.Wait()
		for _, err := range failures {
			mustOK(t, err)
		}
		after := f.store.Stats()
		commits := after.FlushedCommits - before.FlushedCommits
		batches := after.FlushBatches - before.FlushBatches
		if commits != writers*commitsPerWriter || batches == 0 || commits <= batches {
			t.Fatalf("flushed %d commits in %d batches, want %d commits with coalescing", commits, batches, writers*commitsPerWriter)
		}
		expected := make(map[string]datum.Row, writers*commitsPerWriter*rowsPerCommit)
		var total int64
		for writer := range writers {
			for batch := range commitsPerWriter {
				for row, key := range keys[writer][batch] {
					value := rowFor(writer, batch, row)
					expected[string(key)] = value
					total += value[1].Int
				}
			}
		}
		if len(expected) != writers*commitsPerWriter*rowsPerCommit {
			t.Fatalf("successful inserts reused row keys: got %d distinct keys", len(expected))
		}
		check := func(store *paged.Store) {
			t.Helper()
			tx := beginLedgerTxn(t, store)
			table, err := store.GetTableByID(tx, f.table.ID)
			mustOK(t, err)
			if table.Name != f.table.Name || len(table.Indexes) != len(f.table.Indexes) {
				t.Fatalf("ledger metadata changed: %+v", table)
			}
			mustOK(t, checkLedger(store, tx, f.table, expected, total))
			mustOK(t, store.Commit(tx))
		}
		check(f.store)
		mustOK(t, f.store.Close())
		reopened, err := paged.OpenStore(f.path)
		mustOK(t, err)
		defer func() {
			if err := reopened.Close(); err != nil {
				t.Error(err)
			}
		}()
		check(reopened)
	})
}
