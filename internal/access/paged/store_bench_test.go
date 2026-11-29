package paged

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
)

func BenchmarkStoreConcurrentRead(b *testing.B) {
	for _, tc := range []struct {
		name   string
		index  bool
		writer bool
	}{
		{
			name: "Get",
		},
		{
			name:  "IndexScan",
			index: true,
		},
		{
			name:   "GetWithWriter",
			writer: true,
		},
		{
			name:   "IndexScanWithWriter",
			index:  true,
			writer: true,
		},
	} {
		b.Run(tc.name, func(b *testing.B) {
			f := seedStoreSnapshot(b, 128, 64)
			s := f.store
			var worker, commits atomic.Uint64
			stop := make(chan struct{})
			done := make(chan error, 1)
			b.ReportAllocs()
			b.ResetTimer()
			if tc.writer {
				go benchmarkSnapshotWriter(f, stop, done, &commits)
			}
			b.RunParallel(func(pb *testing.PB) {
				cursor := worker.Add(1)
				var txn access.Txn
				for i := 0; pb.Next(); i++ {
					if i%64 == 0 {
						if txn != nil {
							if err := s.Commit(txn); err != nil {
								b.Error(err)
								return
							}
						}
						var err error
						txn, err = s.Begin()
						if err != nil {
							b.Error(err)
							return
						}
					}
					n := int(cursor % uint64(len(f.keys)))
					cursor += 97
					if err := benchmarkReadSnapshotRow(f, txn, n, tc.index); err != nil {
						b.Error(err)
						if err := s.Rollback(txn); err != nil {
							b.Error(err)
						}
						return
					}
				}
				if txn != nil {
					if err := s.Commit(txn); err != nil {
						b.Error(err)
					}
				}
			})
			b.StopTimer()
			if tc.writer {
				close(stop)
				if err := <-done; err != nil {
					b.Fatal(err)
				}
				b.ReportMetric(float64(commits.Load())/b.Elapsed().Seconds(), "commits/s")
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "reads/s")
		})
	}
}

func BenchmarkStoreBatchCommit(b *testing.B) {
	for _, workers := range []int{1, 8, 32, 64} {
		b.Run(fmt.Sprintf("%dWriters", workers), func(b *testing.B) {
			f := seedStoreSnapshot(b, 64, 0)
			s := f.store
			before := s.db.Arena().Stats()
			var wg sync.WaitGroup
			b.ReportAllocs()
			b.ResetTimer()
			for worker := range min(workers, b.N) {
				wg.Go(func() {
					labels := [2]datum.Value{datum.TextValue("first"), datum.TextValue("other")}
					label := worker % 2
					row := datum.Row{
						datum.IntValue(int64(worker)),
						labels[label],
					}
					update := func(txn access.Txn) error {
						return s.Update(txn, f.table.ID, f.keys[worker], row)
					}
					for i := worker; i < b.N; i += workers {
						if err := s.Batch(update); err != nil {
							b.Error(err)
							return
						}
						label = 1 - label
						row[1] = labels[label]
					}
				})
			}
			wg.Wait()
			b.StopTimer()
			after := s.db.Arena().Stats()
			commits := after.FlushedCommits - before.FlushedCommits
			batches := after.FlushBatches - before.FlushBatches
			if commits != uint64(b.N) || batches == 0 {
				b.Fatalf("flushed %d commits in %d batches, want %d commits", commits, batches, b.N)
			}
			b.ReportMetric(float64(commits)/b.Elapsed().Seconds(), "commits/s")
			b.ReportMetric(float64(commits)/float64(batches), "commits/fsync")
		})
	}
}

func benchmarkSnapshotWriter(f storeSnapshotFixture, stop <-chan struct{}, done chan<- error, commits *atomic.Uint64) {
	for i := 0; ; i++ {
		select {
		case <-stop:
			done <- nil
			return
		default:
		}
		if err := writeSnapshotFixture(f, i); err != nil {
			done <- err
			return
		}
		commits.Add(1)
	}
}

func benchmarkReadSnapshotRow(f storeSnapshotFixture, txn access.Txn, row int, index bool) error {
	s := f.store
	if !index {
		data, found, err := s.Get(txn, f.table.ID, f.keys[row])
		if err != nil || !found || len(data) != 2 || data[0] != datum.IntValue(int64(row)) {
			return fmt.Errorf("Get row %d: found = %v, %v", row, found, err)
		}
		return nil
	}

	iterator, err := s.IndexScan(txn, f.table.ID, f.table.Indexes[0].ID, access.PointRange(datum.IntValue(int64(row))))
	if err != nil {
		return err
	}
	entry, ok, err := iterator.Next()
	if err != nil || !ok || !entry.RowKey.Equal(f.keys[row]) {
		return errors.Join(fmt.Errorf("IndexScan row %d: found = %v, %v", row, ok, err), iterator.Close())
	}
	return iterator.Close()
}

func BenchmarkStoreBeginEnd(b *testing.B) {
	f := seedStoreSnapshot(b, 128, 64)
	b.ReportAllocs()
	for b.Loop() {
		txn, err := f.store.Begin()
		if err != nil {
			b.Fatal(err)
		}
		if err := f.store.Commit(txn); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStoreRecordEdit(b *testing.B) {
	for _, operation := range []string{"Update", "Delete"} {
		b.Run(operation, func(b *testing.B) {
			f := seedStoreSnapshot(b, 128, 64)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; {
				txn, err := f.store.Begin()
				if err != nil {
					b.Fatal(err)
				}
				n := min(len(f.keys), b.N-i)
				for j := range n {
					if operation == "Delete" {
						err = f.store.Delete(txn, f.table.ID, f.keys[j])
					} else {
						row := datum.Row{
							f.rows[j][0],
							datum.TextValue("replacement"),
						}
						err = f.store.Update(txn, f.table.ID, f.keys[j], row)
					}
					if err != nil {
						b.Fatal(err)
					}
				}
				if err := f.store.Rollback(txn); err != nil {
					b.Fatal(err)
				}
				i += n
			}
		})
	}
}
