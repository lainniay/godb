package e2e_test

import (
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lainniay/godb/internal/access"
	accesspaged "github.com/lainniay/godb/internal/access/paged"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
	"github.com/lainniay/godb/internal/interpreter"
	"github.com/lainniay/godb/internal/physical"
)

func setupBenchDB(b *testing.B, rows int, opts physical.Options) (*accesspaged.Store, execution.TxnManager, execution.Executor, interpreter.Interpreter, interpreter.Optimizer) {
	b.Helper()
	store, err := accesspaged.CreateStoreWithOptions(filepath.Join(b.TempDir(), "bench.db"), opts)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := store.Close(); err != nil {
			b.Error(err)
		}
	})

	mgr := execution.NewTxnManager(store)
	exec := execution.NewExecutor(store, mgr)
	comp := interpreter.NewInterpreter()
	opt := interpreter.NewOptimizer()

	txn, err := mgr.Begin()
	if err != nil {
		b.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE TABLE users (id INT PRIMARY KEY, group_id INT NOT NULL, score INT NOT NULL)",
		"CREATE INDEX idx_users_group_score ON users (group_id, score)",
		"CREATE INDEX idx_users_score ON users (score)",
		"CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NOT NULL, amount INT NOT NULL)",
	} {
		stmt, err := comp.Compile(sql, txn.CatalogView())
		if err != nil {
			b.Fatal(err)
		}
		if _, err := exec.Execute(txn, stmt); err != nil {
			b.Fatal(err)
		}
	}

	usersTbl, err := txn.CatalogView().GetTableByName("users")
	if err != nil {
		b.Fatal(err)
	}
	ordersTbl, err := txn.CatalogView().GetTableByName("orders")
	if err != nil {
		b.Fatal(err)
	}
	for i := 1; i <= rows; i++ {
		groupID := int64(i % 50)
		score := int64((i * 7919) % rows)
		if _, err := store.Insert(txn.AccessTxn(), usersTbl.ID, datum.Row{
			datum.IntValue(int64(i)),
			datum.IntValue(groupID),
			datum.IntValue(score),
		}); err != nil {
			b.Fatal(err)
		}
		if _, err := store.Insert(txn.AccessTxn(), ordersTbl.ID, datum.Row{
			datum.IntValue(int64(i)),
			datum.IntValue(int64((i*31)%rows) + 1),
			datum.IntValue(int64(i * 10)),
		}); err != nil {
			b.Fatal(err)
		}
	}
	if err := mgr.Commit(txn); err != nil {
		b.Fatal(err)
	}
	return store, mgr, exec, comp, opt
}

func benchSQLQuery(b *testing.B, mgr execution.TxnManager, exec execution.Executor, comp interpreter.Interpreter, opt interpreter.Optimizer, sql string, optimize bool) {
	b.Helper()
	txn, err := mgr.Begin()
	if err != nil {
		b.Fatal(err)
	}
	defer mgr.Rollback(txn)

	stmt, err := comp.Compile(sql, txn.CatalogView())
	if err != nil {
		b.Fatal(err)
	}
	p := stmt.(plan.Plan)
	if optimize {
		p, err = opt.Optimize(p, txn.CatalogView())
		if err != nil {
			b.Fatal(err)
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := exec.Execute(txn, p); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSQLHashJoin(b *testing.B) {
	_, mgr, exec, comp, opt := setupBenchDB(b, 2000, physical.Options{})
	sql := "SELECT u.id, o.amount FROM users u INNER JOIN orders o ON u.id = o.user_id"
	benchSQLQuery(b, mgr, exec, comp, opt, sql, true)
}

func BenchmarkSQLTopNSort(b *testing.B) {
	_, mgr, exec, comp, opt := setupBenchDB(b, 5000, physical.Options{})
	b.Run("TopN_Limit10", func(b *testing.B) {
		benchSQLQuery(b, mgr, exec, comp, opt, "SELECT id, score FROM users ORDER BY score DESC LIMIT 10 OFFSET 5", true)
	})
	b.Run("FullSort", func(b *testing.B) {
		benchSQLQuery(b, mgr, exec, comp, opt, "SELECT id, score FROM users ORDER BY score DESC", true)
	})
}

func BenchmarkSQLOrderedIndexLimit(b *testing.B) {
	_, mgr, exec, comp, opt := setupBenchDB(b, 5000, physical.Options{})
	sql := "SELECT id, score FROM users ORDER BY score LIMIT 10"
	b.Run("Optimized_OrderedIndex", func(b *testing.B) {
		benchSQLQuery(b, mgr, exec, comp, opt, sql, true)
	})
	b.Run("Unoptimized_SeqScanTopN", func(b *testing.B) {
		benchSQLQuery(b, mgr, exec, comp, opt, sql, false)
	})
}

func BenchmarkSQLCompositePrefixRangeOrder(b *testing.B) {
	_, mgr, exec, comp, opt := setupBenchDB(b, 5000, physical.Options{})
	sql := "SELECT id, score FROM users WHERE group_id = 7 AND score >= 1000 AND score <= 3000 ORDER BY score"
	b.Run("Optimized_CompositeIndexNoSort", func(b *testing.B) {
		benchSQLQuery(b, mgr, exec, comp, opt, sql, true)
	})
	b.Run("Unoptimized_SeqScanFilterSort", func(b *testing.B) {
		benchSQLQuery(b, mgr, exec, comp, opt, sql, false)
	})
}

func BenchmarkSQLParallelSWMRReads(b *testing.B) {
	store, mgr, exec, comp, opt := setupBenchDB(b, 5000, physical.Options{
		BufferPoolPages:       1024,
		BufferPoolShards:      16,
		DisableAutoCheckpoint: true,
	})

	seedTxn, err := mgr.Begin()
	if err != nil {
		b.Fatal(err)
	}
	plans := make([]plan.Plan, 50)
	for g := range 50 {
		sql := fmt.Sprintf("SELECT id, score FROM users WHERE group_id = %d AND score >= 500 AND score <= 2500 ORDER BY score LIMIT 10", g)
		stmt, err := comp.Compile(sql, seedTxn.CatalogView())
		if err != nil {
			b.Fatal(err)
		}
		p, err := opt.Optimize(stmt.(plan.Plan), seedTxn.CatalogView())
		if err != nil {
			b.Fatal(err)
		}
		plans[g] = p
	}
	if err := mgr.Rollback(seedTxn); err != nil {
		b.Fatal(err)
	}

	// 预热 Buffer Pool 后在多核 Goroutine 上测试 SWMR 无锁并发读吞吐
	for g := range 50 {
		txn, err := mgr.Begin()
		if err != nil {
			b.Fatal(err)
		}
		if _, err := exec.Execute(txn, plans[g]); err != nil {
			b.Fatal(err)
		}
		_ = mgr.Rollback(txn)
	}

	before := store.Stats()
	var counter atomic.Uint64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			g := int(counter.Add(1) % 50)
			txn, err := mgr.Begin()
			if err != nil {
				b.Error(err)
				return
			}
			if _, err := exec.Execute(txn, plans[g]); err != nil {
				_ = mgr.Rollback(txn)
				b.Error(err)
				return
			}
			_ = mgr.Rollback(txn)
		}
	})
	b.StopTimer()
	after := store.Stats()
	hits := after.Hits - before.Hits
	misses := after.Misses - before.Misses
	if hits+misses > 0 {
		b.ReportMetric(100*float64(hits)/float64(hits+misses), "hit%")
	}
}

func BenchmarkSQLGroupCommitThroughput(b *testing.B) {
	runCase := func(b *testing.B, parallel bool, delay time.Duration) {
		store, _, _, _, _ := setupBenchDB(b, 0, physical.Options{
			GroupCommitDelay:      delay,
			GroupCommitMaxBatch:   64,
			DisableAutoCheckpoint: true,
		})
		var nextID atomic.Int64

		execInsert := func() error {
			id := nextID.Add(1)
			return store.Batch(func(tx access.Txn) error {
				tbl, err := store.GetTableByName(tx, "users")
				if err != nil {
					return err
				}
				_, err = store.Insert(tx, tbl.ID, datum.Row{
					datum.IntValue(id),
					datum.IntValue(id % 50),
					datum.IntValue((id * 31) % 5000),
				})
				return err
			})
		}

		before := store.Stats()
		b.ResetTimer()
		if parallel {
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if err := execInsert(); err != nil {
						b.Error(err)
						return
					}
				}
			})
		} else {
			for i := 0; i < b.N; i++ {
				if err := execInsert(); err != nil {
					b.Fatal(err)
				}
			}
		}
		b.StopTimer()
		after := store.Stats()
		commits := after.FlushedCommits - before.FlushedCommits
		batches := after.FlushBatches - before.FlushBatches
		if batches > 0 {
			b.ReportMetric(float64(commits)/float64(batches), "commits/flush")
		}
	}

	b.Run("Serial_NoCoalesce", func(b *testing.B) {
		runCase(b, false, 0)
	})
	b.Run("Parallel_GroupCommit_1ms", func(b *testing.B) {
		runCase(b, true, time.Millisecond)
	})
}
