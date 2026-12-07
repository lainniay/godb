package e2e

import (
	"fmt"
	"path/filepath"
	"testing"

	accesspaged "github.com/lainniay/godb/internal/access/paged"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
	"github.com/lainniay/godb/internal/interpreter"
)

func setupBenchDB(b *testing.B, rows int) (execution.TxnManager, execution.Executor, interpreter.Interpreter, interpreter.Optimizer) {
	b.Helper()
	store, err := accesspaged.CreateStore(filepath.Join(b.TempDir(), "bench.db"))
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
	return mgr, exec, comp, opt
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
	mgr, exec, comp, opt := setupBenchDB(b, 2000)
	sql := "SELECT u.id, o.amount FROM users u INNER JOIN orders o ON u.id = o.user_id"
	benchSQLQuery(b, mgr, exec, comp, opt, sql, true)
}

func BenchmarkSQLTopNSort(b *testing.B) {
	mgr, exec, comp, opt := setupBenchDB(b, 5000)
	b.Run("TopN_Limit10", func(b *testing.B) {
		benchSQLQuery(b, mgr, exec, comp, opt, "SELECT id, score FROM users ORDER BY score DESC LIMIT 10 OFFSET 5", true)
	})
	b.Run("FullSort", func(b *testing.B) {
		benchSQLQuery(b, mgr, exec, comp, opt, "SELECT id, score FROM users ORDER BY score DESC", true)
	})
}

func BenchmarkSQLOrderedIndexLimit(b *testing.B) {
	mgr, exec, comp, opt := setupBenchDB(b, 5000)
	sql := "SELECT id, score FROM users ORDER BY score LIMIT 10"
	b.Run("Optimized_OrderedIndex", func(b *testing.B) {
		benchSQLQuery(b, mgr, exec, comp, opt, sql, true)
	})
	b.Run("Unoptimized_SeqScanTopN", func(b *testing.B) {
		benchSQLQuery(b, mgr, exec, comp, opt, sql, false)
	})
}

func BenchmarkSQLCompositePrefixRangeOrder(b *testing.B) {
	mgr, exec, comp, opt := setupBenchDB(b, 5000)
	sql := fmt.Sprintf("SELECT id, score FROM users WHERE group_id = 7 AND score >= 1000 AND score <= 3000 ORDER BY score")
	b.Run("Optimized_CompositeIndexNoSort", func(b *testing.B) {
		benchSQLQuery(b, mgr, exec, comp, opt, sql, true)
	})
	b.Run("Unoptimized_SeqScanFilterSort", func(b *testing.B) {
		benchSQLQuery(b, mgr, exec, comp, opt, sql, false)
	})
}
