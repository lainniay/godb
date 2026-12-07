package interpreter_test

import (
	"testing"

	accessmvp "github.com/lainniay/godb/internal/access/mvp"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
	"github.com/lainniay/godb/internal/interpreter"
)

type optimizerFixture struct {
	compiler  interpreter.Interpreter
	optimizer interpreter.Optimizer
	manager   execution.TxnManager
	txn       execution.TxnContext
	executor  execution.Executor
}

func newOptimizerFixture(t *testing.T, indexes ...string) *optimizerFixture {
	t.Helper()
	store := accessmvp.NewStore()
	manager := execution.NewTxnManager(store)
	txn, err := manager.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := manager.Rollback(txn); err != nil {
			t.Error(err)
		}
	})
	f := &optimizerFixture{compiler: interpreter.NewInterpreter(), optimizer: interpreter.NewOptimizer(), manager: manager, txn: txn, executor: execution.NewExecutor(store, manager)}
	f.execute(t, "CREATE TABLE samples (id INT PRIMARY KEY, name TEXT, age INT, score FLOAT, active BOOL)", false)
	f.execute(t, "INSERT INTO samples VALUES (1, 'A', 18, 10.0, TRUE), (2, 'A', 20, 20.0, FALSE), (3, 'B', 25, NULL, TRUE), (4, NULL, NULL, 40.0, NULL)", false)
	for _, sql := range indexes {
		f.execute(t, sql, false)
	}
	return f
}

func (f *optimizerFixture) compile(t *testing.T, sql string) plan.Plan {
	t.Helper()
	stmt, err := f.compiler.Compile(sql, f.txn.CatalogView())
	if err != nil {
		t.Fatal(err)
	}
	return stmt.(plan.Plan)
}

func (f *optimizerFixture) optimize(t *testing.T, p plan.Plan) plan.Plan {
	t.Helper()
	optimized, err := f.optimizer.Optimize(p, f.txn.CatalogView())
	if err != nil {
		t.Fatal(err)
	}
	return optimized
}

func (f *optimizerFixture) execute(t *testing.T, sql string, optimize bool) *execution.ExecResult {
	t.Helper()
	p := f.compile(t, sql)
	if optimize {
		p = f.optimize(t, p)
	}
	result, err := f.executor.Execute(f.txn, p)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return result
}

func indexScans(p plan.Plan) []*plan.IndexScanPlan {
	var result []*plan.IndexScanPlan
	query, ok := p.(plan.QueryPlan)
	if !ok {
		return result
	}
	if scan, ok := query.(*plan.IndexScanPlan); ok {
		result = append(result, scan)
	}
	for _, child := range query.Children() {
		result = append(result, indexScans(child)...)
	}
	return result
}
