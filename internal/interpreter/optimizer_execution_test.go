package interpreter_test

import (
	"fmt"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/lainniay/godb/internal/access"
	accessmvp "github.com/lainniay/godb/internal/access/mvp"
	accesspaged "github.com/lainniay/godb/internal/access/paged"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
	"github.com/lainniay/godb/internal/interpreter"
)

func TestOptimizerExecutionEquivalence(t *testing.T) {
	f := newOptimizerFixture(t, "CREATE INDEX idx_age ON samples (age)", "CREATE INDEX idx_pair ON samples (name, age)")
	queries := []string{
		"SELECT * FROM samples WHERE TRUE ORDER BY id",
		"SELECT 1 + 2 * 3 AS n, NULL AND FALSE AS b, NOT NULL AS c FROM samples ORDER BY id",
		"SELECT id FROM samples WHERE age > 18 AND age >= 20 AND age <= 25 ORDER BY id",
		"SELECT id FROM samples WHERE age > 25 AND age < 20 ORDER BY id",
		"SELECT id FROM samples WHERE age = 18 AND age = 20 ORDER BY id",
		"SELECT id FROM samples WHERE name = 'A' AND age = 20 ORDER BY id",
		"SELECT id FROM samples WHERE name = 'A' ORDER BY id",
		"SELECT id FROM samples WHERE age = NULL OR age = 20 ORDER BY id",
		"SELECT id FROM samples WHERE age >= 20 OR name IS NULL ORDER BY id",
		"SELECT id FROM samples ORDER BY age, age DESC, id LIMIT 2 OFFSET 1",
		"SELECT l.id, r.id FROM samples l INNER JOIN samples r ON l.id = r.id WHERE l.age >= 18 AND r.age <= 25 ORDER BY l.id",
		"SELECT l.id, r.id FROM samples l LEFT JOIN samples r ON l.age = r.age WHERE l.id >= 2 AND r.age IS NULL ORDER BY l.id, r.id",
		"SELECT age, COUNT(*) AS n, SUM(id + 0) FROM samples GROUP BY age HAVING COUNT(*) > 0 ORDER BY age",
	}
	for boundary := 17; boundary <= 26; boundary++ {
		for _, op := range []string{"=", "<", "<=", ">", ">="} {
			queries = append(queries, fmt.Sprintf("SELECT id FROM samples WHERE age %s %d ORDER BY id", op, boundary))
		}
	}
	for _, sql := range queries {
		t.Run(sql, func(t *testing.T) {
			original := f.execute(t, sql, false)
			optimized := f.execute(t, sql, true)
			if !reflect.DeepEqual(original, optimized) {
				t.Fatalf("optimized result differs: original=%+v optimized=%+v", original, optimized)
			}
		})
	}
}

func TestOptimizerPreservesEvaluationErrors(t *testing.T) {
	queries := []string{
		"SELECT 1 / 0 FROM samples",
		"SELECT id FROM samples WHERE FALSE AND 1 / 0 = 0",
		"SELECT id FROM samples WHERE age = 999 AND 1 / 0 = 0",
		"SELECT l.id FROM samples l INNER JOIN samples r ON 1 / 0 = 0 WHERE l.age = 999",
	}
	for _, sql := range queries {
		t.Run(sql, func(t *testing.T) {
			errors := make([]string, 2)
			for i, optimize := range []bool{false, true} {
				f := newOptimizerFixture(t, "CREATE INDEX idx_age ON samples (age)")
				p := f.compile(t, sql)
				if optimize {
					p = f.optimize(t, p)
				}
				_, err := f.executor.Execute(f.txn, p)
				if err == nil {
					t.Fatal("division error was lost")
				}
				errors[i] = err.Error()
			}
			if errors[0] != errors[1] {
				t.Fatalf("error changed: %v", errors)
			}
		})
	}
}

func TestOptimizerMutationEquivalence(t *testing.T) {
	var snapshots []any
	for _, optimize := range []bool{false, true} {
		f := newOptimizerFixture(t, "CREATE INDEX idx_age ON samples (age)")
		for _, sql := range []string{
			"UPDATE samples SET age = age + (1 + 1) WHERE age >= 18 AND age < 25",
			"DELETE FROM samples WHERE age = 25",
			"INSERT INTO samples SELECT id + 100, name, age, score, active FROM samples WHERE age >= 20",
		} {
			p := f.compile(t, sql)
			if optimize {
				p = f.optimize(t, p)
			}
			var input plan.QueryPlan
			switch p := p.(type) {
			case *plan.UpdatePlan:
				input = p.Input
			case *plan.DeletePlan:
				input = p.Input
			case *plan.InsertPlan:
				input = p.Input
			}
			if _, ok := input.(*plan.MaterializePlan); !ok {
				t.Fatal("materialization boundary removed")
			}
			if _, err := f.executor.Execute(f.txn, p); err != nil {
				t.Fatal(err)
			}
		}
		snapshots = append(snapshots, f.execute(t, "SELECT * FROM samples ORDER BY id", false))
	}
	if !reflect.DeepEqual(snapshots[0], snapshots[1]) {
		t.Fatal("optimized mutation changed the final database contents")
	}
}

func TestOptimizerCompositeAndOrderedEquivalenceEngines(t *testing.T) {
	engines := []struct {
		name string
		open func(t *testing.T) access.DataAccess
	}{
		{
			name: "mvp",
			open: func(t *testing.T) access.DataAccess {
				return accessmvp.NewStore()
			},
		},
		{
			name: "paged",
			open: func(t *testing.T) access.DataAccess {
				store, err := accesspaged.CreateStore(filepath.Join(t.TempDir(), "opt.db"))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := store.Close(); err != nil {
						t.Error(err)
					}
				})
				return store
			},
		},
	}

	queries := []string{
		"SELECT id, ts FROM events WHERE user_id = 1 ORDER BY ts",
		"SELECT id, ts FROM events WHERE user_id = 1 ORDER BY user_id, ts",
		"SELECT id, ts FROM events WHERE user_id = 1 AND ts >= 20 ORDER BY ts",
		"SELECT id, ts FROM events WHERE user_id = 1 AND ts > 20 ORDER BY ts",
		"SELECT id, ts FROM events WHERE user_id = 1 AND ts <= 30 ORDER BY ts",
		"SELECT id, ts FROM events WHERE user_id = 1 AND ts < 30 ORDER BY ts",
		"SELECT id, ts FROM events WHERE user_id = 1 AND ts >= 20 AND ts <= 30 ORDER BY ts",
		"SELECT id, ts FROM events WHERE user_id = 1 AND ts > 10 AND ts < 40 ORDER BY ts LIMIT 2 OFFSET 1",
		"SELECT id, val FROM events ORDER BY id LIMIT 4 OFFSET 1",
		"SELECT id, val FROM events ORDER BY val LIMIT 5 OFFSET 1",
		"SELECT id, name, age FROM nullable_pair WHERE name = 'A' ORDER BY id",
		"SELECT id, name, age FROM nullable_pair WHERE name = 'A' AND age >= 10 ORDER BY age, id",
		"SELECT id, name, age FROM nullable_pair WHERE name = 'A' AND age > 10 AND age < 30 ORDER BY age",
	}

	for _, engine := range engines {
		t.Run(engine.name, func(t *testing.T) {
			store := engine.open(t)
			mgr := execution.NewTxnManager(store)
			exec := execution.NewExecutor(store, mgr)
			comp := interpreter.NewInterpreter()
			opt := interpreter.NewOptimizer()

			run := func(txn execution.TxnContext, sql string, optimize bool) *execution.ExecResult {
				stmt, err := comp.Compile(sql, txn.CatalogView())
				if err != nil {
					t.Fatalf("%s compile: %v", sql, err)
				}
				p := stmt.(plan.Plan)
				if optimize {
					p, err = opt.Optimize(p, txn.CatalogView())
					if err != nil {
						t.Fatalf("%s optimize: %v", sql, err)
					}
				}
				res, err := exec.Execute(txn, p)
				if err != nil {
					t.Fatalf("%s execute: %v", sql, err)
				}
				return res
			}

			txn, err := mgr.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer mgr.Rollback(txn)

			for _, ddl := range []string{
				"CREATE TABLE events (id INT PRIMARY KEY, user_id INT NOT NULL, ts INT NOT NULL, val INT)",
				"CREATE INDEX idx_user_ts ON events (user_id, ts)",
				"CREATE INDEX idx_val ON events (val)",
				"INSERT INTO events VALUES (1, 1, 10, 50), (2, 1, 20, NULL), (3, 1, 30, 10), (4, 1, 40, 10), (5, 2, 15, 20), (6, 2, 25, NULL)",
				"CREATE TABLE nullable_pair (id INT PRIMARY KEY, name TEXT, age INT)",
				"CREATE INDEX idx_np ON nullable_pair (name, age)",
				"INSERT INTO nullable_pair VALUES (1, 'A', NULL), (2, 'A', 10), (3, 'A', 20), (4, 'A', 30), (5, 'B', 20)",
			} {
				run(txn, ddl, false)
			}

			for _, sql := range queries {
				t.Run(sql, func(t *testing.T) {
					orig := run(txn, sql, false)
					optRes := run(txn, sql, true)
					if !reflect.DeepEqual(orig.Rows, optRes.Rows) {
						t.Fatalf("mismatch on %s:\norig=%+v\nopt =%+v", sql, orig.Rows, optRes.Rows)
					}
				})
			}
		})
	}
}
