package interpreter_test

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/lainniay/godb/internal/execution/plan"
)

// TestOptimizerExecutionEquivalence 用真实执行器验证优化前后行值、类型及 NULL 一致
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

// TestOptimizerPreservesEvaluationErrors 验证不会通过折叠或下推隐藏除零错误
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

// TestOptimizerMutationEquivalence 验证索引和表达式优化不改变写入结果及物化隔离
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
