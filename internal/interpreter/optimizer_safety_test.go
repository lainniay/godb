package interpreter_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

type optimizerCatalog struct {
	access.CatalogView
	table *access.TableSchema
	err   error
}

// GetTableByID 为能力和错误测试提供独立的只读目录结果
func (c optimizerCatalog) GetTableByID(id access.TableID) (*access.TableSchema, error) {
	return c.table, c.err
}

// TestOptimizerCapabilitiesAndCatalogErrors 验证索引能力限制、版本复核和错误传播
func TestOptimizerCapabilitiesAndCatalogErrors(t *testing.T) {
	f := newOptimizerFixture(t, "CREATE INDEX idx_age ON samples (age)")
	table, err := f.txn.CatalogView().GetTableByName("samples")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		capabilities access.IndexCapabilities
		condition    string
		indexed      bool
	}{
		{access.IndexCapabilities{EqualityLookup: true}, "age = 20", true},
		{access.IndexCapabilities{EqualityLookup: true}, "age > 20", false},
		{access.IndexCapabilities{RangeScan: true}, "age > 20", true},
		{access.IndexCapabilities{}, "age = 20", false},
	} {
		copy := *table
		copy.Indexes = append([]access.IndexSchema(nil), table.Indexes...)
		for i := range copy.Indexes {
			copy.Indexes[i].Capabilities = tc.capabilities
		}
		optimized, err := f.optimizer.Optimize(f.compile(t, "SELECT id FROM samples WHERE "+tc.condition), optimizerCatalog{table: &copy})
		if err != nil {
			t.Fatal(err)
		}
		if (len(indexScans(optimized)) > 0) != tc.indexed {
			t.Fatal("optimizer ignored declared index capabilities")
		}
	}
	for _, condition := range []string{"age = 20", "age >= 20 AND age <= 20"} {
		copy := *table
		copy.Indexes = append([]access.IndexSchema(nil), table.Indexes...)
		for i := range copy.Indexes {
			copy.Indexes[i].Capabilities = access.IndexCapabilities{RangeScan: true}
		}
		optimized, err := f.optimizer.Optimize(f.compile(t, "SELECT id FROM samples WHERE "+condition), optimizerCatalog{CatalogView: f.txn.CatalogView(), table: &copy})
		if err != nil {
			t.Fatal(err)
		}
		if len(indexScans(optimized)) != 0 {
			t.Fatal("point lookup selected without equality capability")
		}
	}
	stale := *table
	stale.Version++
	for _, tc := range []struct {
		catalog access.CatalogView
		want    error
	}{
		{optimizerCatalog{err: dberr.ErrTxnClosed}, dberr.ErrTxnClosed},
		{optimizerCatalog{table: &stale}, dberr.ErrSchemaConflict},
	} {
		optimized, err := f.optimizer.Optimize(f.compile(t, "SELECT id FROM samples WHERE age = 20"), tc.catalog)
		if !errors.Is(err, tc.want) || optimized != nil {
			t.Fatalf("got (%T,%v), want nil,%v", optimized, err, tc.want)
		}
	}
}

// TestOptimizerImmutableAndIdempotent 验证各类表达式和子计划改写不污染输入且重复优化稳定
func TestOptimizerImmutableAndIdempotent(t *testing.T) {
	f := newOptimizerFixture(t, "CREATE INDEX idx_age ON samples (age)")
	for _, sql := range []string{
		"SELECT id, age + (2 * 3) AS n FROM samples WHERE age >= 18 AND age <= 25 ORDER BY n, n DESC LIMIT 2",
		"SELECT age, COUNT(*), SUM(id + (1 + 1)) FROM samples GROUP BY age HAVING COUNT(*) > 0 ORDER BY age",
		"SELECT l.id, r.id FROM samples l LEFT JOIN samples r ON l.id = r.id WHERE l.age >= 18 AND r.age <= 25",
		"UPDATE samples SET age = age + (1 + 1) WHERE age >= 18",
		"DELETE FROM samples WHERE age >= 18",
		"INSERT INTO samples SELECT id + 100, name, age, score, active FROM samples WHERE age >= 18",
	} {
		t.Run(sql, func(t *testing.T) {
			p := f.compile(t, sql)
			before, err := json.Marshal(p)
			if err != nil {
				t.Fatal(err)
			}
			first := f.optimize(t, p)
			second := f.optimize(t, first)
			after, err := json.Marshal(p)
			if err != nil || string(before) != string(after) {
				t.Fatal("input plan was modified")
			}
			if !reflect.DeepEqual(first, second) {
				t.Fatal("repeated optimization changed the plan")
			}
		})
	}
}

// TestOptimizerPaginationErrorBoundary 验证不能通过分页合并跳过原本必须求值的输入错误
func TestOptimizerPaginationErrorBoundary(t *testing.T) {
	for _, optimize := range []bool{false, true} {
		f := newOptimizerFixture(t)
		input := f.compile(t, "SELECT 1 / 0 FROM samples").(plan.QueryPlan)
		p := plan.Plan(&plan.LimitPlan{Input: &plan.LimitPlan{Input: input, Limit: 1}, Limit: 1, Offset: 2})
		if optimize {
			p = f.optimize(t, p)
		}
		if _, err := f.executor.Execute(f.txn, p); err == nil {
			t.Fatal("pagination optimization hid division by zero")
		}
	}
}

// TestOptimizerResidualFilters 验证未匹配索引的条件和 OR 条件仍参与最终筛选
func TestOptimizerResidualFilters(t *testing.T) {
	f := newOptimizerFixture(t, "CREATE INDEX idx_age ON samples (age)")
	for _, condition := range []string{"age = 20 OR age = 25", "age = 20 AND name = 'B'", "age = NULL"} {
		original := f.execute(t, "SELECT id FROM samples WHERE "+condition+" ORDER BY id", false)
		optimized := f.execute(t, "SELECT id FROM samples WHERE "+condition+" ORDER BY id", true)
		if !reflect.DeepEqual(original, optimized) {
			t.Fatal("residual predicate was lost")
		}
	}
	result := f.execute(t, "SELECT id FROM samples WHERE age = 20 OR age = 25 ORDER BY id", true)
	if len(result.Rows) != 2 || result.Rows[0][0] != datum.IntValue(2) || result.Rows[1][0] != datum.IntValue(3) {
		t.Fatal("unexpected OR result")
	}
}
