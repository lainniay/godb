package interpreter_test

import (
	"encoding/json"
	"math"
	"reflect"
	"testing"

	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

// TestOptimizerConstantFolding 验证常量折叠遵循算术优先级和三值逻辑
func TestOptimizerConstantFolding(t *testing.T) {
	f := newOptimizerFixture(t)
	p := f.compile(t, "SELECT 1 + 2 * 3 AS n, NULL AND FALSE AS b, NOT NULL AS c FROM samples")
	before, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	optimized := f.optimize(t, p).(*plan.ProjectPlan)
	want := []datum.Value{datum.IntValue(7), datum.BoolValue(false), datum.NullValue()}
	for i, expr := range optimized.Exprs {
		literal, ok := expr.(*plan.LiteralExpr)
		if !ok || literal.Value != want[i] {
			t.Fatalf("column %d did not fold: %#v", i, expr)
		}
	}
	after, err := json.Marshal(p)
	if err != nil || string(before) != string(after) {
		t.Fatal("optimizer changed input")
	}
}

// TestOptimizerStructuralRules 验证恒真过滤和保持输出结构的恒等投影可被移除
func TestOptimizerStructuralRules(t *testing.T) {
	f := newOptimizerFixture(t)
	p := f.optimize(t, f.compile(t, "SELECT * FROM samples WHERE 1 = 1"))
	if _, ok := p.(*plan.SeqScanPlan); !ok {
		t.Fatalf("expected direct scan, got %T", p)
	}
	p = f.optimize(t, f.compile(t, "SELECT id AS renamed, name, age, score, active FROM samples"))
	if _, ok := p.(*plan.ProjectPlan); !ok {
		t.Fatal("renaming projection was removed")
	}
}

// TestOptimizerLimitAndSortRules 验证安全分页合并及排序键去重
func TestOptimizerLimitAndSortRules(t *testing.T) {
	f := newOptimizerFixture(t)
	input := f.compile(t, "SELECT id FROM samples ORDER BY age, age DESC, id").(plan.QueryPlan)
	nested := &plan.LimitPlan{Input: &plan.LimitPlan{Input: input, Limit: 10, Offset: 2}, Limit: 3, Offset: 4}
	optimized := f.optimize(t, nested).(*plan.LimitPlan)
	if optimized.Offset != 6 || optimized.Limit != 3 {
		t.Fatalf("incorrect pagination: %+v", optimized)
	}
	project := optimized.Input.(*plan.ProjectPlan)
	if len(project.Input.(*plan.SortPlan).OrderBy) != 2 {
		t.Fatal("duplicate sort key retained")
	}
	overflow := &plan.LimitPlan{Input: &plan.LimitPlan{Input: input, Limit: 10, Offset: math.MaxInt64}, Limit: 3, Offset: 1}
	if _, ok := f.optimize(t, overflow).(*plan.LimitPlan).Input.(*plan.LimitPlan); !ok {
		t.Fatal("offset overflow must not be merged")
	}
}

// TestOptimizerJoinPushdown 验证内连接下推和左连接右侧 NULL 保留规则
func TestOptimizerJoinPushdown(t *testing.T) {
	f := newOptimizerFixture(t, "CREATE INDEX idx_age ON samples (age)")
	cases := []struct {
		join  string
		count int
	}{{"INNER JOIN", 2}, {"LEFT JOIN", 1}}
	for _, tc := range cases {
		t.Run(tc.join, func(t *testing.T) {
			p := f.compile(t, "SELECT l.id FROM samples l "+tc.join+" samples r ON l.id = r.id WHERE l.age >= 18 AND r.age <= 25")
			if got := len(indexScans(f.optimize(t, p))); got != tc.count {
				t.Fatalf("got %d index scans, want %d", got, tc.count)
			}
		})
	}
}

// TestOptimizerProjectionPushdown 验证过滤下推重映射投影列且不跨越可能失败的表达式
func TestOptimizerProjectionPushdown(t *testing.T) {
	f := newOptimizerFixture(t, "CREATE INDEX idx_age ON samples (age)")
	project := f.compile(t, "SELECT age AS years FROM samples").(plan.QueryPlan)
	predicate := &plan.BinaryExpr{Op: plan.BinaryGt, Left: &plan.ColumnRefExpr{ColIndex: 0, Type: datum.TypeInt}, Right: &plan.LiteralExpr{Value: datum.IntValue(18)}, Type: datum.TypeBool}
	optimized := f.optimize(t, &plan.FilterPlan{Input: project, Predicate: predicate})
	if _, ok := optimized.(*plan.ProjectPlan); !ok || len(indexScans(optimized)) != 1 {
		t.Fatal("projection filter was not rebound and pushed")
	}
	unsafe := f.compile(t, "SELECT 1 / age AS result FROM samples").(plan.QueryPlan)
	if _, ok := f.optimize(t, &plan.FilterPlan{Input: unsafe, Predicate: predicate}).(*plan.FilterPlan); !ok {
		t.Fatal("filter crossed possible division error")
	}
}

// TestOptimizerIndexRanges 验证最紧开闭边界和复合索引完整等值匹配
func TestOptimizerIndexRanges(t *testing.T) {
	f := newOptimizerFixture(t, "CREATE INDEX idx_age ON samples (age)", "CREATE INDEX idx_pair ON samples (name, age)")
	p := f.optimize(t, f.compile(t, "SELECT id FROM samples WHERE age > 18 AND age >= 20 AND age <= 25"))
	scan := indexScans(p)[0]
	if !scan.Range.Start.Inclusive() || scan.Range.Start.Key()[0].Int != 20 || !scan.Range.End.Inclusive() || scan.Range.End.Key()[0].Int != 25 {
		t.Fatal("range was not intersected")
	}
	p = f.optimize(t, f.compile(t, "SELECT id FROM samples WHERE age = 20 AND name = 'A'"))
	keys := indexScans(p)[0].Range.Start.Key()
	if !reflect.DeepEqual(keys, []datum.Value{datum.TextValue("A"), datum.IntValue(20)}) {
		t.Fatalf("wrong composite order: %+v", keys)
	}
}
