package interpreter_test

import (
	"encoding/json"
	"math"
	"reflect"
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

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

func TestOptimizerCrossJoinPushdownAndTwoSidedRangePriority(t *testing.T) {
	f := newOptimizerFixture(t, "CREATE INDEX idx_score ON samples (score)", "CREATE INDEX idx_age ON samples (age)")

	p := f.optimize(t, f.compile(t, "SELECT id FROM samples WHERE score >= 10.0 AND age >= 18 AND age <= 25"))
	scans := indexScans(p)
	if len(scans) != 1 || scans[0].Range.Start.IsUnbounded() || scans[0].Range.End.IsUnbounded() || scans[0].Range.Start.Key()[0] != datum.IntValue(18) || scans[0].Range.End.Key()[0] != datum.IntValue(25) {
		t.Fatalf("expected two-sided range on age [18, 25], got %+v", scans)
	}

	left := f.compile(t, "SELECT * FROM samples").(plan.QueryPlan)
	right := f.compile(t, "SELECT * FROM samples").(plan.QueryPlan)
	cols := append(append([]plan.OutputColumn(nil), left.OutputSchema().Columns...), right.OutputSchema().Columns...)
	cross := &plan.JoinPlan{
		Left:   left,
		Right:  right,
		Type:   plan.JoinInner,
		Output: plan.OutputSchema{Columns: cols},
	}
	pred := &plan.BinaryExpr{
		Op:    plan.BinaryEq,
		Left:  &plan.ColumnRefExpr{ColIndex: 2, Type: datum.TypeInt},
		Right: &plan.LiteralExpr{Value: datum.IntValue(20)},
		Type:  datum.TypeBool,
	}
	optimized := f.optimize(t, &plan.FilterPlan{Input: cross, Predicate: pred})
	if len(indexScans(optimized)) != 1 {
		t.Fatalf("expected filter pushdown through conditionless join into IndexScan, got %#v", optimized)
	}
}

func sortPlans(p plan.Plan) []*plan.SortPlan {
	var result []*plan.SortPlan
	query, ok := p.(plan.QueryPlan)
	if !ok {
		return result
	}
	if s, ok := query.(*plan.SortPlan); ok {
		result = append(result, s)
	}
	for _, child := range query.Children() {
		result = append(result, sortPlans(child)...)
	}
	return result
}

func TestOptimizerCompositePrefixAndNullableGuard(t *testing.T) {
	f := newOptimizerFixture(t, "CREATE INDEX idx_pair ON samples (name, age)")

	if scans := indexScans(f.optimize(t, f.compile(t, "SELECT id FROM samples WHERE name = 'A'"))); len(scans) != 0 {
		t.Fatalf("nullable trailing column must block composite prefix scan, got %+v", scans)
	}
	if scans := indexScans(f.optimize(t, f.compile(t, "SELECT id FROM samples WHERE name = 'A' AND age >= 18 AND age <= 25"))); len(scans) != 1 {
		t.Fatalf("expected composite prefix+range scan when trailing column is constrained, got %+v", scans)
	} else {
		wantStart := []datum.Value{datum.TextValue("A"), datum.IntValue(18)}
		wantEnd := []datum.Value{datum.TextValue("A"), datum.IntValue(25)}
		if !reflect.DeepEqual(scans[0].Range.Start.Key(), wantStart) || !reflect.DeepEqual(scans[0].Range.End.Key(), wantEnd) {
			t.Fatalf("unexpected composite prefix+range bounds: %+v", scans[0].Range)
		}
	}

	f.execute(t, "CREATE TABLE events (id INT PRIMARY KEY, user_id INT NOT NULL, ts INT NOT NULL, val INT)", false)
	f.execute(t, "CREATE INDEX idx_user_ts ON events (user_id, ts)", false)

	p := f.optimize(t, f.compile(t, "SELECT id FROM events WHERE user_id = 7"))
	scans := indexScans(p)
	if len(scans) != 1 || !reflect.DeepEqual(scans[0].Range.Start.Key(), []datum.Value{datum.IntValue(7)}) || !reflect.DeepEqual(scans[0].Range.End.Key(), []datum.Value{datum.IntValue(7)}) {
		t.Fatalf("expected composite prefix point range for NOT NULL trailing column, got %+v", scans)
	}

	p = f.optimize(t, f.compile(t, "SELECT id FROM events WHERE user_id = 7 AND ts > 100"))
	scans = indexScans(p)
	if len(scans) != 1 || scans[0].Range.Start.Inclusive() || !reflect.DeepEqual(scans[0].Range.Start.Key(), []datum.Value{datum.IntValue(7), datum.IntValue(100)}) || !scans[0].Range.End.Inclusive() || !reflect.DeepEqual(scans[0].Range.End.Key(), []datum.Value{datum.IntValue(7)}) {
		t.Fatalf("unexpected composite prefix+gt range: %+v", scans)
	}

	p = f.optimize(t, f.compile(t, "SELECT id FROM events WHERE user_id = 7 AND ts < 200"))
	scans = indexScans(p)
	if len(scans) != 1 || !scans[0].Range.Start.Inclusive() || !reflect.DeepEqual(scans[0].Range.Start.Key(), []datum.Value{datum.IntValue(7)}) || scans[0].Range.End.Inclusive() || !reflect.DeepEqual(scans[0].Range.End.Key(), []datum.Value{datum.IntValue(7), datum.IntValue(200)}) {
		t.Fatalf("unexpected composite prefix+lt range: %+v", scans)
	}

	f.execute(t, "CREATE INDEX idx_user ON events (user_id)", false)
	table, err := f.txn.CatalogView().GetTableByName("events")
	if err != nil {
		t.Fatal(err)
	}
	var userIdxID, userTSIdxID access.IndexID
	for _, idx := range table.Indexes {
		switch idx.Name {
		case "idx_user":
			userIdxID = idx.ID
		case "idx_user_ts":
			userTSIdxID = idx.ID
		}
	}

	if got := indexScans(f.optimize(t, f.compile(t, "SELECT id FROM events WHERE user_id = 7")))[0].IndexID; got != userIdxID {
		t.Fatalf("expected exact single-col index %d for equality, got %d", userIdxID, got)
	}
	if got := indexScans(f.optimize(t, f.compile(t, "SELECT id FROM events WHERE user_id = 7 AND ts >= 100")))[0].IndexID; got != userTSIdxID {
		t.Fatalf("expected composite index %d for prefix+range, got %d", userTSIdxID, got)
	}
}

func TestOptimizerOrderedScanSortElimination(t *testing.T) {
	f := newOptimizerFixture(t, "CREATE INDEX idx_age ON samples (age)")
	f.execute(t, "CREATE TABLE events (id INT PRIMARY KEY, user_id INT NOT NULL, ts INT NOT NULL, val INT)", false)
	f.execute(t, "CREATE INDEX idx_user_ts ON events (user_id, ts)", false)

	p := f.optimize(t, f.compile(t, "SELECT id FROM samples WHERE age >= 18 AND age <= 25 ORDER BY age"))
	if len(sortPlans(p)) != 0 || len(indexScans(p)) != 1 {
		t.Fatalf("expected SortPlan eliminated over ordered IndexScan, got sorts=%d scans=%d", len(sortPlans(p)), len(indexScans(p)))
	}

	p = f.optimize(t, f.compile(t, "SELECT id FROM samples WHERE age >= 18 ORDER BY age DESC"))
	if len(sortPlans(p)) != 1 {
		t.Fatalf("DESC sort must not be eliminated, got sorts=%d", len(sortPlans(p)))
	}

	p = f.optimize(t, f.compile(t, "SELECT id FROM events WHERE user_id = 7 ORDER BY ts"))
	if len(sortPlans(p)) != 0 || len(indexScans(p)) != 1 {
		t.Fatalf("expected SortPlan eliminated using fixed prefix of composite index, got sorts=%d scans=%d", len(sortPlans(p)), len(indexScans(p)))
	}

	p = f.optimize(t, f.compile(t, "SELECT id FROM events WHERE user_id = 7 AND ts >= 10 ORDER BY user_id, ts"))
	if len(sortPlans(p)) != 0 || len(indexScans(p)) != 1 {
		t.Fatalf("expected SortPlan eliminated for prefix+range ordered scan, got sorts=%d scans=%d", len(sortPlans(p)), len(indexScans(p)))
	}

	p = f.optimize(t, f.compile(t, "SELECT id, name FROM samples ORDER BY id LIMIT 2"))
	if len(sortPlans(p)) != 0 || len(indexScans(p)) != 1 {
		t.Fatalf("expected OrderedScan Limit optimization to replace Sort+SeqScan, got sorts=%d scans=%d", len(sortPlans(p)), len(indexScans(p)))
	}

	table, err := f.txn.CatalogView().GetTableByName("samples")
	if err != nil {
		t.Fatal(err)
	}
	copyTable := *table
	copyTable.Indexes = append([]access.IndexSchema(nil), table.Indexes...)
	for i := range copyTable.Indexes {
		copyTable.Indexes[i].Capabilities.OrderedScan = false
	}
	noOrder, err := f.optimizer.Optimize(f.compile(t, "SELECT id FROM samples WHERE age >= 18 ORDER BY age"), optimizerCatalog{table: &copyTable})
	if err != nil {
		t.Fatal(err)
	}
	if len(sortPlans(noOrder)) != 1 {
		t.Fatal("sort was eliminated despite OrderedScan=false")
	}
	noOrderLimit, err := f.optimizer.Optimize(f.compile(t, "SELECT id FROM samples ORDER BY id LIMIT 2"), optimizerCatalog{table: &copyTable})
	if err != nil {
		t.Fatal(err)
	}
	if len(sortPlans(noOrderLimit)) != 1 || len(indexScans(noOrderLimit)) != 0 {
		t.Fatal("limit ordered index was chosen despite OrderedScan=false")
	}
}
