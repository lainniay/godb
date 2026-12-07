package execution_test

import (
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/lainniay/godb/internal/access"
	accessmvp "github.com/lainniay/godb/internal/access/mvp"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
)

func TestExecutionMixedIntFloatCompare(t *testing.T) {
	store := accessmvp.NewStore()
	txnMgr := execution.NewTxnManager(store)
	exec := execution.NewExecutor(store, txnMgr)

	txn, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	defer txnMgr.Rollback(txn)

	cases := []struct {
		name  string
		op    plan.BinaryOp
		left  datum.Value
		right datum.Value
		want  bool
	}{
		{
			name:  "above_2_53_gt",
			op:    plan.BinaryGt,
			left:  datum.IntValue(9007199254740993),
			right: datum.FloatValue(9007199254740992.0),
			want:  true,
		},
		{
			name:  "above_2_53_eq_false",
			op:    plan.BinaryEq,
			left:  datum.IntValue(9007199254740993),
			right: datum.FloatValue(9007199254740992.0),
			want:  false,
		},
		{
			name:  "negative_fraction",
			op:    plan.BinaryGt,
			left:  datum.IntValue(-1),
			right: datum.FloatValue(-1.5),
			want:  true,
		},
		{
			name:  "zero_neg_zero",
			op:    plan.BinaryEq,
			left:  datum.IntValue(0),
			right: datum.FloatValue(math.Copysign(0, -1)),
			want:  true,
		},
		{
			name:  "max_int64_lt_2_63",
			op:    plan.BinaryLt,
			left:  datum.IntValue(math.MaxInt64),
			right: datum.FloatValue(9223372036854775808.0),
			want:  true,
		},
		{
			name:  "min_int64_eq_neg_2_63",
			op:    plan.BinaryEq,
			left:  datum.IntValue(math.MinInt64),
			right: datum.FloatValue(-9223372036854775808.0),
			want:  true,
		},
		{
			name:  "float_gt_int",
			op:    plan.BinaryGt,
			left:  datum.FloatValue(80.5),
			right: datum.IntValue(80),
			want:  true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			query := &plan.ValuesPlan{
				Output: plan.OutputSchema{
					Columns: []plan.OutputColumn{
						{Name: "ok", Type: datum.TypeBool},
					},
				},
				Rows: [][]plan.ScalarExpr{
					{
						&plan.BinaryExpr{
							Op:    tc.op,
							Left:  &plan.LiteralExpr{Value: tc.left},
							Right: &plan.LiteralExpr{Value: tc.right},
							Type:  datum.TypeBool,
						},
					},
				},
			}
			res, err := exec.Execute(txn, query)
			if err != nil {
				t.Fatalf("Execute failed: %v", err)
			}
			if len(res.Rows) != 1 || res.Rows[0][0].Type != datum.TypeBool || res.Rows[0][0].Bool != tc.want {
				t.Fatalf("got %+v, want %t", res.Rows, tc.want)
			}
		})
	}
}

func TestExecutionConditionlessJoinAndUnlimitedOffset(t *testing.T) {
	store := accessmvp.NewStore()
	txnMgr := execution.NewTxnManager(store)
	exec := execution.NewExecutor(store, txnMgr)

	txn, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	defer txnMgr.Rollback(txn)

	left := &plan.ValuesPlan{
		Output: plan.OutputSchema{Columns: []plan.OutputColumn{{Name: "a", Type: datum.TypeInt}}},
		Rows: [][]plan.ScalarExpr{
			{&plan.LiteralExpr{Value: datum.IntValue(1)}},
			{&plan.LiteralExpr{Value: datum.IntValue(2)}},
		},
	}
	right := &plan.ValuesPlan{
		Output: plan.OutputSchema{Columns: []plan.OutputColumn{{Name: "b", Type: datum.TypeInt}}},
		Rows: [][]plan.ScalarExpr{
			{&plan.LiteralExpr{Value: datum.IntValue(10)}},
			{&plan.LiteralExpr{Value: datum.IntValue(20)}},
		},
	}
	cross := &plan.JoinPlan{
		Left:  left,
		Right: right,
		Type:  plan.JoinInner,
		Output: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{Name: "a", Type: datum.TypeInt},
				{Name: "b", Type: datum.TypeInt},
			},
		},
	}
	res, err := exec.Execute(txn, cross)
	if err != nil {
		t.Fatalf("cross join failed: %v", err)
	}
	if len(res.Rows) != 4 {
		t.Fatalf("expected 4 cross join rows, got %d", len(res.Rows))
	}

	leftJoinEmptyRight := &plan.JoinPlan{
		Left:   left,
		Right:  &plan.ValuesPlan{Output: right.Output},
		Type:   plan.JoinLeft,
		Output: cross.Output,
	}
	res, err = exec.Execute(txn, leftJoinEmptyRight)
	if err != nil {
		t.Fatalf("left join failed: %v", err)
	}
	if len(res.Rows) != 2 || !res.Rows[0][1].IsNull() || !res.Rows[1][1].IsNull() {
		t.Fatalf("unexpected left join rows: %+v", res.Rows)
	}

	offsetOnly := &plan.LimitPlan{
		Input:  cross,
		Limit:  -1,
		Offset: 1,
	}
	res, err = exec.Execute(txn, offsetOnly)
	if err != nil {
		t.Fatalf("offset-only limit failed: %v", err)
	}
	if len(res.Rows) != 3 {
		t.Fatalf("expected 3 rows for Limit=-1 Offset=1, got %d", len(res.Rows))
	}

	zeroLimit := &plan.LimitPlan{
		Input:  cross,
		Limit:  0,
		Offset: 1,
	}
	res, err = exec.Execute(txn, zeroLimit)
	if err != nil {
		t.Fatalf("zero limit failed: %v", err)
	}
	if len(res.Rows) != 0 {
		t.Fatalf("expected 0 rows for Limit=0, got %d", len(res.Rows))
	}
}

func TestExecutionPointGetSchemaConflictAggAndSwap(t *testing.T) {
	store := accessmvp.NewStore()
	txnMgr := execution.NewTxnManager(store)
	exec := execution.NewExecutor(store, txnMgr)

	txn, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	tbl, err := store.CreateTable(txn.AccessTxn(), &access.TableSchema{
		Name: "pairs",
		Columns: []access.ColumnSchema{
			{Name: "id", Type: datum.TypeInt, PrimaryKey: true},
			{Name: "a", Type: datum.TypeInt},
			{Name: "b", Type: datum.TypeInt},
		},
	})
	if err != nil {
		t.Fatalf("CreateTable failed: %v", err)
	}

	emptyAgg := &plan.AggregatePlan{
		Input: &plan.SeqScanPlan{
			TableID:       tbl.ID,
			SchemaVersion: tbl.Version,
			Output: plan.OutputSchema{
				Columns: []plan.OutputColumn{
					{Name: "id", Type: datum.TypeInt},
					{Name: "a", Type: datum.TypeInt},
					{Name: "b", Type: datum.TypeInt},
				},
			},
		},
		Aggregates: []plan.AggregateExpr{
			{Func: plan.AggCount, Type: datum.TypeInt},
			{Func: plan.AggSum, Arg: &plan.ColumnRefExpr{ColIndex: 1, Type: datum.TypeInt}, Type: datum.TypeInt},
		},
		Output: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{Name: "cnt", Type: datum.TypeInt},
				{Name: "sum_a", Type: datum.TypeInt},
			},
		},
	}
	res, err := exec.Execute(txn, emptyAgg)
	if err != nil {
		t.Fatalf("empty aggregate failed: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0][0].Int != 0 || !res.Rows[0][1].IsNull() {
		t.Fatalf("unexpected empty aggregate result: %+v", res.Rows)
	}

	key1, err := store.Insert(txn.AccessTxn(), tbl.ID, datum.Row{datum.IntValue(1), datum.IntValue(10), datum.IntValue(20)})
	if err != nil {
		t.Fatalf("Insert 1 failed: %v", err)
	}
	if _, err := store.Insert(txn.AccessTxn(), tbl.ID, datum.Row{datum.IntValue(2), datum.IntValue(10), datum.IntValue(30)}); err != nil {
		t.Fatalf("Insert 2 failed: %v", err)
	}

	pointGet := &plan.PointGetPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Key:           key1,
		Output:        emptyAgg.Input.OutputSchema(),
	}
	res, err = exec.Execute(txn, pointGet)
	if err != nil {
		t.Fatalf("PointGet failed: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0][0].Int != 1 || res.Rows[0][1].Int != 10 {
		t.Fatalf("unexpected PointGet rows: %+v", res.Rows)
	}

	distinctAgg := &plan.AggregatePlan{
		Input: emptyAgg.Input,
		Aggregates: []plan.AggregateExpr{
			{Func: plan.AggCount, Arg: &plan.ColumnRefExpr{ColIndex: 1, Type: datum.TypeInt}, Distinct: true, Type: datum.TypeInt},
			{Func: plan.AggSum, Arg: &plan.ColumnRefExpr{ColIndex: 1, Type: datum.TypeInt}, Distinct: true, Type: datum.TypeInt},
		},
		Output: plan.OutputSchema{
			Columns: []plan.OutputColumn{
				{Name: "cnt_d", Type: datum.TypeInt},
				{Name: "sum_d", Type: datum.TypeInt},
			},
		},
	}
	res, err = exec.Execute(txn, distinctAgg)
	if err != nil {
		t.Fatalf("DISTINCT aggregate failed: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0][0].Int != 1 || res.Rows[0][1].Int != 10 {
		t.Fatalf("unexpected DISTINCT aggregate rows: %+v", res.Rows)
	}

	swapUpd := &plan.UpdatePlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version,
		Input:         &plan.MaterializePlan{Input: pointGet},
		Assignments: []plan.ColumnAssignment{
			{ColIndex: 1, Expr: &plan.ColumnRefExpr{ColIndex: 2, Type: datum.TypeInt}},
			{ColIndex: 2, Expr: &plan.ColumnRefExpr{ColIndex: 1, Type: datum.TypeInt}},
		},
	}
	if _, err := exec.Execute(txn, swapUpd); err != nil {
		t.Fatalf("swap UPDATE failed: %v", err)
	}
	res, err = exec.Execute(txn, pointGet)
	if err != nil {
		t.Fatalf("PointGet after swap failed: %v", err)
	}
	if res.Rows[0][1].Int != 20 || res.Rows[0][2].Int != 10 {
		t.Fatalf("expected swapped (20, 10), got %+v", res.Rows[0])
	}

	staleScan := &plan.SeqScanPlan{
		TableID:       tbl.ID,
		SchemaVersion: tbl.Version + 1,
		Output:        emptyAgg.Input.OutputSchema(),
	}
	if _, err := exec.Execute(txn, staleScan); !errors.Is(err, dberr.ErrSchemaConflict) {
		t.Fatalf("expected ErrSchemaConflict, got %v", err)
	}
	if txn.State() != execution.TxnAborted {
		t.Fatalf("expected TxnAborted after schema conflict, got %d", txn.State())
	}
	if err := txnMgr.Rollback(txn); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}

	txn2, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin txn2 failed: %v", err)
	}
	defer txnMgr.Rollback(txn2)
	divZero := &plan.ValuesPlan{
		Output: plan.OutputSchema{Columns: []plan.OutputColumn{{Name: "x", Type: datum.TypeInt}}},
		Rows: [][]plan.ScalarExpr{
			{
				&plan.BinaryExpr{
					Op:    plan.BinaryDiv,
					Left:  &plan.LiteralExpr{Value: datum.IntValue(1)},
					Right: &plan.LiteralExpr{Value: datum.IntValue(0)},
					Type:  datum.TypeInt,
				},
			},
		},
	}
	if _, err := exec.Execute(txn2, divZero); err == nil {
		t.Fatal("expected division by zero error")
	}
	if txn2.State() != execution.TxnAborted {
		t.Fatalf("expected TxnAborted after division by zero, got %d", txn2.State())
	}
}

func TestExecutionHashJoinEdgeCases(t *testing.T) {
	store := accessmvp.NewStore()
	txnMgr := execution.NewTxnManager(store)
	exec := execution.NewExecutor(store, txnMgr)

	txn, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}

	leftOut := plan.OutputSchema{
		Columns: []plan.OutputColumn{
			{Name: "lk", Type: datum.TypeInt},
			{Name: "lt", Type: datum.TypeText},
			{Name: "lv", Type: datum.TypeInt},
		},
	}
	rightOut := plan.OutputSchema{
		Columns: []plan.OutputColumn{
			{Name: "rk", Type: datum.TypeInt},
			{Name: "rt", Type: datum.TypeText},
			{Name: "rv", Type: datum.TypeInt},
		},
	}
	joinOut := plan.OutputSchema{
		Columns: append(append([]plan.OutputColumn(nil), leftOut.Columns...), rightOut.Columns...),
	}

	left := &plan.ValuesPlan{
		Output: leftOut,
		Rows: [][]plan.ScalarExpr{
			{&plan.LiteralExpr{Value: datum.IntValue(1)}, &plan.LiteralExpr{Value: datum.TextValue("a")}, &plan.LiteralExpr{Value: datum.IntValue(10)}},
			{&plan.LiteralExpr{Value: datum.IntValue(1)}, &plan.LiteralExpr{Value: datum.TextValue("a")}, &plan.LiteralExpr{Value: datum.IntValue(30)}},
			{&plan.LiteralExpr{Value: datum.NullValue()}, &plan.LiteralExpr{Value: datum.TextValue("a")}, &plan.LiteralExpr{Value: datum.IntValue(5)}},
			{&plan.LiteralExpr{Value: datum.IntValue(2)}, &plan.LiteralExpr{Value: datum.TextValue("b")}, &plan.LiteralExpr{Value: datum.IntValue(20)}},
		},
	}
	right := &plan.ValuesPlan{
		Output: rightOut,
		Rows: [][]plan.ScalarExpr{
			{&plan.LiteralExpr{Value: datum.IntValue(1)}, &plan.LiteralExpr{Value: datum.TextValue("a")}, &plan.LiteralExpr{Value: datum.IntValue(20)}},
			{&plan.LiteralExpr{Value: datum.IntValue(1)}, &plan.LiteralExpr{Value: datum.TextValue("a")}, &plan.LiteralExpr{Value: datum.IntValue(40)}},
			{&plan.LiteralExpr{Value: datum.NullValue()}, &plan.LiteralExpr{Value: datum.TextValue("a")}, &plan.LiteralExpr{Value: datum.IntValue(99)}},
			{&plan.LiteralExpr{Value: datum.IntValue(2)}, &plan.LiteralExpr{Value: datum.TextValue("x")}, &plan.LiteralExpr{Value: datum.IntValue(25)}},
		},
	}

	multiKeyWithResidual := &plan.BinaryExpr{
		Op:   plan.BinaryAnd,
		Type: datum.TypeBool,
		Left: &plan.BinaryExpr{
			Op:   plan.BinaryAnd,
			Type: datum.TypeBool,
			Left: &plan.BinaryExpr{
				Op:    plan.BinaryEq,
				Left:  &plan.ColumnRefExpr{ColIndex: 3, Type: datum.TypeInt},
				Right: &plan.ColumnRefExpr{ColIndex: 0, Type: datum.TypeInt},
				Type:  datum.TypeBool,
			},
			Right: &plan.BinaryExpr{
				Op:    plan.BinaryEq,
				Left:  &plan.ColumnRefExpr{ColIndex: 1, Type: datum.TypeText},
				Right: &plan.ColumnRefExpr{ColIndex: 4, Type: datum.TypeText},
				Type:  datum.TypeBool,
			},
		},
		Right: &plan.BinaryExpr{
			Op:    plan.BinaryLt,
			Left:  &plan.ColumnRefExpr{ColIndex: 2, Type: datum.TypeInt},
			Right: &plan.ColumnRefExpr{ColIndex: 5, Type: datum.TypeInt},
			Type:  datum.TypeBool,
		},
	}

	res, err := exec.Execute(txn, &plan.JoinPlan{
		Left:      left,
		Right:     right,
		Type:      plan.JoinInner,
		Condition: multiKeyWithResidual,
		Output:    joinOut,
	})
	if err != nil {
		t.Fatalf("multi-key inner hash join failed: %v", err)
	}
	wantInner := []datum.Row{
		{datum.IntValue(1), datum.TextValue("a"), datum.IntValue(10), datum.IntValue(1), datum.TextValue("a"), datum.IntValue(20)},
		{datum.IntValue(1), datum.TextValue("a"), datum.IntValue(10), datum.IntValue(1), datum.TextValue("a"), datum.IntValue(40)},
		{datum.IntValue(1), datum.TextValue("a"), datum.IntValue(30), datum.IntValue(1), datum.TextValue("a"), datum.IntValue(40)},
	}
	if !reflect.DeepEqual(res.Rows, wantInner) {
		t.Fatalf("inner hash join mismatch:\ngot:  %+v\nwant: %+v", res.Rows, wantInner)
	}

	res, err = exec.Execute(txn, &plan.JoinPlan{
		Left:      left,
		Right:     right,
		Type:      plan.JoinLeft,
		Condition: multiKeyWithResidual,
		Output:    joinOut,
	})
	if err != nil {
		t.Fatalf("multi-key left hash join failed: %v", err)
	}
	wantLeft := append(append([]datum.Row(nil), wantInner...),
		datum.Row{datum.NullValue(), datum.TextValue("a"), datum.IntValue(5), datum.NullValue(), datum.NullValue(), datum.NullValue()},
		datum.Row{datum.IntValue(2), datum.TextValue("b"), datum.IntValue(20), datum.NullValue(), datum.NullValue(), datum.NullValue()},
	)
	if !reflect.DeepEqual(res.Rows, wantLeft) {
		t.Fatalf("left hash join mismatch:\ngot:  %+v\nwant: %+v", res.Rows, wantLeft)
	}

	mixedRight := &plan.ValuesPlan{
		Output: plan.OutputSchema{Columns: []plan.OutputColumn{{Name: "rf", Type: datum.TypeFloat}}},
		Rows: [][]plan.ScalarExpr{
			{&plan.LiteralExpr{Value: datum.FloatValue(2.0)}},
		},
	}
	mixedOut := plan.OutputSchema{
		Columns: append(append([]plan.OutputColumn(nil), leftOut.Columns...), mixedRight.Output.Columns...),
	}
	res, err = exec.Execute(txn, &plan.JoinPlan{
		Left:  left,
		Right: mixedRight,
		Type:  plan.JoinInner,
		Condition: &plan.BinaryExpr{
			Op:    plan.BinaryEq,
			Left:  &plan.ColumnRefExpr{ColIndex: 0, Type: datum.TypeInt},
			Right: &plan.ColumnRefExpr{ColIndex: 3, Type: datum.TypeFloat},
			Type:  datum.TypeBool,
		},
		Output: mixedOut,
	})
	if err != nil {
		t.Fatalf("mixed int/float join failed: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0][0].Int != 2 || res.Rows[0][3].Float != 2.0 {
		t.Fatalf("unexpected mixed int/float join result: %+v", res.Rows)
	}
	if err := txnMgr.Rollback(txn); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}

	txnErr, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	defer txnMgr.Rollback(txnErr)
	divJoin := &plan.JoinPlan{
		Left:  left,
		Right: right,
		Type:  plan.JoinInner,
		Condition: &plan.BinaryExpr{
			Op:   plan.BinaryAnd,
			Type: datum.TypeBool,
			Left: &plan.BinaryExpr{
				Op:    plan.BinaryEq,
				Left:  &plan.ColumnRefExpr{ColIndex: 0, Type: datum.TypeInt},
				Right: &plan.ColumnRefExpr{ColIndex: 3, Type: datum.TypeInt},
				Type:  datum.TypeBool,
			},
			Right: &plan.BinaryExpr{
				Op:   plan.BinaryEq,
				Type: datum.TypeBool,
				Left: &plan.BinaryExpr{
					Op:    plan.BinaryDiv,
					Left:  &plan.LiteralExpr{Value: datum.IntValue(1)},
					Right: &plan.LiteralExpr{Value: datum.IntValue(0)},
					Type:  datum.TypeInt,
				},
				Right: &plan.LiteralExpr{Value: datum.IntValue(0)},
			},
		},
		Output: joinOut,
	}
	if _, err := exec.Execute(txnErr, divJoin); err == nil {
		t.Fatal("expected division by zero error in join condition")
	}
}

func TestExecutionTopNSortStabilityAndEdgeCases(t *testing.T) {
	store := accessmvp.NewStore()
	txnMgr := execution.NewTxnManager(store)
	exec := execution.NewExecutor(store, txnMgr)

	txn, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	defer txnMgr.Rollback(txn)

	schema := plan.OutputSchema{
		Columns: []plan.OutputColumn{
			{Name: "id", Type: datum.TypeInt},
			{Name: "score", Type: datum.TypeInt},
		},
	}
	rows := [][]plan.ScalarExpr{
		{&plan.LiteralExpr{Value: datum.IntValue(1)}, &plan.LiteralExpr{Value: datum.NullValue()}},
		{&plan.LiteralExpr{Value: datum.IntValue(2)}, &plan.LiteralExpr{Value: datum.IntValue(20)}},
		{&plan.LiteralExpr{Value: datum.IntValue(3)}, &plan.LiteralExpr{Value: datum.IntValue(10)}},
		{&plan.LiteralExpr{Value: datum.IntValue(4)}, &plan.LiteralExpr{Value: datum.IntValue(20)}},
		{&plan.LiteralExpr{Value: datum.IntValue(5)}, &plan.LiteralExpr{Value: datum.IntValue(20)}},
		{&plan.LiteralExpr{Value: datum.IntValue(6)}, &plan.LiteralExpr{Value: datum.IntValue(30)}},
		{&plan.LiteralExpr{Value: datum.IntValue(7)}, &plan.LiteralExpr{Value: datum.NullValue()}},
		{&plan.LiteralExpr{Value: datum.IntValue(8)}, &plan.LiteralExpr{Value: datum.IntValue(10)}},
	}
	source := &plan.ValuesPlan{Output: schema, Rows: rows}

	for _, desc := range []bool{false, true} {
		orderBy := []plan.OrderByItem{
			{Expr: &plan.ColumnRefExpr{ColIndex: 1, Type: datum.TypeInt}, Desc: desc},
		}
		fullRes, err := exec.Execute(txn, &plan.SortPlan{Input: source, OrderBy: orderBy})
		if err != nil {
			t.Fatalf("full sort failed: %v", err)
		}

		for _, tc := range []struct {
			name   string
			limit  int64
			offset int64
			proj   bool
		}{
			{name: "limit_3_offset_0", limit: 3, offset: 0},
			{name: "limit_3_offset_2", limit: 3, offset: 2},
			{name: "limit_4_offset_3_proj", limit: 4, offset: 3, proj: true},
			{name: "limit_exceeds_rows", limit: 20, offset: 1},
			{name: "huge_limit", limit: math.MaxInt64 - 10, offset: 2},
			{name: "overflow_limit_offset", limit: math.MaxInt64, offset: 2},
		} {
			var child plan.QueryPlan = &plan.SortPlan{Input: source, OrderBy: orderBy}
			if tc.proj {
				child = &plan.ProjectPlan{
					Input: child,
					Exprs: []plan.ScalarExpr{
						&plan.ColumnRefExpr{ColIndex: 0, Type: datum.TypeInt},
						&plan.ColumnRefExpr{ColIndex: 1, Type: datum.TypeInt},
					},
					Output: schema,
				}
			}
			res, err := exec.Execute(txn, &plan.LimitPlan{
				Input:  child,
				Limit:  tc.limit,
				Offset: tc.offset,
			})
			if err != nil {
				t.Fatalf("desc=%v %s failed: %v", desc, tc.name, err)
			}

			start := min(int(tc.offset), len(fullRes.Rows))
			end := len(fullRes.Rows)
			if tc.limit >= 0 && tc.offset <= math.MaxInt64-tc.limit && int(tc.offset+tc.limit) < end {
				end = int(tc.offset + tc.limit)
			}
			want := fullRes.Rows[start:end]
			if !reflect.DeepEqual(res.Rows, want) {
				t.Fatalf("desc=%v %s mismatch:\ngot:  %+v\nwant: %+v", desc, tc.name, res.Rows, want)
			}
		}
	}
}
