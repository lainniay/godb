package execution_test

import (
	"errors"
	"math"
	"testing"

	"github.com/lainniay/godb/internal/access"
	accessmvp "github.com/lainniay/godb/internal/access/mvp"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution"
	"github.com/lainniay/godb/internal/execution/plan"
)

func TestBuildOperatorRejectsNonActiveTxn(t *testing.T) {
	store := accessmvp.NewStore()
	txnMgr := execution.NewTxnManager(store)
	exec := execution.NewExecutor(store, txnMgr)

	txn, err := txnMgr.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	txnMgr.Abort(txn)

	query := &plan.ValuesPlan{}
	if _, err := exec.BuildOperator(query, &execution.ExecutionContext{Txn: txn, Access: store}); !errors.Is(err, dberr.ErrTxnAborted) {
		t.Fatalf("expected ErrTxnAborted, got %v", err)
	}
	if err := txnMgr.Rollback(txn); err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}
	if _, err := exec.BuildOperator(query, &execution.ExecutionContext{Txn: txn, Access: store}); !errors.Is(err, dberr.ErrTxnClosed) {
		t.Fatalf("expected ErrTxnClosed, got %v", err)
	}
}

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
