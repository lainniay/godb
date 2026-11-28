package interptest

import (
	"testing"

	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

func TestFormatAggList(t *testing.T) {
	col := &plan.ColumnRefExpr{
		ColIndex: 1,
		Type:     datum.TypeInt,
	}
	got := formatAggList([]plan.AggregateExpr{
		{
			Func: plan.AggCount,
		},
		{
			Func: plan.AggCount,
			Arg:  col,
		},
		{
			Func:     plan.AggCount,
			Arg:      col,
			Distinct: true,
		},
	})
	if want := "COUNT(*), COUNT(col#1:INT), COUNT(DISTINCT col#1:INT)"; got != want {
		t.Fatalf("formatAggList = %q, want %q", got, want)
	}
}
