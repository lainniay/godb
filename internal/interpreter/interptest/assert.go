package interptest

import (
	"fmt"
	"testing"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
	"github.com/lainniay/godb/internal/interpreter"
)

func mustCompile(t *testing.T, interp interpreter.Interpreter, sql string, catalog access.CatalogView) plan.Statement {
	t.Helper()
	stmt, err := interp.Compile(sql, catalog)
	if err != nil {
		t.Fatalf("Compile(%q) failed: %v", sql, err)
	}
	return stmt
}

func assertSeqScan(t *testing.T, sql string, p plan.QueryPlan, tableID access.TableID, ver access.SchemaVersion) {
	t.Helper()
	scan, ok := p.(*plan.SeqScanPlan)
	if !ok {
		t.Fatalf("[%s] expected *plan.SeqScanPlan, got %T", sql, p)
	}
	if scan.TableID != tableID || scan.SchemaVersion != ver {
		t.Fatalf("[%s] SeqScanPlan = (table=%d, ver=%d), want (table=%d, ver=%d)", sql, scan.TableID, scan.SchemaVersion, tableID, ver)
	}
}

func assertProject(t *testing.T, sql string, stmt plan.Statement, cols int) *plan.ProjectPlan {
	t.Helper()
	p, ok := stmt.(*plan.ProjectPlan)
	if !ok {
		t.Fatalf("[%s] expected *plan.ProjectPlan, got %T", sql, stmt)
	}
	if len(p.OutputSchema().Columns) != cols {
		t.Fatalf("[%s] ProjectPlan output cols = %d, want %d", sql, len(p.OutputSchema().Columns), cols)
	}
	return p
}

func assertFilter(t *testing.T, sql string, stmt plan.Statement) *plan.FilterPlan {
	t.Helper()
	f, ok := stmt.(*plan.FilterPlan)
	if !ok {
		t.Fatalf("[%s] expected *plan.FilterPlan, got %T", sql, stmt)
	}
	return f
}

func assertBinaryOp(t *testing.T, sql string, expr plan.ScalarExpr, want plan.BinaryOp) *plan.BinaryExpr {
	t.Helper()
	b, ok := expr.(*plan.BinaryExpr)
	if !ok {
		t.Fatalf("[%s] expected *plan.BinaryExpr(op=%s), got %T (%s)", sql, want, expr, formatExpr(expr))
	}
	if b.Op != want {
		t.Fatalf("[%s] expected BinaryExpr(op=%s), got BinaryExpr(op=%s) in %s", sql, want, b.Op, formatExpr(b))
	}
	return b
}

func assertUnaryOp(t *testing.T, sql string, expr plan.ScalarExpr, want plan.UnaryOp) *plan.UnaryExpr {
	t.Helper()
	u, ok := expr.(*plan.UnaryExpr)
	if !ok {
		t.Fatalf("[%s] expected *plan.UnaryExpr(op=%s), got %T (%s)", sql, want, expr, formatExpr(expr))
	}
	if u.Op != want {
		t.Fatalf("[%s] expected UnaryExpr(op=%s), got UnaryExpr(op=%s) in %s", sql, want, u.Op, formatExpr(u))
	}
	return u
}

func assertColRef(t *testing.T, sql string, expr plan.ScalarExpr, idx int, typ datum.DataType) {
	t.Helper()
	c, ok := expr.(*plan.ColumnRefExpr)
	if !ok {
		t.Fatalf("[%s] expected *plan.ColumnRefExpr(col#%d:%s), got %T (%s)", sql, idx, typ, expr, formatExpr(expr))
	}
	if c.ColIndex != idx || c.Type != typ {
		t.Fatalf("[%s] expected ColumnRefExpr(col#%d:%s), got ColumnRefExpr(col#%d:%s)", sql, idx, typ, c.ColIndex, c.Type)
	}
}

func assertLiteralInt(t *testing.T, sql string, expr plan.ScalarExpr, want int64) {
	t.Helper()
	l, ok := expr.(*plan.LiteralExpr)
	if !ok || l.Value.IsNil || l.Value.Type != datum.TypeInt || l.Value.Int != want {
		t.Fatalf("[%s] expected LiteralExpr(INT %d), got %s", sql, want, formatExpr(expr))
	}
}

func assertLiteralText(t *testing.T, sql string, expr plan.ScalarExpr, want string) {
	t.Helper()
	l, ok := expr.(*plan.LiteralExpr)
	if !ok || l.Value.IsNil || l.Value.Type != datum.TypeText || l.Value.Text != want {
		t.Fatalf("[%s] expected LiteralExpr(TEXT %q), got %s", sql, want, formatExpr(expr))
	}
}

func assertLiteralNull(t *testing.T, sql string, expr plan.ScalarExpr) {
	t.Helper()
	l, ok := expr.(*plan.LiteralExpr)
	if !ok || (!l.Value.IsNil && l.Value.Type != datum.TypeNull) {
		t.Fatalf("[%s] expected LiteralExpr(NULL), got %s", sql, formatExpr(expr))
	}
}

func formatExpr(expr plan.ScalarExpr) string {
	if expr == nil {
		return "<nil>"
	}
	switch e := expr.(type) {
	case *plan.LiteralExpr:
		return formatValue(e.Value)
	case *plan.ColumnRefExpr:
		return fmt.Sprintf("col#%d:%s", e.ColIndex, e.Type)
	case *plan.UnaryExpr:
		return fmt.Sprintf("(%s %s)", e.Op, formatExpr(e.Expr))
	case *plan.BinaryExpr:
		return fmt.Sprintf("(%s %s %s)", formatExpr(e.Left), e.Op, formatExpr(e.Right))
	default:
		return fmt.Sprintf("%T", expr)
	}
}

func formatValue(val datum.Value) string {
	if val.IsNil || val.Type == datum.TypeNull {
		return "NULL"
	}
	switch val.Type {
	case datum.TypeInt:
		return fmt.Sprintf("%d", val.Int)
	case datum.TypeFloat:
		return fmt.Sprintf("%g", val.Float)
	case datum.TypeText:
		return fmt.Sprintf("%q", val.Text)
	case datum.TypeBool:
		if val.Bool {
			return "TRUE"
		}
		return "FALSE"
	default:
		return "UNKNOWN"
	}
}
