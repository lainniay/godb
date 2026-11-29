package render

import (
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

// WritePlan 以树形文本输出静态 Statement 或执行计划树
func WritePlan(w io.Writer, stmt plan.Statement) error {
	var tree strings.Builder
	writePlanNode(&tree, stmt, "", "")
	_, err := io.WriteString(w, tree.String())
	return err
}

func writePlanNode(tree *strings.Builder, stmt plan.Statement, branch, indent string) {
	tree.WriteString(branch)
	tree.WriteString(planLabel(stmt))
	if query, ok := stmt.(plan.QueryPlan); ok && branch == "" {
		cols := query.OutputSchema().Columns
		names := make([]string, len(cols))
		for i, col := range cols {
			names[i] = fmt.Sprintf("%q %s", col.Name, col.Type)
		}
		fmt.Fprintf(tree, " -> [%s]", strings.Join(names, ", "))
	}
	tree.WriteByte('\n')

	children := planInputs(stmt)
	for i, child := range children {
		if i == len(children)-1 {
			writePlanNode(tree, child, indent+"└── ", indent+"    ")
		} else {
			writePlanNode(tree, child, indent+"├── ", indent+"│   ")
		}
	}
}

func planInputs(stmt plan.Statement) []plan.QueryPlan {
	var input plan.QueryPlan
	switch p := stmt.(type) {
	case plan.QueryPlan:
		return p.Children()
	case *plan.InsertPlan:
		input = p.Input
	case *plan.UpdatePlan:
		input = p.Input
	case *plan.DeletePlan:
		input = p.Input
	}
	if input == nil {
		return nil
	}
	return []plan.QueryPlan{
		input,
	}
}

func planLabel(stmt plan.Statement) string {
	switch p := stmt.(type) {
	case *plan.TransactionControl:
		return p.Action.String()
	case *plan.CreateTablePlan:
		return fmt.Sprintf("CreateTable(name=%q, ifNotExists=%t)", p.Schema.Name, p.IfNotExists)
	case *plan.DropTablePlan:
		return fmt.Sprintf("DropTable(tableID=%d, ifExists=%t)", p.TableID, p.IfExists)
	case *plan.AlterTablePlan:
		return fmt.Sprintf("AlterTable(tableID=%d, action=%T)", p.TableID, p.Action)
	case *plan.CreateIndexPlan:
		return fmt.Sprintf("CreateIndex(name=%q, tableID=%d, unique=%t, columnIDs=%v)",
			p.Index.Name, p.Index.TableID, p.Index.Capabilities.Unique, p.Index.ColumnIDs)
	case *plan.DropIndexPlan:
		return fmt.Sprintf("DropIndex(tableID=%d, indexID=%d, ifExists=%t)", p.TableID, p.IndexID, p.IfExists)
	case *plan.InsertPlan:
		return fmt.Sprintf("Insert(tableID=%d, schemaVersion=%d)", p.TableID, p.SchemaVersion)
	case *plan.UpdatePlan:
		assignments := make([]string, len(p.Assignments))
		for i, assignment := range p.Assignments {
			assignments[i] = fmt.Sprintf("col#%d = %s", assignment.ColIndex, planExpr(assignment.Expr))
		}
		return fmt.Sprintf("Update(tableID=%d, schemaVersion=%d, set=[%s])",
			p.TableID, p.SchemaVersion, strings.Join(assignments, ", "))
	case *plan.DeletePlan:
		return fmt.Sprintf("Delete(tableID=%d, schemaVersion=%d)", p.TableID, p.SchemaVersion)
	case *plan.SeqScanPlan:
		return fmt.Sprintf("SeqScan(tableID=%d, schemaVersion=%d)", p.TableID, p.SchemaVersion)
	case *plan.PointGetPlan:
		return fmt.Sprintf("PointGet(tableID=%d, schemaVersion=%d, key=%x)", p.TableID, p.SchemaVersion, p.Key)
	case *plan.IndexScanPlan:
		return fmt.Sprintf("IndexScan(tableID=%d, schemaVersion=%d, indexID=%d, range=%s)",
			p.TableID, p.SchemaVersion, p.IndexID, planRange(p.Range))
	case *plan.ValuesPlan:
		return fmt.Sprintf("Values(rows=%d)", len(p.Rows))
	case *plan.FilterPlan:
		return fmt.Sprintf("Filter(%s)", planExpr(p.Predicate))
	case *plan.ProjectPlan:
		return fmt.Sprintf("Project(%s)", planExprs(p.Exprs))
	case *plan.JoinPlan:
		if p.Condition == nil {
			return fmt.Sprintf("Join(type=%s)", p.Type)
		}
		return fmt.Sprintf("Join(type=%s, condition=%s)", p.Type, planExpr(p.Condition))
	case *plan.SortPlan:
		keys := make([]string, len(p.OrderBy))
		for i, key := range p.OrderBy {
			keys[i] = planExpr(key.Expr)
			if key.Desc {
				keys[i] += " DESC"
			}
		}
		return fmt.Sprintf("Sort(%s)", strings.Join(keys, ", "))
	case *plan.AggregatePlan:
		calls := make([]string, len(p.Aggregates))
		for i, aggregate := range p.Aggregates {
			arg := "*"
			if aggregate.Arg != nil {
				arg = planExpr(aggregate.Arg)
			}
			if aggregate.Distinct {
				arg = "DISTINCT " + arg
			}
			calls[i] = fmt.Sprintf("%s(%s)", aggregate.Func, arg)
		}
		return fmt.Sprintf("Aggregate(groupBy=[%s], aggregates=[%s])", planExprs(p.GroupBy), strings.Join(calls, ", "))
	case *plan.LimitPlan:
		return fmt.Sprintf("Limit(limit=%d, offset=%d)", p.Limit, p.Offset)
	case *plan.MaterializePlan:
		return "Materialize"
	default:
		return fmt.Sprintf("%T", p)
	}
}

func planRange(keyRange access.KeyRange) string {
	left, right := "(", ")"
	if keyRange.Start.Inclusive() {
		left = "["
	}
	if keyRange.End.Inclusive() {
		right = "]"
	}
	return left + planBound(keyRange.Start, "-inf") + ", " + planBound(keyRange.End, "+inf") + right
}

func planBound(bound access.KeyBound, unbounded string) string {
	if bound.IsUnbounded() {
		return unbounded
	}
	key := bound.Key()
	parts := make([]string, len(key))
	for i, value := range key {
		parts[i] = planLiteral(value)
	}
	if len(parts) == 1 {
		return parts[0]
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

func planExprs(exprs []plan.ScalarExpr) string {
	parts := make([]string, len(exprs))
	for i, expr := range exprs {
		parts[i] = planExpr(expr)
	}
	return strings.Join(parts, ", ")
}

func planExpr(expr plan.ScalarExpr) string {
	switch e := expr.(type) {
	case *plan.LiteralExpr:
		return planLiteral(e.Value)
	case *plan.ColumnRefExpr:
		return fmt.Sprintf("col#%d", e.ColIndex)
	case *plan.UnaryExpr:
		if e.Op == plan.UnaryIsNull || e.Op == plan.UnaryIsNotNull {
			return fmt.Sprintf("(%s %s)", planExpr(e.Expr), e.Op)
		}
		return fmt.Sprintf("(%s %s)", e.Op, planExpr(e.Expr))
	case *plan.BinaryExpr:
		return fmt.Sprintf("(%s %s %s)", planExpr(e.Left), e.Op, planExpr(e.Right))
	default:
		return fmt.Sprintf("%T", e)
	}
}

func planLiteral(value datum.Value) string {
	if value.Type == datum.TypeText {
		return strconv.Quote(value.Text)
	}
	return textValue(value, "NULL")
}
