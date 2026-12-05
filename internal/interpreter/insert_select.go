package interpreter

import (
	"fmt"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

// parseInsertSelect 将查询输出映射到目标完整列顺序并物化输入以隔离自表写入
func parseInsertSelect(l *lexer, catalog access.CatalogView, target insertTarget) (*plan.InsertPlan, error) {
	input, err := parseSelect(l, catalog)
	if err != nil {
		return nil, err
	}
	columns := input.OutputSchema().Columns
	if len(columns) != len(target.indices) {
		return nil, fmt.Errorf("query width %d differs from insert width %d: %w", len(columns), len(target.indices), dberr.ErrSchemaMismatch)
	}
	exprs := make([]plan.ScalarExpr, len(target.table.Columns))
	for i, column := range target.table.Columns {
		value := datum.NullValue()
		if column.Default != nil {
			value = *column.Default
		}
		exprs[i] = &plan.LiteralExpr{Value: value}
	}
	identity := len(columns) == len(exprs)
	for i, index := range target.indices {
		exprs[index] = &plan.ColumnRefExpr{ColIndex: i, Type: columns[i].Type}
		identity = identity && i == index
	}
	for i, expr := range exprs {
		if err := validateAssignment(expr.ResultType(), target.table.Columns[i]); err != nil {
			return nil, err
		}
	}
	if !identity {
		input = &plan.ProjectPlan{Input: input, Exprs: exprs, Output: tableOutputSchema(target.table)}
	}
	return &plan.InsertPlan{TableID: target.table.ID, SchemaVersion: target.table.Version, Input: &plan.MaterializePlan{Input: input}}, nil
}
