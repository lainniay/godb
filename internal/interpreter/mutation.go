package interpreter

import (
	"fmt"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

func parseUpdate(l *lexer, catalog access.CatalogView) (*plan.UpdatePlan, error) {
	table, scope, scan, err := parseMutationTarget(l, catalog)
	if err != nil {
		return nil, err
	}
	if _, err := expectToken(l, tokenSet); err != nil {
		return nil, err
	}
	var assignments []plan.ColumnAssignment
	seen := make([]bool, len(table.Columns))
	for {
		name, err := parseNamedExpression(l)
		if err != nil {
			return nil, err
		}
		column, ok := name.(*columnSyntax)
		if !ok {
			return nil, fmt.Errorf("assignment requires a column: %w", dberr.ErrUnsupportedOp)
		}
		target, err := bindColumn(column, scope)
		if err != nil {
			return nil, err
		}
		if seen[target.ColIndex] {
			return nil, fmt.Errorf("duplicate assignment to %q: %w", column.name, dberr.ErrColumnAlreadyExist)
		}
		seen[target.ColIndex] = true
		if _, err := expectToken(l, tokenEq); err != nil {
			return nil, err
		}
		var expr plan.ScalarExpr
		useDefault, err := consumeIf(l, tokenDefault)
		if err != nil {
			return nil, err
		}
		if useDefault {
			value := datum.NullValue()
			if table.Columns[target.ColIndex].Default != nil {
				value = *table.Columns[target.ColIndex].Default
			}
			expr = &plan.LiteralExpr{Value: value}
		} else {
			node, err := parseExpression(l, 1)
			if err != nil {
				return nil, err
			}
			expr, err = bindExpression(node, scope)
			if err != nil {
				return nil, err
			}
		}
		if err := validateAssignment(expr.ResultType(), table.Columns[target.ColIndex]); err != nil {
			return nil, err
		}
		assignments = append(assignments, plan.ColumnAssignment{ColIndex: target.ColIndex, Expr: expr})
		more, err := consumeIf(l, tokenComma)
		if err != nil {
			return nil, err
		}
		if !more {
			break
		}
	}
	input, err := parseWhere(l, scan, scope)
	if err != nil {
		return nil, err
	}
	return &plan.UpdatePlan{TableID: table.ID, SchemaVersion: table.Version, Input: &plan.MaterializePlan{Input: input}, Assignments: assignments}, nil
}

func parseDelete(l *lexer, catalog access.CatalogView) (*plan.DeletePlan, error) {
	if _, err := expectToken(l, tokenFrom); err != nil {
		return nil, err
	}
	table, scope, scan, err := parseMutationTarget(l, catalog)
	if err != nil {
		return nil, err
	}
	input, err := parseWhere(l, scan, scope)
	if err != nil {
		return nil, err
	}
	return &plan.DeletePlan{TableID: table.ID, SchemaVersion: table.Version, Input: &plan.MaterializePlan{Input: input}}, nil
}

func parseMutationTarget(l *lexer, catalog access.CatalogView) (*access.TableSchema, []boundColumn, plan.QueryPlan, error) {
	name, err := expectToken(l, tokenIdentifier)
	if err != nil {
		return nil, nil, nil, err
	}
	table, err := resolveTable(catalog, name.text)
	if err != nil {
		return nil, nil, nil, err
	}
	alias, err := parseAlias(l)
	if err != nil {
		return nil, nil, nil, err
	}
	if alias == "" {
		alias = table.Name
	}
	scan := &plan.SeqScanPlan{TableID: table.ID, SchemaVersion: table.Version, Output: tableOutputSchema(table)}
	return table, tableColumns(table, alias), scan, nil
}

func validateAssignment(dataType datum.DataType, column access.ColumnSchema) error {
	if dataType == datum.TypeNull {
		if column.NotNull || column.PrimaryKey {
			return fmt.Errorf("column %q cannot be NULL: %w", column.Name, dberr.ErrNotNullViolation)
		}
	} else if dataType != column.Type {
		return fmt.Errorf("column %q expects %s, got %s: %w", column.Name, column.Type, dataType, dberr.ErrTypeMismatch)
	}
	return nil
}
