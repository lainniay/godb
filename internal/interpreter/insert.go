package interpreter

import (
	"fmt"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

type insertTarget struct {
	table   *access.TableSchema
	indices []int
}

func parseInsert(l *lexer, catalog access.CatalogView) (*plan.InsertPlan, error) {

	if _, err := expectToken(l, tokenInto); err != nil {
		return nil, fmt.Errorf("read INTO keyword: %w", err)
	}

	name, err := expectToken(l, tokenIdentifier)
	if err != nil {
		return nil, fmt.Errorf("read insert table name: %w", err)
	}

	if catalog == nil {
		return nil, fmt.Errorf("INSERT requires a catalog: %w", dberr.ErrUnsupportedOp)
	}
	table, err := catalog.GetTableByName(name.text)
	if err != nil {
		return nil, fmt.Errorf("resolve table %q: %w", name.text, err)
	}

	indices, err := parseInsertColumns(l, table)
	if err != nil {
		return nil, fmt.Errorf("read insert columns: %w", err)
	}
	query, err := consumeIf(l, tokenSelect)
	if err != nil {
		return nil, err
	}
	if query {
		return parseInsertSelect(l, catalog, insertTarget{table: table, indices: indices})
	}
	if _, err := expectToken(l, tokenValues); err != nil {
		return nil, fmt.Errorf("read VALUES keyword: %w", err)
	}
	values := &plan.ValuesPlan{Output: tableOutputSchema(table)}
	for {
		row, err := parseInsertRow(l, table, indices)
		if err != nil {
			return nil, fmt.Errorf("read insert row %d: %w", len(values.Rows)+1, err)
		}

		values.Rows = append(values.Rows, row)
		next, err := l.peekToken()
		if err != nil {
			return nil, fmt.Errorf("peek after insert row: %w", err)
		}
		if next.kind != tokenComma {
			break
		}
		if _, err := expectToken(l, tokenComma); err != nil {
			return nil, fmt.Errorf("read insert row separator: %w", err)
		}
	}
	return &plan.InsertPlan{
		TableID:       table.ID,
		SchemaVersion: table.Version,
		Input:         values,
	}, nil
}

func parseInsertColumns(l *lexer, table *access.TableSchema) ([]int, error) {
	next, err := l.peekToken()
	if err != nil {
		return nil, fmt.Errorf("peek insert columns: %w", err)
	}

	if next.kind != tokenLeftParen {
		indices := make([]int, len(table.Columns))
		for i := range indices {
			indices[i] = i
		}
		return indices, nil
	}

	if _, err := expectToken(l, tokenLeftParen); err != nil {
		return nil, fmt.Errorf("read insert column list: %w", err)
	}

	var indices []int
	seen := make([]bool, len(table.Columns))
	for {
		name, err := expectToken(l, tokenIdentifier)
		if err != nil {
			return nil, fmt.Errorf("read insert column name: %w", err)
		}
		index := -1
		for i, column := range table.Columns {
			if column.Name == name.text {
				index = i
				break
			}
		}
		if index < 0 {
			return nil, fmt.Errorf("column %q does not exist: %w", name.text, dberr.ErrColumnNotFound)
		}
		if seen[index] {
			return nil, fmt.Errorf("duplicate insert column %q: %w", name.text, dberr.ErrColumnAlreadyExist)
		}
		seen[index] = true
		indices = append(indices, index)

		separator, err := l.nextToken()
		if err != nil {
			return nil, fmt.Errorf("read insert column separator: %w", err)
		}
		switch separator.kind {
		case tokenRightParen:
			return indices, nil
		case tokenComma:
		default:
			return nil, fmt.Errorf("expected comma or ) in insert columns, got %q: %w", separator.text, dberr.ErrUnsupportedOp)
		}
	}
}

func parseInsertRow(l *lexer, table *access.TableSchema, indices []int) ([]plan.ScalarExpr, error) {
	if _, err := expectToken(l, tokenLeftParen); err != nil {
		return nil, fmt.Errorf("read insert row opening: %w", err)
	}
	exprs := make([]plan.ScalarExpr, len(table.Columns))
	for i, column := range table.Columns {
		value := datum.NullValue()
		if column.Default != nil {
			value = *column.Default
		}
		exprs[i] = &plan.LiteralExpr{Value: value}
	}
	for position := 0; ; position++ {
		if position >= len(indices) {
			return nil, fmt.Errorf("too many insert values, expected %d: %w", len(indices), dberr.ErrSchemaMismatch)
		}
		next, err := l.peekToken()
		if err != nil {
			return nil, fmt.Errorf("peek insert value: %w", err)
		}
		if next.kind == tokenDefault {
			if _, err := expectToken(l, tokenDefault); err != nil {
				return nil, fmt.Errorf("read DEFAULT value: %w", err)
			}
		} else {
			node, err := parseExpression(l, 1)
			if err != nil {
				return nil, fmt.Errorf("read insert value %d: %w", position+1, err)
			}
			expr, err := bindExpression(node, nil)
			if err != nil {
				return nil, fmt.Errorf("bind insert value %d: %w", position+1, err)
			}
			exprs[indices[position]] = expr
		}
		separator, err := l.nextToken()
		if err != nil {
			return nil, fmt.Errorf("read insert value separator: %w", err)
		}
		switch separator.kind {
		case tokenRightParen:
			if position+1 != len(indices) {
				return nil, fmt.Errorf("got %d insert values, expected %d: %w", position+1, len(indices), dberr.ErrSchemaMismatch)
			}
			for i, expr := range exprs {
				if err := validateAssignment(expr.ResultType(), table.Columns[i]); err != nil {
					return nil, err
				}
			}
			return exprs, nil
		case tokenComma:
		default:
			return nil, fmt.Errorf("expected comma or ) after insert value, got %q: %w", separator.text, dberr.ErrUnsupportedOp)
		}
	}
}
