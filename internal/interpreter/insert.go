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

// parseInsert 解析插入目标和输入并生成完整的插入计划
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

// parseInsertColumns 将 SQL 提供的列顺序映射到表列下标并拒绝缺失或重复列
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

// parseInsertRow 按表列顺序补齐默认值和 NULL 后覆盖本行提供的值
func parseInsertRow(l *lexer, table *access.TableSchema, indices []int) ([]plan.ScalarExpr, error) {
	if _, err := expectToken(l, tokenLeftParen); err != nil {
		return nil, fmt.Errorf("read insert row opening: %w", err)
	}
	row := make(datum.Row, len(table.Columns))
	for i, column := range table.Columns {
		row[i] = datum.NullValue()
		if column.Default != nil {
			row[i] = *column.Default
		}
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
			value, err := parseLiteral(l)
			if err != nil {
				return nil, fmt.Errorf("read insert value %d: %w", position+1, err)
			}
			row[indices[position]] = value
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
			return insertRowExpressions(row, table)
		case tokenComma:
		default:
			return nil, fmt.Errorf("expected comma or ) after insert value, got %q: %w", separator.text, dberr.ErrUnsupportedOp)
		}
	}
}

// insertRowExpressions 校验完整行的类型和非空约束并包装为常量表达式
func insertRowExpressions(row datum.Row, table *access.TableSchema) ([]plan.ScalarExpr, error) {
	exprs := make([]plan.ScalarExpr, len(row))
	for i, value := range row {
		column := table.Columns[i]
		if value.IsNull() {
			if column.NotNull || column.PrimaryKey {
				return nil, fmt.Errorf("column %q cannot be NULL: %w", column.Name, dberr.ErrNotNullViolation)
			}
		} else if value.Type != column.Type {
			return nil, fmt.Errorf("column %q expects %v, got %v: %w", column.Name, column.Type, value.Type, dberr.ErrTypeMismatch)
		}
		exprs[i] = &plan.LiteralExpr{Value: value}
	}
	return exprs, nil
}
