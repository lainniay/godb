package interpreter

import (
	"fmt"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

func expectToken(l *lexer, want tokenKind) (token, error) {
	tok, err := l.nextToken()
	if err != nil {
		return token{}, fmt.Errorf("read expected token: %w", err)
	}

	if tok.kind != want {
		return token{}, fmt.Errorf(
			"expected %s at byte %d, got %s: %w",
			want,
			tok.pos,
			tok.kind,
			dberr.ErrUnsupportedOp,
		)
	}

	return tok, nil
}

func parseColumn(l *lexer) (access.ColumnSchema, error) {
	name, err := expectToken(l, tokenIdentifier)
	if err != nil {
		return access.ColumnSchema{}, fmt.Errorf("read column name: %w", err)
	}

	tok, err := l.nextToken()
	if err != nil {
		return access.ColumnSchema{}, fmt.Errorf("read column type: %w", err)
	}

	var dataType datum.DataType
	switch tok.kind {
	case tokenInt:
		dataType = datum.TypeInt
	case tokenText:
		dataType = datum.TypeText
	case tokenFloat:
		dataType = datum.TypeFloat
	case tokenBool:
		dataType = datum.TypeBool
	default:
		return access.ColumnSchema{}, fmt.Errorf(
			"unsupported column type %q at byte %d: %w",
			tok.text,
			tok.pos,
			dberr.ErrUnsupportedOp,
		)
	}

	column := access.ColumnSchema{
		Name: name.text,
		Type: dataType,
	}

	for {
		next, err := l.peekToken()
		if err != nil {
			return access.ColumnSchema{}, fmt.Errorf("peek column constraint: %w", err)
		}

		switch next.kind {
		case tokenComma, tokenRightParen, tokenSemicolon, tokenEOF:
			if column.NotNull && column.Default != nil &&
				column.Default.IsNull() {
				return access.ColumnSchema{}, fmt.Errorf(
					"NULL default for NOT NULL column %q: %w",
					column.Name,
					dberr.ErrNotNullViolation,
				)
			}
			return column, nil
		}

		tok, err := l.nextToken()
		if err != nil {
			return access.ColumnSchema{}, fmt.Errorf("read column constraint: %w", err)
		}

		switch tok.kind {
		case tokenPrimary:
			_, err := expectToken(l, tokenKey)
			if err != nil {
				return access.ColumnSchema{}, fmt.Errorf("read PRIMARY KEY: %w", err)
			}
			column.PrimaryKey = true
			column.NotNull = true

		case tokenNot:
			_, err := expectToken(l, tokenNull)
			if err != nil {
				return access.ColumnSchema{}, fmt.Errorf("read NOT NULL: %w", err)
			}
			column.NotNull = true

		case tokenUnique:
			column.Unique = true

		case tokenDefault:

			if column.Default != nil {
				return access.ColumnSchema{}, fmt.Errorf(
					"duplicate DEFAULT clause: %w",
					dberr.ErrUnsupportedOp,
				)
			}

			value, err := parseLiteral(l)
			if err != nil {
				return access.ColumnSchema{}, fmt.Errorf("parse DEFAULT: %w", err)
			}

			if !value.IsNull() && value.Type != column.Type {
				return access.ColumnSchema{}, fmt.Errorf(
					"default type %s does not match column type %s: %w",
					value.Type,
					column.Type,
					dberr.ErrTypeMismatch,
				)
			}

			column.Default = &value

		default:
			return access.ColumnSchema{}, fmt.Errorf(
				"unsupported column constraint %q at byte %d: %w",
				tok.text,
				tok.pos,
				dberr.ErrUnsupportedOp,
			)
		}
	}
}

func parseCreateTable(l *lexer) (*plan.CreateTablePlan, error) {

	_, err := expectToken(l, tokenTable)
	if err != nil {
		return nil, fmt.Errorf("read TABLE keyword: %w", err)
	}

	ifNotExists := false
	next, err := l.peekToken()
	if err != nil {
		return nil, fmt.Errorf("peek table name or IF: %w", err)
	}

	if next.kind == tokenIf {
		for _, kind := range []tokenKind{
			tokenIf,
			tokenNot,
			tokenExists,
		} {
			_, err = expectToken(l, kind)
			if err != nil {
				return nil, fmt.Errorf("read IF NOT EXISTS: %w", err)
			}
		}
		ifNotExists = true
	}

	name, err := expectToken(l, tokenIdentifier)
	if err != nil {
		return nil, fmt.Errorf("read table name: %w", err)
	}

	_, err = expectToken(l, tokenLeftParen)
	if err != nil {
		return nil, fmt.Errorf("read column list start: %w", err)
	}

	var columns []access.ColumnSchema
	var tablePK []string
	hasInlinePK := false

	for {
		next, err := l.peekToken()
		if err != nil {
			return nil, fmt.Errorf("peek table element: %w", err)
		}

		if next.kind == tokenPrimary {
			if len(tablePK) > 0 || hasInlinePK {
				return nil, fmt.Errorf("duplicate PRIMARY KEY constraint: %w", dberr.ErrUnsupportedOp)
			}
			pkCols, err := parseTablePrimaryKey(l)
			if err != nil {
				return nil, fmt.Errorf("parse table PRIMARY KEY: %w", err)
			}
			tablePK = pkCols
		} else {
			column, err := parseColumn(l)
			if err != nil {
				return nil, fmt.Errorf("parse table column: %w", err)
			}

			for _, existing := range columns {
				if existing.Name == column.Name {
					return nil, fmt.Errorf(
						"duplicate column %q: %w",
						column.Name,
						dberr.ErrColumnAlreadyExist,
					)
				}
			}
			if column.PrimaryKey {
				if len(tablePK) > 0 {
					return nil, fmt.Errorf("duplicate PRIMARY KEY constraint: %w", dberr.ErrUnsupportedOp)
				}
				hasInlinePK = true
			}

			columns = append(columns, column)
		}

		separator, err := l.nextToken()
		if err != nil {
			return nil, fmt.Errorf("read column separator: %w", err)
		}

		switch separator.kind {
		case tokenComma:
			continue

		case tokenRightParen:
			if len(columns) == 0 {
				return nil, fmt.Errorf("table %q requires at least one column: %w", name.text, dberr.ErrSchemaMismatch)
			}
			if err := applyTablePrimaryKey(columns, tablePK); err != nil {
				return nil, err
			}
			return &plan.CreateTablePlan{
				Schema: &access.TableSchema{
					Name:    name.text,
					Columns: columns,
				},
				IfNotExists: ifNotExists,
			}, nil
		default:
			return nil, fmt.Errorf(
				"expected comma or right parenthesis at byte %d: %w",
				separator.pos,
				dberr.ErrUnsupportedOp,
			)
		}
	}
}

func parseTablePrimaryKey(l *lexer) ([]string, error) {
	if _, err := expectToken(l, tokenPrimary); err != nil {
		return nil, err
	}
	if _, err := expectToken(l, tokenKey); err != nil {
		return nil, err
	}
	if _, err := expectToken(l, tokenLeftParen); err != nil {
		return nil, err
	}
	var names []string
	for {
		col, err := expectToken(l, tokenIdentifier)
		if err != nil {
			return nil, err
		}
		names = append(names, col.text)
		sep, err := l.nextToken()
		if err != nil {
			return nil, err
		}
		switch sep.kind {
		case tokenComma:
			continue
		case tokenRightParen:
			return names, nil
		default:
			return nil, fmt.Errorf("expected comma or ) in PRIMARY KEY, got %q: %w", sep.text, dberr.ErrUnsupportedOp)
		}
	}
}

func applyTablePrimaryKey(columns []access.ColumnSchema, pkCols []string) error {
	seen := make(map[string]bool, len(pkCols))
	for _, colName := range pkCols {
		if seen[colName] {
			return fmt.Errorf("duplicate primary key column %q: %w", colName, dberr.ErrColumnAlreadyExist)
		}
		seen[colName] = true
		idx := -1
		for i := range columns {
			if columns[i].Name == colName {
				idx = i
				break
			}
		}
		if idx < 0 {
			return fmt.Errorf("primary key column %q does not exist: %w", colName, dberr.ErrColumnNotFound)
		}
		if columns[idx].Default != nil && columns[idx].Default.IsNull() {
			return fmt.Errorf("NULL default for PRIMARY KEY column %q: %w", colName, dberr.ErrNotNullViolation)
		}
		columns[idx].PrimaryKey = true
		columns[idx].NotNull = true
	}
	return nil
}
