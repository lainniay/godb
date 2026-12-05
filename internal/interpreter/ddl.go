package interpreter

import (
	"fmt"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

// expectToken 读取并核对预期 token，失败时保留原始位置和错误类型
func expectToken(l *lexer, want tokenKind) (token, error) {
	tok, err := l.nextToken()
	if err != nil {
		return token{}, fmt.Errorf("read expected token %w", err)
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

// parseColumn 解析单列定义与约束，将结束分隔符留给外层语句处理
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

// parseCreateTable 解析建表结构及 IF NOT EXISTS 并拒绝重复列名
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

	for {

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

		columns = append(columns, column)

		separator, err := l.nextToken()
		if err != nil {
			return nil, fmt.Errorf("read column separator: %w", err)
		}

		switch separator.kind {

		case tokenComma:
			continue

		case tokenRightParen:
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
