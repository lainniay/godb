package interpreter

import (
	"fmt"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

type sqlInterpreter struct {
}

// NewInterpreter 构造通过只读目录编译 SQL 的解释器
func NewInterpreter() Interpreter {
	return &sqlInterpreter{}
}

// Compile 解析单条 SQL 并生成静态计划或事务控制指令
func (i *sqlInterpreter) Compile(
	sql string,
	catalog access.CatalogView,
) (plan.Statement, error) {
	l := lexer{
		sql: sql,
	}

	tok, err := l.nextToken()
	if err != nil {
		return nil, fmt.Errorf("read statement: %w", err)
	}

	var stmt plan.Statement

	switch tok.kind {
	case tokenBegin:
		stmt = &plan.TransactionControl{
			Action: plan.TxnBegin,
		}
	case tokenCommit:
		stmt = &plan.TransactionControl{
			Action: plan.TxnCommit,
		}
	case tokenRollback:
		stmt = &plan.TransactionControl{
			Action: plan.TxnRollback,
		}
	case tokenCreate:
		stmt, err = parseCreate(&l, catalog)
		if err != nil {
			return nil, fmt.Errorf("parse CREATE: %w", err)
		}
	case tokenDrop:
		stmt, err = parseDrop(&l, catalog)
		if err != nil {
			return nil, fmt.Errorf("parse DROP: %w", err)
		}
	case tokenAlter:
		stmt, err = parseAlterTable(&l, catalog)
		if err != nil {
			return nil, fmt.Errorf("parse ALTER TABLE: %w", err)
		}
	case tokenInsert:
		stmt, err = parseInsert(&l, catalog)
		if err != nil {
			return nil, fmt.Errorf("parse INSERT: %w", err)
		}
	case tokenSelect:
		stmt, err = parseSelect(&l, catalog)
		if err != nil {
			return nil, fmt.Errorf("parse SELECT: %w", err)
		}
	case tokenUpdate:
		stmt, err = parseUpdate(&l, catalog)
		if err != nil {
			return nil, fmt.Errorf("parse UPDATE: %w", err)
		}
	case tokenDelete:
		stmt, err = parseDelete(&l, catalog)
		if err != nil {
			return nil, fmt.Errorf("parse DELETE: %w", err)
		}
	default:
		return nil, fmt.Errorf(
			"unsupported statement %q at byte %d: %w",
			tok.text,
			tok.pos,
			dberr.ErrUnsupportedOp,
		)
	}

	tok, err = l.nextToken()
	if err != nil {
		return nil, fmt.Errorf("read statement end: %w", err)
	}

	if tok.kind == tokenSemicolon {
		tok, err = l.nextToken()
		if err != nil {
			return nil, fmt.Errorf("read after semicolon: %w", err)
		}
	}

	if tok.kind != tokenEOF {
		return nil, fmt.Errorf(
			"unexpected token %q at byte %d:%w",
			tok.text,
			tok.pos,
			dberr.ErrUnsupportedOp,
		)
	}

	return stmt, nil

}
