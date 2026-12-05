package interpreter

import (
	"errors"
	"fmt"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

// parseDropTable 绑定删表目标，仅在 IF EXISTS 下忽略表不存在错误
func parseDropTable(l *lexer, catalog access.CatalogView) (*plan.DropTablePlan, error) {

	_, err := expectToken(l, tokenTable)
	if err != nil {
		return nil, fmt.Errorf("read TABLE keyword: %w", err)
	}

	ifExists := false
	next, err := l.peekToken()
	if err != nil {
		return nil, fmt.Errorf("peek table name or IF: %w", err)
	}

	if next.kind == tokenIf {
		for _, kind := range []tokenKind{tokenIf, tokenExists} {
			_, err = expectToken(l, kind)
			if err != nil {
				return nil, fmt.Errorf("read IF EXISTS: %w", err)
			}
		}
		ifExists = true
	}

	name, err := expectToken(l, tokenIdentifier)
	if err != nil {
		return nil, fmt.Errorf("read table name: %w", err)
	}

	if catalog == nil {
		return nil, fmt.Errorf(
			"DROP TABLE requires a catalog: %w",
			dberr.ErrUnsupportedOp,
		)
	}

	table, err := catalog.GetTableByName(name.text)
	if err != nil {

		if ifExists && errors.Is(err, dberr.ErrTableNotFound) {
			return &plan.DropTablePlan{
				IfExists: true,
			}, nil
		}
		return nil, fmt.Errorf("resolve table %q: %w", name.text, err)
	}

	return &plan.DropTablePlan{
		TableID:  table.ID,
		IfExists: ifExists,
	}, nil
}
