package interpreter

import (
	"errors"
	"fmt"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

// parseAlterTable 绑定表结构变更并生成加列、删列或改名动作
func parseAlterTable(l *lexer, catalog access.CatalogView) (*plan.AlterTablePlan, error) {

	_, err := expectToken(l, tokenTable)
	if err != nil {
		return nil, fmt.Errorf("read TABLE keyword: %w", err)
	}

	name, err := expectToken(l, tokenIdentifier)
	if err != nil {
		return nil, fmt.Errorf("read table name: %w", err)
	}

	if catalog == nil {
		return nil, fmt.Errorf(
			"ALTER TABLE requires a catalog: %w",
			dberr.ErrUnsupportedOp,
		)
	}

	table, err := catalog.GetTableByName(name.text)
	if err != nil {
		return nil, fmt.Errorf("resolve table %q: %w", name.text, err)
	}

	operation, err := l.nextToken()
	if err != nil {
		return nil, fmt.Errorf("read ALTER operation: %w", err)
	}

	var action access.AlterAction

	switch operation.kind {
	case tokenAdd:
		_, err := expectToken(l, tokenColumn)
		if err != nil {
			return nil, fmt.Errorf("read COLUMN keyword: %w", err)
		}

		column, err := parseColumn(l)
		if err != nil {
			return nil, fmt.Errorf("parse added column: %w", err)
		}

		for _, existing := range table.Columns {
			if existing.Name == column.Name {
				return nil, fmt.Errorf(
					"column %q already exists: %w",
					column.Name,
					dberr.ErrColumnAlreadyExist,
				)
			}
		}

		action = &access.AddColumnAction{
			Column: column,
		}

	case tokenDrop:
		_, err := expectToken(l, tokenColumn)
		if err != nil {
			return nil, fmt.Errorf("read COLUMN keyword: %w", err)
		}

		columnName, err := expectToken(l, tokenIdentifier)
		if err != nil {
			return nil, fmt.Errorf("read dropped column name: %w", err)
		}

		found := false
		for _, existing := range table.Columns {
			if existing.Name == columnName.text {
				found = true
				break
			}
		}
		if !found {
			return nil, fmt.Errorf(
				"column %q does not exist: %w",
				columnName.text,
				dberr.ErrColumnNotFound,
			)
		}

		action = &access.DropColumnAction{
			ColumnName: columnName.text,
		}

	case tokenRename:
		target, err := l.nextToken()
		if err != nil {
			return nil, fmt.Errorf("read RENAME target: %w", err)
		}
		switch target.kind {
		case tokenColumn:
			columnName, err := expectToken(l, tokenIdentifier)
			if err != nil {
				return nil, fmt.Errorf("read renamed column name: %w", err)
			}
			_, err = expectToken(l, tokenTo)
			if err != nil {
				return nil, fmt.Errorf("read TO keyword: %w", err)
			}
			newName, err := expectToken(l, tokenIdentifier)
			if err != nil {
				return nil, fmt.Errorf("read new column name: %w", err)
			}

			found, occupied := false, false
			for _, column := range table.Columns {
				if column.Name == columnName.text {
					found = true
				}
				if column.Name == newName.text && column.Name != columnName.text {
					occupied = true
				}
			}
			if !found {
				return nil, fmt.Errorf("column %q does not exist: %w", columnName.text, dberr.ErrColumnNotFound)
			}
			if occupied {
				return nil, fmt.Errorf("column %q already exists: %w", newName.text, dberr.ErrColumnAlreadyExist)
			}

			action = &access.RenameColumnAction{
				ColumnName: columnName.text,
				NewName:    newName.text,
			}

		case tokenTo:
			newName, err := expectToken(l, tokenIdentifier)
			if err != nil {
				return nil, fmt.Errorf("read new table name: %w", err)
			}

			if newName.text != table.Name {
				_, err := catalog.GetTableByName(newName.text)
				if err == nil {
					return nil, fmt.Errorf("table %q already exists: %w", newName.text, dberr.ErrTableAlreadyExists)
				}
				if !errors.Is(err, dberr.ErrTableNotFound) {
					return nil, fmt.Errorf("resolve new table name %q: %w", newName.text, err)
				}
			}

			action = &access.RenameTableAction{NewName: newName.text}

		default:
			return nil, fmt.Errorf("expected COLUMN or TO after RENAME, got %q: %w", target.text, dberr.ErrUnsupportedOp)
		}

	default:
		return nil, fmt.Errorf(
			"unsupported ALTER operation %q: %w",
			operation.text,
			dberr.ErrUnsupportedOp,
		)
	}

	return &plan.AlterTablePlan{
		TableID: table.ID,
		Action:  action,
	}, nil
}
