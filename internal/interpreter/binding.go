package interpreter

import (
	"fmt"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

type boundColumn struct {
	name      string
	qualifier string
	dataType  datum.DataType
}

func resolveTable(catalog access.CatalogView, name string) (*access.TableSchema, error) {
	if catalog == nil {
		return nil, fmt.Errorf("statement requires a catalog: %w", dberr.ErrUnsupportedOp)
	}
	table, err := catalog.GetTableByName(name)
	if err != nil {
		return nil, fmt.Errorf("resolve table %q: %w", name, err)
	}
	return table, nil
}

func tableColumns(table *access.TableSchema, qualifier string) []boundColumn {
	columns := make([]boundColumn, len(table.Columns))
	for i, column := range table.Columns {
		columns[i] = boundColumn{name: column.Name, qualifier: qualifier, dataType: column.Type}
	}
	return columns
}

func bindColumn(column *columnSyntax, scope []boundColumn) (*plan.ColumnRefExpr, error) {
	index := -1
	for i, existing := range scope {
		if existing.name == column.name && (column.qualifier == "" || column.qualifier == existing.qualifier) {
			if index >= 0 {
				return nil, fmt.Errorf("ambiguous column %q: %w", column.name, dberr.ErrSchemaMismatch)
			}
			index = i
		}
	}
	if index < 0 {
		return nil, fmt.Errorf("column %q.%q does not exist: %w", column.qualifier, column.name, dberr.ErrColumnNotFound)
	}
	return &plan.ColumnRefExpr{ColIndex: index, Type: scope[index].dataType}, nil
}

func requireBoolean(expr plan.ScalarExpr) error {
	if expr.ResultType() != datum.TypeBool && expr.ResultType() != datum.TypeNull {
		return fmt.Errorf("predicate must be BOOL, got %s: %w", expr.ResultType(), dberr.ErrTypeMismatch)
	}
	return nil
}
