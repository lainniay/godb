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

// resolveTable 通过活动事务的只读目录绑定表名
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

// tableColumns 建立表或别名对应的列绑定作用域
func tableColumns(table *access.TableSchema, qualifier string) []boundColumn {
	columns := make([]boundColumn, len(table.Columns))
	for i, column := range table.Columns {
		columns[i] = boundColumn{name: column.Name, qualifier: qualifier, dataType: column.Type}
	}
	return columns
}

// bindColumn 将可选限定名解析为唯一的输入列下标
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

// requireBoolean 校验筛选和连接条件允许布尔值或 SQL NULL
func requireBoolean(expr plan.ScalarExpr) error {
	if expr.ResultType() != datum.TypeBool && expr.ResultType() != datum.TypeNull {
		return fmt.Errorf("predicate must be BOOL, got %s: %w", expr.ResultType(), dberr.ErrTypeMismatch)
	}
	return nil
}
