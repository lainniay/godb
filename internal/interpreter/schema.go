package interpreter

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/execution/plan"
)

// tableOutputSchema 将表列名称和类型转换为计划的输出结构
func tableOutputSchema(table *access.TableSchema) plan.OutputSchema {
	columns := make([]plan.OutputColumn, len(table.Columns))
	for i, column := range table.Columns {
		columns[i] = plan.OutputColumn{Name: column.Name, Type: column.Type}
	}
	return plan.OutputSchema{Columns: columns}
}

// scopeOutput 按输入列作用域的顺序生成连接输出结构
func scopeOutput(scope []boundColumn) plan.OutputSchema {
	columns := make([]plan.OutputColumn, len(scope))
	for i, column := range scope {
		columns[i] = plan.OutputColumn{Name: column.name, Type: column.dataType}
	}
	return plan.OutputSchema{Columns: columns}
}
