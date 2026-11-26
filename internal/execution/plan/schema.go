package plan

import "github.com/lainniay/godb/internal/datum"

// OutputColumn 描述查询算子输出的一列逻辑名称与类型
type OutputColumn struct {
	Name string
	Type datum.DataType
}

// OutputSchema 描述 QueryPlan 输出列的强类型契约，独立于 RowIdentity
type OutputSchema struct {
	Columns []OutputColumn
}
