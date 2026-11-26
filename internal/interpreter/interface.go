package interpreter

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/execution/plan"
)

// Interpreter 将 SQL 文本结合当前事务只读 CatalogView 解析、校验、绑定并生成静态 Statement
type Interpreter interface {
	Compile(sql string, catalog access.CatalogView) (plan.Statement, error)
}

// Optimizer 基于只读元数据与索引能力声明对静态 Plan 执行树变换优化，不原地修改输入计划
type Optimizer interface {
	Optimize(p plan.Plan, catalog access.CatalogView) (plan.Plan, error)
}
