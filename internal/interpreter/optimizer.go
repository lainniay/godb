package interpreter

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/execution/plan"
)

type sqlOptimizer struct {
}

// NewOptimizer 构造保留原计划语义的基础优化器
func NewOptimizer() Optimizer {
	return &sqlOptimizer{}
}

// Optimize 返回原计划且不修改任何输入节点
func (*sqlOptimizer) Optimize(p plan.Plan, catalog access.CatalogView) (plan.Plan, error) {
	return p, nil
}
