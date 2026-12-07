package interpreter

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/execution/plan"
)

type sqlOptimizer struct {
}

// NewOptimizer 构造基于索引能力选择访问路径的规则优化器
func NewOptimizer() Optimizer {
	return &sqlOptimizer{}
}

// Optimize 复制需要改写的计划节点并优化查询及写操作的输入树
func (*sqlOptimizer) Optimize(p plan.Plan, catalog access.CatalogView) (plan.Plan, error) {
	optimized, err := optimizePlan(p, catalog)
	if err != nil {
		return nil, err
	}
	return optimized, nil
}

// optimizePlan 对查询或写操作选择相应的输入树改写路径
func optimizePlan(p plan.Plan, catalog access.CatalogView) (plan.Plan, error) {
	switch p := p.(type) {
	case plan.QueryPlan:
		return optimizeQuery(p, catalog)
	case *plan.InsertPlan:
		copy := *p
		input, err := optimizeQuery(p.Input, catalog)
		copy.Input = input
		return &copy, err
	case *plan.UpdatePlan:
		copy := *p
		input, err := optimizeQuery(p.Input, catalog)
		copy.Input = input
		return &copy, err
	case *plan.DeletePlan:
		copy := *p
		input, err := optimizeQuery(p.Input, catalog)
		copy.Input = input
		return &copy, err
	default:
		return p, nil
	}
}

// optimizeQuery 从叶到根改写输入树并保留过滤条件及物化边界
func optimizeQuery(p plan.QueryPlan, catalog access.CatalogView) (plan.QueryPlan, error) {
	switch p := p.(type) {
	case *plan.FilterPlan:
		input, err := optimizeQuery(p.Input, catalog)
		if err != nil {
			return nil, err
		}
		if scan, ok := input.(*plan.SeqScanPlan); ok && catalog != nil {
			input, err = indexedInput(scan, p.Predicate, catalog)
			if err != nil {
				return nil, err
			}
		}
		copy := *p
		copy.Input = input
		return &copy, nil
	case *plan.ProjectPlan:
		copy := *p
		input, err := optimizeQuery(p.Input, catalog)
		copy.Input = input
		return &copy, err
	case *plan.SortPlan:
		copy := *p
		input, err := optimizeQuery(p.Input, catalog)
		copy.Input = input
		return &copy, err
	case *plan.AggregatePlan:
		copy := *p
		input, err := optimizeQuery(p.Input, catalog)
		copy.Input = input
		return &copy, err
	case *plan.LimitPlan:
		copy := *p
		input, err := optimizeQuery(p.Input, catalog)
		copy.Input = input
		return &copy, err
	case *plan.MaterializePlan:
		copy := *p
		input, err := optimizeQuery(p.Input, catalog)
		copy.Input = input
		return &copy, err
	case *plan.JoinPlan:
		left, err := optimizeQuery(p.Left, catalog)
		if err != nil {
			return nil, err
		}
		right, err := optimizeQuery(p.Right, catalog)
		if err != nil {
			return nil, err
		}
		copy := *p
		copy.Left, copy.Right = left, right
		return &copy, nil
	default:
		return p, nil
	}
}
