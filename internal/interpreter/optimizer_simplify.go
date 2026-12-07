package interpreter

import (
	"math"
	"reflect"

	"github.com/lainniay/godb/internal/execution/plan"
)

// foldExpressions 生成独立切片并折叠每个标量表达式
func foldExpressions(exprs []plan.ScalarExpr) []plan.ScalarExpr {
	result := make([]plan.ScalarExpr, len(exprs))
	for i, expr := range exprs {
		result[i] = foldExpression(expr)
	}
	return result
}

// simplifyProjection 仅移除名称、类型和列顺序均保持不变的恒等投影
func simplifyProjection(project *plan.ProjectPlan) plan.QueryPlan {
	if identityProjection(project.Exprs, len(project.Input.OutputSchema().Columns)) && reflect.DeepEqual(project.Output, project.Input.OutputSchema()) {
		return project.Input
	}
	return project
}

// simplifyLimit 合并会读取相同输入前缀的分页并避免偏移溢出
func simplifyLimit(outer *plan.LimitPlan) plan.QueryPlan {
	inner, ok := outer.Input.(*plan.LimitPlan)
	if !ok || outer.Limit <= 0 || inner.Limit <= 0 || outer.Offset < 0 || inner.Offset < 0 || outer.Offset >= inner.Limit || inner.Offset > math.MaxInt64-outer.Offset {
		return outer
	}
	copy := *outer
	copy.Input = inner.Input
	copy.Offset += inner.Offset
	copy.Limit = min(copy.Limit, inner.Limit-outer.Offset)
	return &copy
}

// simplifySortKeys 保留首次出现的排序表达式并移除不会进一步区分记录的重复键
func simplifySortKeys(items []plan.OrderByItem) []plan.OrderByItem {
	var result []plan.OrderByItem
	for _, item := range items {
		item.Expr = foldExpression(item.Expr)
		duplicate := false
		for _, existing := range result {
			if reflect.DeepEqual(existing.Expr, item.Expr) {
				duplicate = true
				break
			}
		}
		if !duplicate {
			result = append(result, item)
		}
	}
	return result
}
