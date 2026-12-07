package interpreter

import (
	"math"
	"reflect"

	"github.com/lainniay/godb/internal/execution/plan"
)

func foldExpressions(exprs []plan.ScalarExpr) []plan.ScalarExpr {
	result := make([]plan.ScalarExpr, len(exprs))
	for i, expr := range exprs {
		result[i] = foldExpression(expr)
	}
	return result
}

func simplifyProjection(project *plan.ProjectPlan) plan.QueryPlan {
	if identityProjection(project.Exprs, len(project.Input.OutputSchema().Columns)) && reflect.DeepEqual(project.Output, project.Input.OutputSchema()) {
		return project.Input
	}
	return project
}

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
