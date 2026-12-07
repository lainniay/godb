package interpreter

import (
	"fmt"

	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

// buildSelect 依次组合聚合、HAVING、排序、投影和分页并保留正确列下标
func buildSelect(query *selectQuery) (plan.QueryPlan, error) {
	items, err := expandSelectItems(query.items, query.scope)
	if err != nil {
		return nil, err
	}
	input := query.input
	bind := func(expr syntaxExpr) (plan.ScalarExpr, error) {
		return bindExpression(expr, query.scope)
	}
	aggregated := len(query.groups) > 0 || query.having != nil
	for _, item := range items {
		aggregated = aggregated || containsAggregate(item.expr)
	}
	for _, order := range query.order {
		aggregated = aggregated || containsAggregate(order.expr)
	}
	var aggregate *plan.AggregatePlan
	if aggregated {
		aggregate = &plan.AggregatePlan{Input: input}
		for _, group := range query.groups {
			resolved, err := resolveOrdinal(group, items)
			if err != nil {
				return nil, err
			}
			expr, err := bindExpression(resolved, query.scope)
			if err != nil {
				return nil, err
			}
			aggregate.GroupBy = append(aggregate.GroupBy, expr)
			aggregate.Output.Columns = append(aggregate.Output.Columns, plan.OutputColumn{Name: expressionName(group), Type: expr.ResultType()})
		}
		binding := &aggregateBinding{plan: aggregate, scope: query.scope}
		bind = binding.bind
		input = aggregate
	}
	exprs := make([]plan.ScalarExpr, len(items))
	output := plan.OutputSchema{Columns: make([]plan.OutputColumn, len(items))}
	for i, item := range items {
		exprs[i], err = bind(item.expr)
		if err != nil {
			return nil, err
		}
		name := item.alias
		if name == "" {
			name = expressionName(item.expr)
		}
		output.Columns[i] = plan.OutputColumn{Name: name, Type: exprs[i].ResultType()}
	}
	if query.having != nil {
		predicate, err := bind(query.having)
		if err != nil {
			return nil, err
		}
		if err := requireBoolean(predicate); err != nil {
			return nil, err
		}
		input = &plan.FilterPlan{Input: input, Predicate: predicate}
	}
	if len(query.order) > 0 {
		orderBy := make([]plan.OrderByItem, len(query.order))
		for i, order := range query.order {
			node, err := resolveOrderAlias(order.expr, items)
			if err != nil {
				return nil, err
			}
			expr, err := bind(node)
			if err != nil {
				return nil, err
			}
			orderBy[i] = plan.OrderByItem{Expr: expr, Desc: order.desc}
		}
		input = &plan.SortPlan{Input: input, OrderBy: orderBy}
	}
	if aggregate != nil && identityProjection(exprs, len(aggregate.Output.Columns)) {
		aggregate.Output = output
	} else {
		input = &plan.ProjectPlan{Input: input, Exprs: exprs, Output: output}
	}
	if query.limit != nil {
		query.limit.Input = input
		input = query.limit
	}
	return input, nil
}

// expandSelectItems 按作用域顺序展开全表或限定表的通配符
func expandSelectItems(items []selectItem, scope []boundColumn) ([]selectItem, error) {
	var expanded []selectItem
	for _, item := range items {
		star, ok := item.expr.(*starSyntax)
		if !ok {
			expanded = append(expanded, item)
			continue
		}
		if item.alias != "" {
			return nil, fmt.Errorf("wildcard cannot have an alias: %w", dberr.ErrUnsupportedOp)
		}
		before := len(expanded)
		for _, column := range scope {
			if star.qualifier == "" || star.qualifier == column.qualifier {
				expanded = append(expanded, selectItem{expr: &columnSyntax{qualifier: column.qualifier, name: column.name}})
			}
		}
		if len(expanded) == before {
			return nil, fmt.Errorf("unknown wildcard qualifier %q: %w", star.qualifier, dberr.ErrColumnNotFound)
		}
	}
	return expanded, nil
}

// identityProjection 判断投影是否完整保留聚合输出及其列顺序
func identityProjection(exprs []plan.ScalarExpr, width int) bool {
	if len(exprs) != width {
		return false
	}
	for i, expr := range exprs {
		column, ok := expr.(*plan.ColumnRefExpr)
		if !ok || column.ColIndex != i {
			return false
		}
	}
	return true
}

// resolveOrderAlias 优先将 ORDER BY 的单独名称解析为唯一的投影别名
func resolveOrderAlias(node syntaxExpr, items []selectItem) (syntaxExpr, error) {
	resolved, err := resolveOrdinal(node, items)
	if err != nil {
		return nil, err
	}
	if resolved != node {
		return resolved, nil
	}
	column, ok := node.(*columnSyntax)
	if !ok || column.qualifier != "" {
		return node, nil
	}
	var match syntaxExpr
	for _, item := range items {
		if item.alias != "" && item.alias == column.name {
			if match != nil {
				return nil, fmt.Errorf("ambiguous output alias %q: %w", column.name, dberr.ErrSchemaMismatch)
			}
			match = item.expr
		}
	}
	if match != nil {
		return match, nil
	}
	return node, nil
}

// resolveOrdinal 将分组或排序中的整数位置绑定为对应的投影表达式
func resolveOrdinal(node syntaxExpr, items []selectItem) (syntaxExpr, error) {
	literal, ok := node.(*literalSyntax)
	if !ok || literal.value.Type != datum.TypeInt {
		return node, nil
	}
	position := literal.value.Int
	if position < 1 || position > int64(len(items)) {
		return nil, fmt.Errorf("output position %d is out of range: %w", position, dberr.ErrSchemaMismatch)
	}
	return items[position-1].expr, nil
}

// expressionName 为没有显式别名的输出表达式提供名称
func expressionName(node syntaxExpr) string {
	switch node := node.(type) {
	case *columnSyntax:
		return node.name
	case *callSyntax:
		return node.name
	default:
		return "expr"
	}
}
