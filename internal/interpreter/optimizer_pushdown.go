package interpreter

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

// pushFilter 在不跨越潜在求值错误和外连接补空边界时下推过滤条件
func pushFilter(filter *plan.FilterPlan, catalog access.CatalogView) (plan.QueryPlan, bool, error) {
	if !safeScalar(filter.Predicate) {
		return filter, false, nil
	}
	switch input := filter.Input.(type) {
	case *plan.ProjectPlan:
		for _, expr := range input.Exprs {
			if !safeScalar(expr) {
				return filter, false, nil
			}
		}
		predicate, ok := replaceColumns(filter.Predicate, input.Exprs)
		if !ok {
			return filter, false, nil
		}
		child, err := optimizeQuery(&plan.FilterPlan{Input: input.Input, Predicate: predicate}, catalog)
		if err != nil {
			return nil, false, err
		}
		copy := *input
		copy.Input = child
		return &copy, true, nil
	case *plan.JoinPlan:
		if !safeScalar(input.Condition) {
			return filter, false, nil
		}
		leftWidth := len(input.Left.OutputSchema().Columns)
		rightColumns := input.Right.OutputSchema().Columns
		mapping := make([]plan.ScalarExpr, leftWidth+len(rightColumns))
		for i, column := range rightColumns {
			mapping[leftWidth+i] = &plan.ColumnRefExpr{ColIndex: i, Type: column.Type}
		}
		var left, right, remaining []plan.ScalarExpr
		for _, term := range conjuncts(filter.Predicate) {
			switch expressionSides(term, leftWidth) {
			case 1:
				left = append(left, term)
			case 2:
				if input.Type == plan.JoinInner {
					mapped, ok := replaceColumns(term, mapping)
					if ok {
						right = append(right, mapped)
						continue
					}
				}
				remaining = append(remaining, term)
			default:
				remaining = append(remaining, term)
			}
		}
		if len(left)+len(right) == 0 {
			return filter, false, nil
		}
		copy := *input
		var err error
		if len(left) > 0 {
			copy.Left, err = optimizeQuery(&plan.FilterPlan{Input: input.Left, Predicate: combineConjuncts(left)}, catalog)
		}
		if err != nil {
			return nil, false, err
		}
		if len(right) > 0 {
			copy.Right, err = optimizeQuery(&plan.FilterPlan{Input: input.Right, Predicate: combineConjuncts(right)}, catalog)
		}
		if err != nil {
			return nil, false, err
		}
		if len(remaining) == 0 {
			return &copy, true, nil
		}
		return &plan.FilterPlan{Input: &copy, Predicate: combineConjuncts(remaining)}, true, nil
	default:
		return filter, false, nil
	}
}

// conjuncts 按原有顺序展开 AND 而不拆解 OR
func conjuncts(expr plan.ScalarExpr) []plan.ScalarExpr {
	if binary, ok := expr.(*plan.BinaryExpr); ok && binary.Op == plan.BinaryAnd {
		return append(conjuncts(binary.Left), conjuncts(binary.Right)...)
	}
	return []plan.ScalarExpr{expr}
}

// combineConjuncts 保持条件顺序重建类型为 BOOL 的合取表达式
func combineConjuncts(terms []plan.ScalarExpr) plan.ScalarExpr {
	result := terms[0]
	for _, term := range terms[1:] {
		result = &plan.BinaryExpr{Op: plan.BinaryAnd, Left: result, Right: term, Type: datum.TypeBool}
	}
	return result
}

// expressionSides 标识表达式引用左侧、右侧或两侧的输入列
func expressionSides(expr plan.ScalarExpr, leftWidth int) int {
	switch expr := expr.(type) {
	case *plan.ColumnRefExpr:
		if expr.ColIndex < 0 {
			return 4
		}
		if expr.ColIndex < leftWidth {
			return 1
		}
		return 2
	case *plan.LiteralExpr:
		return 0
	case *plan.UnaryExpr:
		return expressionSides(expr.Expr, leftWidth)
	case *plan.BinaryExpr:
		return expressionSides(expr.Left, leftWidth) | expressionSides(expr.Right, leftWidth)
	default:
		return 4
	}
}

// replaceColumns 复制表达式并用投影或连接侧映射替换列引用
func replaceColumns(expr plan.ScalarExpr, mapping []plan.ScalarExpr) (plan.ScalarExpr, bool) {
	switch expr := expr.(type) {
	case *plan.ColumnRefExpr:
		if expr.ColIndex < 0 || expr.ColIndex >= len(mapping) || mapping[expr.ColIndex] == nil {
			return nil, false
		}
		return mapping[expr.ColIndex], true
	case *plan.LiteralExpr:
		return expr, true
	case *plan.UnaryExpr:
		child, ok := replaceColumns(expr.Expr, mapping)
		copy := *expr
		copy.Expr = child
		return &copy, ok
	case *plan.BinaryExpr:
		left, lok := replaceColumns(expr.Left, mapping)
		right, rok := replaceColumns(expr.Right, mapping)
		copy := *expr
		copy.Left, copy.Right = left, right
		return &copy, lok && rok
	default:
		return nil, false
	}
}
