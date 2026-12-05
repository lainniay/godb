package interpreter

import (
	"fmt"
	"reflect"

	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

type aggregateBinding struct {
	plan  *plan.AggregatePlan
	scope []boundColumn
}

// containsAggregate 判断表达式是否需要分组聚合阶段
func containsAggregate(node syntaxExpr) bool {
	switch node := node.(type) {
	case *callSyntax:
		return true
	case *unarySyntax:
		return containsAggregate(node.expr)
	case *binarySyntax:
		return containsAggregate(node.left) || containsAggregate(node.right)
	case *literalSyntax, *columnSyntax, *starSyntax:
		return false
	default:
		panic("unknown expression syntax")
	}
}

// bind 将分组表达式和聚合调用映射到 AggregatePlan 的输出列
func (a *aggregateBinding) bind(node syntaxExpr) (plan.ScalarExpr, error) {
	if !containsAggregate(node) {
		expr, err := bindExpression(node, a.scope)
		if err != nil {
			return nil, err
		}
		for i, group := range a.plan.GroupBy {
			if reflect.DeepEqual(expr, group) {
				return &plan.ColumnRefExpr{ColIndex: i, Type: expr.ResultType()}, nil
			}
		}
	}
	switch node := node.(type) {
	case *literalSyntax:
		return &plan.LiteralExpr{Value: node.value}, nil
	case *callSyntax:
		return a.bindCall(node)
	case *unarySyntax:
		expr, err := a.bind(node.expr)
		if err != nil {
			return nil, err
		}
		return bindUnary(node.op, expr)
	case *binarySyntax:
		left, err := a.bind(node.left)
		if err != nil {
			return nil, err
		}
		right, err := a.bind(node.right)
		if err != nil {
			return nil, err
		}
		return bindBinary(node.op, left, right)
	case *columnSyntax:
		return nil, fmt.Errorf("column %q must appear in GROUP BY: %w", node.name, dberr.ErrSchemaMismatch)
	case *starSyntax:
		return nil, fmt.Errorf("wildcard cannot be grouped as a scalar: %w", dberr.ErrUnsupportedOp)
	default:
		panic("unknown aggregate syntax")
	}
}

// bindCall 校验聚合参数并复用 SELECT、HAVING 和 ORDER BY 中相同的聚合
func (a *aggregateBinding) bindCall(call *callSyntax) (plan.ScalarExpr, error) {
	functions := map[string]plan.AggFunc{
		"COUNT": plan.AggCount, "SUM": plan.AggSum, "AVG": plan.AggAvg, "MIN": plan.AggMin, "MAX": plan.AggMax,
	}
	function, ok := functions[call.name]
	if !ok {
		return nil, fmt.Errorf("unsupported function %s: %w", call.name, dberr.ErrUnsupportedOp)
	}
	aggregate := plan.AggregateExpr{Func: function, Distinct: call.distinct}
	if star, ok := call.arg.(*starSyntax); ok {
		if function != plan.AggCount || call.distinct || star.qualifier != "" {
			return nil, fmt.Errorf("only COUNT(*) accepts a wildcard: %w", dberr.ErrUnsupportedOp)
		}
	} else {
		arg, err := bindExpression(call.arg, a.scope)
		if err != nil {
			return nil, err
		}
		aggregate.Arg = arg
	}
	switch function {
	case plan.AggCount:
		aggregate.Type = datum.TypeInt
	case plan.AggAvg, plan.AggSum:
		dataType := aggregate.Arg.ResultType()
		if dataType != datum.TypeInt && dataType != datum.TypeFloat && dataType != datum.TypeNull {
			return nil, fmt.Errorf("%s requires a numeric argument: %w", call.name, dberr.ErrTypeMismatch)
		}
		aggregate.Type = dataType
		if function == plan.AggAvg {
			aggregate.Type = datum.TypeFloat
		}
	case plan.AggMin, plan.AggMax:
		aggregate.Type = aggregate.Arg.ResultType()
	}
	for i, existing := range a.plan.Aggregates {
		if reflect.DeepEqual(aggregate, existing) {
			return &plan.ColumnRefExpr{ColIndex: len(a.plan.GroupBy) + i, Type: aggregate.Type}, nil
		}
	}
	index := len(a.plan.Output.Columns)
	a.plan.Aggregates = append(a.plan.Aggregates, aggregate)
	a.plan.Output.Columns = append(a.plan.Output.Columns, plan.OutputColumn{Name: call.name, Type: aggregate.Type})
	return &plan.ColumnRefExpr{ColIndex: index, Type: aggregate.Type}, nil
}
