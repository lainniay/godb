package interpreter

import (
	"cmp"
	"math"

	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

// foldExpression 复制表达式树并折叠可以无错误求值的常量子树
func foldExpression(expr plan.ScalarExpr) plan.ScalarExpr {
	switch expr := expr.(type) {
	case *plan.UnaryExpr:
		copy := *expr
		copy.Expr = foldExpression(expr.Expr)
		if literal, ok := copy.Expr.(*plan.LiteralExpr); ok {
			value := literal.Value
			switch copy.Op {
			case plan.UnaryIsNull:
				return &plan.LiteralExpr{Value: datum.BoolValue(value.IsNull())}
			case plan.UnaryIsNotNull:
				return &plan.LiteralExpr{Value: datum.BoolValue(!value.IsNull())}
			case plan.UnaryNot:
				if value.IsNull() {
					return literal
				}
				if value.Type == datum.TypeBool {
					return &plan.LiteralExpr{Value: datum.BoolValue(!value.Bool)}
				}
			case plan.UnaryNeg:
				switch value.Type {
				case datum.TypeNull:
					return literal
				case datum.TypeInt:
					return &plan.LiteralExpr{Value: datum.IntValue(-value.Int)}
				case datum.TypeFloat:
					return &plan.LiteralExpr{Value: datum.FloatValue(-value.Float)}
				}
			}
		}
		return &copy
	case *plan.BinaryExpr:
		copy := *expr
		copy.Left, copy.Right = foldExpression(expr.Left), foldExpression(expr.Right)
		left, lok := copy.Left.(*plan.LiteralExpr)
		right, rok := copy.Right.(*plan.LiteralExpr)
		if lok && rok {
			if value, ok := foldBinary(&copy, left.Value, right.Value); ok {
				return &plan.LiteralExpr{Value: value}
			}
		}
		return &copy
	default:
		return expr
	}
}

// foldBinary 在操作数均为常量时保留运行时的 NULL、类型和除零语义
func foldBinary(expr *plan.BinaryExpr, left, right datum.Value) (datum.Value, bool) {
	if expr.Op == plan.BinaryAnd || expr.Op == plan.BinaryOr {
		l, le := left.AsTriBool()
		r, re := right.AsTriBool()
		if le != nil || re != nil {
			return datum.Value{}, false
		}
		if expr.Op == plan.BinaryAnd {
			if l == datum.TriFalse || r == datum.TriFalse {
				return datum.BoolValue(false), true
			}
			if l == datum.TriTrue && r == datum.TriTrue {
				return datum.BoolValue(true), true
			}
		} else {
			if l == datum.TriTrue || r == datum.TriTrue {
				return datum.BoolValue(true), true
			}
			if l == datum.TriFalse && r == datum.TriFalse {
				return datum.BoolValue(false), true
			}
		}
		return datum.NullValue(), true
	}
	if left.IsNull() || right.IsNull() {
		return datum.NullValue(), true
	}
	if left.Type != right.Type {
		return datum.Value{}, false
	}
	switch expr.Op {
	case plan.BinaryEq, plan.BinaryNeq, plan.BinaryLt, plan.BinaryLte, plan.BinaryGt, plan.BinaryGte:
		order := compareOptimizerValues(left, right)
		result := false
		switch expr.Op {
		case plan.BinaryEq:
			result = order == 0
		case plan.BinaryNeq:
			result = order != 0
		case plan.BinaryLt:
			result = order < 0
		case plan.BinaryLte:
			result = order <= 0
		case plan.BinaryGt:
			result = order > 0
		case plan.BinaryGte:
			result = order >= 0
		}
		return datum.BoolValue(result), true
	case plan.BinaryAdd, plan.BinarySub, plan.BinaryMul, plan.BinaryDiv:
		if left.Type == datum.TypeInt && expr.Type == datum.TypeInt {
			var result int64
			switch expr.Op {
			case plan.BinaryAdd:
				result = left.Int + right.Int
			case plan.BinarySub:
				result = left.Int - right.Int
			case plan.BinaryMul:
				result = left.Int * right.Int
			case plan.BinaryDiv:
				if right.Int == 0 {
					return datum.Value{}, false
				}
				result = left.Int / right.Int
			}
			return datum.IntValue(result), true
		}
		if left.Type == datum.TypeFloat && expr.Type == datum.TypeFloat {
			var result float64
			switch expr.Op {
			case plan.BinaryAdd:
				result = left.Float + right.Float
			case plan.BinarySub:
				result = left.Float - right.Float
			case plan.BinaryMul:
				result = left.Float * right.Float
			case plan.BinaryDiv:
				if right.Float == 0 {
					return datum.Value{}, false
				}
				result = left.Float / right.Float
			}
			if math.IsNaN(result) || math.IsInf(result, 0) {
				return datum.Value{}, false
			}
			return datum.FloatValue(result), true
		}
	}
	return datum.Value{}, false
}

// compareOptimizerValues 比较同类型非空常量以收紧索引边界
func compareOptimizerValues(left, right datum.Value) int {
	switch left.Type {
	case datum.TypeInt:
		return cmp.Compare(left.Int, right.Int)
	case datum.TypeFloat:
		return cmp.Compare(left.Float, right.Float)
	case datum.TypeText:
		return cmp.Compare(left.Text, right.Text)
	case datum.TypeBool:
		if left.Bool == right.Bool {
			return 0
		}
		if left.Bool {
			return 1
		}
		return -1
	default:
		panic("non-comparable optimizer value")
	}
}

// safeScalar 标记可在过滤下推时重新求值且不会产生运行时算术错误的表达式
func safeScalar(expr plan.ScalarExpr) bool {
	switch expr := expr.(type) {
	case *plan.LiteralExpr, *plan.ColumnRefExpr:
		return true
	case *plan.UnaryExpr:
		return safeScalar(expr.Expr)
	case *plan.BinaryExpr:
		return expr.Op != plan.BinaryDiv && safeScalar(expr.Left) && safeScalar(expr.Right)
	default:
		return false
	}
}
