package interpreter

import (
	"fmt"

	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

// bindExpression 将普通表达式绑定为带类型的静态表达式
func bindExpression(node syntaxExpr, scope []boundColumn) (plan.ScalarExpr, error) {
	switch node := node.(type) {
	case *literalSyntax:
		return &plan.LiteralExpr{Value: node.value}, nil
	case *columnSyntax:
		return bindColumn(node, scope)
	case *unarySyntax:
		expr, err := bindExpression(node.expr, scope)
		if err != nil {
			return nil, err
		}
		return bindUnary(node.op, expr)
	case *binarySyntax:
		left, err := bindExpression(node.left, scope)
		if err != nil {
			return nil, err
		}
		right, err := bindExpression(node.right, scope)
		if err != nil {
			return nil, err
		}
		return bindBinary(node.op, left, right)
	case *callSyntax:
		return nil, fmt.Errorf("aggregate %s is not allowed here: %w", node.name, dberr.ErrUnsupportedOp)
	case *starSyntax:
		return nil, fmt.Errorf("wildcard is not a scalar expression: %w", dberr.ErrUnsupportedOp)
	default:
		panic("unknown expression syntax")
	}
}

// bindUnary 校验一元运算类型并区分 NOT 与 NULL 检查
func bindUnary(kind tokenKind, expr plan.ScalarExpr) (plan.ScalarExpr, error) {
	op, dataType := plan.UnaryNeg, expr.ResultType()
	switch kind {
	case tokenPlus, tokenMinus:
		if dataType != datum.TypeInt && dataType != datum.TypeFloat && dataType != datum.TypeNull {
			return nil, fmt.Errorf("numeric operand required: %w", dberr.ErrTypeMismatch)
		}
		if kind == tokenPlus {
			return expr, nil
		}
	case tokenNot:
		if err := requireBoolean(expr); err != nil {
			return nil, err
		}
		op, dataType = plan.UnaryNot, datum.TypeBool
	case tokenIs:
		op, dataType = plan.UnaryIsNull, datum.TypeBool
	case tokenIsNotNull:
		op, dataType = plan.UnaryIsNotNull, datum.TypeBool
	default:
		panic("unknown unary operator")
	}
	return &plan.UnaryExpr{Op: op, Expr: expr, Type: dataType}, nil
}

// bindBinary 校验二元运算的操作数并保留 SQL NULL 比较语义
func bindBinary(kind tokenKind, left, right plan.ScalarExpr) (plan.ScalarExpr, error) {
	operators := map[tokenKind]plan.BinaryOp{
		tokenPlus: plan.BinaryAdd, tokenMinus: plan.BinarySub, tokenStar: plan.BinaryMul, tokenSlash: plan.BinaryDiv,
		tokenEq: plan.BinaryEq, tokenNeq: plan.BinaryNeq, tokenLt: plan.BinaryLt, tokenLte: plan.BinaryLte,
		tokenGt: plan.BinaryGt, tokenGte: plan.BinaryGte, tokenAnd: plan.BinaryAnd, tokenOr: plan.BinaryOr,
	}
	op, ok := operators[kind]
	if !ok {
		panic("unknown binary operator")
	}
	lt, rt := left.ResultType(), right.ResultType()
	dataType := lt
	if dataType == datum.TypeNull {
		dataType = rt
	}
	switch kind {
	case tokenAnd, tokenOr:
		if err := requireBoolean(left); err != nil {
			return nil, err
		}
		if err := requireBoolean(right); err != nil {
			return nil, err
		}
		dataType = datum.TypeBool
	case tokenPlus, tokenMinus, tokenStar, tokenSlash:
		if dataType != datum.TypeInt && dataType != datum.TypeFloat && dataType != datum.TypeNull {
			return nil, fmt.Errorf("arithmetic requires numeric operands: %w", dberr.ErrTypeMismatch)
		}
		if lt != rt && lt != datum.TypeNull && rt != datum.TypeNull {
			return nil, fmt.Errorf("arithmetic types %s and %s differ: %w", lt, rt, dberr.ErrTypeMismatch)
		}
	default:
		if lt != rt && lt != datum.TypeNull && rt != datum.TypeNull {
			return nil, fmt.Errorf("comparison types %s and %s differ: %w", lt, rt, dberr.ErrTypeMismatch)
		}
		dataType = datum.TypeBool
	}
	return &plan.BinaryExpr{Op: op, Left: left, Right: right, Type: dataType}, nil
}
