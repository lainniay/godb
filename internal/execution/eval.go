package execution

import (
	"cmp"
	"errors"
	"math"

	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

var errDivisionByZero = errors.New("division by zero")

func evalRow(exprs []plan.ScalarExpr, inputRow datum.Row) (datum.Row, error) {
	outputRow := make(datum.Row, len(exprs))

	for index, expr := range exprs {
		value, err := evalScalar(expr, inputRow)
		if err != nil {
			return nil, err
		}
		outputRow[index] = value
	}
	return outputRow, nil
}

func evalScalar(expr plan.ScalarExpr, inputRow datum.Row) (datum.Value, error) {
	switch p := expr.(type) {
	case *plan.LiteralExpr:
		return p.Value, nil

	case *plan.ColumnRefExpr:
		if p.ColIndex < 0 || p.ColIndex >= len(inputRow) {
			return datum.NullValue(), dberr.ErrColumnNotFound
		}

		return inputRow[p.ColIndex], nil

	case *plan.UnaryExpr:
		value, err := evalScalar(p.Expr, inputRow)
		if err != nil {
			return datum.NullValue(), err
		}
		return evalUnary(p.Op, value)

	case *plan.BinaryExpr:
		left, err := evalScalar(p.Left, inputRow)
		if err != nil {
			return datum.NullValue(), err
		}
		right, err := evalScalar(p.Right, inputRow)
		if err != nil {
			return datum.NullValue(), err
		}
		return evalBinary(p, left, right)

	default:
		return datum.NullValue(), dberr.ErrUnsupportedOp
	}
}

func evalUnary(op plan.UnaryOp, value datum.Value) (datum.Value, error) {
	switch op {
	case plan.UnaryIsNull:
		return datum.BoolValue(value.IsNull()), nil

	case plan.UnaryIsNotNull:
		return datum.BoolValue(!value.IsNull()), nil

	case plan.UnaryNot:
		truth, err := value.AsTriBool()
		if err != nil {
			return datum.NullValue(), err
		}
		if truth == datum.TriUnknown {
			return datum.NullValue(), nil
		}

		return datum.BoolValue(truth == datum.TriFalse), nil

	case plan.UnaryNeg:
		switch value.Type {
		case datum.TypeNull:
			return datum.NullValue(), nil
		case datum.TypeInt:
			return datum.IntValue(-value.Int), nil
		case datum.TypeFloat:
			return datum.FloatValue(-value.Float), nil
		default:
			return datum.NullValue(), dberr.ErrTypeMismatch
		}

	default:
		return datum.NullValue(), dberr.ErrUnsupportedOp
	}
}

func evalBinary(expr *plan.BinaryExpr, left, right datum.Value) (datum.Value, error) {
	// AND 和 OR 即使遇到 NULL 也可能得出确定结果，因此先按三值逻辑求值
	if expr.Op == plan.BinaryAnd || expr.Op == plan.BinaryOr {
		return evalLogic(expr.Op, left, right)
	}

	if left.IsNull() || right.IsNull() {
		return datum.NullValue(), nil
	}

	switch expr.Op {
	case plan.BinaryAdd, plan.BinarySub, plan.BinaryMul, plan.BinaryDiv:
		return evalArithmetic(expr, left, right)

	case plan.BinaryEq, plan.BinaryNeq, plan.BinaryLt,
		plan.BinaryLte, plan.BinaryGt, plan.BinaryGte:
		order, err := compareNonNull(left, right)
		if err != nil {
			return datum.NullValue(), err
		}

		switch expr.Op {
		case plan.BinaryEq:
			return datum.BoolValue(order == 0), nil
		case plan.BinaryNeq:
			return datum.BoolValue(order != 0), nil
		case plan.BinaryLt:
			return datum.BoolValue(order < 0), nil
		case plan.BinaryLte:
			return datum.BoolValue(order <= 0), nil
		case plan.BinaryGt:
			return datum.BoolValue(order > 0), nil
		case plan.BinaryGte:
			return datum.BoolValue(order >= 0), nil
		}
	}

	return datum.NullValue(), dberr.ErrUnsupportedOp
}

func evalLogic(op plan.BinaryOp, left, right datum.Value) (datum.Value, error) {
	leftTruth, err := left.AsTriBool()
	if err != nil {
		return datum.NullValue(), err
	}
	rightTruth, err := right.AsTriBool()
	if err != nil {
		return datum.NullValue(), err
	}

	switch op {
	case plan.BinaryAnd:
		if leftTruth == datum.TriFalse || rightTruth == datum.TriFalse {
			return datum.BoolValue(false), nil
		}

		if leftTruth == datum.TriTrue && rightTruth == datum.TriTrue {
			return datum.BoolValue(true), nil
		}

	case plan.BinaryOr:
		if leftTruth == datum.TriTrue || rightTruth == datum.TriTrue {
			return datum.BoolValue(true), nil
		}

		if leftTruth == datum.TriFalse && rightTruth == datum.TriFalse {
			return datum.BoolValue(false), nil
		}

	default:
		return datum.NullValue(), dberr.ErrUnsupportedOp
	}

	return datum.NullValue(), nil
}

func compareNonNull(left, right datum.Value) (int, error) {
	if left.Type != right.Type {
		if left.Type == datum.TypeInt && right.Type == datum.TypeFloat {
			return compareIntFloat(left.Int, right.Float), nil
		}
		if left.Type == datum.TypeFloat && right.Type == datum.TypeInt {
			return -compareIntFloat(right.Int, left.Float), nil
		}
		return 0, dberr.ErrTypeMismatch
	}

	switch left.Type {
	case datum.TypeInt:
		return cmp.Compare(left.Int, right.Int), nil
	case datum.TypeFloat:
		return cmp.Compare(left.Float, right.Float), nil
	case datum.TypeText:
		return cmp.Compare(left.Text, right.Text), nil
	case datum.TypeBool:
		if left.Bool == right.Bool {
			return 0, nil
		}
		if left.Bool {
			return 1, nil
		}
		return -1, nil
	default:
		return 0, dberr.ErrTypeMismatch
	}
}

func compareIntFloat(i int64, f float64) int {
	if math.IsNaN(f) {
		return 1
	}
	const maxInt64PlusOne = 9223372036854775808.0
	if f >= maxInt64PlusOne {
		return -1
	}
	if f < -maxInt64PlusOne {
		return 1
	}
	truncated := math.Trunc(f)
	truncInt := int64(truncated)
	if i != truncInt {
		return cmp.Compare(i, truncInt)
	}
	if f > truncated {
		return -1
	}
	if f < truncated {
		return 1
	}
	return 0
}

func evalArithmetic(expr *plan.BinaryExpr, left, right datum.Value) (datum.Value, error) {
	switch expr.Type {
	case datum.TypeInt:
		if left.Type != datum.TypeInt || right.Type != datum.TypeInt {
			return datum.NullValue(), dberr.ErrTypeMismatch
		}

		switch expr.Op {
		case plan.BinaryAdd:
			return datum.IntValue(left.Int + right.Int), nil
		case plan.BinarySub:
			return datum.IntValue(left.Int - right.Int), nil
		case plan.BinaryMul:
			return datum.IntValue(left.Int * right.Int), nil
		case plan.BinaryDiv:
			if right.Int == 0 {
				return datum.NullValue(), errDivisionByZero
			}

			return datum.IntValue(left.Int / right.Int), nil
		}

	case datum.TypeFloat:
		leftNumber, err := numberAsFloat(left)
		if err != nil {
			return datum.NullValue(), err
		}
		rightNumber, err := numberAsFloat(right)
		if err != nil {
			return datum.NullValue(), err
		}

		switch expr.Op {
		case plan.BinaryAdd:
			return datum.FloatValue(leftNumber + rightNumber), nil
		case plan.BinarySub:
			return datum.FloatValue(leftNumber - rightNumber), nil
		case plan.BinaryMul:
			return datum.FloatValue(leftNumber * rightNumber), nil
		case plan.BinaryDiv:
			if rightNumber == 0 {
				return datum.NullValue(), errDivisionByZero
			}
			return datum.FloatValue(leftNumber / rightNumber), nil
		}

	default:
		return datum.NullValue(), dberr.ErrTypeMismatch
	}

	return datum.NullValue(), dberr.ErrUnsupportedOp
}

func numberAsFloat(value datum.Value) (float64, error) {
	switch value.Type {
	case datum.TypeInt:
		return float64(value.Int), nil
	case datum.TypeFloat:
		return value.Float, nil
	default:
		return 0, dberr.ErrTypeMismatch
	}
}
