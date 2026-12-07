package execution

import (
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

type hashJoinSpec struct {
	leftKeys  []plan.ScalarExpr
	rightKeys []plan.ScalarExpr
	keyTypes  []datum.DataType
	residuals []plan.ScalarExpr
}

type hashJoinOperator struct {
	left       operator
	right      operator
	joinType   plan.JoinType
	rightWidth int

	leftKeys  []plan.ScalarExpr
	rightKeys []plan.ScalarExpr
	keyTypes  []datum.DataType
	residuals []plan.ScalarExpr

	built     bool
	buckets   map[string][]datum.Row
	keyValues datum.Row
	keyBuf    []byte
	nullRight datum.Row

	leftRow  datum.Row
	hasLeft  bool
	matches  []datum.Row
	matchPos int
	matched  bool
}

func extractHashJoinSpec(condition plan.ScalarExpr, leftWidth, rightWidth int) (hashJoinSpec, bool) {
	if condition == nil || !safeHashJoinExpr(condition, leftWidth+rightWidth) {
		return hashJoinSpec{}, false
	}

	conjuncts := splitJoinConjuncts(condition)
	var spec hashJoinSpec
	for _, expr := range conjuncts {
		if expr.ResultType() != datum.TypeBool {
			return hashJoinSpec{}, false
		}
		binary, ok := expr.(*plan.BinaryExpr)
		if ok && binary.Op == plan.BinaryEq {
			leftType := binary.Left.ResultType()
			rightType := binary.Right.ResultType()
			// 混合 INT/FLOAT 比较需走精确数值等价，避免不同类型标签散列到不同桶
			if isHashableJoinType(leftType) && leftType == rightType {
				leftSide := classifyJoinExprSide(binary.Left, leftWidth)
				rightSide := classifyJoinExprSide(binary.Right, leftWidth)
				if leftSide == joinSideLeft && rightSide == joinSideRight {
					spec.leftKeys = append(spec.leftKeys, binary.Left)
					spec.rightKeys = append(spec.rightKeys, rebaseRightJoinExpr(binary.Right, leftWidth))
					spec.keyTypes = append(spec.keyTypes, leftType)
					continue
				}
				if leftSide == joinSideRight && rightSide == joinSideLeft {
					spec.leftKeys = append(spec.leftKeys, binary.Right)
					spec.rightKeys = append(spec.rightKeys, rebaseRightJoinExpr(binary.Left, leftWidth))
					spec.keyTypes = append(spec.keyTypes, leftType)
					continue
				}
			}
		}
		spec.residuals = append(spec.residuals, expr)
	}
	if len(spec.leftKeys) == 0 {
		return hashJoinSpec{}, false
	}
	return spec, true
}

func isHashableJoinType(typ datum.DataType) bool {
	switch typ {
	case datum.TypeInt, datum.TypeFloat, datum.TypeText, datum.TypeBool:
		return true
	default:
		return false
	}
}

type joinExprSide uint8

const (
	joinSideNone joinExprSide = iota
	joinSideLeft
	joinSideRight
	joinSideBoth
)

func classifyJoinExprSide(expr plan.ScalarExpr, leftWidth int) joinExprSide {
	switch e := expr.(type) {
	case *plan.LiteralExpr:
		return joinSideNone
	case *plan.ColumnRefExpr:
		if e.ColIndex < leftWidth {
			return joinSideLeft
		}
		return joinSideRight
	case *plan.UnaryExpr:
		return classifyJoinExprSide(e.Expr, leftWidth)
	case *plan.BinaryExpr:
		left := classifyJoinExprSide(e.Left, leftWidth)
		right := classifyJoinExprSide(e.Right, leftWidth)
		if left == joinSideNone {
			return right
		}
		if right == joinSideNone || left == right {
			return left
		}
		return joinSideBoth
	default:
		return joinSideBoth
	}
}

func safeHashJoinExpr(expr plan.ScalarExpr, totalWidth int) bool {
	switch e := expr.(type) {
	case *plan.LiteralExpr:
		return true
	case *plan.ColumnRefExpr:
		return e.ColIndex >= 0 && e.ColIndex < totalWidth
	case *plan.UnaryExpr:
		return safeHashJoinExpr(e.Expr, totalWidth)
	case *plan.BinaryExpr:
		// 跳过可能触发除零错误的表达式，保持与嵌套循环一致的错误时机
		if e.Op == plan.BinaryDiv {
			return false
		}
		return safeHashJoinExpr(e.Left, totalWidth) && safeHashJoinExpr(e.Right, totalWidth)
	default:
		return false
	}
}

func splitJoinConjuncts(expr plan.ScalarExpr) []plan.ScalarExpr {
	binary, ok := expr.(*plan.BinaryExpr)
	if !ok || binary.Op != plan.BinaryAnd {
		return []plan.ScalarExpr{expr}
	}
	return append(splitJoinConjuncts(binary.Left), splitJoinConjuncts(binary.Right)...)
}

func rebaseRightJoinExpr(expr plan.ScalarExpr, leftWidth int) plan.ScalarExpr {
	switch e := expr.(type) {
	case *plan.ColumnRefExpr:
		copy := *e
		copy.ColIndex -= leftWidth
		return &copy
	case *plan.UnaryExpr:
		copy := *e
		copy.Expr = rebaseRightJoinExpr(e.Expr, leftWidth)
		return &copy
	case *plan.BinaryExpr:
		copy := *e
		copy.Left = rebaseRightJoinExpr(e.Left, leftWidth)
		copy.Right = rebaseRightJoinExpr(e.Right, leftWidth)
		return &copy
	default:
		return expr
	}
}

func (o *hashJoinOperator) Next() (execRecord, bool, error) {
	if o.left == nil {
		return execRecord{}, false, nil
	}

	for {
		if !o.hasLeft {
			record, ok, err := o.left.Next()
			if err != nil || !ok {
				return execRecord{}, false, err
			}

			o.leftRow = record.row.Clone()
			o.hasLeft = true
			o.matched = false
			o.matches = nil
			o.matchPos = 0

			if !o.built {
				if err := o.buildRight(); err != nil {
					return execRecord{}, false, err
				}
			}

			if len(o.buckets) > 0 {
				key, hasNull, err := o.evalKey(o.leftKeys, o.leftRow)
				if err != nil {
					return execRecord{}, false, err
				}
				if !hasNull {
					o.matches = o.buckets[string(key)]
				}
			}
		}

		for o.matchPos < len(o.matches) {
			rightRow := o.matches[o.matchPos]
			o.matchPos++
			row := concatJoinRows(o.leftRow, rightRow)

			ok, err := o.matchResiduals(row)
			if err != nil {
				return execRecord{}, false, err
			}
			if ok {
				o.matched = true
				return execRecord{row: row}, true, nil
			}
		}

		o.hasLeft = false
		if o.joinType == plan.JoinLeft && !o.matched {
			if o.nullRight == nil {
				o.nullRight = make(datum.Row, o.rightWidth)
				for i := range o.nullRight {
					o.nullRight[i] = datum.NullValue()
				}
			}
			return execRecord{row: concatJoinRows(o.leftRow, o.nullRight)}, true, nil
		}
	}
}

func (o *hashJoinOperator) buildRight() error {
	o.built = true
	right := o.right
	o.right = nil
	if right == nil {
		return nil
	}

	buckets := make(map[string][]datum.Row)
	for {
		record, ok, err := right.Next()
		if err != nil {
			_ = right.Close()
			return err
		}
		if !ok {
			break
		}

		row := record.row.Clone()
		key, hasNull, err := o.evalKey(o.rightKeys, row)
		if err != nil {
			_ = right.Close()
			return err
		}
		if hasNull {
			continue
		}
		if existing, exists := buckets[string(key)]; exists {
			buckets[string(key)] = append(existing, row)
		} else {
			buckets[string(key)] = []datum.Row{row}
		}
	}

	if err := right.Close(); err != nil {
		return err
	}
	o.buckets = buckets
	return nil
}

func (o *hashJoinOperator) evalKey(exprs []plan.ScalarExpr, row datum.Row) ([]byte, bool, error) {
	if len(o.keyValues) != len(exprs) {
		o.keyValues = make(datum.Row, len(exprs))
	}
	for i, expr := range exprs {
		val, err := evalScalar(expr, row)
		if err != nil {
			return nil, false, err
		}
		if val.IsNull() {
			return nil, true, nil
		}
		if val.Type != o.keyTypes[i] {
			return nil, false, dberr.ErrTypeMismatch
		}
		o.keyValues[i] = val
	}
	o.keyBuf = appendEncodedKey(o.keyBuf[:0], o.keyValues)
	return o.keyBuf, false, nil
}

func (o *hashJoinOperator) matchResiduals(row datum.Row) (bool, error) {
	for _, expr := range o.residuals {
		value, err := evalScalar(expr, row)
		if err != nil {
			return false, err
		}
		truth, err := value.AsTriBool()
		if err != nil {
			return false, err
		}
		if truth != datum.TriTrue {
			return false, nil
		}
	}
	return true, nil
}

func (o *hashJoinOperator) Close() error {
	o.leftRow = nil
	o.matches = nil
	o.buckets = nil
	o.hasLeft = false

	var leftErr, rightErr error
	if o.left != nil {
		leftErr = o.left.Close()
		o.left = nil
	}
	if o.right != nil {
		rightErr = o.right.Close()
		o.right = nil
	}

	if leftErr != nil {
		return leftErr
	}
	return rightErr
}
