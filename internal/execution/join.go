package execution

import (
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

type joinOperator struct {
	left       Operator
	right      Operator
	joinType   plan.JoinType
	condition  plan.ScalarExpr
	rightWidth int

	rightRows []datum.Row
	leftRow   datum.Row
	hasLeft   bool
	rightPos  int
	matched   bool
}

func (o *joinOperator) Next() (Record, bool, error) {
	if o.left == nil {
		return Record{}, false, nil
	}

	for {
		if !o.hasLeft {
			record, ok, err := o.left.Next()
			if err != nil || !ok {
				return Record{}, false, err
			}

			o.leftRow = record.Row.Clone()
			o.hasLeft = true
			o.rightPos = 0
			o.matched = false

			if o.right != nil {
				if err := o.loadRight(); err != nil {
					return Record{}, false, err
				}
			}
		}

		for o.rightPos < len(o.rightRows) {
			rightRow := o.rightRows[o.rightPos]
			o.rightPos++
			row := concatJoinRows(o.leftRow, rightRow)

			if o.condition == nil {
				o.matched = true
				return Record{Row: row}, true, nil
			}

			value, err := evalScalar(o.condition, row)
			if err != nil {
				return Record{}, false, err
			}

			truth, err := value.AsTriBool()
			if err != nil {
				return Record{}, false, err
			}
			if truth == datum.TriTrue {
				o.matched = true
				return Record{Row: row}, true, nil
			}
		}

		o.hasLeft = false
		if o.joinType == plan.JoinLeft && !o.matched {
			nullRight := make(datum.Row, o.rightWidth)
			for index := range nullRight {
				nullRight[index] = datum.NullValue()
			}
			row := concatJoinRows(o.leftRow, nullRight)
			return Record{Row: row}, true, nil
		}
	}
}

func (o *joinOperator) loadRight() error {
	right := o.right
	o.right = nil

	var rows []datum.Row
	for {
		record, ok, err := right.Next()
		if err != nil {
			_ = right.Close()
			return err
		}
		if !ok {
			break
		}

		// 连接算子会反复读取右侧行值，因此在子算子可能复用缓冲区前复制记录
		rows = append(rows, record.Row.Clone())
	}

	if err := right.Close(); err != nil {
		return err
	}
	o.rightRows = rows
	return nil
}

func concatJoinRows(left, right datum.Row) datum.Row {
	row := make(datum.Row, len(left)+len(right))
	copy(row, left)
	copy(row[len(left):], right)
	return row
}

func (o *joinOperator) Close() error {
	o.leftRow = nil
	o.rightRows = nil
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
