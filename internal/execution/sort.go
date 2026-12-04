package execution

import (
	"cmp"
	"slices"

	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

type sortRecord struct {
	record Record
	keys   []datum.Value
}

type sortOperator struct {
	input   Operator
	orderBy []plan.OrderByItem
	records []sortRecord
	pos     int
}

func (o *sortOperator) Next() (Record, bool, error) {
	if o.input != nil {
		if err := o.load(); err != nil {
			return Record{}, false, err
		}
	}

	if o.pos >= len(o.records) {
		return Record{}, false, nil
	}

	record := o.records[o.pos].record
	o.pos++
	return record, true, nil
}

func (o *sortOperator) load() error {
	input := o.input
	o.input = nil

	var records []sortRecord
	for {
		record, ok, err := input.Next()
		if err != nil {
			_ = input.Close()
			return err
		}
		if !ok {
			break
		}

		keys := make([]datum.Value, len(o.orderBy))
		for index, item := range o.orderBy {
			value, err := evalScalar(item.Expr, record.Row)
			if err != nil {
				_ = input.Close()
				return err
			}
			keys[index] = value
		}

		records = append(records, sortRecord{
			record: Record{
				Row:      record.Row.Clone(),
				Identity: record.Identity.Clone(),
			},
			keys: keys,
		})
	}

	if err := input.Close(); err != nil {
		return err
	}

	var comparisonErr error
	slices.SortStableFunc(records, func(left, right sortRecord) int {
		for index, item := range o.orderBy {
			order, err := compareSortKey(left.keys[index], right.keys[index], item.Desc)
			if err != nil && comparisonErr == nil {
				// 标准库的比较回调只能返回顺序，因此排序算子另行保存首次比较错误
				comparisonErr = err
			}
			if order != 0 {
				return order
			}
		}

		return 0
	})

	if comparisonErr != nil {
		return comparisonErr
	}
	o.records = records
	return nil
}

func compareSortKey(left, right datum.Value, desc bool) (int, error) {
	// GoDB 在升序和降序中都把 NULL 放在末尾，因此先处理空值
	switch {
	case left.IsNull() && right.IsNull():
		return 0, nil
	case left.IsNull():
		return 1, nil
	case right.IsNull():
		return -1, nil
	}

	order, err := compareNonNull(left, right)
	if err != nil {
		// 类型编号为排序回调提供确定的顺序，调用方仍会收到原比较错误
		order = cmp.Compare(left.Type, right.Type)
	}

	if desc {
		order = -order
	}
	return order, err
}

func (o *sortOperator) Close() error {
	o.records = nil
	o.pos = 0

	if o.input == nil {
		return nil
	}

	input := o.input
	o.input = nil
	return input.Close()
}
