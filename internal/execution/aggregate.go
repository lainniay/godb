package execution

import (
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

type aggregateGroup struct {
	values datum.Row
	states []aggregateState
}

type aggregateOperator struct {
	input      operator
	groupBy    []plan.ScalarExpr
	aggregates []plan.AggregateExpr
	rows       []datum.Row
	pos        int
}

func (o *aggregateOperator) Next() (execRecord, bool, error) {
	if o.input != nil {
		if err := o.load(); err != nil {
			return execRecord{}, false, err
		}
	}

	if o.pos >= len(o.rows) {
		return execRecord{}, false, nil
	}

	row := o.rows[o.pos]
	o.pos++
	return execRecord{row: row}, true, nil
}

func (o *aggregateOperator) load() error {
	input := o.input
	o.input = nil

	groupsByKey := make(map[string]*aggregateGroup)
	var groups []*aggregateGroup

	if len(o.groupBy) == 0 {
		// 无 GROUP BY 的聚合提前创建唯一分组，使空输入也能返回一行统计结果
		group := &aggregateGroup{
			states: make([]aggregateState, len(o.aggregates)),
		}
		groupsByKey[""] = group
		groups = append(groups, group)
	}

	for {
		record, ok, err := input.Next()
		if err != nil {
			_ = input.Close()
			return err
		}
		if !ok {
			break
		}

		values, err := evalRow(o.groupBy, record.row)
		if err != nil {
			_ = input.Close()
			return err
		}

		key := encodeAggregateKey(values)
		group := groupsByKey[key]
		if group == nil {
			group = &aggregateGroup{
				values: values,
				states: make([]aggregateState, len(o.aggregates)),
			}
			groupsByKey[key] = group
			groups = append(groups, group)
		}

		for index, expr := range o.aggregates {
			if err := group.states[index].add(expr, record.row); err != nil {
				_ = input.Close()
				return err
			}
		}
	}

	if err := input.Close(); err != nil {
		return err
	}

	o.rows = make([]datum.Row, 0, len(groups))
	for _, group := range groups {
		row := make(datum.Row, len(group.values), len(group.values)+len(o.aggregates))
		copy(row, group.values)

		for index, expr := range o.aggregates {
			row = append(row, group.states[index].result(expr))
		}
		o.rows = append(o.rows, row)
	}
	return nil
}

func (o *aggregateOperator) Close() error {
	o.rows = nil
	o.pos = 0

	if o.input == nil {
		return nil
	}

	input := o.input
	o.input = nil
	return input.Close()
}
