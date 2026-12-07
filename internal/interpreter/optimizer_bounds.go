package interpreter

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

func indexRange(index access.IndexSchema, constraints []indexConstraint, table *access.TableSchema, scan *plan.SeqScanPlan) (access.KeyRange, int) {
	var keys []datum.Value
	var single []indexConstraint
	for _, id := range index.ColumnIDs {
		var matched []indexConstraint
		for i, column := range table.Columns {
			if column.ID != id || i >= len(scan.Output.Columns) || scan.Output.Columns[i].Name != column.Name || scan.Output.Columns[i].Type != column.Type {
				continue
			}
			for _, constraint := range constraints {
				if constraint.column == i && constraint.value.Type == column.Type {
					matched = append(matched, constraint)
				}
			}
		}
		single = matched
		for _, constraint := range matched {
			if constraint.op == plan.BinaryEq {
				keys = append(keys, constraint.value)
				break
			}
		}
	}
	if len(keys) > 0 && len(keys) == len(index.ColumnIDs) && index.Capabilities.EqualityLookup {
		return access.PointRange(keys...), 100 + len(keys)
	}
	if len(index.ColumnIDs) != 1 || !index.Capabilities.RangeScan {
		return access.KeyRange{}, 0
	}
	keyRange := access.UnboundedRange()
	for _, constraint := range single {
		switch constraint.op {
		case plan.BinaryEq:
			continue
		case plan.BinaryGt:
			keyRange.Start = tighterBound(keyRange.Start, access.ExclusiveBound(constraint.value), true)
		case plan.BinaryGte:
			keyRange.Start = tighterBound(keyRange.Start, access.InclusiveBound(constraint.value), true)
		case plan.BinaryLt:
			keyRange.End = tighterBound(keyRange.End, access.ExclusiveBound(constraint.value), false)
		case plan.BinaryLte:
			keyRange.End = tighterBound(keyRange.End, access.InclusiveBound(constraint.value), false)
		}
	}
	if keyRange.Start.IsUnbounded() && keyRange.End.IsUnbounded() {
		return keyRange, 0
	}
	if !index.Capabilities.EqualityLookup && !keyRange.Start.IsUnbounded() && !keyRange.End.IsUnbounded() && keyRange.Start.Inclusive() && keyRange.End.Inclusive() && compareOptimizerValues(keyRange.Start.Key()[0], keyRange.End.Key()[0]) == 0 {
		return access.KeyRange{}, 0
	}
	if !keyRange.Start.IsUnbounded() && !keyRange.End.IsUnbounded() {
		return keyRange, 2
	}
	return keyRange, 1
}

func tighterBound(current, candidate access.KeyBound, lower bool) access.KeyBound {
	if current.IsUnbounded() {
		return candidate
	}
	order := compareOptimizerValues(candidate.Key()[0], current.Key()[0])
	if lower && order > 0 || !lower && order < 0 || order == 0 && !candidate.Inclusive() {
		return candidate
	}
	return current
}
