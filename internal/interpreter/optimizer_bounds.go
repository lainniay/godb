package interpreter

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

func indexRange(index access.IndexSchema, constraints []indexConstraint, table *access.TableSchema, scan *plan.SeqScanPlan) (access.KeyRange, int) {
	if len(index.ColumnIDs) == 0 {
		return access.KeyRange{}, 0
	}

	matched := make([][]indexConstraint, len(index.ColumnIDs))
	for pos, id := range index.ColumnIDs {
		colIdx, column, ok := resolveScanColumn(table, scan.Output, id)
		if !ok {
			return access.KeyRange{}, 0
		}
		for _, constraint := range constraints {
			if constraint.column == colIdx && constraint.value.Type == column.Type {
				matched[pos] = append(matched[pos], constraint)
			}
		}
		// 有界索引扫描会跳过任一键列为 NULL 的索引项，因此无约束的可空尾列不能走有界前缀扫描
		if !column.NotNull && !column.PrimaryKey && len(matched[pos]) == 0 {
			return access.KeyRange{}, 0
		}
	}

	var eqKeys []datum.Value
	for pos := range index.ColumnIDs {
		foundEq := false
		for _, constraint := range matched[pos] {
			if constraint.op == plan.BinaryEq {
				eqKeys = append(eqKeys, constraint.value)
				foundEq = true
				break
			}
		}
		if !foundEq {
			break
		}
	}

	eqCount := len(eqKeys)
	if eqCount == len(index.ColumnIDs) {
		if !index.Capabilities.EqualityLookup {
			return access.KeyRange{}, 0
		}
		return access.PointRange(eqKeys...), eqCount*100 + 5
	}

	if !index.Capabilities.RangeScan {
		return access.KeyRange{}, 0
	}

	startVal := access.Unbounded()
	endVal := access.Unbounded()
	for _, constraint := range matched[eqCount] {
		switch constraint.op {
		case plan.BinaryGt:
			startVal = tighterBound(startVal, access.ExclusiveBound(constraint.value), true)
		case plan.BinaryGte:
			startVal = tighterBound(startVal, access.InclusiveBound(constraint.value), true)
		case plan.BinaryLt:
			endVal = tighterBound(endVal, access.ExclusiveBound(constraint.value), false)
		case plan.BinaryLte:
			endVal = tighterBound(endVal, access.InclusiveBound(constraint.value), false)
		}
	}

	hasLower := !startVal.IsUnbounded()
	hasUpper := !endVal.IsUnbounded()

	if eqCount == 0 {
		if !hasLower && !hasUpper {
			return access.KeyRange{}, 0
		}
		if len(index.ColumnIDs) == 1 && !index.Capabilities.EqualityLookup && hasLower && hasUpper && startVal.Inclusive() && endVal.Inclusive() && compareOptimizerValues(startVal.Key()[0], endVal.Key()[0]) == 0 {
			return access.KeyRange{}, 0
		}
		score := 10
		if hasLower && hasUpper {
			score = 20
		}
		return access.KeyRange{Start: startVal, End: endVal}, score
	}

	keyRange := access.KeyRange{
		Start: access.InclusiveBound(eqKeys...),
		End:   access.InclusiveBound(eqKeys...),
	}
	if hasLower {
		startKey := append(append([]datum.Value(nil), eqKeys...), startVal.Key()[0])
		if startVal.Inclusive() {
			keyRange.Start = access.InclusiveBound(startKey...)
		} else {
			keyRange.Start = access.ExclusiveBound(startKey...)
		}
	}
	if hasUpper {
		endKey := append(append([]datum.Value(nil), eqKeys...), endVal.Key()[0])
		if endVal.Inclusive() {
			keyRange.End = access.InclusiveBound(endKey...)
		} else {
			keyRange.End = access.ExclusiveBound(endKey...)
		}
	}

	score := eqCount * 100
	if hasLower && hasUpper {
		score += 20
	} else if hasLower || hasUpper {
		score += 10
	}
	return keyRange, score
}

func resolveScanColumn(table *access.TableSchema, output plan.OutputSchema, id access.ColumnID) (int, access.ColumnSchema, bool) {
	for i, column := range table.Columns {
		if column.ID != id {
			continue
		}
		if i >= len(output.Columns) || output.Columns[i].Name != column.Name || output.Columns[i].Type != column.Type {
			return -1, access.ColumnSchema{}, false
		}
		return i, column, true
	}
	return -1, access.ColumnSchema{}, false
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
