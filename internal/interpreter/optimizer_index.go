package interpreter

import (
	"fmt"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

type indexConstraint struct {
	column int
	op     plan.BinaryOp
	value  datum.Value
}

// indexedInput 优先使用等值索引，否则选择安全的单列范围并保留原过滤器
func indexedInput(scan *plan.SeqScanPlan, predicate plan.ScalarExpr, catalog access.CatalogView) (plan.QueryPlan, error) {
	table, err := catalog.GetTableByID(scan.TableID)
	if err != nil {
		return nil, fmt.Errorf("resolve index candidates: %w", err)
	}
	if table.Version != scan.SchemaVersion {
		return nil, fmt.Errorf("table %d changed before optimization: %w", table.ID, dberr.ErrSchemaConflict)
	}
	constraints := collectIndexConstraints(predicate)
	for _, equality := range []bool{true, false} {
		for _, constraint := range constraints {
			if (constraint.op == plan.BinaryEq) != equality || constraint.column < 0 || constraint.column >= len(table.Columns) {
				continue
			}
			column := table.Columns[constraint.column]
			if constraint.value.Type != column.Type || constraint.column >= len(scan.Output.Columns) || scan.Output.Columns[constraint.column].Name != column.Name {
				continue
			}
			for _, index := range table.Indexes {
				if len(index.ColumnIDs) != 1 || index.ColumnIDs[0] != column.ID {
					continue
				}
				if equality && !index.Capabilities.EqualityLookup || !equality && !index.Capabilities.RangeScan {
					continue
				}
				return &plan.IndexScanPlan{
					TableID: scan.TableID, SchemaVersion: scan.SchemaVersion,
					IndexID: index.ID, Range: constraintRange(constraint), Output: scan.Output,
				}, nil
			}
		}
	}
	return scan, nil
}

// collectIndexConstraints 仅提取合取中的必要条件，避免把 OR 错当成可缩小扫描的条件
func collectIndexConstraints(expr plan.ScalarExpr) []indexConstraint {
	binary, ok := expr.(*plan.BinaryExpr)
	if !ok {
		return nil
	}
	if binary.Op == plan.BinaryAnd {
		return append(collectIndexConstraints(binary.Left), collectIndexConstraints(binary.Right)...)
	}
	op := binary.Op
	switch op {
	case plan.BinaryEq, plan.BinaryLt, plan.BinaryLte, plan.BinaryGt, plan.BinaryGte:
	default:
		return nil
	}
	column, columnOK := binary.Left.(*plan.ColumnRefExpr)
	literal, literalOK := binary.Right.(*plan.LiteralExpr)
	if !columnOK || !literalOK {
		column, columnOK = binary.Right.(*plan.ColumnRefExpr)
		literal, literalOK = binary.Left.(*plan.LiteralExpr)
		switch op {
		case plan.BinaryLt:
			op = plan.BinaryGt
		case plan.BinaryLte:
			op = plan.BinaryGte
		case plan.BinaryGt:
			op = plan.BinaryLt
		case plan.BinaryGte:
			op = plan.BinaryLte
		}
	}
	if !columnOK || !literalOK || literal.Value.IsNull() {
		return nil
	}
	return []indexConstraint{{column: column.ColIndex, op: op, value: literal.Value}}
}

// constraintRange 将单个比较条件转换为保留开闭边界的逻辑键范围
func constraintRange(constraint indexConstraint) access.KeyRange {
	keyRange := access.UnboundedRange()
	switch constraint.op {
	case plan.BinaryEq:
		return access.PointRange(constraint.value)
	case plan.BinaryGt:
		keyRange.Start = access.ExclusiveBound(constraint.value)
	case plan.BinaryGte:
		keyRange.Start = access.InclusiveBound(constraint.value)
	case plan.BinaryLt:
		keyRange.End = access.ExclusiveBound(constraint.value)
	case plan.BinaryLte:
		keyRange.End = access.InclusiveBound(constraint.value)
	}
	return keyRange
}
