package interpreter

import (
	"fmt"
	"math"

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

// indexedInput 优先选择完整等值索引键，再选择单列范围交集并保留原过滤器
func indexedInput(scan *plan.SeqScanPlan, predicate plan.ScalarExpr, catalog access.CatalogView) (plan.QueryPlan, error) {
	table, err := catalog.GetTableByID(scan.TableID)
	if err != nil {
		return nil, fmt.Errorf("resolve index candidates: %w", err)
	}
	if table.Version != scan.SchemaVersion {
		return nil, fmt.Errorf("table %d changed before optimization: %w", table.ID, dberr.ErrSchemaConflict)
	}
	constraints := collectIndexConstraints(predicate)
	var selected *plan.IndexScanPlan
	best := 0
	for _, index := range table.Indexes {
		keyRange, score := indexRange(index, constraints, table, scan)
		if score > best {
			best = score
			selected = &plan.IndexScanPlan{TableID: scan.TableID, SchemaVersion: scan.SchemaVersion, IndexID: index.ID, Range: keyRange, Output: scan.Output}
		}
	}
	if selected != nil {
		return selected, nil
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
	if literal.Value.Type == datum.TypeFloat && (math.IsNaN(literal.Value.Float) || math.IsInf(literal.Value.Float, 0)) {
		return nil
	}
	return []indexConstraint{{column: column.ColIndex, op: op, value: literal.Value}}
}
