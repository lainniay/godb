package interpreter

import (
	"fmt"
	"slices"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

func eliminateRedundantSort(sortPlan *plan.SortPlan, catalog access.CatalogView) (plan.QueryPlan, error) {
	if len(sortPlan.OrderBy) == 0 {
		return sortPlan.Input, nil
	}
	if catalog == nil {
		return sortPlan, nil
	}
	sortCols, ok := extractAscendingSortColumns(sortPlan.OrderBy)
	if !ok {
		return sortPlan, nil
	}

	var scan *plan.IndexScanPlan
	switch input := sortPlan.Input.(type) {
	case *plan.IndexScanPlan:
		scan = input
	case *plan.FilterPlan:
		if !safeScalar(input.Predicate) {
			return sortPlan, nil
		}
		if inner, ok := input.Input.(*plan.IndexScanPlan); ok {
			scan = inner
		}
	}
	if scan == nil {
		return sortPlan, nil
	}

	table, err := catalog.GetTableByID(scan.TableID)
	if err != nil {
		return nil, fmt.Errorf("resolve ordered index: %w", err)
	}
	if table.Version != scan.SchemaVersion {
		return nil, fmt.Errorf("table %d changed before optimization: %w", table.ID, dberr.ErrSchemaConflict)
	}

	for _, index := range table.Indexes {
		if index.ID != scan.IndexID {
			continue
		}
		if !index.Capabilities.OrderedScan {
			return sortPlan, nil
		}
		indexCols, ok := resolveIndexColumns(table, scan.Output, index)
		if !ok {
			return sortPlan, nil
		}
		fixed := fixedPrefixLength(scan.Range)
		if fixed > len(indexCols) {
			fixed = len(indexCols)
		}
		if indexOrderSatisfies(indexCols, fixed, sortCols) {
			return sortPlan.Input, nil
		}
		return sortPlan, nil
	}
	return sortPlan, nil
}

func optimizeOrderedLimit(limitPlan *plan.LimitPlan, catalog access.CatalogView) (plan.QueryPlan, error) {
	if catalog == nil || limitPlan.Limit <= 0 || limitPlan.Offset < 0 {
		return limitPlan, nil
	}

	var project *plan.ProjectPlan
	sortNode := limitPlan.Input
	if p, ok := sortNode.(*plan.ProjectPlan); ok {
		project = p
		sortNode = p.Input
	}
	sortPlan, ok := sortNode.(*plan.SortPlan)
	if !ok || len(sortPlan.OrderBy) == 0 {
		return limitPlan, nil
	}
	scan, ok := sortPlan.Input.(*plan.SeqScanPlan)
	if !ok {
		return limitPlan, nil
	}
	sortCols, ok := extractAscendingSortColumns(sortPlan.OrderBy)
	if !ok {
		return limitPlan, nil
	}

	table, err := catalog.GetTableByID(scan.TableID)
	if err != nil {
		return nil, fmt.Errorf("resolve ordered index for limit: %w", err)
	}
	if table.Version != scan.SchemaVersion {
		return nil, fmt.Errorf("table %d changed before optimization: %w", table.ID, dberr.ErrSchemaConflict)
	}

	var chosen *access.IndexSchema
	for i := range table.Indexes {
		index := &table.Indexes[i]
		if !index.Capabilities.OrderedScan {
			continue
		}
		indexCols, ok := resolveIndexColumns(table, scan.Output, *index)
		if !ok {
			continue
		}
		if !indexOrderSatisfies(indexCols, 0, sortCols) {
			continue
		}
		if chosen == nil || len(index.ColumnIDs) < len(chosen.ColumnIDs) {
			chosen = index
		}
	}
	if chosen == nil {
		return limitPlan, nil
	}

	orderedScan := &plan.IndexScanPlan{
		TableID:       scan.TableID,
		SchemaVersion: scan.SchemaVersion,
		IndexID:       chosen.ID,
		Range:         access.UnboundedRange(),
		Output:        scan.Output,
	}

	var newInput plan.QueryPlan = orderedScan
	if project != nil {
		projectCopy := *project
		projectCopy.Input = orderedScan
		newInput = simplifyProjection(&projectCopy)
	}
	limitCopy := *limitPlan
	limitCopy.Input = newInput
	return &limitCopy, nil
}

func extractAscendingSortColumns(orderBy []plan.OrderByItem) ([]int, bool) {
	cols := make([]int, len(orderBy))
	for i, item := range orderBy {
		if item.Desc {
			return nil, false
		}
		col, ok := item.Expr.(*plan.ColumnRefExpr)
		if !ok {
			return nil, false
		}
		cols[i] = col.ColIndex
	}
	return cols, true
}

func resolveIndexColumns(table *access.TableSchema, output plan.OutputSchema, index access.IndexSchema) ([]int, bool) {
	if len(index.ColumnIDs) == 0 {
		return nil, false
	}
	cols := make([]int, len(index.ColumnIDs))
	for i, id := range index.ColumnIDs {
		colIdx, _, ok := resolveScanColumn(table, output, id)
		if !ok {
			return nil, false
		}
		cols[i] = colIdx
	}
	return cols, true
}

func fixedPrefixLength(r access.KeyRange) int {
	if r.Start.IsUnbounded() || r.End.IsUnbounded() {
		return 0
	}
	startKey := r.Start.Key()
	endKey := r.End.Key()
	limit := min(len(startKey), len(endKey))
	fixed := 0
	for i := 0; i < limit; i++ {
		if compareOptimizerValues(startKey[i], endKey[i]) != 0 {
			break
		}
		startFixed := i < len(startKey)-1 || r.Start.Inclusive()
		endFixed := i < len(endKey)-1 || r.End.Inclusive()
		if !startFixed || !endFixed {
			break
		}
		fixed++
	}
	return fixed
}

func indexOrderSatisfies(indexCols []int, fixedPrefix int, sortCols []int) bool {
	fixedCols := indexCols[:fixedPrefix]
	pos := fixedPrefix
	for _, sc := range sortCols {
		if slices.Contains(fixedCols, sc) {
			continue
		}
		if pos >= len(indexCols) || indexCols[pos] != sc {
			return false
		}
		pos++
	}
	return true
}
