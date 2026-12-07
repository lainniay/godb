package interpreter

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

type sqlOptimizer struct {
}

func NewOptimizer() Optimizer {
	return &sqlOptimizer{}
}

func (*sqlOptimizer) Optimize(p plan.Plan, catalog access.CatalogView) (plan.Plan, error) {
	optimized, err := optimizePlan(p, catalog)
	if err != nil {
		return nil, err
	}
	return optimized, nil
}

func optimizePlan(p plan.Plan, catalog access.CatalogView) (plan.Plan, error) {
	switch p := p.(type) {
	case plan.QueryPlan:
		return optimizeQuery(p, catalog)
	case *plan.InsertPlan:
		copy := *p
		input, err := optimizeQuery(p.Input, catalog)
		copy.Input = input
		return &copy, err
	case *plan.UpdatePlan:
		copy := *p
		copy.Assignments = make([]plan.ColumnAssignment, len(p.Assignments))
		for i, assignment := range p.Assignments {
			copy.Assignments[i] = plan.ColumnAssignment{ColIndex: assignment.ColIndex, Expr: foldExpression(assignment.Expr)}
		}
		input, err := optimizeQuery(p.Input, catalog)
		copy.Input = input
		return &copy, err
	case *plan.DeletePlan:
		copy := *p
		input, err := optimizeQuery(p.Input, catalog)
		copy.Input = input
		return &copy, err
	default:
		return p, nil
	}
}

func optimizeQuery(p plan.QueryPlan, catalog access.CatalogView) (plan.QueryPlan, error) {
	switch p := p.(type) {
	case *plan.FilterPlan:
		input, err := optimizeQuery(p.Input, catalog)
		if err != nil {
			return nil, err
		}
		predicate := foldExpression(p.Predicate)
		if literal, ok := predicate.(*plan.LiteralExpr); ok && literal.Value.Type == datum.TypeBool && literal.Value.Bool {
			return input, nil
		}
		filter := &plan.FilterPlan{Input: input, Predicate: predicate}
		if pushed, changed, err := pushFilter(filter, catalog); changed || err != nil {
			return pushed, err
		}
		if nested, ok := input.(*plan.FilterPlan); ok && safeScalar(nested.Predicate) && safeScalar(predicate) {
			predicate = combineConjuncts([]plan.ScalarExpr{nested.Predicate, predicate})
			input = nested.Input
		}
		if scan, ok := input.(*plan.SeqScanPlan); ok && catalog != nil && safeScalar(predicate) {
			input, err = indexedInput(scan, predicate, catalog)
			if err != nil {
				return nil, err
			}
		}
		copy := *p
		copy.Input = input
		copy.Predicate = predicate
		return &copy, nil
	case *plan.ProjectPlan:
		copy := *p
		input, err := optimizeQuery(p.Input, catalog)
		copy.Input = input
		copy.Exprs = foldExpressions(p.Exprs)
		if err != nil {
			return nil, err
		}
		return simplifyProjection(&copy), nil
	case *plan.SortPlan:
		copy := *p
		copy.OrderBy = simplifySortKeys(p.OrderBy)
		input, err := optimizeQuery(p.Input, catalog)
		if err != nil {
			return nil, err
		}
		copy.Input = input
		return eliminateRedundantSort(&copy, catalog)
	case *plan.AggregatePlan:
		copy := *p
		copy.GroupBy = foldExpressions(p.GroupBy)
		copy.Aggregates = make([]plan.AggregateExpr, len(p.Aggregates))
		for i, aggregate := range p.Aggregates {
			copy.Aggregates[i] = aggregate
			copy.Aggregates[i].Arg = foldExpression(aggregate.Arg)
		}
		input, err := optimizeQuery(p.Input, catalog)
		copy.Input = input
		return &copy, err
	case *plan.LimitPlan:
		copy := *p
		input, err := optimizeQuery(p.Input, catalog)
		copy.Input = input
		if err != nil {
			return nil, err
		}
		simplified := simplifyLimit(&copy)
		if limit, ok := simplified.(*plan.LimitPlan); ok {
			return optimizeOrderedLimit(limit, catalog)
		}
		return simplified, nil
	case *plan.MaterializePlan:
		copy := *p
		input, err := optimizeQuery(p.Input, catalog)
		copy.Input = input
		return &copy, err
	case *plan.JoinPlan:
		left, err := optimizeQuery(p.Left, catalog)
		if err != nil {
			return nil, err
		}
		right, err := optimizeQuery(p.Right, catalog)
		if err != nil {
			return nil, err
		}
		copy := *p
		copy.Left, copy.Right = left, right
		copy.Condition = foldExpression(p.Condition)
		return &copy, nil
	case *plan.ValuesPlan:
		copy := *p
		copy.Rows = make([][]plan.ScalarExpr, len(p.Rows))
		for i, row := range p.Rows {
			copy.Rows[i] = foldExpressions(row)
		}
		return &copy, nil
	default:
		return p, nil
	}
}
