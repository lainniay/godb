package execution

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

type seqScanOperator struct {
	tableID  access.TableID
	iterator access.RecordIterator
}

type pointGetOperator struct {
	record Record
	ready  bool
}

func (e *executor) BuildOperator(query plan.QueryPlan, ctx *ExecutionContext) (Operator, error) {
	if ctx == nil || ctx.Access == nil {
		return nil, dberr.ErrTxnClosed
	}
	if err := requireActiveTxn(ctx.Txn); err != nil {
		return nil, err
	}
	return e.buildOperator(query, ctx)
}

func (e *executor) buildOperator(query plan.QueryPlan, ctx *ExecutionContext) (Operator, error) {
	switch p := query.(type) {
	case *plan.SeqScanPlan:
		if err := checkTableVersion(ctx, p.TableID, p.SchemaVersion); err != nil {
			return nil, err
		}

		iterator, err := ctx.Access.Scan(ctx.Txn.AccessTxn(), p.TableID)
		if err != nil {
			return nil, err
		}

		return &seqScanOperator{
			tableID:  p.TableID,
			iterator: iterator,
		}, nil

	case *plan.IndexScanPlan:
		if err := checkTableVersion(ctx, p.TableID, p.SchemaVersion); err != nil {
			return nil, err
		}

		txn := ctx.Txn.AccessTxn()

		iterator, err := ctx.Access.IndexScan(txn, p.TableID, p.IndexID, p.Range)
		if err != nil {
			return nil, err
		}

		return &indexScanOperator{
			store:    ctx.Access,
			txn:      txn,
			tableID:  p.TableID,
			iterator: iterator,
		}, nil

	case *plan.PointGetPlan:
		if err := checkTableVersion(ctx, p.TableID, p.SchemaVersion); err != nil {
			return nil, err
		}

		row, found, err := ctx.Access.Get(ctx.Txn.AccessTxn(), p.TableID, p.Key)
		if err != nil {
			return nil, err
		}

		op := new(pointGetOperator)
		if found {
			op.record = tableRecord(p.TableID, p.Key, row)
			op.ready = true
		}
		return op, nil

	case *plan.FilterPlan:
		input, err := e.buildOperator(p.Input, ctx)
		if err != nil {
			return nil, err
		}
		return &filterOperator{
			input:     input,
			predicate: p.Predicate,
		}, nil

	case *plan.ProjectPlan:
		input, err := e.buildOperator(p.Input, ctx)
		if err != nil {
			return nil, err
		}
		return &projectOperator{
			input: input,
			exprs: p.Exprs,
		}, nil

	case *plan.ValuesPlan:
		return &valuesOperator{
			rows: p.Rows,
		}, nil

	case *plan.MaterializePlan:
		input, err := e.buildOperator(p.Input, ctx)
		if err != nil {
			return nil, err
		}

		return &materializeOperator{input: input}, nil

	case *plan.SortPlan:
		input, err := e.buildOperator(p.Input, ctx)
		if err != nil {
			return nil, err
		}

		return &sortOperator{
			input:   input,
			orderBy: p.OrderBy,
		}, nil

	case *plan.LimitPlan:
		input, err := e.buildOperator(p.Input, ctx)
		if err != nil {
			return nil, err
		}

		return &limitOperator{
			input:           input,
			remainingOffset: p.Offset,
			remainingLimit:  p.Limit,
			hasLimit:        p.Limit >= 0,
		}, nil

	case *plan.JoinPlan:
		if p.Type != plan.JoinInner && p.Type != plan.JoinLeft {
			return nil, dberr.ErrUnsupportedOp
		}

		left, err := e.buildOperator(p.Left, ctx)
		if err != nil {
			return nil, err
		}

		right, err := e.buildOperator(p.Right, ctx)
		if err != nil {
			_ = left.Close()
			return nil, err
		}

		return &joinOperator{
			left:       left,
			right:      right,
			joinType:   p.Type,
			condition:  p.Condition,
			rightWidth: len(p.Right.OutputSchema().Columns),
		}, nil

	case *plan.AggregatePlan:
		input, err := e.buildOperator(p.Input, ctx)
		if err != nil {
			return nil, err
		}

		return &aggregateOperator{
			input:      input,
			groupBy:    p.GroupBy,
			aggregates: p.Aggregates,
		}, nil

	default:
		return nil, dberr.ErrUnsupportedOp
	}
}

func checkTableVersion(ctx *ExecutionContext, id access.TableID, expected access.SchemaVersion) error {
	table, err := ctx.Access.GetTableByID(ctx.Txn.AccessTxn(), id)
	if err != nil {
		return err
	}
	if table.Version != expected {
		return dberr.ErrSchemaConflict
	}
	return nil
}

func (o *seqScanOperator) Next() (Record, bool, error) {
	if o.iterator == nil {
		return Record{}, false, nil
	}

	entry, ok, err := o.iterator.Next()
	if err != nil || !ok {
		return Record{}, false, err
	}
	return tableRecord(o.tableID, entry.Key, entry.Row), true, nil
}

func (o *seqScanOperator) Close() error {
	if o.iterator == nil {
		return nil
	}
	iterator := o.iterator
	o.iterator = nil
	return iterator.Close()
}

func (o *pointGetOperator) Next() (Record, bool, error) {
	if !o.ready {
		return Record{}, false, nil
	}

	o.ready = false
	return o.record, true, nil
}

func (o *pointGetOperator) Close() error {
	o.ready = false
	o.record = Record{}
	return nil
}

func tableRecord(tableID access.TableID, key access.RowKey, row datum.Row) Record {
	return Record{
		Row: row,
		Identity: &RowIdentity{
			TableID: tableID,
			Key:     key.Clone(),
		},
	}
}

type filterOperator struct {
	input     Operator
	predicate plan.ScalarExpr
}

func (o *filterOperator) Next() (Record, bool, error) {
	for {
		record, ok, err := o.input.Next()
		if err != nil || !ok {
			return Record{}, false, err
		}

		value, err := evalScalar(o.predicate, record.Row)
		if err != nil {
			return Record{}, false, err
		}
		match, err := value.AsTriBool()
		if err != nil {
			return Record{}, false, err
		}
		if match == datum.TriTrue {
			return record, true, nil
		}

	}
}

func (o *filterOperator) Close() error {
	return o.input.Close()
}

type projectOperator struct {
	input Operator
	exprs []plan.ScalarExpr
}

func (o *projectOperator) Next() (Record, bool, error) {
	record, ok, err := o.input.Next()
	if err != nil || !ok {
		return Record{}, false, err
	}

	row, err := evalRow(o.exprs, record.Row)
	if err != nil {
		return Record{}, false, err
	}

	// 投影保留行身份，以便后续写入仍能定位原始记录
	record.Row = row
	return record, true, nil
}

func (o *projectOperator) Close() error {
	return o.input.Close()
}

type valuesOperator struct {
	rows [][]plan.ScalarExpr
	pos  int
}

func (o *valuesOperator) Next() (Record, bool, error) {
	if o.pos >= len(o.rows) {
		return Record{}, false, nil
	}

	row, err := evalRow(o.rows[o.pos], nil)
	if err != nil {
		return Record{}, false, err
	}
	o.pos++

	return Record{
		Row: row,
	}, true, nil
}

func (o *valuesOperator) Close() error {
	o.rows = nil
	o.pos = 0
	return nil
}
