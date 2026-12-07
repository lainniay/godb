package execution

import (
	"math"

	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

type rowIdentity struct {
	tableID access.TableID
	key     access.RowKey
}

func (id *rowIdentity) clone() *rowIdentity {
	if id == nil {
		return nil
	}
	return &rowIdentity{
		tableID: id.tableID,
		key:     id.key.Clone(),
	}
}

type execRecord struct {
	row      datum.Row
	identity *rowIdentity
}

type operator interface {
	Next() (execRecord, bool, error)
	Close() error
}

type seqScanOperator struct {
	tableID  access.TableID
	iterator access.RecordIterator
}

type pointGetOperator struct {
	record execRecord
	ready  bool
}

func (e *executor) buildOperator(query plan.QueryPlan, txn access.Txn) (operator, error) {
	switch p := query.(type) {
	case *plan.SeqScanPlan:
		if err := e.checkTableVersion(txn, p.TableID, p.SchemaVersion); err != nil {
			return nil, err
		}

		iterator, err := e.store.Scan(txn, p.TableID)
		if err != nil {
			return nil, err
		}

		return &seqScanOperator{
			tableID:  p.TableID,
			iterator: iterator,
		}, nil

	case *plan.IndexScanPlan:
		if err := e.checkTableVersion(txn, p.TableID, p.SchemaVersion); err != nil {
			return nil, err
		}

		iterator, err := e.store.IndexScan(txn, p.TableID, p.IndexID, p.Range)
		if err != nil {
			return nil, err
		}

		return &indexScanOperator{
			store:    e.store,
			txn:      txn,
			tableID:  p.TableID,
			iterator: iterator,
		}, nil

	case *plan.PointGetPlan:
		if err := e.checkTableVersion(txn, p.TableID, p.SchemaVersion); err != nil {
			return nil, err
		}

		row, found, err := e.store.Get(txn, p.TableID, p.Key)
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
		input, err := e.buildOperator(p.Input, txn)
		if err != nil {
			return nil, err
		}
		return &filterOperator{
			input:     input,
			predicate: p.Predicate,
		}, nil

	case *plan.ProjectPlan:
		input, err := e.buildOperator(p.Input, txn)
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
		input, err := e.buildOperator(p.Input, txn)
		if err != nil {
			return nil, err
		}

		return &materializeOperator{input: input}, nil

	case *plan.SortPlan:
		input, err := e.buildOperator(p.Input, txn)
		if err != nil {
			return nil, err
		}

		return &sortOperator{
			input:   input,
			orderBy: p.OrderBy,
		}, nil

	case *plan.LimitPlan:
		var input operator
		var err error
		if p.Limit > 0 && p.Offset >= 0 && p.Offset <= math.MaxInt64-p.Limit {
			input, err = e.buildTopNInput(p.Input, txn, p.Offset+p.Limit)
		} else {
			input, err = e.buildOperator(p.Input, txn)
		}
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

		left, err := e.buildOperator(p.Left, txn)
		if err != nil {
			return nil, err
		}

		right, err := e.buildOperator(p.Right, txn)
		if err != nil {
			_ = left.Close()
			return nil, err
		}

		leftWidth := len(p.Left.OutputSchema().Columns)
		rightWidth := len(p.Right.OutputSchema().Columns)
		if spec, ok := extractHashJoinSpec(p.Condition, leftWidth, rightWidth); ok {
			return &hashJoinOperator{
				left:       left,
				right:      right,
				joinType:   p.Type,
				rightWidth: rightWidth,
				leftKeys:   spec.leftKeys,
				rightKeys:  spec.rightKeys,
				keyTypes:   spec.keyTypes,
				residuals:  spec.residuals,
			}, nil
		}

		return &joinOperator{
			left:       left,
			right:      right,
			joinType:   p.Type,
			condition:  p.Condition,
			rightWidth: rightWidth,
		}, nil

	case *plan.AggregatePlan:
		input, err := e.buildOperator(p.Input, txn)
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

func (e *executor) buildTopNInput(query plan.QueryPlan, txn access.Txn, topN int64) (operator, error) {
	switch p := query.(type) {
	case *plan.SortPlan:
		input, err := e.buildOperator(p.Input, txn)
		if err != nil {
			return nil, err
		}
		return &sortOperator{
			input:   input,
			orderBy: p.OrderBy,
			topN:    topN,
		}, nil
	case *plan.ProjectPlan:
		input, err := e.buildTopNInput(p.Input, txn, topN)
		if err != nil {
			return nil, err
		}
		return &projectOperator{
			input: input,
			exprs: p.Exprs,
		}, nil
	default:
		return e.buildOperator(query, txn)
	}
}

func (e *executor) checkTableVersion(txn access.Txn, id access.TableID, expected access.SchemaVersion) error {
	table, err := e.store.GetTableByID(txn, id)
	if err != nil {
		return err
	}
	if table.Version != expected {
		return dberr.ErrSchemaConflict
	}
	return nil
}

func (o *seqScanOperator) Next() (execRecord, bool, error) {
	if o.iterator == nil {
		return execRecord{}, false, nil
	}

	entry, ok, err := o.iterator.Next()
	if err != nil || !ok {
		return execRecord{}, false, err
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

func (o *pointGetOperator) Next() (execRecord, bool, error) {
	if !o.ready {
		return execRecord{}, false, nil
	}

	o.ready = false
	return o.record, true, nil
}

func (o *pointGetOperator) Close() error {
	o.ready = false
	o.record = execRecord{}
	return nil
}

func tableRecord(tableID access.TableID, key access.RowKey, row datum.Row) execRecord {
	return execRecord{
		row: row,
		identity: &rowIdentity{
			tableID: tableID,
			key:     key.Clone(),
		},
	}
}

type filterOperator struct {
	input     operator
	predicate plan.ScalarExpr
}

func (o *filterOperator) Next() (execRecord, bool, error) {
	for {
		record, ok, err := o.input.Next()
		if err != nil || !ok {
			return execRecord{}, false, err
		}

		value, err := evalScalar(o.predicate, record.row)
		if err != nil {
			return execRecord{}, false, err
		}
		match, err := value.AsTriBool()
		if err != nil {
			return execRecord{}, false, err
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
	input operator
	exprs []plan.ScalarExpr
}

func (o *projectOperator) Next() (execRecord, bool, error) {
	record, ok, err := o.input.Next()
	if err != nil || !ok {
		return execRecord{}, false, err
	}

	row, err := evalRow(o.exprs, record.row)
	if err != nil {
		return execRecord{}, false, err
	}

	// 投影保留行身份，以便后续写入仍能定位原始记录
	record.row = row
	return record, true, nil
}

func (o *projectOperator) Close() error {
	return o.input.Close()
}

type valuesOperator struct {
	rows [][]plan.ScalarExpr
	pos  int
}

func (o *valuesOperator) Next() (execRecord, bool, error) {
	if o.pos >= len(o.rows) {
		return execRecord{}, false, nil
	}

	row, err := evalRow(o.rows[o.pos], nil)
	if err != nil {
		return execRecord{}, false, err
	}
	o.pos++

	return execRecord{
		row: row,
	}, true, nil
}

func (o *valuesOperator) Close() error {
	o.rows = nil
	o.pos = 0
	return nil
}
