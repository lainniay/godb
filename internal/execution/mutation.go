package execution

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

func (e *executor) executeMutation(txn TxnContext, mutation plan.MutationPlan) (*ExecResult, error) {
	ctx := &ExecutionContext{
		Txn:    txn,
		Access: e.store,
	}

	if err := checkTableVersion(ctx, mutation.TargetTableID(), mutation.TargetSchemaVersion()); err != nil {
		return nil, err
	}

	accessTxn := txn.AccessTxn()

	switch p := mutation.(type) {
	case *plan.InsertPlan:
		return e.writeMutationRows(ctx, p.Input, func(record Record) error {
			_, err := ctx.Access.Insert(accessTxn, p.TableID, record.Row)
			return err
		})

	case *plan.UpdatePlan:
		return e.writeMutationRows(ctx, p.Input, func(record Record) error {
			return updateMutationRecord(ctx.Access, accessTxn, p, record)
		})

	case *plan.DeletePlan:
		return e.writeMutationRows(ctx, p.Input, func(record Record) error {
			key, err := mutationRowKey(p.TableID, record.Identity)
			if err != nil {
				return err
			}

			return ctx.Access.Delete(accessTxn, p.TableID, key)
		})

	default:
		return nil, dberr.ErrUnsupportedOp
	}
}

func (e *executor) writeMutationRows(
	ctx *ExecutionContext,
	query plan.QueryPlan,
	write func(Record) error,
) (*ExecResult, error) {
	input, err := e.BuildOperator(query, ctx)
	if err != nil {
		return nil, err
	}

	var count int64
	for {
		record, ok, err := input.Next()
		if err != nil {
			_ = input.Close()
			return nil, err
		}
		if !ok {
			break
		}

		if err := write(record); err != nil {
			_ = input.Close()
			return nil, err
		}

		count++
	}

	if err := input.Close(); err != nil {
		return nil, err
	}
	return &ExecResult{RowsAffected: count}, nil
}

func updateMutationRecord(
	store access.DataAccess,
	txn access.Txn,
	p *plan.UpdatePlan,
	record Record,
) error {
	key, err := mutationRowKey(p.TableID, record.Identity)
	if err != nil {
		return err
	}

	newRow := record.Row.Clone()
	for _, assignment := range p.Assignments {
		// 每个 SET 表达式都读取更新前的行，以免读到同一语句写入的新值
		value, err := evalScalar(assignment.Expr, record.Row)
		if err != nil {
			return err
		}

		newRow[assignment.ColIndex] = value
	}

	return store.Update(txn, p.TableID, key, newRow)
}

func mutationRowKey(tableID access.TableID, identity *RowIdentity) (access.RowKey, error) {
	// 行键只在表内唯一，写入前必须确认行身份属于目标表
	if identity == nil || identity.TableID != tableID {
		return nil, dberr.ErrRowNotFound
	}
	return identity.Key, nil
}
