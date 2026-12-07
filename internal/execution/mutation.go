package execution

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

func (e *executor) executeMutation(txn TxnContext, mutation plan.MutationPlan) (*ExecResult, error) {
	accessTxn := txn.AccessTxn()
	if err := e.checkTableVersion(accessTxn, mutation.TargetTableID(), mutation.TargetSchemaVersion()); err != nil {
		return nil, err
	}

	switch p := mutation.(type) {
	case *plan.InsertPlan:
		return e.writeMutationRows(accessTxn, p.Input, func(record execRecord) error {
			_, err := e.store.Insert(accessTxn, p.TableID, record.row)
			return err
		})

	case *plan.UpdatePlan:
		return e.writeMutationRows(accessTxn, p.Input, func(record execRecord) error {
			return updateMutationRecord(e.store, accessTxn, p, record)
		})

	case *plan.DeletePlan:
		return e.writeMutationRows(accessTxn, p.Input, func(record execRecord) error {
			key, err := mutationRowKey(p.TableID, record.identity)
			if err != nil {
				return err
			}

			return e.store.Delete(accessTxn, p.TableID, key)
		})

	default:
		return nil, dberr.ErrUnsupportedOp
	}
}

func (e *executor) writeMutationRows(
	txn access.Txn,
	query plan.QueryPlan,
	write func(execRecord) error,
) (*ExecResult, error) {
	input, err := e.buildOperator(query, txn)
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
	record execRecord,
) error {
	key, err := mutationRowKey(p.TableID, record.identity)
	if err != nil {
		return err
	}

	newRow := record.row.Clone()
	for _, assignment := range p.Assignments {
		// 每个 SET 表达式都读取更新前的行，以免读到同一语句写入的新值
		value, err := evalScalar(assignment.Expr, record.row)
		if err != nil {
			return err
		}

		newRow[assignment.ColIndex] = value
	}

	return store.Update(txn, p.TableID, key, newRow)
}

func mutationRowKey(tableID access.TableID, identity *rowIdentity) (access.RowKey, error) {
	// 行键只在表内唯一，写入前必须确认行身份属于目标表
	if identity == nil || identity.tableID != tableID {
		return nil, dberr.ErrRowNotFound
	}
	return identity.key, nil
}
