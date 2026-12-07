package execution

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
	"github.com/lainniay/godb/internal/execution/plan"
)

type executor struct {
	store  access.DataAccess
	txnMgr TxnManager
}

func NewExecutor(store access.DataAccess, txnMgr TxnManager) Executor {
	return &executor{
		store:  store,
		txnMgr: txnMgr,
	}
}

func (e *executor) Execute(txn TxnContext, stmt plan.Statement) (*ExecResult, error) {
	if txn == nil {
		return nil, dberr.ErrTxnClosed
	}

	// Execute 先分派事务控制指令，使失败的事务仍可回滚
	if control, ok := stmt.(*plan.TransactionControl); ok {

		var err error

		switch control.Action {
		case plan.TxnCommit:

			err = e.txnMgr.Commit(txn)

		case plan.TxnRollback:
			err = e.txnMgr.Rollback(txn)

		default:
			return nil, dberr.ErrUnsupportedOp
		}

		if err != nil {
			return nil, err
		}

		return new(ExecResult), nil
	}

	if err := requireActiveTxn(txn); err != nil {
		return nil, err
	}

	result := new(ExecResult)
	var err error

	switch p := stmt.(type) {
	case plan.DDLPlan:
		err = e.executeDDL(txn, p)
	case plan.QueryPlan:
		result, err = e.executeQuery(txn, p)
	case plan.MutationPlan:
		result, err = e.executeMutation(txn, p)
	default:
		err = dberr.ErrUnsupportedOp
	}

	if err != nil {
		e.txnMgr.Abort(txn)
		return nil, err
	}

	return result, nil
}

func requireActiveTxn(txn TxnContext) error {
	if txn == nil {
		return dberr.ErrTxnClosed
	}
	switch txn.State() {
	case TxnActive:
		return nil
	case TxnAborted:
		return dberr.ErrTxnAborted
	default:
		return dberr.ErrTxnClosed
	}
}
