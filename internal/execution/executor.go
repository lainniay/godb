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
	return nil, dberr.ErrUnsupportedOp
}

func (e *executor) BuildOperator(p plan.QueryPlan, ctx *ExecutionContext) (Operator, error) {
	return nil, dberr.ErrUnsupportedOp
}
