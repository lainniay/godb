package execution

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
)

type txnManager struct {
	store access.DataAccess
}

func NewTxnManager(store access.DataAccess) TxnManager {
	return &txnManager{
		store: store,
	}
}

func (m *txnManager) Begin() (TxnContext, error) {
	return nil, dberr.ErrUnsupportedOp
}

func (m *txnManager) Commit(txn TxnContext) error {
	return dberr.ErrUnsupportedOp
}

func (m *txnManager) Rollback(txn TxnContext) error {
	return dberr.ErrUnsupportedOp
}

func (m *txnManager) Abort(txn TxnContext) {
}
