package execution

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/dberr"
)

type txnManager struct {
	store access.DataAccess
}

type txnContext struct {
	manager *txnManager

	handle access.Txn

	state TxnState
}

// 目录视图在每次读取时检查事务状态，因为解释器可能在事务结束后仍持有视图
type txnCatalogView struct {
	ctx *txnContext
}

func NewTxnManager(store access.DataAccess) TxnManager {
	return &txnManager{
		store: store,
	}
}

func (m *txnManager) Begin() (TxnContext, error) {
	handle, err := m.store.Begin()

	if err != nil {
		return nil, err
	}

	return &txnContext{
		manager: m,
		handle:  handle,
		state:   TxnActive,
	}, nil
}

func (m *txnManager) ownedTxn(txn TxnContext) (*txnContext, error) {
	ctx, ok := txn.(*txnContext)

	if !ok || ctx == nil || ctx.manager != m {
		return nil, dberr.ErrTxnClosed
	}

	return ctx, nil
}

func (t *txnContext) requireActive() error {
	switch t.state {
	case TxnActive:
		return nil
	case TxnAborted:
		return dberr.ErrTxnAborted
	default:
		return dberr.ErrTxnClosed
	}
}

func (m *txnManager) Commit(txn TxnContext) error {
	ctx, err := m.ownedTxn(txn)
	if err != nil {
		return err
	}

	if err := ctx.requireActive(); err != nil {
		return err
	}

	if err := m.store.Commit(ctx.handle); err != nil {
		return err
	}

	ctx.state = TxnCommitted
	return nil
}

func (m *txnManager) Rollback(txn TxnContext) error {
	ctx, err := m.ownedTxn(txn)
	if err != nil {
		return err
	}

	if ctx.state != TxnActive && ctx.state != TxnAborted {
		return dberr.ErrTxnClosed
	}

	if err := m.store.Rollback(ctx.handle); err != nil {
		return err
	}

	ctx.state = TxnRolledBack
	return nil
}

func (m *txnManager) Abort(txn TxnContext) {
	ctx, err := m.ownedTxn(txn)

	if err == nil && ctx.state == TxnActive {
		ctx.state = TxnAborted
	}
}

func (t *txnContext) ID() access.TxnID {
	return t.handle.ID()
}

func (t *txnContext) State() TxnState {
	return t.state
}

func (t *txnContext) AccessTxn() access.Txn {
	return t.handle
}

func (t *txnContext) CatalogView() access.CatalogView {
	return txnCatalogView{
		ctx: t,
	}
}

func (v txnCatalogView) GetTableByName(name string) (*access.TableSchema, error) {
	if err := v.ctx.requireActive(); err != nil {
		return nil, err
	}

	return v.ctx.manager.store.GetTableByName(v.ctx.handle, name)
}

func (v txnCatalogView) GetTableByID(id access.TableID) (*access.TableSchema, error) {
	if err := v.ctx.requireActive(); err != nil {
		return nil, err
	}

	return v.ctx.manager.store.GetTableByID(v.ctx.handle, id)
}

func (v txnCatalogView) ListTables() ([]*access.TableSchema, error) {
	if err := v.ctx.requireActive(); err != nil {
		return nil, err
	}

	return v.ctx.manager.store.ListTables(v.ctx.handle)
}
