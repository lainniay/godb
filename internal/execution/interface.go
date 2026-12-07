package execution

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
	"github.com/lainniay/godb/internal/execution/plan"
)

// TxnState 表示逻辑事务生命周期状态；任一 Plan 失败后进入 TxnAborted，只允许 Rollback
type TxnState uint8

const (
	TxnActive TxnState = iota + 1
	TxnAborted
	TxnCommitted
	TxnRolledBack
)

// TxnContext 封装 Execution Layer 的活动事务状态、只读元数据视图及底层存储事务句柄
type TxnContext interface {
	ID() access.TxnID
	State() TxnState
	CatalogView() access.CatalogView
	AccessTxn() access.Txn
}

// TxnManager 管理逻辑事务生命周期与 Transaction Abort 失败流转
type TxnManager interface {
	Begin() (TxnContext, error)
	Commit(txn TxnContext) error
	Rollback(txn TxnContext) error
	Abort(txn TxnContext)
}

// ExecResult 承载单条 Statement 的执行结果（查询结果集或变更影响行数）
type ExecResult struct {
	Schema       plan.OutputSchema
	Rows         []datum.Row
	RowsAffected int64
}

// Executor 负责在事务上下文中执行静态 Statement
type Executor interface {
	Execute(txn TxnContext, stmt plan.Statement) (*ExecResult, error)
}
