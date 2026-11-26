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

// RowIdentity 标识运行时记录的表来源与稳定行键，供 Update / Delete 等修改算子定位目标记录
type RowIdentity struct {
	TableID access.TableID
	Key     access.RowKey
}

func (id *RowIdentity) Clone() *RowIdentity {
	if id == nil {
		return nil
	}
	return &RowIdentity{
		TableID: id.TableID,
		Key:     id.Key.Clone(),
	}
}

// Record 是执行算子间传递的数据单元，将逻辑列数据 Row 与可选的定位信息 Identity 分离
type Record struct {
	Row      datum.Row
	Identity *RowIdentity
}

// Operator 表示有状态的拉取式执行算子（部分阻塞算子如 Sort/Aggregate/Materialize 会内部缓存输入）
type Operator interface {
	// Next 向下游拉取下一条记录：有效记录返回 (rec, true, nil)，流结束返回 (zero, false, nil)，失败返回 (zero, false, err)
	Next() (Record, bool, error)
	// Close 释放当前算子及下游子算子持有的游标与缓存资源；正常结束、提前截断或出错后都应调用，且需幂等
	Close() error
}

// ExecutionContext 为运行时算子提供活动事务与底层数据访问接口
type ExecutionContext struct {
	Txn    TxnContext
	Access access.DataAccess
}

// ExecResult 承载单条 Statement 的执行结果（查询结果集或变更影响行数）
type ExecResult struct {
	Schema       plan.OutputSchema
	Rows         []datum.Row
	RowsAffected int64
}

// Executor 负责在事务上下文中执行 Statement，并将静态 QueryPlan 实例化为运行时 Operator 树
type Executor interface {
	Execute(txn TxnContext, stmt plan.Statement) (*ExecResult, error)
	BuildOperator(p plan.QueryPlan, ctx *ExecutionContext) (Operator, error)
}
