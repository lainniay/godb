package plan

import (
	"github.com/lainniay/godb/internal/access"
	"github.com/lainniay/godb/internal/datum"
)

// Statement 是 SQL Interpreter 的顶层输出单元，区分事务内执行的 Plan 与会话级 TransactionControl
type Statement interface {
	statementNode()
}

// Batch 按顺序组织多条语句请求；它只是请求组织方式，不是原子性边界
type Batch struct {
	Statements []Statement
}

// TxnControlAction 标识会话级事务控制动作
type TxnControlAction uint8

const (
	TxnBegin TxnControlAction = iota + 1
	TxnCommit
	TxnRollback
)

func (a TxnControlAction) String() string {
	switch a {
	case TxnBegin:
		return "BEGIN"
	case TxnCommit:
		return "COMMIT"
	case TxnRollback:
		return "ROLLBACK"
	default:
		return "UNKNOWN"
	}
}

// TransactionControl 表示 BEGIN / COMMIT / ROLLBACK 指令，控制事务生命周期本身，不属于普通 Plan
type TransactionControl struct {
	Action TxnControlAction
}

func (TransactionControl) statementNode() {
}

// Plan 表示在活动 TxnContext 中执行的静态、不可变声明式执行计划
type Plan interface {
	Statement
	planNode()
}

// QueryPlan 表示可组合的关系查询计划树节点，对外提供确定的 OutputSchema 契约
type QueryPlan interface {
	Plan
	queryPlanNode()
	OutputSchema() OutputSchema
	Children() []QueryPlan
}

// MutationPlan 表示数据变更计划（Insert / Update / Delete），绑定目标表身份与结构版本
type MutationPlan interface {
	Plan
	mutationPlanNode()
	TargetTableID() access.TableID
	TargetSchemaVersion() access.SchemaVersion
}

// DDLPlan 表示表与索引结构变更的单节点命令计划
type DDLPlan interface {
	Plan
	ddlPlanNode()
}

// ScalarExpr 表示逐行求值的静态标量表达式节点，运行时由 Execution Layer 按 SQL 三值逻辑求值
type ScalarExpr interface {
	scalarExprNode()
	ResultType() datum.DataType
}

// AggExpr 表示面向分组集合的静态聚合表达式节点，独立于逐行标量表达式
type AggExpr interface {
	aggExprNode()
	FuncName() string
	Input() ScalarExpr
	ResultType() datum.DataType
}

type baseQueryPlan struct {
}

func (*baseQueryPlan) statementNode() {
}

func (*baseQueryPlan) planNode() {
}

func (*baseQueryPlan) queryPlanNode() {
}

type baseMutationPlan struct {
}

func (*baseMutationPlan) statementNode() {
}

func (*baseMutationPlan) planNode() {
}

func (*baseMutationPlan) mutationPlanNode() {
}

type baseDDLPlan struct {
}

func (*baseDDLPlan) statementNode() {
}

func (*baseDDLPlan) planNode() {
}

func (*baseDDLPlan) ddlPlanNode() {
}

type baseScalarExpr struct {
}

func (*baseScalarExpr) scalarExprNode() {
}
