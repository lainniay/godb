package plan

import "github.com/lainniay/godb/internal/access"

// CreateTablePlan 描述建表 DDL 计划
type CreateTablePlan struct {
	baseDDLPlan
	Schema      *access.TableSchema
	IfNotExists bool
}

// DropTablePlan 描述删表 DDL 计划；IfExists 为 true 且表不存在时 TableID 为 0
type DropTablePlan struct {
	baseDDLPlan
	TableID  access.TableID
	IfExists bool
}

// AlterTablePlan 描述表结构变更 DDL 计划
type AlterTablePlan struct {
	baseDDLPlan
	TableID access.TableID
	Action  access.AlterAction
}

// CreateIndexPlan 描述建索引 DDL 计划
type CreateIndexPlan struct {
	baseDDLPlan
	Index       *access.IndexSchema
	IfNotExists bool
}

// DropIndexPlan 描述删索引 DDL 计划；IfExists 为 true 且索引不存在时 IndexID 为 0
type DropIndexPlan struct {
	baseDDLPlan
	TableID  access.TableID
	IndexID  access.IndexID
	IfExists bool
}
