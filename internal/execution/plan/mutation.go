package plan

import "github.com/lainniay/godb/internal/access"

// ColumnAssignment 描述 UPDATE 语句中单列的赋值目标下标与求值表达式
type ColumnAssignment struct {
	ColIndex int
	Expr     ScalarExpr
}

// InsertPlan 消费 Input（ValuesPlan 或查询子树）向目标表插入记录；写入自表时应通过 Materialize 隔离
type InsertPlan struct {
	baseMutationPlan
	TableID       access.TableID
	SchemaVersion access.SchemaVersion
	Input         QueryPlan
}

// UpdatePlan 消费携带 RowIdentity 的 Input（通常经 Materialize 隔离）按 Assignments 更新目标记录
type UpdatePlan struct {
	baseMutationPlan
	TableID       access.TableID
	SchemaVersion access.SchemaVersion
	Input         QueryPlan
	Assignments   []ColumnAssignment
}

// DeletePlan 消费携带 RowIdentity 的 Input（通常经 Materialize 隔离）删除目标记录
type DeletePlan struct {
	baseMutationPlan
	TableID       access.TableID
	SchemaVersion access.SchemaVersion
	Input         QueryPlan
}

func (p *InsertPlan) TargetTableID() access.TableID {
	return p.TableID
}

func (p *InsertPlan) TargetSchemaVersion() access.SchemaVersion {
	return p.SchemaVersion
}

func (p *UpdatePlan) TargetTableID() access.TableID {
	return p.TableID
}

func (p *UpdatePlan) TargetSchemaVersion() access.SchemaVersion {
	return p.SchemaVersion
}

func (p *DeletePlan) TargetTableID() access.TableID {
	return p.TableID
}

func (p *DeletePlan) TargetSchemaVersion() access.SchemaVersion {
	return p.SchemaVersion
}
