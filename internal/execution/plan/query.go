package plan

import "github.com/lainniay/godb/internal/access"

// SeqScanPlan 表示顺序遍历表记录的数据源计划，不隐含任何存储排序假设
type SeqScanPlan struct {
	baseQueryPlan
	TableID       access.TableID
	SchemaVersion access.SchemaVersion
	Output        OutputSchema
}

// PointGetPlan 表示按明确 Stable RowKey 直接定位单条记录的数据源计划
type PointGetPlan struct {
	baseQueryPlan
	TableID       access.TableID
	SchemaVersion access.SchemaVersion
	Key           access.RowKey
	Output        OutputSchema
}

// IndexScanPlan 表示利用指定主键或二级索引执行等值/范围访问的数据源计划
type IndexScanPlan struct {
	baseQueryPlan
	TableID       access.TableID
	SchemaVersion access.SchemaVersion
	IndexID       access.IndexID
	Range         access.KeyRange
	Output        OutputSchema
}

// ValuesPlan 表示常量行流数据源，常作为 INSERT VALUES 的输入
type ValuesPlan struct {
	baseQueryPlan
	Output OutputSchema
	Rows   [][]ScalarExpr
}

// FilterPlan 按 Predicate 对上游记录过滤，遵循 SQL 三值逻辑仅放行 TriTrue
type FilterPlan struct {
	baseQueryPlan
	Input     QueryPlan
	Predicate ScalarExpr
}

// ProjectPlan 对上游记录执行列裁剪与标量表达式投影
type ProjectPlan struct {
	baseQueryPlan
	Input  QueryPlan
	Exprs  []ScalarExpr
	Output OutputSchema
}

// JoinType 标识表连接语义类型
type JoinType uint8

const (
	JoinInner JoinType = iota + 1
	JoinLeft
)

func (jt JoinType) String() string {
	switch jt {
	case JoinInner:
		return "INNER"
	case JoinLeft:
		return "LEFT"
	default:
		return "UNKNOWN"
	}
}

// JoinPlan 描述双表连接计划，Condition 中的列下标引用左右拼接后的逻辑行
type JoinPlan struct {
	baseQueryPlan
	Left      QueryPlan
	Right     QueryPlan
	Type      JoinType
	Condition ScalarExpr
	Output    OutputSchema
}

// OrderByItem 描述单个排序键及升降序方向
type OrderByItem struct {
	Expr ScalarExpr
	Desc bool
}

// SortPlan 对上游记录排序（阻塞算子），必须位于丢弃排序列的 Project 之前
type SortPlan struct {
	baseQueryPlan
	Input   QueryPlan
	OrderBy []OrderByItem
}

// AggregatePlan 对上游记录按 GroupBy 分组并计算 Aggregates（阻塞算子）
type AggregatePlan struct {
	baseQueryPlan
	Input      QueryPlan
	GroupBy    []ScalarExpr
	Aggregates []AggregateExpr
	Output     OutputSchema
}

// LimitPlan 跳过前 Offset 条记录并最多输出 Limit 条；Limit < 0 表示不限制输出条数
type LimitPlan struct {
	baseQueryPlan
	Input  QueryPlan
	Limit  int64
	Offset int64
}

// MaterializePlan 物化缓存上游结果的值快照，用于读写隔离（防 Halloween Problem 与自表插入死循环）
type MaterializePlan struct {
	baseQueryPlan
	Input QueryPlan
}

func (p *SeqScanPlan) OutputSchema() OutputSchema {
	return p.Output
}

func (*SeqScanPlan) Children() []QueryPlan {
	return nil
}

func (p *PointGetPlan) OutputSchema() OutputSchema {
	return p.Output
}

func (*PointGetPlan) Children() []QueryPlan {
	return nil
}

func (p *IndexScanPlan) OutputSchema() OutputSchema {
	return p.Output
}

func (*IndexScanPlan) Children() []QueryPlan {
	return nil
}

func (p *ValuesPlan) OutputSchema() OutputSchema {
	return p.Output
}

func (*ValuesPlan) Children() []QueryPlan {
	return nil
}

func (p *FilterPlan) OutputSchema() OutputSchema {
	return p.Input.OutputSchema()
}

func (p *FilterPlan) Children() []QueryPlan {
	return []QueryPlan{
		p.Input,
	}
}

func (p *ProjectPlan) OutputSchema() OutputSchema {
	return p.Output
}

func (p *ProjectPlan) Children() []QueryPlan {
	return []QueryPlan{
		p.Input,
	}
}

func (p *JoinPlan) OutputSchema() OutputSchema {
	return p.Output
}

func (p *JoinPlan) Children() []QueryPlan {
	return []QueryPlan{
		p.Left,
		p.Right,
	}
}

func (p *SortPlan) OutputSchema() OutputSchema {
	return p.Input.OutputSchema()
}

func (p *SortPlan) Children() []QueryPlan {
	return []QueryPlan{
		p.Input,
	}
}

func (p *AggregatePlan) OutputSchema() OutputSchema {
	return p.Output
}

func (p *AggregatePlan) Children() []QueryPlan {
	return []QueryPlan{
		p.Input,
	}
}

func (p *LimitPlan) OutputSchema() OutputSchema {
	return p.Input.OutputSchema()
}

func (p *LimitPlan) Children() []QueryPlan {
	return []QueryPlan{
		p.Input,
	}
}

func (p *MaterializePlan) OutputSchema() OutputSchema {
	return p.Input.OutputSchema()
}

func (p *MaterializePlan) Children() []QueryPlan {
	return []QueryPlan{
		p.Input,
	}
}
