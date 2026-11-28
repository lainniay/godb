package access

import (
	"bytes"
	"slices"

	"github.com/lainniay/godb/internal/datum"
)

// TxnID、TableID、IndexID、ColumnID 与 SchemaVersion 将逻辑对象身份及结构版本与用户可见名称解耦
type (
	TxnID         uint64
	TableID       uint64
	IndexID       uint64
	ColumnID      uint32
	SchemaVersion uint64
)

// RowKey 表示表内记录的不透明稳定身份标识（Stable RowKey）：
// 表内唯一、独立于用户主键、更新记录或底层物理迁移均不改变其值
type RowKey []byte

func (k RowKey) Equal(other RowKey) bool {
	return bytes.Equal(k, other)
}

func (k RowKey) Clone() RowKey {
	if k == nil {
		return nil
	}
	cp := make(RowKey, len(k))
	copy(cp, k)
	return cp
}

// KeyBound 表示索引逻辑键区间的单侧边界，零值表示无界
type KeyBound struct {
	key       []datum.Value
	inclusive bool
	bounded   bool
}

func Unbounded() KeyBound {
	var bound KeyBound
	return bound
}

func InclusiveBound(key ...datum.Value) KeyBound {
	return KeyBound{
		key:       slices.Clone(key),
		inclusive: true,
		bounded:   true,
	}
}

func ExclusiveBound(key ...datum.Value) KeyBound {
	return KeyBound{
		key:     slices.Clone(key),
		bounded: true,
	}
}

// Key 返回边界逻辑键的独立副本
func (b KeyBound) Key() []datum.Value {
	return slices.Clone(b.key)
}

func (b KeyBound) Inclusive() bool {
	return b.inclusive
}

func (b KeyBound) IsUnbounded() bool {
	return !b.bounded
}

// KeyRange 表示索引扫描的逻辑键区间，单点等值查找统一使用 PointRange 构造 [k, k]
type KeyRange struct {
	Start KeyBound
	End   KeyBound
}

func PointRange(key ...datum.Value) KeyRange {
	bound := InclusiveBound(key...)
	return KeyRange{
		Start: bound,
		End:   bound,
	}
}

func UnboundedRange() KeyRange {
	return KeyRange{
		Start: Unbounded(),
		End:   Unbounded(),
	}
}

// ColumnSchema 描述单个逻辑列的定义与列级约束
type ColumnSchema struct {
	ID         ColumnID
	Name       string
	Type       datum.DataType
	NotNull    bool
	PrimaryKey bool
	Unique     bool
	Default    *datum.Value
}

// IndexCapabilities 向上层声明索引支持的抽象访问能力，不暴露底层数据结构类型
type IndexCapabilities struct {
	EqualityLookup bool
	RangeScan      bool
	OrderedScan    bool
	Unique         bool
}

// IndexSchema 描述挂在表上的索引元数据，统一抽象主键索引与二级索引
type IndexSchema struct {
	ID           IndexID
	TableID      TableID
	Name         string
	ColumnIDs    []ColumnID
	Primary      bool
	Capabilities IndexCapabilities
}

// TableSchema 描述表的完整逻辑元数据与关联索引集合
type TableSchema struct {
	ID      TableID
	Name    string
	Version SchemaVersion
	Columns []ColumnSchema
	Indexes []IndexSchema
}

// AlterAction 描述一次表结构变更，空动作（含具体类型的 nil 指针）返回 ErrUnsupportedOp
type AlterAction interface {
	alterAction()
}

type AddColumnAction struct {
	Column ColumnSchema
}

type DropColumnAction struct {
	ColumnName string
}

type RenameTableAction struct {
	NewName string
}

type RenameColumnAction struct {
	ColumnName string
	NewName    string
}

func (*AddColumnAction) alterAction() {
}

func (*DropColumnAction) alterAction() {
}

func (*RenameTableAction) alterAction() {
}

func (*RenameColumnAction) alterAction() {
}
