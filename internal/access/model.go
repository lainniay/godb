package access

import (
	"bytes"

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

// KeyBound 表示索引逻辑键区间的单侧边界，基于逻辑数据类型比较而非字节序
type KeyBound struct {
	Key       []datum.Value
	Inclusive bool
	Unbounded bool
}

// KeyRange 表示索引扫描的逻辑键区间，单点等值查找统一使用 PointRange 构造 [k, k]
type KeyRange struct {
	Start KeyBound
	End   KeyBound
}

func PointRange(key ...datum.Value) KeyRange {
	cp := make([]datum.Value, len(key))
	copy(cp, key)
	return KeyRange{
		Start: KeyBound{
			Key:       cp,
			Inclusive: true,
		},
		End: KeyBound{
			Key:       cp,
			Inclusive: true,
		},
	}
}

func UnboundedRange() KeyRange {
	return KeyRange{
		Start: KeyBound{
			Unbounded: true,
		},
		End: KeyBound{
			Unbounded: true,
		},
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

// AlterKind 标识 ALTER TABLE 的变更类型
type AlterKind uint8

const (
	AlterAddColumn AlterKind = iota + 1
	AlterDropColumn
	AlterRenameTable
	AlterRenameColumn
)

// AlterAction 描述单次表结构变更操作
type AlterAction struct {
	Kind       AlterKind
	Column     *ColumnSchema
	ColumnName string
	NewName    string
}
