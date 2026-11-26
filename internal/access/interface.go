package access

import "github.com/lainniay/godb/internal/datum"

// Txn 表示 Access Layer 的活动事务句柄，所有元数据与数据访问均需在其边界内执行
type Txn interface {
	ID() TxnID
}

// CatalogView 向 SQL Interpreter 等上层提供当前事务可见的只读元数据视图，编译期隔离写操作
type CatalogView interface {
	GetTableByName(name string) (*TableSchema, error)
	GetTableByID(id TableID) (*TableSchema, error)
	ListTables() ([]*TableSchema, error)
}

// CatalogAccess 提供事务边界内的表与索引元数据查询及 DDL 变更原语
type CatalogAccess interface {
	GetTableByName(txn Txn, name string) (*TableSchema, error)
	GetTableByID(txn Txn, id TableID) (*TableSchema, error)
	ListTables(txn Txn) ([]*TableSchema, error)

	CreateTable(txn Txn, schema *TableSchema) (*TableSchema, error)
	DropTable(txn Txn, tableID TableID) error
	AlterTable(txn Txn, tableID TableID, action AlterAction) (*TableSchema, error)

	CreateIndex(txn Txn, index *IndexSchema) (*IndexSchema, error)
	DropIndex(txn Txn, tableID TableID, indexID IndexID) error
}

// RecordEntry 是表扫描产出的单条逻辑记录及其稳定行标识
type RecordEntry struct {
	Key RowKey
	Row datum.Row
}

// RecordIterator 为表记录扫描提供拉取式游标；普通 Scan 不保证顺序，生命周期不得超出所属 Txn
type RecordIterator interface {
	// Next 拉取下一条表记录：有效记录返回 (entry, true, nil)，遍历结束返回 (zero, false, nil)，失败或事务已关闭返回错误
	Next() (RecordEntry, bool, error)
	// Close 释放游标占用的底层资源；遍历结束或提前中止时均应调用，且需幂等
	Close() error
}

// RecordAccess 提供表记录的基础读写原语；
// 写入时由 Access Layer 自动维护关联二级索引并最终兜底 NOT NULL / PRIMARY KEY / UNIQUE 等数据不变量
type RecordAccess interface {
	Scan(txn Txn, tableID TableID) (RecordIterator, error)
	Get(txn Txn, tableID TableID, key RowKey) (datum.Row, bool, error)
	Insert(txn Txn, tableID TableID, row datum.Row) (RowKey, error)
	Update(txn Txn, tableID TableID, key RowKey, newRow datum.Row) error
	Delete(txn Txn, tableID TableID, key RowKey) error
}

// IndexEntry 是索引扫描产出的逻辑索引键与对应表记录的稳定 RowKey
type IndexEntry struct {
	IndexKey []datum.Value
	RowKey   RowKey
}

// IndexIterator 为索引扫描提供拉取式游标，生命周期不得超出所属 Txn
type IndexIterator interface {
	// Next 拉取下一条索引项：有效条目返回 (entry, true, nil)，遍历结束返回 (zero, false, nil)，失败或事务已关闭返回错误
	Next() (IndexEntry, bool, error)
	// Close 释放游标占用的底层资源；遍历结束或提前中止时均应调用，且需幂等
	Close() error
}

// IndexAccess 提供统一的索引只读访问原语（覆盖主键与二级索引的等值及范围扫描）
type IndexAccess interface {
	IndexScan(txn Txn, tableID TableID, indexID IndexID, keyRange KeyRange) (IndexIterator, error)
}

// TxnAccess 提供与 Execution Layer 协同的底层存储事务边界控制原语
type TxnAccess interface {
	Begin() (Txn, error)
	Commit(txn Txn) error
	Rollback(txn Txn) error
}

// DataAccess 是 Access Layer 向 Execution Layer 暴露的完整 Data Access Interface，与底层数据结构完全解耦
type DataAccess interface {
	CatalogAccess
	RecordAccess
	IndexAccess
	TxnAccess
}
