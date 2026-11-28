# Data Access 接口规范（Execution Layer → Access Layer）

> **关联文档**：[README](../README.md) · [总体架构](./architecture.md) · [开发指南](./development.md) · [Execution Plan 规范](./execution-plan.md) · [需求基线](./requirements.md)

---

## 一、接口定位

**Data Access Interface** 是一套面向关系数据的事务性访问接口，位于 `Execution Layer` 与 `Access Layer` 之间：

* **向上提供**：面向表、记录、索引与元数据的最小完备逻辑访问原语。
* **向下隐藏**：完全屏蔽底层数据结构（B+ Tree、LSM Tree、Heap File、内存引擎等），确保底层实现可自由替换或组合，而上层无需改动。
* **职责边界**：`Access Layer` 不理解 SQL、不执行表达式求值、不承担 `Filter` / `Project` / `Join` / `Sort` / `Aggregate` 等关系运算。

---

## 二、核心抽象对象（`internal/access/model.go`）

| 概念 | Go 类型 | 语义说明 |
| :--- | :--- | :--- |
| **表身份与版本** | `TableID` / `TableSchema` / `SchemaVersion` | 将表的稳定身份、结构版本与用户可见名称（`Name`）解耦 |
| **索引身份与能力** | `IndexID` / `IndexSchema` / `IndexCapabilities` | 将索引的稳定身份、名称与抽象访问能力解耦 |
| **列与结构变更** | `ColumnID` / `ColumnSchema` / `AlterAction` | 描述列定义（类型、`NotNull`、`PrimaryKey`、`Unique`、`Default`）与 `ALTER TABLE` 变更动作 |
| **稳定行标识** | `RowKey`（`[]byte`） | 表内记录的不透明稳定标识，提供 `Equal` 与 `Clone` |
| **逻辑行** | `datum.Row`（`[]datum.Value`） | 符合表 Schema 列顺序的逻辑列值序列 |
| **逻辑键区间** | `KeyRange` / `KeyBound` | 基于逻辑键比较语义的查询区间，提供 `PointRange(...)` 与 `UnboundedRange()` |
| **拉取式游标** | `RecordIterator` / `IndexIterator` | 统一拉取式游标（`Next / Close`），用于流式遍历表记录或索引条目 |
| **事务句柄** | `Txn` / `TxnID` | 活动事务句柄；所有元数据与数据读写均在 `Txn` 边界内执行 |

---

## 三、最小完备原语与 Go 接口映射（`internal/access/interface.go`）

`access.DataAccess` 由 `CatalogAccess`、`RecordAccess`、`IndexAccess`、`TxnAccess` 四个子接口组合而成，共 **16 项逻辑原语（17 个 Go 方法**，其中 `GetTable` 拆分为按名与按 ID 两个方法）：

### 1. CatalogAccess（元数据访问）

| Go 方法签名 | 语义说明 |
| :--- | :--- |
| `GetTableByName(txn Txn, name string) (*TableSchema, error)` | 按表名查询元数据（`SQL Interpreter` 绑定阶段使用） |
| `GetTableByID(txn Txn, id TableID) (*TableSchema, error)` | 按稳定 `TableID` 查询元数据（`Execution Layer` 运行与复核阶段使用） |
| `ListTables(txn Txn) ([]*TableSchema, error)` | 列举当前事务可见的全部表元数据 |
| `CreateTable(txn Txn, schema *TableSchema) (*TableSchema, error)` | 创建表元数据及底层逻辑容器，返回分配好 `TableID`、`ColumnID`、`Version` 的完整 Schema |
| `DropTable(txn Txn, tableID TableID) error` | 删除表及其关联索引与全部记录 |
| `AlterTable(txn Txn, tableID TableID, action AlterAction) (*TableSchema, error)` | 变更表结构定义并递增 `SchemaVersion` |
| `CreateIndex(txn Txn, index *IndexSchema) (*IndexSchema, error)` | 在指定表上创建索引并建立初始索引条目 |
| `DropIndex(txn Txn, tableID TableID, indexID IndexID) error` | 删除指定索引 |

> **只读子集 `access.CatalogView`**：通过 `TxnContext.CatalogView()` 向 `SQL Interpreter` 仅暴露 `GetTableByName`、`GetTableByID`、`ListTables` 三个只读方法，从编译期隔离写入原语。

### 2. RecordAccess（表记录访问）

| Go 方法签名 | 语义说明 |
| :--- | :--- |
| `Scan(txn Txn, tableID TableID) (RecordIterator, error)` | 顺序遍历表内记录，逐条产出 `RecordEntry{Key, Row}` |
| `Get(txn Txn, tableID TableID, key RowKey) (datum.Row, bool, error)` | 按 `RowKey` 精确读取一条记录 |
| `Insert(txn Txn, tableID TableID, row datum.Row) (RowKey, error)` | 插入新记录并返回分配的 `RowKey` |
| `Update(txn Txn, tableID TableID, key RowKey, newRow datum.Row) error` | 按 `RowKey` 更新记录内容（不改变 `RowKey`） |
| `Delete(txn Txn, tableID TableID, key RowKey) error` | 按 `RowKey` 删除记录 |

### 3. IndexAccess（索引访问）

| Go 方法签名 | 语义说明 |
| :--- | :--- |
| `IndexScan(txn Txn, tableID TableID, indexID IndexID, keyRange KeyRange) (IndexIterator, error)` | 利用指定索引（主键与二级索引统一抽象）执行等值或范围访问，逐条产出 `IndexEntry{IndexKey, RowKey}` |

> 不单设 `KeyLookup` 原语；按逻辑键精确查找统一等价于单点区间扫描 `IndexScan(..., PointRange(key...))`。

### 4. TxnAccess（事务控制协作）

| Go 方法签名 | 语义说明 |
| :--- | :--- |
| `Begin() (Txn, error)` | 开启底层存储事务上下文 |
| `Commit(txn Txn) error` | 提交事务内全部数据与元数据变更 |
| `Rollback(txn Txn) error` | 撤销事务内全部未提交变更并释放相关资源 |

---

## 四、关键边界决策与语义契约

### 决策 A：二级索引由 Access Layer 自动维护

* 上层调用 `Insert` / `Update` / `Delete` 即代表一次完整的逻辑记录变更，`Access Layer` 必须在同一事务边界内同步维护所有受影响的关联索引条目。
* 内部可以存在私有索引写入方法，但**不作为公共原语暴露**，避免上层感知表与索引之间的维护耦合。

### 决策 B：数据不变量由 Access Layer 最终兜底

`SQL Interpreter` 负责前置校验，`Access Layer` 负责最终的数据不变量保障：

| 检查与保障内容 | SQL Interpreter | Access Layer | 对应错误（`internal/dberr`） |
| :--- | :---: | :---: | :--- |
| SQL 语法、表达式类型推导、列绑定 | 负责 | 不负责 | `ErrTableNotFound` / `ErrColumnNotFound` / `ErrTypeMismatch` 等 |
| `Row` 与 `Schema` 结构匹配、字段类型合法性 | 提前检查 | **最终保障** | `ErrSchemaMismatch` / `ErrTypeMismatch` |
| `NOT NULL` 约束 | 可提前检查 | **必须保障** | `ErrNotNullViolation` |
| `PRIMARY KEY` / `UNIQUE` 唯一性约束 | 检查定义 | **必须保障** | `ErrDuplicateKey` |
| 表记录与关联索引的一致性 | 不负责 | **必须保障** | 事务内原子回滚保障 |

*(涉及任意表达式求值的 `CHECK` 约束及跨表复杂外键约束由上层协调执行，不将表达式引擎引入 `Access Layer`。)*

---

### 契约 1：Stable RowKey（稳定行标识）

1. **表内唯一**：`RowKey` 在所属表内唯一标识一条记录。
2. **独立于用户主键**：与用户定义的 `PRIMARY KEY` 解耦（用户主键作为表上的唯一索引维护）。
3. **更新不变**：修改记录内容（含修改主键值）不改变 `RowKey`。
4. **物理迁移无关**：页面分裂、记录移动或 Compaction 不破坏 `RowKey` 有效性。
5. **失效不误指**：已删除或已失效的 `RowKey` 不得定位到新记录（写/删返回 `dberr.ErrRowNotFound`，`Get` 返回 `(nil, false, nil)`）。

### 契约 2：Iterator 生命周期与可见性

| 属性 | 规范语义 |
| :--- | :--- |
| 数据顺序 | 普通 `Scan` 不保证逻辑顺序；有序遍历由支持 `OrderedScan` 的 `IndexScan` 提供 |
| 隔离可见性 | 严格遵循所属 `Txn` 的事务隔离语义，支持 Read-Your-Own-Writes |
| 生命周期 | 不得超出所属 `Txn`，事务结束前必须释放 |
| 结束与错误区分 | `Next()` 区分有效条目 `(entry, true, nil)`、正常结束 `(zero, false, nil)` 与异常 `(zero, false, err)` |
| 资源释放 | 调用方必须调用 `Close()` 释放游标与缓存资源，且 `Close()` 幂等 |
| 扫描期间修改 | 不默认保证扫描期间修改同一表/索引后游标有效（与 `MaterializePlan` 读写隔离配合） |

### 契约 3：`IndexCapabilities` 与逻辑 `KeyRange`

索引元数据不暴露底层数据结构类型，而是通过 `access.IndexCapabilities` 声明抽象访问能力：

* `EqualityLookup`：是否支持精确等值查找（如 `PointRange(k...)`）。
* `RangeScan`：是否支持逻辑区间范围扫描。
* `OrderedScan`：是否保证按索引键逻辑顺序输出。
* `Unique`：是否强制唯一性约束。

`KeyRange` 基于**逻辑键及其数据类型比较语义**定义（妥善处理负数、浮点数、复合键与 `NULL`），不依赖底层序列化字节序。`KeyBound` 的零值表示无界。`InclusiveBound` 和 `ExclusiveBound` 保存传入键的副本，`Key()` 返回副本。有界端点至少需要一个键值。

### 契约 4：跨层事务协同边界

`Execution Layer`、`Access Layer`、`Physical Layer` 协同服务于同一个逻辑事务：

* `Access Layer` 不允许在未经上层授权的情况下独立提交用户数据修改。
* 任何写入原语中途失败后，必须保证 `Execution Layer` 能够安全终止并回滚所属事务。
* `Commit` 失败需区分“确定未提交”与“提交结果未知（返回 `dberr.ErrCommitUncertain`）”，不得一律假定可通过 `Rollback` 恢复。

### 契约 5：元数据身份与名称分离

* 删除表后重建同名表必须分配新 `TableID`；修改表结构必须递增 `SchemaVersion`。
* `SQL Interpreter` 按 `TableName` / `IndexName` 查找元数据；绑定后的 `Plan` 与运行时访问均引用稳定的 `TableID` / `IndexID` 并受 `SchemaVersion` 约束。

---

## 五、与 Execution Plan 的完备性对齐

| Execution Plan 节点（[execution-plan.md](./execution-plan.md)） | 依赖的 Data Access 原语 |
| :--- | :--- |
| `SeqScanPlan` | `Scan(txn, tableID)` |
| `PointGetPlan` | `Get(txn, tableID, rowKey)` |
| `IndexScanPlan`（主键/二级索引等值或范围查找） | `IndexScan(txn, tableID, indexID, keyRange)` + 按需 `Get` 回表 |
| `InsertPlan` / `UpdatePlan` / `DeletePlan` | `Insert` / `Update` / `Delete`（内部同步维护索引与约束） |
| `CreateTablePlan` / `DropTablePlan` / `AlterTablePlan` / `CreateIndexPlan` / `DropIndexPlan` | 对应 `CatalogAccess` DDL 原语 |
| `FilterPlan` / `ProjectPlan` / `JoinPlan` / `SortPlan` / `AggregatePlan` / `LimitPlan` / `MaterializePlan` / `ValuesPlan` | **零新增底层原语**，全在 `Execution Layer` 组合完成 |

---

## 六、与 Physical Layer 的协作边界

`Access Layer` 向下通过 `Atomic Storage Interface` 依赖 `Physical Layer` 提供以下底层保障：

1. 多步物理修改（如索引节点分裂、表记录与关联索引同步写入）的原子提交边界。
2. 物理空间分配、回收与持久化存储管理。
3. 事务撤销与崩溃恢复的底层日志/状态支撑。
