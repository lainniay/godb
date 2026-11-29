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

复合主键按完整键判重，成员列均为非空。成员列可另有独立的 `UNIQUE` 约束。删除主键索引后，主键约束仍然生效。删除主键成员列会移除该主键约束，保留其余列已有的非空和独立唯一约束。

*(涉及任意表达式求值的 `CHECK` 约束及跨表复杂外键约束由上层协调执行，不将表达式引擎引入 `Access Layer`。)*

---

### 契约 1：Stable RowKey（稳定行标识）

`RowKey` 由 Access Layer 分配。上层从插入结果或迭代器取得它，按原值传回。分页实现用 `paged.TreeKey` 表示 8 字节定长键。从公共 `RowKey` 转入分页树时须确认长度恰好为 8 字节。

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

分页数据库使用 4096 字节页。`catalog.Create(path)` 初始化 Page 0、表目录根和系统 Schema 树，并提交空库。`catalog.Open(path)` 核对 Arena 文件头中的页大小，再读取 Page 0 和两个根。库内的 BTree 共用这个 Arena。

### 全局元数据与表目录

Page 0 的前 8 字节为 `GDBMETA1`，随后依次存放四个大端 uint64：下一可用 TableID、下一可用 IndexID、TableDirectory 的 L1 根页号、系统 Schema 树根页号。两个 ID 计数器从 1 起，签发最后一个可用 ID 后写 0 表示耗尽。回滚撤销本批次的签发，删除已提交对象不会回退计数器。

TableDirectory 使用 TableID 的高 9 位选择 L1 槽，低 9 位选择 L2 槽。每页有 512 个 8 字节槽，空槽全零，有效槽最高位为 1，其余位存页号。TableID 有效范围为 1 到 262143。某组首次建表时分配 L2，最后一项删除时回收 L2。`Database.TableTree` 通过两次目录寻址打开表记录树。

系统 Schema 树以 TableID 的 8 字节大端编码为键。值依次保存完整 TableSchema、已签发的最大 ColumnID（4 字节）、已签发的最大 RowID（8 字节），以及与 Schema 中索引列表逐项对应的根页号（每项 8 字节）。列、行计数器初始均为 0，删除对象后继续单调签发。元数据与普通记录共享 BTree 的单条记录上限（4074 字节）。

`Database` 提供当前批次的 `CatalogView`。按 ID 查 Schema 使用系统树点查，按名查询和 `ListTables` 使用系统树扫描。建表分配记录树及索引根，删表回收这些树。加删列按原行键重编码已有记录，重命名修改元数据。`AllocateRowKey` 将签发结果写回对应的表元数据。创建索引时先扫描并校验现有记录，再建立索引树与发布索引元数据。

调用方通过 `Database.Commit` 将元数据、目录项、计数器、树页及空间回收一起提交。写操作失败后须调用 `Rollback` 撤销整个未提交批次；提交结果未知时按 Arena 的约定重新开库。

### 表记录树


分页 B+ Tree 在插入或更新时对单行超出页容量返回错误，在读盘时对损坏的节点返回错误。键宽由 `TreeKey` 保证。交给编码器的内存节点应已能装入一页，超过容量会触发 `panic`。

节点页中的页号使用完整的 64 位无符号整数。叶页的 `page[1]` 最低位（`leafFlagHasNext`）置位时，后继页号可以为 0；该位清零时，后继页号字段必须为 0。叶页其余标志位和内部页的所有标志位必须为 0。

表记录树按已签发的 RowKey 遍历。`Scan(lower, upper)` 返回按键递增的半开区间 `[lower, upper)`，任一端为 `nil` 表示该端无界。`Scan(nil, nil)` 遍历全表。遍历期间应保持事务有效，避免修改这棵树。

`Update` 原地替换同一 RowKey 对应的逻辑记录。行增长或缩短可以触发分裂、借位或合并，缺失的键返回 `ErrRowNotFound`。合并后释放被移出的页，根收缩时保留固定根页号并释放被提升的子页。页回收、树结构变化和行更新随同一个 Arena 批次提交或回滚。

`BTree.Drop()` 沿内部节点的子页引用递归回收整棵表记录树，最后释放根页。`DropTable` 应将树页回收与表目录变更放在同一 Arena 批次中。若销毁中途失败，调用方须回滚该批次，以恢复已提交的页及其内容。

### 分页树中的行与 Schema 编码

`codec.EncodeRow(schema, row)` 的结果可直接传给 `btree.BTree.Add` 或 `btree.BTree.Update`。`Find` 或 `Scan` 读回的字节由 `codec.DecodeRow(schema, data)` 还原。读写双方须使用相同的列布局，列的顺序和类型由传入的 Schema 决定。单条编码结果能否装入叶页，由 BTree 写入入口检查。

行首为 `⌈列数 / 8⌉` 字节的 NULL 位图。第 `i` 列占字节 `i / 8` 的位 `i % 8`，置位表示 NULL，末字节未使用的高位为零。位图之后按列顺序紧接各非 NULL 值。INT 使用 8 字节二进制补码，FLOAT 使用 8 字节 IEEE 754 位模式，BOOL 使用单字节 0 或 1，TEXT 使用 4 字节无符号长度加原始字符串字节。所有多字节数值采用大端序。

`EncodeTableSchema`、`EncodeColumnSchema`、`EncodeIndexSchema` 及对应的 `Decode` 函数支持独立元数据记录。表记录内嵌的列和索引沿用各自的独立格式。名称与 TEXT 使用相同的长度前缀，集合计数均为 4 字节。

| 元数据 | 字段顺序 |
| --- | --- |
| TableSchema | 表 ID（8 字节）、版本（8 字节）、表名、列数及各列、索引数及各索引 |
| ColumnSchema | 列 ID（4 字节）、列名、类型（1 字节）、标志（1 字节）、可选默认值 |
| IndexSchema | 索引 ID（8 字节）、表 ID（8 字节）、索引名、标志（1 字节）、列 ID 数及按索引键顺序排列的各列 ID（每项 4 字节） |

列标志的位 0 至 3 依次表示 NotNull、PrimaryKey、Unique、存在默认值。有默认值时紧接类型字节，0 表示显式 `DEFAULT NULL`，其余类型须与列类型一致，并附相应标量载荷。索引标志的位 0 至 4 依次表示 Primary、EqualityLookup、RangeScan、OrderedScan、Unique。保留标志位均为零。

### 分页 Store 与索引树

`paged.CreateStore` 和 `paged.OpenStore` 提供 `access.DataAccess`。`Begin` 捕获数据库最近已持久化的快照，多笔只读事务可并发读取。表目录、记录和索引都使用事务捕获时的版本，之后的提交只对新事务可见。相同已提交 LSN 的读者共享已验证的页 0 根引用和只读系统树根节点，各自持有快照页句柄。首次打开新的 LSN 时重新校验，校验失败立即释放该次快照。每个事务按需缓存表定义、记录根和索引列投影；升级写事务时切换到写视图，DDL 使相关表的缓存失效。

第一次写入时，若快照 LSN 等于最新已入队的写入 LSN 且没有活动写事务，当前事务可升级为唯一写事务，后续读操作可以看到自己的未提交变更。已有写事务或快照过期时，升级返回 `ErrTxnConflict`，原快照仍可读取。升级前创建的游标继续读取原快照。

记录、索引、元数据与 ID 计数器在同一 Arena 批次提交或回滚。只读事务结束时释放其快照。记录与索引迭代器在所属事务结束时释放读状态。

索引叶页和内部页的类型码分别为 3 和 4。每个索引键以 2 字节大端长度开头，键本身最多 1000 字节（含 8 字节 RowKey）。叶页仅保存键，内部页保存最左子页号，随后按顺序保存各分隔键与其右子页号。

索引键按列编码后拼接 8 字节 RowKey，用于区分同一逻辑键下的多行。编码按字节比较保持列值顺序，浮点的正负零共用编码，NaN 统一排序在正无穷之后，NULL 排在非 NULL 之后。有界扫描排除含 NULL 的条目，无界扫描包含所有条目。唯一索引允许含 NULL 的逻辑键重复。

### 提交流水线与 `Store.Batch`

写事务的 `Commit` 在入队后结束事务并释放写入位置，随后等待 WAL 持久化结果。有变更的事务各自形成提交帧，多帧可共用一次 WAL 同步。只读事务继续使用各自的持久化快照。入队前的确定失败保留交互式写事务，允许重试或回滚。若提交结果未知，Store 关闭并返回 `ErrCommitUncertain`。正常关闭时，已入队的提交由 Arena 排空。

`paged.Store.Batch(fn)` 串行运行写事务回调。回调读取当前写入视图，其中包含先前已入队的变更。回调成功返回后，`Batch` 将仍处于活动状态的事务入队，后续回调此时即可开始。回调报错或出现 panic 时，只回滚该事务尚未入队的变更，panic 继续传播。若已有通过 `Begin` 升级的活动写事务，`Batch` 返回 `ErrTxnConflict`。同一个 Store 上的 `Batch` 应从回调之外调用。
