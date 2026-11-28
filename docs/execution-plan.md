# Execution Plan 接口规范（SQL Interpreter ↔ Execution Layer）

> **关联文档**：[README](../README.md) · [总体架构](./architecture.md) · [开发指南](./development.md) · [Data Access 规范](./data-access.md) · [需求基线](./requirements.md)

---

## 一、接口定位

**Execution Plan Interface** 位于 `SQL Interpreter` 与 `Execution Layer` 之间，承载两类契约：

1. **下行提交契约（`plan.Statement`）**：`SQL Interpreter` 输出静态、不可变、已完成语义校验的执行计划或事务控制指令，交由 `Execution Layer` 执行。
2. **只读元数据视图契约（`access.CatalogView`）**：`SQL Interpreter` 在绑定与优化阶段通过当前活动事务上下文获取事务内可见的只读元数据视图，确保“校验、优化、执行”看到一致的元数据状态。

本接口采用 **Plan Tree（声明式计划树） + 拉取式算子迭代（Pull-based Operator）** 模型：`SQL Interpreter` 产出静态 `plan.Plan`，`Execution Layer` 将静态 `plan.QueryPlan` 实例化为有状态的运行时 `execution.Operator` 树并执行。

---

## 二、核心概念与 Go 契约映射

| 概念 | Go 契约类型 | 职责说明 | 是否有运行状态 |
| :--- | :--- | :--- | :---: |
| `Statement` | `plan.Statement`（`plan/plan.go`） | `SQL Interpreter` 顶层输出单元（`Plan` 或 `TransactionControl`） | 否 |
| `Batch` | `plan.Batch`（`plan/plan.go`） | 多语句请求组织容器，**不是**原子性边界 | 否 |
| `Plan` | `plan.Plan` / `QueryPlan` / `MutationPlan` / `DDLPlan` | 静态、不可变的声明式执行计划树，可检查、可变换优化 | 否 |
| `Expr` | `plan.ScalarExpr` / `plan.AggregateExpr`（`plan/expr.go`） | 静态表达式树（逐行标量表达式与分组聚合表达式分离） | 否 |
| `OutputSchema` | `plan.OutputSchema`（`plan/schema.go`） | `QueryPlan` 输出列的强类型契约，独立于 `RowIdentity` | 否 |
| `CatalogView` | `access.CatalogView`（`access/interface.go`） | 事务内可见的只读元数据视图（`GetTableByName` / `GetTableByID` / `ListTables`） | 只读视图 |
| `TxnContext` | `execution.TxnContext`（`execution/interface.go`） | 活动事务的运行时上下文（`ID`、`State`、`CatalogView`、`AccessTxn`） | 是 |
| `Operator` | `execution.Operator`（`execution/interface.go`） | 由 `QueryPlan` 实例化出的运行时算子，提供 `Next() / Close()` 接口 | 是 |
| `Record` | `execution.Record`（`execution/interface.go`） | 算子间流动的数据单元，承载 `datum.Row` 及可选 `*execution.RowIdentity` | 是 |

---

## 三、顶层抽象结构

严格区分“在事务内部执行的计划（`plan.Plan`）”与“控制事务生命周期本身的指令（`plan.TransactionControl`）”：

### 1. `plan.QueryPlan`（可组合查询算子树，输出行流与 `OutputSchema`）

* **数据源节点**：
  * `SeqScanPlan`：顺序遍历表记录（不隐含任何存储有序性）。
  * `PointGetPlan`：根据明确的 `Stable RowKey` 直接定位单条记录。
  * `IndexScanPlan`：利用指定索引（主键或二级索引）进行等值/范围访问。
  * `ValuesPlan`：常量行流（常作为 `INSERT VALUES` 输入）。
* **变换与组合节点**：
  * `FilterPlan`：谓词过滤（`WHERE` / `HAVING`）。
  * `ProjectPlan`：列裁剪与标量表达式投影（`SELECT`）。
  * `JoinPlan`：双表连接（`JoinInner` / `JoinLeft`）。
  * `SortPlan`：排序（`ORDER BY`，阻塞算子）。
  * `AggregatePlan`：分组与聚合（`GROUP BY` + `COUNT` / `SUM` / `AVG` / `MIN` / `MAX`，阻塞算子）。
  * `LimitPlan`：结果截断与偏移（`LIMIT` / `OFFSET`）。
  * `MaterializePlan`：物化上游结果值快照（用于读写隔离，阻塞算子）。

### 2. `plan.MutationPlan`（绑定 `TableID` 与 `SchemaVersion`，可消费 `QueryPlan` 子树）

* `InsertPlan`：消费 `ValuesPlan` 或查询子树向目标表插入记录。
* `UpdatePlan`：消费携带 `RowIdentity` 的记录流并按 `Assignments` 更新目标记录。
* `DeletePlan`：消费携带 `RowIdentity` 的记录流并删除目标记录。

### 3. `plan.DDLPlan`（单节点结构变更计划）

* `CreateTablePlan`（含 `IfNotExists`）、`DropTablePlan`（含 `IfExists`，对象不存在时 `TableID` 为 `0`）、`AlterTablePlan`（携带 `access.AlterAction`）、`CreateIndexPlan`（含 `IfNotExists`）、`DropIndexPlan`（含 `IfExists`，对象不存在时 `IndexID` 为 `0`）。

### 4. `plan.TransactionControl`（会话级事务生命周期指令，不属于 `Plan`）

* `TxnBegin`、`TxnCommit`、`TxnRollback`。

---

## 四、执行流程与事务语义契约

### 1. 元数据视图一致性

SQL 的绑定、优化与执行必须在同一 `TxnContext` 下基于相容的只读 `access.CatalogView` 完成：

* 显式事务内先执行 `CREATE TABLE` 再执行 `INSERT`，解释器必须能看到本事务内尚未提交的新表元数据。
* 若绑定与执行之间发生不兼容的结构变更（`TableSchema.Version` 与 Plan 绑定的 `SchemaVersion` 不匹配），执行层必须拒绝执行并返回 `dberr.ErrSchemaConflict`。
* DDL 的校验规则取决于具体命令语义（如 `CREATE TABLE` 校验表名可用性，带 `IF EXISTS` 的 `DROP TABLE / DROP INDEX` 在对象不存在时允许零值 ID 通过）。

### 2. Statement 原子性与 Transaction 原子性

* **执行入口**：`Executor.Execute(txn, stmt)` 逐条执行，兼容自动提交语句与交互式多语句显式事务。
* **批处理语义**：`plan.Batch` 仅是请求组织方式，不是原子性边界；原子性边界始终由 `Transaction`（`TxnContext`）界定。
* **失败处理策略（Transaction Abort）**：
  * `TxnActive` 事务中任一 `Plan` 执行失败后，该事务通过 `TxnManager.Abort(txn)` 进入 `TxnAborted` 状态。
  * 处于 `TxnAborted` 状态的事务拒绝执行后续普通 `Plan` 或 `COMMIT`（返回 `dberr.ErrTxnAborted`），只允许通过 `ROLLBACK` 结束并撤销全部未提交变更。
  * 已提交（`TxnCommitted`）或已回滚（`TxnRolledBack`）的事务拒绝所有后续操作，返回 `dberr.ErrTxnClosed`。
* **自动提交生命周期**：隐式事务不得在结果算子或游标尚未消费完毕前提前提交。

---

## 五、算子、数据流与表达式契约

### 1. Plan 与 Operator 分离

* `Plan` 静态不可变，优化器通过树变换产出新 `Plan`（`Optimize(plan.Plan, access.CatalogView) (plan.Plan, error)`），不得原地修改输入计划。
* `Execution Layer` 通过 `BuildOperator(plan.QueryPlan, *execution.ExecutionContext)` 构造运行时 `Operator` 树，以 `Next / Close` 驱动执行。

### 2. `OutputSchema` 与 `RowIdentity` 分离

| 契约 | 职责 | 约束 |
| :--- | :--- | :--- |
| **`OutputSchema`** | 描述输出列的顺序、名称与数据类型 | 每个 `QueryPlan` 明确声明；父节点的 `ColumnRefExpr.ColIndex` 只能指向子节点 `OutputSchema` 中存在的列（如 `SortPlan` 必须位于丢弃排序列的 `ProjectPlan` 之前） |
| **`RowIdentity`** | 描述记录来源与可修改目标（`TableID`、`access.RowKey`） | 独立于 `OutputSchema`，不得混入输出列；`UpdatePlan` / `DeletePlan` 的输入必须无歧义地携带目标 `RowIdentity` |

### 3. 组合算子与阻塞算子约定

* **`JoinPlan`**：输出行按 `[Left 列..., Right 列...]` 拼接，`Condition` 及父节点的 `ColumnRefExpr.ColIndex` 基于拼接后的列下标；`JoinLeft` 未匹配时右侧各列填充 `NULL`。
* **`AggregatePlan`**：输出行按 `[GroupBy 表达式..., Aggregates 表达式...]` 排列；`HAVING` 表达为包裹在 `AggregatePlan` 之上的 `FilterPlan`。
* **流式 vs 阻塞**：统一的拉取式 `Next()` 接口不代表零缓存；`SeqScan`、`Filter`、`Project`、`Limit`、`Nested Loop Join` 为典型流式算子，`Sort`、`Hash Join`（构表侧）、`Aggregate`、`Materialize` 为典型阻塞算子。

### 4. 写操作的读写隔离与 `MaterializePlan`

为防止修改操作边扫边写引发 **Halloween Problem** 或自表 `INSERT ... SELECT` 死循环：

* 当 `MutationPlan` 的写入可能影响其输入子树的扫描结果时，执行计划必须提供读写隔离保障。
* 通过在扫描/查询子树外层插入 `MaterializePlan` 实现——写入前完整物化目标记录集合，并深拷贝记录值与 `RowIdentity`，不可仅保留底层可变数据的引用。

### 5. 访问路径与底层数据结构解耦

* `SeqScanPlan` 仅表达顺序遍历表记录，不假设表按主键有序存储。
* `IndexScanPlan` 统一表达基于主键索引或二级索引的等值/范围访问；优化器依据 `access.IndexCapabilities` 决定是否选用。
* `PointGetPlan` 专指按明确的 `Stable RowKey` 定位记录；按用户逻辑主键查询归入基于主键索引的单点 `IndexScanPlan`。

### 6. 表达式体系与 SQL 三值逻辑

* 区分**标量表达式（`ScalarExpr`）**与**聚合表达式（`AggregateExpr`）**：前者包含 `LiteralExpr`、`ColumnRefExpr`、`UnaryExpr`（`-`、`NOT`、`IS NULL`、`IS NOT NULL`）、`BinaryExpr`（`+` `-` `*` `/` `=` `!=` `<` `<=` `>` `>=` `AND` `OR`）；后者仅用于 `AggregatePlan`（`COUNT`、`SUM`、`AVG`、`MIN`、`MAX`，支持 `Distinct` 标记）。
* 标量布尔求值遵循 SQL **三值逻辑（`datum.TriBool`：`TriTrue` / `TriFalse` / `TriUnknown`）**：
  * 涉及 `NULL` 的普通比较（如 `NULL = 1`、`NULL = NULL`）结果为 `NULL`（`TriUnknown`）。
  * `IS NULL` / `IS NOT NULL` 始终返回确定布尔值。
  * `FilterPlan` 与 `JoinPlan` 条件仅放行求值结果为 `TriTrue` 的记录，不得将 `Value` 直接强转为 Go `bool`。

---

## 六、与 Data Access Interface 的对齐结论

1. **记录身份**：采用独立于用户主键的 `Stable RowKey`，更新与物理移动不改变行标识。
2. **索引与点查分工**：不单设 `KeyLookup` 原语，逻辑键等值查找归入单点 `IndexScan(PointRange(k))`，`PointGet` 专指按 `RowKey` 定位。
3. **元数据一致性**：通过 `TableID`、`IndexID`、`SchemaVersion` 与用户可见名称分离，在同一 `Txn` 内提供只读 `CatalogView`。
4. **索引维护与约束兜底**：由 `Access Layer` 在记录变更时自动维护关联索引并兜底 `NOT NULL` / `PRIMARY KEY` / `UNIQUE` 数据不变量。
