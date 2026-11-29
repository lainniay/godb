# GoDB 内部设计与开发指南

> **关联文档**：[README](../README.md) · [总体架构](./architecture.md) · [Execution Plan 规范](./execution-plan.md) · [Data Access 规范](./data-access.md) · [需求基线](./requirements.md) · [编码规范](../AGENTS.md)
>
> **并发说明**：暂时不需要考虑并发控制，按单会话串行事务语义实现即可（并发控制放在 `Execution Layer` 还是 `Access Layer` 尚未最终确定）。

---

## 一、跨层协作与调用流转

各层之间只依赖导出的 `interface` 与契约数据模型。单条 SQL 在跨层链路中的标准调用流程如下：

```go
// 1. Execution Layer 开启逻辑事务，暴露当前事务可见的只读 CatalogView
txn, err := txnMgr.Begin()

// 2. SQL Interpreter 基于只读 CatalogView 编译 SQL，产出静态 plan.Statement
stmt, err := interp.Compile(sql, txn.CatalogView())

// 3. Execution Layer 在同一 TxnContext 中执行 Statement
res, err := exec.Execute(txn, stmt)

// 4. 提交或回滚（事务内 Plan 失败后进入 TxnAborted，只能 Rollback）
err = txnMgr.Commit(txn) // 或 txnMgr.Rollback(txn)
```

> **职责边界**：`cmd/godb/main.go` 负责装配依赖。`cmd/godb` 的输入驱动识别续行和脚本语句边界，并逐条编译、优化和执行。SQL 语法解析和语义绑定由 `SQL Interpreter` 负责。

---

## 二、并行开发与 MVP 测试底座

仓库内置了两个阶段性原型/桩包，供各层并行开发时独立测试与对照联调：

### 1. `internal/access/mvp`（内存存储原型）

* **构造入口**：`accessmvp.NewStore()`，完整实现 `access.DataAccess` 的全部原语。
* **提供能力**：
  * 基于状态深拷贝的事务控制（`Begin` / `Commit` / `Rollback`）与事务内 Read-Your-Own-Writes 可见性；
  * 表与索引 DDL：`CreateTable`（自动为主键和唯一列建立内存有序索引）、`DropTable`、`AlterTable`（加列、删列、改表名、改列名，同名重建分配新 `TableID`，结构变更递增 `SchemaVersion`，删列同步清理关联索引）、`CreateIndex`、`DropIndex`；
  * 记录与索引访问：`Scan` / `Get` / `Insert` / `Update` / `Delete` / `IndexScan`（支持 `PointRange`、开闭/无界 `KeyRange`、`OrderedScan`、`NULL` 过滤与唯一索引约束），并在写入时自动同步维护全部关联索引及兜底 `NOT NULL` / `PRIMARY KEY` / `UNIQUE` 约束。
* **注意事项**：
  * 仅支持单活动事务（前一个事务未 `Commit` / `Rollback` 时再次 `Begin` 返回 `dberr.ErrTxnConflict`）；
  * 数据仅驻留内存，不持久化。

### 2. `internal/interpreter/mvp`（基准 SQL 示例桩）

* **构造入口**：`interpmvp.NewInterpreter()`（实现 `interpreter.Interpreter`）与 `interpmvp.NewOptimizer()`（恒等 `interpreter.Optimizer`）。
* **已提供能力**：
  * 内置覆盖 DDL、DML、查询、三值逻辑、排序分页、连接、分组聚合、索引与事务控制的基准 SQL 常量及对应的 `plan.Statement` 构造样例（位于 `examples_ddl.go`、`examples_dml.go`、`examples_query.go`）；
  * 支持规范化 SQL 查表匹配（自动剥离 `--` 与 `/* */` 注释、忽略多余空白与尾部分号），并支持通过 `Register(sql, builder)` 追加自定义测试 SQL。
* **注意事项**：
  * 仅做固定 SQL 映射，不具备通用 SQL 解析能力，未注册的 SQL 返回 `dberr.ErrUnsupportedOp`。

### 3. 并行测试组合方式

* **`Execution Layer` 开发者**：无需等待真实 `SQL Interpreter` 或持久化存储完成，可直接使用 `internal/access/mvp` 与 `internal/interpreter/mvp` 组合驱动端到端测试（`exectest` 默认已集成这两者）。
* **`SQL Interpreter` 开发者**：可直接对照 `internal/interpreter/mvp/` 核对目标计划树构造细节，并通过 `interptest`（内部基于 `internal/access/mvp` 构建只读 `CatalogView`）验证编译结果。
* **依赖红线**：两个 `mvp` 包**仅允许**在 `cmd/godb` 和测试代码（`*_test.go`、`exectest`、`interptest`）中引入，正式业务实现包禁止 import。

---

## 三、`SQL Interpreter` 开发约束

### 1. 目标接口与依赖边界

* **核心接口**：`internal/interpreter/interface.go` 中的 `interpreter.Interpreter`（必需）与 `interpreter.Optimizer`（可选，纯树变换，不得原地修改输入 `Plan`）。
* **参考样例**：`internal/interpreter/mvp/` 提供了各基准 SQL 对应的目标计划树构造方式，可用于核对字段绑定细节。
* **允许依赖**：`internal/execution/plan`、`internal/access`、`internal/datum`、`internal/dberr`。
* **禁止依赖**：运行时 `internal/execution`、`internal/access/mvp`、`internal/physical`；不得调用任何数据或元数据写入原语。

### 2. 语义绑定与计划构造约定

| 类别 | 约定内容 |
| :--- | :--- |
| **词法与注释** | 支持行注释 `-- ...`、块注释 `/* ... */`（字符串字面量内不误剥离）及可选尾部 `;` |
| **事务控制** | `BEGIN` / `COMMIT` / `ROLLBACK` 产出 `*plan.TransactionControl`，由 `Action` 指定事务指令，编译时允许 `catalog` 为 `nil` |
| **表与列绑定** | 通过只读 `access.CatalogView` 将表名解析为稳定的 `TableID` 与 `SchemaVersion`，将列引用绑定为准确的输入列下标 `ColumnRefExpr.ColIndex`；非 `IF EXISTS` 且对象不存在时返回 `dberr.ErrTableNotFound` / `dberr.ErrColumnNotFound` |
| **DDL 与 `IF EXISTS`** | `CreateTablePlan` 完整填充 `access.TableSchema`（含 `PrimaryKey`、`NotNull`、`Unique`、`Default`）；`DROP TABLE IF EXISTS` 表不存在时返回 `TableID: 0`；`DROP INDEX IF EXISTS` 表或索引不存在时返回 `IndexID: 0` |
| **`INSERT` 部分列补齐** | `INSERT INTO t (c1, c2) VALUES (...)` 按目标表完整列顺序补齐缺省值或 `datum.NullValue()`，使 `ValuesPlan` 行宽等于表列数 |
| **读写隔离保护** | `UpdatePlan`、`DeletePlan` 以及写入自表的 `INSERT ... SELECT`，必须在扫描/查询子树外层显式包裹 `plan.MaterializePlan` |
| **`ORDER BY` 与 `LIMIT`** | 排序列必须在 `SortPlan` 输入中可见；当 `SELECT` 裁剪排序列时，树结构顺序为 `LimitPlan -> ProjectPlan -> SortPlan -> ...` |
| **`JOIN` 列下标** | `JoinPlan` 输出为左表列拼接右表列；`JoinPlan.Condition` 及上层节点的 `ColumnRefExpr.ColIndex` 中左表为 `0..len(L)-1`、右表为 `len(L)..len(L)+len(R)-1`；支持表别名与列别名 |
| **`GROUP BY` 与 `HAVING`** | `AggregatePlan` 输出列顺序为 `GroupBy` 列在前、`Aggregates` 列在后；`COUNT(*)` 表达为 `AggregateExpr{Func: plan.AggCount, Arg: nil, Type: datum.TypeInt}`；`HAVING` 为包裹在 `AggregatePlan` 之上的 `FilterPlan` |
| **索引扫描选路** | 当 `CatalogView` 中存在满足 `IndexCapabilities` 的索引时，可生成 `IndexScanPlan`（携带逻辑 `access.KeyRange`），或回退为 `FilterPlan -> SeqScanPlan` |

### 3. 测试接入

在实现包的测试中调用契约测试套件：

```go
interptest.RunSuite(t, yourInterpreter)
```

需要调试查看计划树结构时可调用 `interptest.PrintSuiteTrees(t, yourInterpreter)`，并运行：

```bash
go test -v ./internal/interpreter/...
```

---

## 四、`Execution Layer` 开发约束

### 1. 目标接口与依赖边界

* **核心接口**：`internal/execution/interface.go` 中的 `TxnManager`、`TxnContext`、`Executor`、`Operator`。
* **入口文件**：
  * `internal/execution/txn_manager.go`：未导出实现 `txnManager` 与导出构造器 `NewTxnManager(store access.DataAccess) TxnManager`。
  * `internal/execution/executor.go`：未导出实现 `executor` 与导出构造器 `NewExecutor(store access.DataAccess, txnMgr TxnManager) Executor`。
  * 算子与表达式求值按领域拆分到独立文件（如 `eval.go`、`operator.go`、`ddl.go`、`mutation.go` 等），保持具体结构体未导出。
* **契约测试入口**：`internal/execution/executor_test.go` 与 `internal/execution/exectest/` 保持原样，不放宽断言。
* **允许依赖**：`internal/execution/plan`、`internal/access`、`internal/datum`、`internal/dberr`。
* **禁止依赖**：`internal/interpreter`、`internal/access/mvp`、`internal/physical`；不得解析 SQL 文本，也不得假设底层存储数据结构。

### 2. 事务状态机与 `Transaction Abort`

`TxnContext` 在 `TxnActive`、`TxnAborted`、`TxnCommitted`、`TxnRolledBack` 四种状态下的行为约束：

| 事务状态 | `CatalogView()` 访问 | `Executor.Execute(Plan)` | `Commit(txn)` | `Rollback(txn)` | `Abort(txn)` |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `TxnActive` | 代理当前 `AccessTxn()` 实时只读查询 | 正常执行；失败时调用 `Abort(txn)` 并返回原始错误 | 提交底层事务并置 `TxnCommitted` | 回滚底层事务并置 `TxnRolledBack` | 置为 `TxnAborted` |
| `TxnAborted` | 返回 `dberr.ErrTxnAborted` | 拒绝并返回 `dberr.ErrTxnAborted` | 拒绝并返回 `dberr.ErrTxnAborted` | 回滚底层事务并置 `TxnRolledBack` | 保持 `TxnAborted` |
| `TxnCommitted` / `TxnRolledBack` | 返回 `dberr.ErrTxnClosed` | 拒绝并返回 `dberr.ErrTxnClosed` | 返回 `dberr.ErrTxnClosed` | 返回 `dberr.ErrTxnClosed` | 无操作 |

* `TxnContext.CatalogView()` 在 `TxnActive` 期间必须反映本事务内尚未提交的 DDL 变更（Read-Your-Own-Writes）。
* `Executor.Execute(txn, stmt)` 需支持 `*plan.TransactionControl`：收到 `TxnRollback`（即使处于 `TxnAborted`）时调用 `txnMgr.Rollback(txn)`；收到 `TxnCommit` 时调用 `txnMgr.Commit(txn)`。
* `Compile` 识别事务控制语句时无需查询 `CatalogView`，使会话可以在目录访问受限的 `TxnAborted` 状态下识别 `ROLLBACK`。会话在 `BEGIN` 时保留用于编译的事务，后续语句使用该事务的目录视图。执行 Plan 失败时由 `Executor` 触发 Abort，单独的编译或优化失败保留显式事务状态。

### 3. 算子、求值与数据流语义

1. **计划与算子分离**：每次执行静态 `QueryPlan` 必须通过 `BuildOperator` 实例化为全新 `Operator` 树。`Next()` 区分有效记录 `(rec, true, nil)`、流结束 `(Record{}, false, nil)` 与错误 `(Record{}, false, err)`；`Close()` 必须级联释放所有子算子与底层游标且幂等。
2. **Schema 版本与 DDL 幂等标志**：访问表记录或执行变更前校验目标表 `TableSchema.Version` 与计划绑定版本，不一致时返回 `dberr.ErrSchemaConflict`。`IfNotExists` 命中已存在错误或 `IfExists` 命中零值 ID / 不存在错误时视作成功空操作。
3. **独立 `RowIdentity` 与 `MaterializePlan` 快照**：表扫描在 `Record.Identity` 中携带 `TableID` 与 `RowKey.Clone()`，绝不混入 `OutputSchema`；`MaterializePlan` 一次性物化上游并深拷贝 `Row.Clone()` 与 `Identity.Clone()` 后关闭上游游标，确保 Halloween Problem 与自表 `INSERT ... SELECT` 安全。
4. **标量求值与 SQL 三值逻辑**：
   * 算术与一元 `-` 遇 `NULL` 返回 `NULL`；普通比较遇 `NULL`（含 `NULL = NULL`）返回 `NULL`（即 `TriUnknown`）；`IS NULL` / `IS NOT NULL` 始终返回确定布尔值。
   * `AND` / `OR` / `NOT` 严格遵循三值真值表；`FilterPlan` 与 `JoinPlan` 条件通过 `Value.AsTriBool()` 仅放行 `datum.TriTrue`。
5. **算子边界语义**：
   * `SortPlan`：按 `OrderBy` 列表依次比较，`ASC` 与 `DESC` 下 `NULL` 均排在非空值末尾。
   * `LimitPlan`：跳过前 `Offset` 条后最多输出 `Limit` 条。
   * `JoinPlan`：支持 `JoinInner` 与 `JoinLeft`（左行无匹配时右侧以 `datum.NullValue()` 填充），结果 `Identity` 置 `nil`。
   * `AggregatePlan`：`GROUP BY` 中 `NULL` 视作相等自成一组；`COUNT(*)` 计入全部行，`COUNT(expr)` / `SUM` / `AVG` / `MIN` / `MAX` 忽略 `NULL`；输出行严格按 `[GroupBy 值..., Aggregates 值...]` 排列。
   * `ExecResult.RowsAffected`：`InsertPlan` / `UpdatePlan` / `DeletePlan` 返回实际影响行数，查询、DDL 与事务控制返回 `0`。

### 4. 测试验证

`internal/execution/executor_test.go` 通过 `exectest.RunSuite`（底层自动组合 `internal/access/mvp` 与 `internal/interpreter/mvp`）覆盖事务生命周期、DDL、CRUD 与表达式、三值逻辑、物化读写隔离、Abort/Rollback、排序分页、连接、分组聚合与索引端到端共 11 项测试；如需补充自定义执行用例，也可在测试代码中直接组合 `accessmvp.NewStore()` 与 `interpmvp.NewInterpreter()`（或手工构造 `plan.Statement`）：

```bash
go test -v ./internal/execution
```

---

## 五、统一错误契约（`internal/dberr`）

跨层错误统一使用 `internal/dberr/errors.go` 中的哨兵错误，并通过 `errors.Is` 判断：

| 分类 | 哨兵错误 | 典型场景 |
| :--- | :--- | :--- |
| **元数据对象** | `ErrTableNotFound`、`ErrTableAlreadyExists`、`ErrColumnNotFound`、`ErrColumnAlreadyExist`、`ErrIndexNotFound`、`ErrIndexAlreadyExists` | DDL 名称冲突、绑定阶段找不到表/列/索引 |
| **行与数据不变量** | `ErrRowNotFound`、`ErrDuplicateKey`、`ErrNotNullViolation` | 失效 `RowKey`、违反 `PRIMARY KEY` / `UNIQUE` 或 `NOT NULL` |
| **类型与模式** | `ErrTypeMismatch`、`ErrSchemaMismatch`、`ErrSchemaConflict` | 表达式类型非法、写入行与 Schema 不匹配、计划 `SchemaVersion` 过期 |
| **能力与操作** | `ErrUnsupportedOp` | 不支持的索引能力或操作类型 |
| **物理页生命周期** | `ErrArenaClosed`、`ErrInvalidPage` | Arena 已关闭，页号无效或页句柄已失效 |
| **事务状态** | `ErrTxnAborted`、`ErrTxnClosed`、`ErrTxnConflict`、`ErrCommitUncertain` | 事务已 Abort、复用已关闭事务、事务冲突、提交结果不确定 |

---

## 六、编码规范与验证命令

完整规范见 [AGENTS.md](../AGENTS.md)：

* **注释克制**：仅在公共 `interface`（含方法契约）与核心契约数据类型上保留简短高信息量注释；实现代码与测试代码默认不写注释（仅非显而易见的不变量或边界坑允许简短说明“为什么”）；注释末尾不加中文句号（`。`）。
* **面向接口与最小导出**：实现结构体保持未导出，仅导出返回对应 `interface` 的构造函数。
* **禁止单行 `{}`**：函数体、空方法体与结构体字面量均分行展开。

验证命令：

```bash
gofmt -w cmd/ internal/
go build ./...
go vet ./...
go test ./...
```
