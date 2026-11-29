# AGENTS.md

GoDB（`module github.com/lainniay/godb`）是一个基于 Go 实现的关系型数据库管理系统。修改代码或扩展架构前，请遵守以下规范。

## 1. 设计文档索引

做任何架构调整、接口修改或功能扩展前，先查阅以下权威文档：

- `docs/development.md`：内部设计与开发约束（`SQL Interpreter` 与 `Execution Layer` 契约约束、入口文件及测试接入指南）。
- `docs/requirements.md`：课程基线要求（DDL + CRUD）与高分扩展方向。
- `docs/architecture.md`：4 层架构、层间接口职责与目录规划。
- `docs/execution-plan.md`：`Execution Plan Interface` 规范（`SQL Interpreter ↔ Execution Layer`）。
- `docs/data-access.md`：`Data Access Interface` 规范（`Execution Layer → Access Layer`）。

## 2. 架构边界与命名规范

### 四层架构与严格单向依赖
```text
internal/interpreter ──▶ internal/execution ──▶ internal/access ──▶ internal/physical
         │                       │                     │                    │
         └───────────────────────┴─────────────────────┘                    │
                                 ▼                                          │
                           internal/datum                                   │
                                 │                                          │
                                 ▼                                          ▼
                           internal/dberr ◀─────────────────────────────────┘
```

- **层间只依赖接口**：各层之间严格通过公共 `interface` 与契约数据模型协作，禁止直接依赖另一层具体实现的内部类型或私有状态。
- `internal/dberr`：统一错误处理模块（错误码、错误分类、哨兵错误），禁止依赖其他 `internal/*` 包。
- `internal/datum`：纯值与行模型（`DataType`、`TriBool`、`Value`、`Row`），仅可依赖 `internal/dberr`，禁止包含业务逻辑。
- `internal/interpreter`：只通过只读 `access.CatalogView` 读取元数据，生成静态 `plan.Statement`（仅依赖 `internal/execution/plan`、`access`、`datum`、`dberr`，不依赖运行时 `execution`）；契约测试包位于 `internal/interpreter/interptest`。
- `internal/execution/plan`：静态不可变执行计划与表达式契约（`Statement`、`Plan`、`Expr`、`OutputSchema`），零执行逻辑。
- `internal/execution`：管理事务生命周期（`TxnManager`）与拉取式算子执行（`Executor` / `Operator`），自持 `RowIdentity`，只依赖 `execution/plan`、`access`、`datum`、`dberr`；契约测试包位于 `internal/execution/exectest`。
- `internal/access`：提供数据结构无关的逻辑数据访问原语，自持 `TxnID`、`RowKey`、`KeyRange`、`TableSchema` / `IndexSchema` / `AlterAction`，不理解 SQL 与关系运算。
- `internal/physical`：`Atomic Storage Interface` 强依赖具体持久化结构选型（如 B+ Tree / LSM Tree），**未确定主力存储结构前不要提前空画接口**。

### 命名约束
- **禁止**在代码、文件名和文档中使用 `interface1 / interface2 / interface3`、`Interface ① / ② / ③` 等编号指代，以及已废弃的 `Transaction Layer` / `Operation Layer` 叫法。
- 统一使用语义名称：`SQL Interpreter`、`Execution Layer`、`Access Layer`、`Physical Layer`、`Execution Plan Interface`、`Data Access Interface`、`Atomic Storage Interface`。
- 早期过渡或原型验证实现必须在包名中显式标明阶段（例如 `internal/access/mvp`，不要命名为容易误解为正式内存引擎的 `mem`）。

## 3. 核心语义契约（不可破坏）

### Execution Plan 侧
- 静态不可变 `Plan` 与有状态运行时 `Operator` 严格分离。
- `TransactionControl`（`Begin / Commit / Rollback`）独立于 `Plan`；`Batch` 只是请求组织方式，不是原子边界。
- 语义绑定、查询优化与执行必须在同一 `TxnContext` 下基于相容的只读 `CatalogView` 完成。
- `OutputSchema` 与 `RowIdentity` 相互独立。
- 标量布尔求值遵循 SQL 三值逻辑（`TriBool`），`Filter` 仅放行 `TriTrue`。
- 写入可能影响自身扫描输入的 `MutationPlan` 必须做读写隔离（MVP 统一采用 `Materialize` 保存值快照）。
- 显式事务内任一 `Plan` 失败采用 `Transaction Abort` 策略（标记 `TxnAborted`，只允许 `Rollback`）。

### Data Access 侧
- `RowKey` 必须为 `Stable RowKey`（表内唯一、独立于用户主键、更新与物理迁移不改变）。
- 二级索引由 `Access Layer` 在记录变更时自动维护，不向公共接口暴露 `IndexInsert / IndexDelete`。
- `Access Layer` 最终兜底数据不变量（Schema 匹配、类型、`NOT NULL`、`PRIMARY KEY`、`UNIQUE`、表与索引一致）。
- 通过 `TableID / IndexID / SchemaVersion` 将逻辑身份与用户可见名称分离。
- 索引通过 `IndexCapabilities` 声明抽象能力，不暴露底层数据结构；`KeyRange` 基于逻辑键比较语义，单点查找统一用 `PointRange`。

## 4. Go 代码风格硬性要求

- **注释约束（仅接口与契约写注释，拒绝多余注释）**：
  - 本项目本质上是分层实现 `interface`，层与层之间唯一依赖的就是 `interface`；因此只需要在公共 `interface`（含方法契约）与核心契约数据类型上保留简短的高信息量注释即可。
  - 具体实现（实现 `interface` 的方法、未导出结构体、内部辅助函数、`mvp` 原型）以及测试代码**默认不写注释**；只有当某段代码存在非显而易见的不变量或边界坑时，才允许加简短注释说明“为什么”，禁止写逐行流水账或与函数名/字段名重复的废话。
  - Go 代码注释末尾不要加中文句号（`。`）。
- **面向接口与最小导出**：具体实现结构体尽量保持未导出（例如 `internal/execution` 下的 `txnManager`、`executor`），仅导出返回对应 `interface` 的构造函数（例如 `NewTxnManager`、`NewExecutor`）。
- **函数体不要写单行 `{}`**：函数体与空方法体中的 `{` 和 `}` 必须分行展开，不要写在同一行（空零值构造如 `struct{}{}`、`T{}` 以及字段简短的小结构体字面量除外）。
- **按领域概念拆分文件**：不要把不相关的类型堆在单个杂烩文件里（参考 `internal/execution/plan/` 按 `plan.go`、`ddl.go`、`query.go`、`mutation.go`、`expr.go`、`schema.go` 拆分）。
- **错误处理与检查边界（拒绝过度防御性编程）**：
  - **边界错误返回 `error`**。无效 SQL、文件 I/O 失败、磁盘数据损坏、资源或容量上限，以及接口约定的错误，都在相应边界返回。即使函数只操作内存，也须遵守契约，例如拒绝超长页写入或通过已回滚的句柄读写页。变更错误契约时须同步更新设计文档与测试。
  - **同一条件只在负责它的边界校验**。底层调用失败时传播其错误，成功时直接使用接口契约保证的结果。由创建或打开入口统一保证的条件，内层不再逐次校验。入口尚未接入时，可暂用 `panic` 暴露违反约定的内部调用，接入后移除临时断言。
  - **内部路径信任已验证的前置条件**。若内部 bug 导致 nil 指针解引用或切片越界，且 Go 会在修改状态前触发 `panic`，直接依赖运行时检查。如果要先修改子节点再更新父节点，应在修改子节点前确认父节点索引有效。
  - **保护一致性的廉价检查始终生效**。磁盘解码时发现 B+ Tree 内部节点的子页数与键数不匹配，应返回损坏错误。对已验证的内存节点，若分裂逻辑违反 `len(children) == len(keys)+1` 或叶节点的 `len(keys) == len(rows)`，直接 `panic`。内部状态机进入不可达分支时同样处理。
  - **昂贵的诊断检查用构建标签控制**。例如将整树有序性和引用环检查放进 `//go:build debug` 的函数体，`!debug` 提供同签名的空实现，使用 `go test -tags debug ./...` 验证。昂贵计算须放在 debug 函数体内，调用空函数时实参仍会求值。读取磁盘所需的完整性校验在发布构建中也须执行。
  - **内核内部让 `panic` 向上传播**。`interpreter`、`execution`、`access`、`physical` 内部禁止用 `recover` 将不变量违约转成普通错误。若 CLI 或服务入口为记录堆栈而捕获存储层不变量触发的 `panic`，须停止使用受影响的存储实例，通过重开数据库恢复服务。
- **契约测试与 TDD 约束**：可复用的跨实现契约测试统一放到 `interptest` / `exectest` 中，通过接口或工厂函数注入实现；各实现包的测试入口（例如使用 `package execution_test` 的 `internal/execution/executor_test.go`）直接调用契约测试套件，禁止为了“先让测试变绿”而加 `t.Skip` 或削弱断言，开发者只需补齐对应实现代码。

## 5. 验证命令

修改 Go 代码后，执行以下命令验证格式、编译、静态检查与测试：

```bash
gofmt -w cmd/ internal/
go build ./...
go vet ./...
go test ./...
```

也可按模块单独运行测试（当前 `internal/execution` 为待实现的 TDD 红灯入口）：

```bash
go test -v ./internal/access/...
go test -v ./internal/interpreter/...
go test -v ./internal/execution
```
