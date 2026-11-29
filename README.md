# GoDB

GoDB（`module github.com/lainniay/godb`）是一个基于 Go 实现的分层关系型数据库管理系统。

## 四层架构

GoDB 按职责划分为 **4 个层次（Layer）** 与 **3 个层间接口**，保持严格单向依赖：

1. **SQL Interpreter**（`internal/interpreter`）：SQL 词法/语法解析、结合只读 `CatalogView` 进行语义绑定，生成静态 `Statement` 并执行计划优化。
   - 通过 **Execution Plan Interface**（`internal/execution/plan` + `access.CatalogView`）对接下层。
2. **Execution Layer**（`internal/execution`）：管理事务生命周期（`TxnManager`），并将静态 `Plan` 实例化为拉取式 `Operator` 树执行关系运算（`Executor`）。
   - 通过 **Data Access Interface**（`internal/access`）对接下层。
3. **Access Layer**（`internal/access`）：提供与具体数据结构无关的表记录、索引与元数据逻辑访问原语，自动维护关联索引并兜底数据不变量。
   - 通过 **Atomic Storage Interface** 对接下层。
4. **Physical Layer**（`internal/physical`）：负责物理 I/O、缓存与空间管理、原子提交与崩溃恢复。

跨层公共模块：
- `internal/dberr`：跨层统一的哨兵错误定义。
- `internal/datum`：纯标量值模型（`DataType`、`TriBool`、`Value`）与逻辑行模型（`Row`）。

## 命令行

```sh
go run ./cmd/godb
go run ./cmd/godb app.db -c '.stats'
go run ./cmd/godb app.db -f init.sql
cat init.sql | go run ./cmd/godb app.db
```

省略数据库路径或指定 `:memory:` 使用临时内存库。传入文件路径时自动打开或创建分页库。交互模式下输入 `.help` 查看命令。

在 REPL 中按 Ctrl-C 会退出整个会话，丢弃尚未执行的多行输入，并在关闭数据库前回滚活动的显式事务。

用 `-mode table|csv|json|line` 选择输出格式。`-headers=false` 隐藏表格和 CSV 表头。`-null` 设置文本格式的空值显示。JSON 每条查询输出一行包含 `columns` 和 `rows` 的对象。用 `-timer` 在标准错误上显示耗时，用 `-log-level debug|info|warn|error` 开启日志，或用 `-log-file` 写入日志文件。

当前 CLI 已可查看目录和分页状态、运行 Checkpoint，并用 MVP Interpreter 解释已注册的 SQL 样例。通用 SQL 的执行仍依赖 Interpreter 和 Execution Layer 的实现。

## 构建与测试

```bash
gofmt -w cmd/ internal/
go build ./...
go vet ./...
go test ./...
```

按模块单独运行测试：

```bash
go test -v ./internal/access/...
go test -v ./internal/interpreter/...
go test -v ./internal/execution
```

## 文档导航

| 文档 | 内容 |
| :--- | :--- |
| [docs/architecture.md](./docs/architecture.md) | 总体分层架构、依赖边界、架构原则与目录说明 |
| [docs/development.md](./docs/development.md) | 内部设计、各层实现约束、错误契约与测试接入 |
| [docs/execution-plan.md](./docs/execution-plan.md) | `Execution Plan Interface` 规范（`SQL Interpreter ↔ Execution Layer`） |
| [docs/data-access.md](./docs/data-access.md) | `Data Access Interface` 规范（`Execution Layer → Access Layer`） |
| [docs/requirements.md](./docs/requirements.md) | 课程基线要求与扩展理论模块 |
| [AGENTS.md](./AGENTS.md) | 架构边界、命名与 Go 代码风格规范 |
