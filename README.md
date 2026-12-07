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

当前 CLI 已接入通用 SQL Interpreter、规则优化器与 Execution Layer，可直接执行 DDL、CRUD、连接、分组聚合、事务与索引查询，同时支持查看目录和分页状态、运行 Checkpoint 与查看 `.explain` 计划树。

## PostgreSQL 客户端连接

```sh
go run ./cmd/godb serve app.db -listen 127.0.0.1:5432
psql -X 'host=127.0.0.1 port=5432 user=godb dbname=godb sslmode=disable'
```

服务使用 PostgreSQL v3 Simple Query 协议。所有连接访问启动时指定的同一个库，各自持有独立事务。默认监听本机回环地址，最多接受 64 个连接；可用 `-max-conns` 调整。指定 `-listen 127.0.0.1:0` 时，从启动日志的 `addr` 字段读取实际端口。日志默认以 `info` 级别写到标准错误，支持 `-log-level` 与 `-log-file`。以 `./serve` 打开名为 `serve` 的本地数据库文件。

连接使用明文，且无口令认证。客户端须使用 Simple Query 模式，Extended Query 会导致连接关闭。`psql` 中依赖 `pg_catalog` 的元命令（如 `\dt`）暂不支持。服务与 CLI 共享同一套 SQL Interpreter、Optimizer 与 Execution Layer 实现。

同一条 Simple Query 消息中的 SQL 按顺序执行，遇首错即停。与 PostgreSQL 的隐式多语句事务不同，GoDB 默认逐条提交，已经提交的语句保留。需要整组原子性时使用显式 `BEGIN` 和 `COMMIT`。分页库支持并发快照，内存原型同时只允许一笔活动事务。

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
