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
