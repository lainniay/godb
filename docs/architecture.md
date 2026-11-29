# GoDB 总体架构设计

> **关联文档**：[README](../README.md) · [开发指南](./development.md) · [Execution Plan 规范](./execution-plan.md) · [Data Access 规范](./data-access.md) · [需求基线](./requirements.md)

---

## 一、总体分层架构

GoDB 收敛为 **4 个层次（Layer）** 与 **3 个层间接口**：

```text
SQL Interpreter     ── Execution Plan Interface ──▶
Execution Layer     ── Data Access Interface    ──▶
Access Layer        ── Atomic Storage Interface ──▶
Physical Layer
```

### 1. SQL Interpreter（SQL 解释层）

* **职责**：词法分析、语法解析、语义校验与列绑定、查询计划生成与计划树优化。
* **边界**：不直接执行数据读写，不感知底层数据结构或物理存储；语义校验与优化仅依赖当前事务上下文下的只读元数据视图（`access.CatalogView`）。

### 2. Execution Layer（执行层）

* **职责**：
  * **TxnManager**：管理活动事务上下文（`TxnContext`）、事务状态流转与 `Transaction Abort` 策略，界定复杂 SQL 与多语句事务的逻辑原子边界。
  * **Executor / Operator**：采用拉取式算子迭代模型将静态 `Plan` 实例化为有状态的 `Operator` 树并执行关系运算（扫描、过滤、投影、连接、排序、聚合、分页、物化与数据写入）。
* **边界**：对上只消费 `plan.Statement`，对下只调用 `access.DataAccess`，不解析 SQL 文本，也不感知底层索引或文件组织方式。

### 3. Access Layer（数据访问层 / 逻辑存储层）

* **职责**：管理表记录、索引与元数据的逻辑组织与访问路径（如 B+ Tree、LSM Tree、Heap File 或内存引擎等可替换实现），自动维护关联索引并最终兜底数据不变量。
* **边界**：不理解 SQL 语法与复杂关系运算（不负责 `Filter`、`Join`、`Project`、`Aggregate` 等）；对外暴露与具体数据结构无关的 `Data Access Interface`。

### 4. Physical Layer（物理存储层）

* **职责**：物理文件 I/O、内存缓存与空间管理、日志与崩溃恢复，以及多步物理修改的事务性原子提交（Atomic Commit）。
* **边界**：不理解表、列、行等关系概念；只向 `Access Layer` 保证底层物理状态的持久性与原子一致性。

---

## 二、包级依赖约束

各包之间保持严格单向依赖，层间只通过导出的 `interface` 与契约数据模型协作：

* **公共基础包**：`internal/dberr` 零内部依赖；`internal/datum` 仅依赖 `internal/dberr`，不包含业务逻辑。
* **编译期解耦**：`internal/execution/plan` 为独立静态契约子包（零执行逻辑），`internal/interpreter` 仅依赖 `execution/plan`、`access`、`datum`、`dberr`，不依赖运行时 `internal/execution`。
* **读写隔离**：`internal/access` 向 `SQL Interpreter` 仅暴露只读 `CatalogView` 子接口，阻止解释层调用数据写入原语。
* **依赖组装**：仅 `cmd/godb`（组合根）与契约测试套件引入具体实现包；业务层不得直接依赖其他层的具体实现或原型包。

---

## 三、关键架构原则

1. **双层原子粒度模型**
   * **逻辑事务边界（Execution Layer）**：保障单条复杂 SQL 或显式多语句事务的整体原子性。
   * **物理存储边界（Physical Layer）**：保障单次逻辑操作引发的多步物理修改（如 B+ Tree 多页分裂）不会破坏底层结构完整性。
2. **数据结构可替换性**
   * `Data Access Interface` 完全独立于底层数据结构（B+ Tree / LSM Tree / Heap）。
   * `Atomic Storage Interface` 依据目标持久化数据结构的实际存储特性设计，不强行将不同存储模型塞入同一套受限抽象。
3. **静态计划与运行时算子分离**
   * `SQL Interpreter` 产出静态不可变的 `Plan`；`Execution Layer` 每次执行时独立构造有状态的 `Operator` 树。
4. **并发控制边界**
   * `godb serve` 为每个 TCP 连接分配一个独立会话，SQL Interpreter 和 Execution Layer 的调用在连接内串行。并发连接共享同一 Store，事务可见性和写冲突遵循该存储实现的契约。
   * 正常停服时，服务停止接入并唤醒连接，等待会话回滚后关库。遇到内核 panic 或提交结果未知时，共享 Instance 唤醒服务端，触发连接限时发送 `FATAL 57P01`，其他会话跳过回滚。连接排空与关闭受损 Store 均有等待上限。

---

## 四、目录结构

| 目录 | 职责 |
| :--- | :--- |
| `cmd/godb/` | 组装各层依赖，管理 CLI 和 TCP 入口 |
| `cmd/godb/internal/pgwire` | 实现 PostgreSQL v3 Simple Query 握手、消息和连接生命周期，将 SQL 交给 session |
| `cmd/godb/internal/session` | 每个连接独享 Interpreter、TxnManager 和 Executor，通过共享 Instance 管理同一存储的健康状态与关闭 |
| `internal/dberr/` | 跨层统一哨兵错误定义 |
| `internal/datum/` | 纯标量值模型（`DataType`、`TriBool`、`Value`）与行模型（`Row`） |
| `internal/interpreter/` | `SQL Interpreter` 与 `Optimizer` 接口定义 |
| `internal/interpreter/interptest/` | `SQL Interpreter` 契约测试套件与计划树打印器 |
| `internal/interpreter/mvp/` | 基准 SQL 示例桩实现与测试入口 |
| `internal/execution/` | `Execution Layer` 接口、事务管理、算子执行与表达式求值 |
| `internal/execution/exectest/` | `Execution Layer` 端到端契约测试套件 |
| `internal/execution/plan/` | `Execution Plan` 静态契约（`Statement`、`Plan`、`Expr`、`OutputSchema`） |
| `internal/access/` | `Data Access` 接口及元数据、`RowKey`、`KeyRange` 模型 |
| `internal/access/accesstest/` | `Data Access` 跨实现契约测试套件 |
| `internal/access/mvp/` | 内存原型存储引擎与单元测试 |
| `internal/access/paged/` | 分页持久化存储引擎（`Store`）及 `btree/`、`codec/`、`catalog/` 子包 |
| `internal/physical/` | 物理存储层（页 Arena、Buffer Pool、WAL 组提交、快照与 Checkpoint） |
| `tests/` | 跨层集成测试与 SQL 功能测试用例 |
| `docs/` | 需求、架构、接口规范与开发文档 |

---

## 五、层间接口文档索引

1. **Execution Plan Interface**（`SQL Interpreter ↔ Execution Layer`）：[execution-plan.md](./execution-plan.md)
2. **Data Access Interface**（`Execution Layer → Access Layer`）：[data-access.md](./data-access.md)
3. **开发约束与测试接入**：[development.md](./development.md)
