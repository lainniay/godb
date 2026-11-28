# Physical Layer 的 Page Arena 设计

`Arena` 管理主文件、WAL 和当前待提交批次。Access Layer 通过 `Page` 句柄读写定长页，页号从 0 开始。逻辑表、索引和节点格式由 Access Layer 解释。一个 Arena 同时维护一份未提交批次。文件使用排他锁，符号链接解析到目标路径，主文件与对应的 WAL 须成对保管。硬链接别名会产生不同的 WAL 路径，因此主文件只允许一个硬链接。Arena 在创建 WAL 和执行 Checkpoint 时检查主文件路径，打开期间应保留该路径及对应文件。[Arena 实现](../internal/physical/arena.go)

## 主文件布局

文件头版本固定为 1。头部为 128 字节，包含偏移 0 和 64 处的两个 64 字节 Superblock 槽。各字段采用大端序。[布局实现](../internal/physical/layout.go)

| 槽内偏移 | 类型 | 含义 |
| --- | --- | --- |
| 0–3 | ASCII | `GODB` |
| 4–7 | uint32 | 版本 1 |
| 8–15 | uint64 | 页大小 |
| 16–23 | uint64 | 数据页数 |
| 24–31 | uint64 | 空闲页数 |
| 32–39 | uint64 | 已刷入主文件的 Checkpoint LSN |
| 40–47 | uint64 | 槽位 generation |
| 48–59 | 12 字节 | 保留 |
| 60–63 | uint32 | 前 60 字节的 IEEE CRC32 |

页 `id` 从偏移 `128 + id × pageSize` 开始。数据区末尾按页号升序保存空闲页号，每个占 8 字节，适用于包括 4 字节页在内的所有合法页大小。开库选择校验通过且 generation 最大的槽。Checkpoint 同步数据和空闲目录后才写入较旧的槽并再次同步。磁盘槽代际在刷盘成功后推进，已完成的 Checkpoint LSN 在 WAL 轮转后更新，轮转失败重试时继续交替使用槽位。正常关闭和恢复完成时，将最终状态同步到两个槽再清理 WAL。

## 缓存与 WAL

`Page.Read()` 依次查询待提交页、Buffer Pool、`walIndex` 指向的 WAL 镜像和主文件，返回整页的独立副本。Buffer Pool 以页号按位分片，每个分片维护独立 LRU 和锁。驱逐只丢弃缓存副本。已提交且尚未刷盘的页仍可从 WAL 读取。[Page 实现](../internal/physical/page.go) · [缓存实现](../internal/physical/buffer_pool.go)

`Commit()` 向 `<path>-wal` 追加一个整批提交帧并同步。成功后公布该批次的页数、空闲页变化和页镜像偏移。短页写入在镜像中补零。空批次和 `Rollback()` 无需写 WAL。回滚恢复原来已提交页的句柄，本批次分配的句柄永久失效。WAL 追加失败时同步截断回原位置后可重试。若无法确认截断持久化，或同步提交帧失败，Arena 关闭并返回 `ErrCommitUncertain`，重新打开时由 WAL 决定可恢复的结果。

| WAL 区段 | 字段顺序 |
| --- | --- |
| 头部 | `GWAL`、版本 1、页大小、基线 LSN、基线页数、基线空闲页数、升序空闲页号、CRC32 |
| 提交帧 | 帧总长、LSN、提交后的页数、从空闲集合移除数、加入数、页镜像数、两组空闲页号、各整页镜像、CRC32 |

提交帧总长包含自身的长度字段和尾部 CRC32。帧中的三项计数各占 4 字节，页号、页数、长度和 LSN 各占 8 字节。每个镜像包含页号及固定页大小的内容。头部与帧分别校验 CRC32。创建或轮转先同步 `<path>-wal.next`，再以同目录重命名和目录同步发布 WAL。[WAL 实现](../internal/physical/wal.go)

重开时，若有 WAL，则从基线重放 LSN 连续的完整帧，丢弃可识别的未完成尾帧。WAL 基线必须能与所选 Superblock 衔接，恢复后的 LSN 必须至少到达该槽记录的 Checkpoint LSN。刷盘中断时保留的 WAL 可以重建空闲目录并重写被部分覆盖的页。活跃页缺少 WAL 镜像时，主文件必须完整覆盖该页，否则打开报错。若较新的已同步槽损坏且仅剩的 WAL 基线超过旧槽 LSN，打开同样报错。CRC32 用于检测损坏，无法保证修复任意介质损坏。

## Checkpoint 与选项

后台 Checkpointer 接收 WAL 阈值、定时、同步请求和停止信号。它在 WAL 锁下复制已提交的页偏移和空闲集合，释放锁后按页号升序读取快照版本并刷主文件。并发提交继续向当前 WAL 追加。轮转保留快照之后的帧并调整内存偏移，批量复制在锁外进行，最终尾部和轮转发布在 WAL 锁内串行完成。[Checkpoint 实现](../internal/physical/checkpoint.go)

前台按 Arena 批次锁、WAL 锁、缓存分片锁的顺序获取所需锁。Checkpointer 只使用 WAL 锁，主文件刷盘期间不持有这些锁。关闭丢弃待提交批次，等待最终 Checkpoint 并释放文件。刷盘失败时保留 WAL 供下次恢复。

`Create` / `Open` 按默认配置启动。通过 `CreateWithOptions` / `OpenWithOptions` 可以调整以下参数。数值选项以 0 表示默认值，负值返回 `os.ErrInvalid`。

| 选项 | 默认值与含义 |
| --- | --- |
| `BufferPoolPages` | 1024 页 |
| `DisableBufferPool` | 禁用页缓存 |
| `BufferPoolShards` | 16。按容量选择有效的 2 的幂 |
| `WALCheckpointBytes` | 16 MiB。提交后达到阈值时发送后台信号 |
| `CheckpointInterval` | 30 秒 |
| `DisableTimerCheckpoint` | 禁用定时信号 |
| `DisableAutoCheckpoint` | 禁用阈值和定时信号。同步 Checkpoint 与关闭刷盘仍可用 |

`Checkpoint()` 等待已提交状态刷盘。`Stats()` 返回缓存命中、未命中和驱逐累计计数，以及 WAL 字节数、提交 LSN 和 Checkpoint LSN。

## 验证

`go test -race -v ./internal/physical/...` 覆盖 WAL 崩溃重放、尾帧损坏、页号复用、单槽损坏、主文件刷盘中断、并发提交与 Checkpoint 轮转。[WAL 测试](../internal/physical/wal_test.go) · [Checkpoint 测试](../internal/physical/checkpoint_test.go)

以 `go test ./internal/physical -run '^$' -bench '^Benchmark' -benchtime=200ms -cpu=1,4,8` 比较千页库的单页提交，以及端到端和缓存池直测的并行读取。[性能基准](../internal/physical/arena_bench_test.go)
