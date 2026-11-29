# Physical Layer 的 Page Arena 设计

`Arena` 管理主文件、WAL 和当前待提交批次。Access Layer 通过 `Page` 句柄读写定长页，页号从 0 开始。逻辑表、索引和节点格式由 Access Layer 解释。一个 Arena 同时维护一份未提交批次。文件使用排他锁，符号链接解析到目标路径，主文件与对应的 WAL 须成对保管。硬链接别名会产生不同的 WAL 路径，因此主文件只允许一个硬链接。Arena 在创建 WAL 和执行 Checkpoint 时检查主文件路径，打开期间应保留该路径及对应文件。[Arena 实现](../internal/physical/arena.go)

## 主文件布局

文件头版本固定为 1。头部为 128 字节，包含偏移 0 和 64 处的两个 64 字节 Superblock 槽。各字段采用大端序。[布局实现](../internal/physical/arena_layout.go)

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

`Page.Read()` 依次读取当前批次、已入队但尚未同步的暂存页，以及已持久化的页版本。WAL 内存索引为每个页号保存有序的提交版本及文件偏移，读取选择不晚于目标 LSN 的最新版本，在没有对应 WAL 镜像时读取主文件。Buffer Pool 使用页号与版本 LSN 作为缓存键，主文件版本使用 LSN 0。同一页号的各版本位于同一 LRU 分片，驱逐只丢弃缓存副本。所有页读取均返回整页的独立副本。[Page 实现](../internal/physical/arena_page.go) · [缓存实现](../internal/physical/buffer_pool.go)

`CommitAsync()` 将当前批次放入有界队列，返回一个报告持久化结果的通道。调用方负责串行组织每批页修改和入队，随后可以在等待结果期间开始下一批。队列满时入队等待可用位置。写者看到的是最新入队 LSN（`stagedLSN`）及当前批次修改，快照和 Checkpointer 只看到已持久化 LSN（`durableLSN`）。`Commit()` 入队后等待结果。空批次立即成功且无需写 WAL。`Rollback()` 只撤销当前批次，恢复到最近一次入队后的页状态及句柄，并使当前批次分配的句柄失效。

WAL Flusher 按 LSN 顺序向 `<path>-wal` 追加帧，每笔提交仍有独立的 CRC32 和整页镜像，短页在镜像中补零。一组帧共享一次 WAL 同步。同步成功后，Flusher 一次公布整组的页数、空闲页变更和页镜像偏移，按提交 LSN 移除本组对应的暂存镜像，再通知等待者。同页已有后续入队版本时保留较新的镜像。默认收到首笔提交即收集队列里已经就绪的请求，也可配置短暂合批等待。WAL 首次准备失败时保留当前批次，调用方可以重试。入队后追加失败时尝试截断回本组起点。追加或同步失败都会使本组及后续排队请求收到 `ErrCommitUncertain`。WAL 记录首个致命错误的原因。轮转无法确定当前 WAL 文件身份时也进入该状态，关闭 Arena 会保留 WAL，并通过错误链返回原因和 `ErrCommitUncertain`。同步调用遇到该错误会关闭 Arena，重开时由 WAL 确定可恢复的提交前缀。[组提交实现](../internal/physical/wal_flusher.go)

| WAL 区段 | 字段顺序 |
| --- | --- |
| 头部 | `GWAL`、版本 1、页大小、基线 LSN、基线页数、基线空闲页数、升序空闲页号、CRC32 |
| 提交帧 | 帧总长、LSN、提交后的页数、从空闲集合移除数、加入数、页镜像数、两组空闲页号、各整页镜像、CRC32 |

提交帧总长包含自身的长度字段和尾部 CRC32。帧中的三项计数各占 4 字节，页号、页数、长度和 LSN 各占 8 字节。每个镜像包含页号及固定页大小的内容。头部与帧分别校验 CRC32。创建或轮转先同步 `<path>-wal.next`，再以同目录重命名和目录同步发布 WAL。[WAL 实现](../internal/physical/wal.go)

重开时，若有 WAL，则从基线重放 LSN 连续的完整帧，丢弃可识别的未完成尾帧。WAL 基线必须能与所选 Superblock 衔接，恢复后的 LSN 必须至少到达该槽记录的 Checkpoint LSN。刷盘中断时保留的 WAL 可以重建空闲目录并重写被部分覆盖的页。活跃页缺少 WAL 镜像时，主文件必须完整覆盖该页，否则打开报错。若较新的已同步槽损坏且仅剩的 WAL 基线超过旧槽 LSN，打开同样报错。CRC32 用于检测损坏，无法保证修复任意介质损坏。

## 只读快照

`Arena.Snapshot()` 记录最新已提交的 LSN 和页数，并增加该 LSN 的读者计数。创建时只登记引用，无需复制页或空闲集合。`Snapshot.Page(id)` 先按快照页数检查范围。位于最新已提交水位时直接查询空闲集合；较旧的快照按页号二分查找不晚于目标 LSN 的最近空闲状态变化，未找到时使用 Checkpoint 基线。`SnapshotPage.Read()` 固定读取该 LSN 的已提交内容。写者回滚、释放或复用页号时，旧快照继续读取捕获时的状态。[快照实现](../internal/physical/arena_snapshot.go) · [版本索引](../internal/physical/wal_versions.go)

`Snapshot.Close()` 归还版本引用，可重复调用。关闭快照或 Arena 后，相关快照页无法继续读取。旧快照保持打开时，WAL 和内存索引会保留它需要的版本，使用完应及时关闭。

## Checkpoint 与选项

后台 Checkpointer 接收 WAL 阈值、定时、同步请求和停止信号。存在读者时，刷盘目标为最小活跃读取 LSN。Checkpointer 根据 WAL 基线和各页截至目标 LSN 的最近变化重建空闲状态，释放锁后按页号升序刷入对应页版本。轮转保留目标之后的帧并平移偏移，丢弃已刷盘的旧版本引用，并将缓存中对应的已刷盘版本升格为主文件版本。末尾读者退出时，若达到 WAL 阈值，可再次唤醒 Checkpointer。[Checkpoint 实现](../internal/physical/wal_checkpoint.go)

锁顺序为 `Arena.mu` → `wal.writeMu` → `wal.mu` → 缓存分片锁。写者在 `Arena.mu` 内读写暂存页表时短暂获取 `stagedMu`，入队前释放 `stagedMu`。Flusher 不获取 `Arena.mu`，持有 `wal.writeMu` 追加和同步 WAL，再短暂获取 `wal.mu` 发布结果。释放 WAL 锁后，Flusher 独立获取 `stagedMu` 回收本批暂存镜像。快照读取只持有 WAL 元数据的读锁和所需缓存分片锁。Checkpointer 刷主文件时释放这些锁，轮转尾段由 `wal.writeMu` 与 WAL 追加串行，文件及版本索引的切换由 `wal.mu` 保护。关闭 Arena 时停止接收新写入，丢弃未入队批次并等待 Flusher 排空队列，再使快照失效、刷完已持久化状态并释放文件。提交结果未知或刷盘失败时保留 WAL 供下次恢复。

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
| `GroupCommitMaxBatch` | 64。单次 WAL 同步的最大提交数 |
| `GroupCommitDelay` | 0。收到首笔提交后的合批等待时间 |

`Checkpoint()` 等待本次可刷到的水位线。若最旧快照已在当前基线上，本次调用直接返回。`Stats()` 返回缓存命中、未命中和驱逐累计计数，以及 WAL 字节数、提交 LSN、Checkpoint LSN 和活跃快照数。`FlushBatches` 记录成功同步的 WAL 批次数，`FlushedCommits` 记录这些批次包含的提交数。

## 验证

`go test -race -v ./internal/physical/...` 覆盖 WAL 崩溃重放、尾帧损坏、单槽损坏、主文件刷盘中断、跨版本页号复用、部分 Checkpoint、组提交隔离、关库排空和写入失败传播。[WAL 测试](../internal/physical/wal_test.go) · [快照测试](../internal/physical/arena_snapshot_test.go) · [组提交测试](../internal/physical/wal_flusher_test.go)

以 `go test ./internal/physical -run '^$' -bench '^BenchmarkArena(SinglePageCommit|GroupCommit)' -benchtime=500ms` 测量单页提交与不同写者并发数下的提交吞吐和每次 WAL 同步的提交数。[性能基准](../internal/physical/arena_bench_test.go)
