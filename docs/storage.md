# 任务状态、恢复与保留

[架构](../README.md#整体架构) · [数据库设计](images/sqlite-schema.svg) · [建表脚本](../driver/sqlite/schema.sql) · [共享契约](../driver/drivertest/suite.go)

## 工作记录的生命周期

每个任务有一个递增 ID。原分片按左闭右开区间定义，独立失败项继承原范围与原页游标，通过非空 ItemID 区分。任务的 total 只统计原分片。工作记录从 pending 进入 running，再由检查点推进到 pending、succeeded 或 failed。

| 方法 | 成功条件 | 竞争或失败 |
| --- | --- | --- |
| CreateJob | 名称非空白，至少一个有效区间。一次发布所有分片 | 任一写入失败则回滚，不按名称去重 |
| Claim | 选择已就绪的 pending 记录，按 ready_at 和 ID 升序。比较版本后状态改为 running，版本加一 | 无候选返回 ErrNoAvailableSlice，竞争失败重选 |
| Renew | ID、版本、运行状态一致且尚未到期 | 过期或失去所有权返回 ErrLeaseLost |
| Commit | 同样的租约条件。原进度、成功增量、下次时间和单条失败记录原子发布 | 父项或任一子项失败回滚，旧执行者不能覆盖新进度 |
| Reap | 到期时刻及之后允许回收，保留进度，等待重新领取 | 重复扫描不会重复回收 |
| Job、Jobs | 汇总原分片与重试进度，列表按 ID 降序排除 before | 清理后按 ID 查询返回 ErrJobNotFound |

**租约时间与接管。** 两个驱动都使用调用方传入的 `now` 判断 `expires_at > now`。例如截止时间是 10:00:01，引擎在 10:00:00.900 发起提交，等到 10:00:02 才取得连接。若记录仍是原来的运行版本，提交仍可能成功。若另一实例已回收或接管，原状态或版本不再匹配，旧操作返回 `ErrLeaseLost`。参见 [SQLite 连接等待测试](../driver/sqlite/lease_test.go)。

这种约定让内存和 SQLite 共用调度时钟。TTL 用于判定回收资格，无法充当外部写入的硬截止时间。部署时还需考虑排队、锁等待和时钟偏差，业务写入应有单独的超时和幂等约束。

## SQLite 读写路径

| 操作 | 索引和并发条件 |
| --- | --- |
| [领取](../driver/sqlite/lease.go) | `slices_due(status, ready_at, id)` 定位候选。更新同时校验 ID、状态、版本和就绪时间。影响一行才获得新版本。同一记录的同一版本连续两次更新零行时返回错误，Worker 等待下次轮询 |
| [续租与回收](../driver/sqlite/lease.go) | 续租要求原版本仍为 running 且 `expires_at > now`。回收通过 `slices_expiry(status, expires_at)` 查找到期记录，等于当前时刻即可回收 |
| [检查点](../driver/sqlite/checkpoint.go) | 在同一事务中校验租约并更新父记录，单条失败记录复制原页游标。任一子项写入失败会回滚整页 |
| [进度查询](../driver/sqlite/job.go) | 先按 jobs 主键降序分页，再用 `slices_job(job_id, id)` 关联该页的全部工作。分页不会截断单个任务的统计 |

## 事务和成功计数

一个任务的 `jobs.processed` 必须始终等于其全部 `slices.processed` 之和，包括已经成功的单条重试。`jobs.total` 只表示原分片数。两个成功计数均从 0 开始，最大值为 `2^63 - 1`。

直接调用 `Commit` 时，若领取记录的 `ItemID` 非空，`Items` 必须为空。`Succeeded` 只能提交 `Processed: 1`，`Pending` 和 `Failed` 只能提交 `Processed: 0`。持有有效租约时，违反这些约束会返回 `ErrInvalid`，进度和原租约保持不变。原分片仍可成功提交空页。见两个驱动共用的[检查点契约测试](../driver/drivertest/suite.go)。

1. 内存驱动在同一把锁内校验租约和总数。SQLite 在写事务中核对租约，需要拆单时保留旧游标。
2. 若本页有成功增量，SQLite 按任务主键更新总数，条件为 `processed <= MaxInt64 - 增量`，必须恰好更新一行。更新零行时必须回读任务总数，确认容量不足才能判为溢出。总数越界返回 `ErrProgressOverflow`，也可用 `errors.Is(err, sf.ErrInvalid)` 匹配，原租约仍受原到期时间约束。
3. 按租约条件更新分片进度并写入全部失败项。任何一步失败都会回滚本次变更。查询从任务行读取成功总数，分片和重试的状态仍按页聚合。可用[并发计数测试](../driver/sqlite/checkpoint_test.go)直接核对两张表。

内存驱动在等待互斥锁前和获得锁后检查取消状态。等待本身不能中断。若获锁时请求已取消，则释放锁并返回取消原因，任务、租约和进度均保持原样。通过检查后，整个操作在同一临界区内完成。后到的取消信号不会拆开一次提交。见[锁等待回归测试](../driver/memory/cancellation_test.go)。

例如，任务总数已达上限时，单条重试提交合法的增量 1 仍会触发 `ErrProgressOverflow`。直接调用方若要区分两类错误，应先用 `errors.Is` 判断 `ErrProgressOverflow`，再判断 `ErrInvalid`。见[计数上界测试](../driver/drivertest/progress.go)。

Worker 仅在确定错误链中只有计数溢出且上下文仍有效时，用原租约另行提交失败终态。此时保留上次游标和成功数，不写入本页的失败项。若同时存在回滚错误，或提交结果不明，Worker 不补写。见[两种驱动的执行测试](../tests/integration/retry_test.go)。

发布任务、写入每个分片或失败项时，必须实际插入一行。清理时先移除所有明细，再要求任务删除恰好一行且没有遗留明细。触发器静默跳过写入也会导致整笔事务回滚。参见[行数校验测试](../driver/sqlite/affected_test.go)。

[事务实现](../driver/sqlite/transaction.go)在初始化、发布、提交检查点和清理时独占一条连接。连接获取和事务中的业务 SQL 使用请求上下文。为保留回滚错误，写入方独立控制事务生命周期，提交前再次检查取消信号。此时若已取消，回滚完成后才归还连接。取消不能中断已经开始的提交。等待 BEGIN 获取写锁期间可能超出请求截止时间，`Open` 设置 5 秒锁等待，使用外部连接池时需自行限制等待。见[取消与回滚故障测试](../driver/sqlite/cancellation_test.go)。

SQLite 遇到读锁时可能在 `COMMIT` 返回 `SQLITE_BUSY` 后仍保留事务。此时驱动在原连接上执行 `ROLLBACK`，清理使用独立的 5 秒超时。回滚失败时丢弃连接并保留原始错误及清理错误。驱动不会自动重放这组写入。遇到结果不明的提交错误，应先核对持久化状态，重复提交同名任务会生成新任务。见[失败与恢复测试](../driver/sqlite/transaction_test.go)。

## 一致性边界

引擎传入有符号 Unix 纳秒时间，多进程需要同步时钟。处理器按业务键幂等写入。外部成功而检查点未提交时，下次可能重放。非空 Next 应持续前进。Count 包含失败项，页内失败 ID 要唯一。单条失败重试只允许一个业务 ID，不再派生下一层。终态可能含失败，必须同时检查 Failed 和 RetryFailed。

引擎分别校验分片器、批处理器和每个失败项返回的错误。为限制循环解包，每棵错误树最多遍历 1,024 个节点，包含根节点、包装层和 `errors.Join` 的所有分支。超过上限按 `Fatal(ErrInvalid)` 处理，不会重试。大批量的逐条错误应通过 `BatchResult.Failures` 返回，避免把整页错误合并成一棵树。参见[错误边界测试](../errors_test.go)。

SQL 固定表名、列和排序规则，值通过占位符传递。用 ExecContext、QueryContext 和 BeginTx，检查行数和迭代错误。连接路径必须来自可信配置。内置驱动只保存分类错误码。任务名、游标和单项键应使用不含敏感内容的标识。

## 驱动和重启

`sqlite.Open` 会执行建表语句。需要验证 SQL 时，使用 `sqlite.Open(ctx, ":memory:")`。验证文件锁或重启恢复时，在 `t.TempDir()` 下创建独立文件，按[验证用库](demo.md#验证用库)选择测试入口。不要把已有业务数据库路径传给测试。

- 共享同一个 memory 实例可以协调多个引擎。就绪队列按最小堆组织，汇总和清理要扫描记录。进程退出后状态丢失。
- sqlite.Open 使用单连接池、外键、5 秒 busy timeout 和 IMMEDIATE 事务。数据库文件可以在本机多进程共享。重启时打开同一文件并启动兼容处理器，避免再次提交相同任务。内存 SQLite 随连接关闭而消失。
- `jobs` 保存 id、name、created_at、total 和 processed。两表的主键均使用 AUTOINCREMENT，防止清理后旧租约命中新记录。重启后用任务 ID 关联[执行日志](operations.md)。[字段测试](../driver/sqlite/schema_test.go)核对两张表的列。
- `Open` 在同一事务中创建缺失的表和索引并检查必需列。缺列时初始化失败，不自动迁移或修复现有表。`sqlite.New(db)` 直接包装调用方已配置好连接和表结构的外部连接池，传入 nil 返回 nil，调用 Close 会关闭该池。内置驱动仅在 SQLite 上验证。

## 清理历史

默认保留所有历史，不启动清理定时器。内置驱动实现独立的 [HistoryPruner](../repository.go)。调用方在维护窗口调用 `repo.PruneCompleted(ctx, createdBefore, limit)`，返回实际清理的任务数及错误。只在已明确保留策略且已归档所需记录后调用。

- 按**创建时间**严格早于截止点筛选，按任务 ID 升序，每次 1–1000 个任务。一个刚结束的长任务可能已经满足时间条件。
- 清理包括成功和失败的终态任务及其全部子项。存在 pending 或 running 的原分片或重试时整个任务保留。清理不可撤销，没有公开 HTTP 删除端点。
- SQLite 在同一写事务内选择任务并依次移除工作记录、任务记录。释放的页可供后续写入使用，文件大小不保证立即缩小。仅允许使用建表模板中以自增 ID 为首列的表。外部连接池或无法确认两表主键防复用时返回 `sqlite.ErrPruneUnsupported`。见[清理保护和事务回滚测试](../driver/sqlite/prune_test.go)。
- 任务数限制不等于明细行数限制。大任务宜小批执行并核对返回值。用 [生命周期测试](../tests/integration/lifecycle_test.go) 验证时间边界、活跃重试保护、清理后的分页及 ID 隔离。
