# 从部分失败到断点恢复

从[仓库首页](../README.md#快速开始)获取源码，在根目录使用 Go 1.24+ 运行。首次运行需要下载 Go 模块。示例只使用模拟数据，控制台脚本已嵌入二进制。

## 验证用库

所有示例和测试都使用合成数据，无需提供数据库地址或凭据。

| 入口 | 数据位置 | 验证内容 |
| --- | --- | --- |
| `make demo`、`make run-sandbox` | `memory.New()`，随进程退出释放 | 对账、控制台和失败项重试 |
| `make capacity` | 分别使用内存驱动和 `:memory:` SQLite | 两种驱动的并发处理与成功计数 |
| `make verify-recovery` | 内存驱动、内存 SQLite 和各用例独立的临时 SQLite 文件 | 全部 SQLite 驱动测试和集成测试 |
| `make trace` | 在 `t.TempDir()` 下创建并重新打开同一 SQLite 文件 | 跨重启追踪，保留的 `trace.out` 是 Go 运行时追踪文件 |

需要多连接或重新打开文件时，只有同一测试内的参与者共享临时库。测试结束后由 Go 清理临时目录。

## 复现一次部分失败

1. 运行 `go run ./examples/reconciliation`（或 `make demo`）。7 个日期窗口各处理 250 行。日志应显示 `days=7 rows=1750 recovered=7`。
2. 运行 `go run ./examples/sandbox-server`（或 `make run-sandbox`）。看到 `sandbox ready` 后，在运行沙盒的电脑上打开日志中 `url` 指向的控制台，开启「部分失败」，提交 20,000 条模拟订单。
3. 观察 20 个分片完成和 200 条单项重试成功，最终成功总数仍为 20,000。原页只计成功的 99 条，恢复的 1 条由独立工作记录计入。按面板上的任务 ID 核对进度。[日志关联示例](operations.md)演示如何定位一次执行。
4. 关闭「部分失败」，开启「下游中断」再提交任务。看到熔断计数增加后关闭故障，等待半开探测。持续故障会耗尽重试预算，不保证恢复所有记录。
5. 用 Ctrl+C 停止服务。HTTP 关闭与引擎排空共享 5 秒预算。已领取的页有机会提交，尚未领取的页在内存沙盒退出后丢失。

## 验证持久化和并发

沙盒使用内存。要观察重启后的进度，在仓库根目录运行 `make verify-recovery`。没有 Make 时可用下面的等价命令。

```sh
go test -count=1 -v ./driver/sqlite ./tests/integration
```

可以对照[租约](../driver/sqlite/lease.go)和[事务](../driver/sqlite/checkpoint.go)查看每个断言。

| 测试 | 操作与预期结果 |
| --- | --- |
| [TestLeaseWhileWaitingForConnection](../driver/sqlite/lease_test.go) | 延迟到到期后释放连接，分别验证有无新实例接管时的续租和提交结果。 |
| [TestSharedEngines](../tests/integration/concurrency_test.go) | 两个引擎打开同一文件，合计完成 10 个分片、20 次分页处理和 10 次单条重试，最终成功 40 条。 |
| [TestFile](../tests/integration/recovery_test.go) | 竞争领取、回收过期租约并提交第一页。关闭全部连接后重开，下一次领取仍能读到游标 `50` 和已处理数 50。 |
| [TestCheckpointRollback](../driver/sqlite/checkpoint_test.go) | 第二个失败项写入时报错。原分片仍在运行，已处理数和待重试数均为 0。修正错误后，同一租约可重新提交。 |
| [TestRetryAfterRestart](../tests/integration/recovery_test.go) | 重启后，距到期还差 1 纳秒时无法领取。到期时取回失败项 `13` 和游标 `page-2`，重试成功后总数为 20。 |
| [TestCommitBusy](../driver/sqlite/transaction_test.go) | 独立读锁阻止提交。发布、检查点和清理均返回错误，原连接池、读连接及重开后的数据一致。解除读锁后能再次写入。 |
| [TestTransactionCancellation 和 TestRollbackFailure](../driver/sqlite/transaction_test.go) | 提交前取消不会发布任务。回滚报错时丢弃连接，后续请求可以继续写入。 |
| [TestCancelRollbackFailure](../driver/sqlite/cancellation_test.go) | 请求取消后注入回滚失败。原池和独立连接都读不到未提交任务，错误链保留两个原因，下一次写入成功。 |
| [TestIgnoredClaim](../driver/sqlite/affected_test.go) | 触发器忽略领取更新。同一版本连续写入零行时返回错误，任务仍为待领取。 |
| [TestIgnoredWrite](../driver/sqlite/affected_test.go) | 临时触发器跳过任务、分片、计数、失败项或清理操作。请求必须失败，已完成的写入也要回滚。 |
| [TestConcurrentProgressLimit](../driver/sqlite/checkpoint_test.go) | 两个连接池争抢最后一条可用计数。只有一个成功，任务累计值与明细之和相等。 |
| [TestSchemaInitialization](../driver/sqlite/schema_test.go) | 缺少必需列时打开失败，回滚本次初始化。 |
| [TestPruneRollback](../driver/sqlite/prune_test.go) | 删除任务记录失败时，已删除的明细也会恢复。 |

## 如何解释结果

- 领取成功需要一次条件更新恰好命中一行。租约版本让重新领取前的持有者无法覆盖新进度。
- 下游写入与本地检查点分属两个事务。进程中断可能导致页重放。业务需要按稳定记录键幂等写入。
- SQLite 在本机串行写入。多 Worker 适合重叠业务 I/O，增加 Worker 不能无限提高写入吞吐量。
- `make bench` 只衡量领取和提交的成本。容量边界用 `make capacity` 验证。
