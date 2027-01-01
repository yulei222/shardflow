# shardflow

[![Go CI](https://github.com/yulei222/shardflow/actions/workflows/ci.yml/badge.svg)](https://github.com/yulei222/shardflow/actions/workflows/ci.yml)

轻量级 Go 分片执行引擎 · Go 1.24+ · [MIT](LICENSE) · [开发版 0.1.0](CHANGELOG.md)

shardflow 适合按天对账、按主键回填等可以分段处理的批任务。业务代码负责读写一页数据，引擎负责切分区间、分配 Worker、保存进度和重试失败记录。

例如，一页 100 条订单中有 1 条临时失败。处理器返回这条订单的 ID，引擎将 99 条成功计数、下一页游标和 1 条重试记录一起提交。原分片可以继续翻页，失败订单到期后单独重试。

[快速开始](#快速开始) · [架构](#整体架构) · [数据库设计](#数据库设计) · [接入 SDK](#作为-sdk-使用) · [HTTP 接口](docs/http.md) · [追踪与日志](docs/operations.md) · [贡献指南](CONTRIBUTING.md)

## 快速开始

安装 Go 1.24 或更高版本。通过仓库页面的 **Code** 菜单克隆仓库或下载源码并解压，在含有 [go.mod](go.mod) 的根目录运行[按日对账示例](examples/reconciliation/main.go)。首次运行会下载 Go 模块。示例使用内存驱动，无需启动数据库。

```sh
go run ./examples/reconciliation
```

示例按天切成 7 个分片，每天 250 条记录，每页最多 64 条。每天有 1 条记录首次对账失败，重试成功后输出包含 `days=7 rows=1750 recovered=7`。

要观察处理过程，运行 `go run ./examples/sandbox-server`，在浏览器中打开终端打印的 `url`。按[演示步骤](docs/demo.md#复现一次部分失败)注入部分失败或下游中断。按 Ctrl+C 停止，内存中的演示数据随进程退出清空。

## 整体架构

![分片生成、任务状态仓库、Worker 池、心跳回收、业务处理与面板](docs/images/architecture.svg)

[包职责与调用流程](docs/architecture.md)介绍各模块如何协作。[TaskRepository](repository.go) 保存任务、分片、租约、检查点和失败项。业务数据由 [BatchHandler](batch.go) 自行读写。提交请求结束后，Worker 仍可继续执行任务。

**交付语义为至少一次。** 租约版本可以阻止过期 Worker 覆盖新进度。若进程在写入下游后、提交检查点前退出，同一页可能重放。下游应使用稳定业务 ID 做幂等写入。

| 需要验证的问题 | 实现 | 可复现的测试 |
| --- | --- | --- |
| 旧 Worker 能覆盖接管者的进度吗？ | [续租与回收](watchdog.go) · [条件更新](driver/sqlite/lease.go) | [双驱动版本隔离](tests/integration/contention_test.go) · [SQLite 连接等待](driver/sqlite/lease_test.go) |
| 停机时当前页还能续租并提交吗？ | [Shutdown](engine.go) · [Worker](worker.go) | [排空、超时和立即停止](shutdown_test.go) |
| 写入第二个失败项时报错，游标会提前推进吗？ | [SQLite 事务](driver/sqlite/checkpoint.go) | [TestCheckpointRollback](driver/sqlite/checkpoint_test.go) |
| 提交遇到读锁，下一次请求会看到未提交的数据吗？ | [事务与连接清理](driver/sqlite/transaction.go) | [TestCommitBusy](driver/sqlite/transaction_test.go) |
| 两个分片同时提交会让任务总数溢出吗？ | [计数规则](docs/storage.md#事务和成功计数) | [TestConcurrentProgressLimit](driver/sqlite/checkpoint_test.go) |
| 重启后如何找到原页中的失败项？ | [检查点与重试](worker.go) | [TestRetryAfterRestart](tests/integration/recovery_test.go) |
| 重启后如何关联请求和重试日志？ | [日志字段](docs/operations.md) | [TestHTTPTraceAcrossRestart](tests/integration/trace_test.go) |
| 日志写入阻塞时，Worker 能继续提交吗？ | [有界日志队列](logging.go) | [TestBlockedLogAfterCommit](logging_test.go)、[TestLogOverflowAndDrain](logging_test.go) |

按[贡献指南](CONTRIBUTING.md)准备 lint 工具后，运行 `make check` 执行静态检查和普通测试。用 `make verify-recovery` [验证事务与重启恢复](docs/demo.md#验证持久化和并发)。

## Design Trade-offs

| 设计选择 | 收益 | 代价与适用条件 |
| --- | --- | --- |
| 每次领取处理一页 | 不同实例可在页边界接管，停机只需等待在途页 | 小批次增加领取和检查点写入次数 |
| CAS 与递增的租约版本 | 共享仓库原子裁决执行权，无需额外选主服务 | 依赖驱动的原子条件更新，外部业务写入仍须幂等 |
| 成功项累加计数，失败项独立保存 | 减少正常路径写入，重试能定位单条记录 | 无逐条成功历史，业务方须能按稳定 ID 重读数据 |
| 原页和重试共用固定 Worker 池 | 限制并行回调和心跳数量 | 重试高峰会挤占正常页的处理能力 |
| 限流和熔断按顺序组合，重试时间随检查点保存 | 业务方选择策略顺序，持久化仓库支持重启恢复 | 限额按引擎生效，熔断拦截消耗重试预算 |
| SQLite 单连接和 IMMEDIATE 写事务 | 简化事务清理，避免读取父记录后升级写锁 | 读写共用一条连接，等待时间计入租约预算 |
| 有界异步日志 | 慢日志写入不会阻塞调度 | 队满丢弃新事件，停机需等待日志排空 |
| 嵌入单文件面板，通过 SSE 推送 | 与宿主一起部署，无前端构建步骤 | 每个订阅独立查快照，宿主负责鉴权和限制连接数 |

## 数据库设计

![SQLite 任务和分片表的字段、主外键及索引](docs/images/sqlite-schema.svg)

[建表脚本](driver/sqlite/schema.sql) 用 `slices.job_id` 关联 `jobs.id`。一个任务对应多条工作记录。原分片的 `item_id` 为空，拆出的单条重试有独立主键，沿用原范围和原页游标。三个索引分别支持按到期时间领取、回收过期租约和按任务汇总。`jobs.total` 是原分片数。`jobs.processed` 是成功条数，和分片进度、失败项在同一事务内更新，始终等于该任务全部 `slices.processed` 之和。业务明细不在这两张表内。

## 作为 SDK 使用

完整的分页和单条重试逻辑见[对账处理器](examples/reconciliation/main.go)。初始化时注入任务状态仓库和业务处理器，提交时指定分片方式。`New` 会拒绝接口中带类型的空依赖，包括空处理函数、时钟、日志处理器和中间件返回的空处理器。`SubmitJob` 会在调用前拒绝空分片器。这些错误可以用 `errors.Is(err, sf.ErrInvalid)` 判断。

<details>
<summary>展开可运行的 ID 区间计数示例</summary>

下面的示例只统计 ID。接入业务时，按 `b.Spec` 和 `b.Cursor` 读取最多 `b.Limit` 条记录，写入下游后返回处理结果。

```go
package main

import (
    "context"
    "fmt"
    "log/slog"
    "time"

    sf "github.com/yulei222/shardflow"
    "github.com/yulei222/shardflow/driver/memory"
)

func run(ctx context.Context) error {
    handle := sf.BatchHandlerFunc(func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
        return sf.BatchResult{Count: int(b.Spec.End - b.Spec.Start)}, nil
    })
    e, err := sf.New(memory.New(), handle, sf.WithWorkers(4), sf.WithBatchSize(100))
    if err != nil {
        return fmt.Errorf("new engine: %w", err)
    }
    id, err := e.SubmitJob(ctx, "orders", sf.IDRangeSlicer{Start: 1, End: 251, Step: 100})
    if err != nil {
        return fmt.Errorf("submit: %w", err)
    }
    if err := e.Start(ctx); err != nil {
        return fmt.Errorf("start: %w", err)
    }
    defer e.Stop(context.Background())
    ticker := time.NewTicker(20 * time.Millisecond)
    defer ticker.Stop()
    for {
        select {
        case <-ctx.Done():
            return fmt.Errorf("wait: %w", ctx.Err())
        case <-ticker.C:
            job, err := e.Job(ctx, id)
            if err != nil {
                return fmt.Errorf("progress: %w", err)
            }
            if job.Done() {
                if job.Failed+job.RetryFailed > 0 {
                    return fmt.Errorf("job %d incomplete: %s", id, job.LastError)
                }
                slog.Info("done", "slices", job.Succeeded, "items", job.Processed)
                return nil
            }
        }
    }
}

func main() {
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    if err := run(ctx); err != nil {
        slog.Error("orders", "error_code", sf.ErrorCode(err))
    }
}
```

</details>

## 执行模型

- **分片**使用左闭右开区间 `[Start, End)`。ID 按正数步长切分。日期步长支持 `time.Hour` 和 `24*time.Hour`，后者按起点时区推进日历日，跨夏令时可能为 23 或 25 小时。处理器收到 Unix 纳秒，可用 `time.Unix(0, b.Spec.Start).In(loc)` 还原。提交时一次生成全部分片，业务数据按页读取。
- **租约**由分片 ID 和单调递增的领取版本组成。抢占使用 CAS，每隔 TTL/3 续期和回收。到期判断使用调用时传入的 `now`，等待连接时不会重新采样。接管后旧版本失效。多进程应同步时钟，并为[数据库等待](docs/storage.md#工作记录的生命周期)留足 TTL。
- **生命周期**允许先提交后启动，每个 Engine 只能成功启动一次。`Shutdown(ctx)` 停止领取和回收，让在途页继续续租并尝试提交。`Stop(ctx)` 或取消启动上下文会立即取消执行。等待超时后，用新的上下文等待 `Stop` 成功再关闭仓库。完全退出后可重复停机，恢复调度需创建新实例。详见[停机顺序](docs/operations.md#宿主停机顺序)。
- **多实例协作**要求共享任务状态仓库的引擎使用兼容的处理器、游标与 ID 规则，可通过 `Batch.Name` 分流。
- **异常隔离**会将业务 panic 转为 `ErrCallbackPanic`，堆栈保留在内部错误中。分片器异常在发布前返回，处理器异常会使当前分片或失败项在检查点提交成功后进入失败终态。默认日志静默，使用 `WithLogger(slog.Default())` 接收运行日志。

### 分页与重试契约

| 处理器返回值 | 引擎行为 |
| --- | --- |
| `Count: 100, Next: "101"` | 提交 100 条成功记录，下次从游标 101 继续 |
| `Count: 100` 且 `Failures` 含 2 条，批次错误为 nil | 计入 98 条成功记录，另外 2 条独立保存。永久错误、禁用重试或下次租约时间越界时直接计入 `RetryFailed` |
| 整批返回非 nil 错误 | 丢弃本次结果，保留已提交的游标 |
| `Fatal(err)` | 对应分片或单条记录直接失败 |
| `Retryable(err)` 或未分类错误 | 在重试预算内按指数退避重新调度。下次执行或租约到期时间越界时直接失败 |

`Count` 包含失败项，不能超过 `Limit`。空 `Next` 表示最后一页。非空游标必须向前推进。每条 `ItemFailure` 都要有非空、页内唯一的 ID 和非 nil 的错误。分片器、批处理器和每个失败项的错误树[分别校验](docs/storage.md#一致性边界)。带类型的空值或超过 1,024 个节点的错误树会被判为 `Fatal(ErrInvalid)`。无效批次不会推进游标或累计成功数。

单条重试时 `ItemID` 非空，`Limit=1`，保留原分片范围和原页游标，业务方需按 ID 取数。成功返回 `BatchResult{Count: 1}`，失败返回错误。单条重试使用独立工作记录，其 `SliceID` 可与原分片不同。直接调用 `TaskRepository.Commit` 时也要遵守[单条重试计数约束](docs/storage.md#事务和成功计数)。

`Job.Done()` 包含终态失败。判断全部成功还需确认 `Failed == 0` 和 `RetryFailed == 0`。`Processed` 统计成功条数，单条重试成功只累加一次。超过 int64 上限时，驱动拒绝整页，Worker 尝试用同一租约[记录终态失败](docs/storage.md#事务和成功计数)。`RetryPending` 包括待执行和执行中的单条记录。

### 配置与中间件

`WithWorkers(n)` 要求 `1 ≤ n < math.MaxInt32`，为租约回收协程预留一个计数。实际并发数还需考虑内存与下游容量。默认 4 个 Worker、每页 100 条、租约 30 秒、空闲轮询 100 毫秒。默认额外重试 5 次，第 n 次重试上界为 `min(1s × 2^(n-1), 1min)`，实际延迟随机取上界的 50% 至 100%。到期时间随检查点持久化，重试和普通分片共享并发上限。如果退避后的到期时间或下一份租约的截止时间超出有符号 Unix 纳秒范围，整批或单条工作将直接记为失败。

```go
sf.WithMiddleware(
    sf.RateLimitMiddleware(40, 6),
    sf.CircuitBreakerMiddleware(4, 3*time.Second),
)
```

第一个中间件在最外层。示例按批次每秒放行 40 次，突发容量 6。连续 4 次整批错误后熔断，3 秒后只放行一次半开探测，成功关闭，失败重新打开。部分失败按批次成功处理。拦截返回 `ErrCircuitOpen`，会消耗重试预算。限流和熔断状态由单个引擎共享。测试可通过 `WithClock` 替换调度时钟，熔断器可额外传入同一个 Clock，令牌桶使用 x/time/rate 的实时时钟。

## 存储与面板

- `memory.New()` 使用最小堆调度到期工作，适合单进程和测试。
- `sqlite.Open(ctx, ":memory:")` 使用内存 SQLite，连接关闭后数据消失。[示例和测试](docs/demo.md#验证用库)只使用合成数据，文件测试使用独立临时目录。
- 需要跨重启恢复时，向 `sqlite.Open(ctx, path)` 显式传入可信的专用数据库文件路径。每次打开都会在一个事务中创建缺失的表和索引并检查必需列。缺列时返回错误，不自动迁移。驱动使用单连接池、5 秒 busy timeout 和 IMMEDIATE 事务。本机多个进程可共享文件，写入串行化。打开成功后注册 `defer repo.Close()`，确保 Engine 先停止。
- `sqlite.New(db)` 可包装已有 `*sql.DB`。DML 使用参数化占位符和 CAS。MySQL 接入需调用方提供驱动、连接池及等价建表脚本，ID 使用自增主键，纳秒时间使用有符号 BIGINT。仓库内置 DDL 和实际集成测试仅覆盖 SQLite。
- 根包仅使用标准库和 `golang.org/x/time/rate`。数据库、控制台分别按需导入。新的任务状态仓库实现可复用 [drivertest.Run](driver/drivertest/suite.go) 和 [drivertest.Contend](driver/drivertest/concurrency.go)。默认保留历史任务。使用 `PruneCompleted` 可按创建时间分批清理终态任务。查询面板时按任务页聚合，运行成本随所选任务的分片和失败项数量增长。

```go
mux.Handle("/ops/", http.StripPrefix("/ops", dashboard.NewHandler(engine)))
```

访问 `/ops/` 可查看本机调用趋势、忙碌 Worker、熔断拦截和共享任务进度。页面的脚本和样式全部嵌入二进制，运行时不依赖 CDN。HTTP 和 SSE 用十进制字符串传输任务 `id` 和 `processed`，避免 JavaScript 丢失大整数精度。Go SDK 保持 `int64`。面板用任务 ID 展示进度，任务名在 HTTP 和 SSE 中返回空字符串，错误仅展示固定代码。宿主负责鉴权和限制访问范围。代理 SSE 时请关闭响应缓冲。

| 相对接口 | 行为 |
| --- | --- |
| `GET api/jobs?before=42&limit=20` | 任务集合，按 ID 降序取小于 42 的任务。省略 before 从最新开始，limit 为 1–100，没有更多任务时返回 `{"jobs":[]}` |
| `GET api/jobs/{id}` | 按正整数 ID 返回单个任务，找不到返回 404 |
| `GET api/snapshot` | 同样支持 before、limit，同时返回本机指标和任务进度 |
| `GET api/events` | 首次立即推送，随后每 500 毫秒推送最近 20 个任务 |
| `POST api/jobs` | 仅沙盒，JSON 请求体 `{"count":20000}`，上限由 `Sandbox.MaxItems()` 决定。内置示例单次最多 100,000 条，每秒 1 次，突发 3 次。返回 201、`{"id":"42"}` 和相对 Location |
| `GET api/faults` | 仅沙盒，读取当前三个故障开关 |
| `PUT api/faults` | 仅沙盒，完整替换开关 `{"slow":false,"partial":true,"outage":false}` |

创建任务后相对 POST 请求地址解析 Location 并用 GET 读取进度。重复 POST 可能创建新任务。PUT 重放保持相同开关状态，省略字段会重置为 false。写请求必须使用 application/json，最多 1024 字节，不接受未知键、重复键或 null。API 错误使用 application/problem+json。沙盒超频返回 429 和 Retry-After，服务故障返回 503。

分页及错误响应见 [HTTP 契约](docs/http.md)。存储层的并发控制与清理边界见 [驱动规范](docs/storage.md)。

## 运行边界

- **输入校验**见 [HTTP 契约](docs/http.md) 和 [SDK 检查点契约](docs/storage.md)。自定义分片器须保证区间无重叠、无遗漏。引擎能拒绝原地不变的非空游标，无法识别 `A → B → A` 这类循环。宿主需按资源预算限制 Worker 数及一次提交的分片总数。
- **SQL 安全**见 [SQL 规范](docs/storage.md)。内置 SQLite 驱动绑定参数值，数据库路径由可信配置提供。业务处理器内的查询由接入方负责。
- **资源占用**见 [并发与退出](docs/operations.md)。内存驱动会保留已完成任务和失败项，持续提交会使堆占用增长。文件版 SQLite 可以重启恢复，历史记录仍会占用磁盘。

### 日志与隐私

通过 `sf.WithLogger(slog.Default())` 启用异步调度日志。默认静默，无日志队列或写协程。日志由[统一入口](logging.go)控制字段，记录任务发布、调度异常和回收数量。开启 Debug 还可查看处理成功的检查点。批次异常示例见下方。

```json
{"level":"WARN","msg":"batch failed","trace_id":"d42865de74ec4cf5b2dc2df595b211ac","worker_id":2,"job_id":34,"slice_id":71,"attempt":0,"lease_version":3,"error_code":"timeout"}
```

- `worker_id` 是引擎内的逻辑编号。通过 `job_id`、`slice_id` 和 `lease_version` 识别一次领取。HTTP 返回本次请求的 `X-Trace-ID`。每次领取都有独立的执行 ID，可在回调中通过 `sf.TraceID(ctx)` 读取。请求和执行日志用 `job_id` 跨重启关联。运行 `make trace` 生成本机 Go 追踪文件。
- 引擎不向日志传入原始错误、堆栈、任务名、游标、失败项 ID 或业务上下文。宿主注入的 Logger 和中间件也应避免附加敏感字段。业务错误可用 `sf.ErrorCode(err)` 分类。
- 每个启用日志的 Engine 使用一个写协程和 256 个排队位置。Worker、心跳和回收协程只尝试入队。队满丢弃新日志，任务状态与重试流程照常推进。
- 通过 `Snapshot.DroppedLogs` 查看因队满丢弃的事件数，通过 `Snapshot.LogErrors` 查看日志处理器报错或 panic 的次数。两项按本机引擎累计，非零时面板显示提示。日志不保证无损交付。
- `Stop(ctx)` 等待已入队日志处理完毕。建议使用有超时的 ctx，并限制写入端的阻塞时间。等待超时后可以再次调用 Stop，无法强制中断不响应取消的写入。详见[可观测性规范](docs/operations.md)。
- 内置驱动的 `last_error` 只存错误码，读取未知值时返回 `unknown`。SDK 和数据库仍需使用任务名、游标及失败项 ID 执行和恢复工作。请传不含隐私信息的标识符。

## 实测 Benchmark

Apple M1 Pro，darwin/arm64，Go 1.25.6，执行 `make bench`。[流式基准](tests/integration/benchmark_test.go)每轮新建内存仓库，启动一个 Worker，每页最多处理 100 个合成 ID，核对校验和与成功、失败计数后结束。计时包含任务发布、调度、心跳协程、检查点、停机和结果查询，不含外部 I/O。

| 数据量 | 分片 | 永久失败 | ms/任务 | B/op | allocs/op | 采样峰值 HeapAlloc（B） | GC 后 HeapAlloc（B） |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 万 | 1 | 0 | 0.26 | 86,718 | 1,447 | 2,282,696 | 2,196,856 |
| 10 万 | 1 | 0 | 2.52 | 842,904 | 14,048 | 2,945,816 | 2,104,488 |
| 100 万 | 1 | 0 | 24.68 | 8,402,902 | 140,047 | 4,056,152 | 2,206,488 |
| 10 万 | 1,000 | 0 | 2.82 | 1,086,566 | 13,059 | 3,303,136 | 2,421,848 |
| 10 万 | 1 | 1,000 | 3.17 | 1,180,685 | 20,056 | 3,392,856 | 2,428,152 |

`B/op` 统计整个任务累计分配的字节。两列堆数据来自计时外的独立运行，每完成约 10% 工作量及结束时采样，最后保持仓库可达并强制 GC。两列均包含测试进程的其他对象，采样可能错过瞬时峰值。单分片下累计分配随页数增长，GC 后堆占用接近。分片和失败记录会留在内存仓库中，容量规划还要考虑历史保留量。

### 并行与串行操作

[BenchmarkCreateJob](driver/memory/repository_test.go) 每轮新建内存仓库并发布一个任务。分片区间在计时前生成，计时不含任务执行。内存驱动一次分配同一任务的全部原分片，并为分片指针列表和就绪堆预留空间。

并行基准使用 `RunParallel`。熔断器测量关闭状态下的空处理器调用，内存仓库每轮领取并提交一次以复用就绪分片。两个驱动共用[串行 BenchmarkPage](driver/drivertest/suite.go)，每轮领取并提交同一分片的下一页检查点，成功条数增加 100。

| 操作 | 迭代次数 | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: | ---: |
| BenchmarkCreateJob · 1 个分片 | 6,151,747 | 192.9 | 504 | 7 |
| BenchmarkCreateJob · 1,000 个分片 | 35,053 | 34,280 | 205,097 | 7 |
| CircuitBreaker_Parallel | 3,753,403 | 318.4 | 0 | 0 |
| MemoryStore_ClaimParallel | 2,400,456 | 512.4 | 0 | 0 |
| BenchmarkPage · memory | 8,835,430 | 131.4 | 0 | 0 |
| BenchmarkPage · SQLite `:memory:` | 14,895 | 80,011 | 4,980 | 127 |

SQLite 的计时包含校验租约和更新任务、分片两级成功计数的成本。实际同步吞吐还取决于业务 I/O、事务持久化、并发冲突和故障比例。

### 并发验证与离线分析

[双驱动测试](tests/integration/contention_test.go)让 50 个 Worker 同时竞争 30 个分片，在无故障、无租约过期时逐片核对调用次数。另测接管后的旧版本写入，以及 100 条中 85 条直接成功、10 条重试恢复、5 条永久失败。[引擎测试](concurrency_test.go)检查跨租期慢批次、30 路半开竞争和共享令牌桶。运行 `go test -race -count=5 -timeout 120s ./...` 重复验证，根包和集成测试同时使用 goleak 检查协程退出。

同一环境下 `make stress` 打乱顺序执行五轮竞态检测，全部通过。以下摘录根包、两个驱动和集成测试的输出。

```text
ok  github.com/yulei222/shardflow                    2.252s
ok  github.com/yulei222/shardflow/driver/memory      1.398s
ok  github.com/yulei222/shardflow/driver/sqlite      7.967s
ok  github.com/yulei222/shardflow/tests/integration  40.964s
```

可在仓库根目录离线采样 10 万条基准。命令将测试二进制和分析文件写入临时目录，无需启动 HTTP 服务。

```sh
dir=$(mktemp -d)
go test -run '^$' -bench '^BenchmarkEngine_Stream100kItems$' -benchmem \
  -cpuprofile="$dir/cpu.prof" -memprofile="$dir/heap.prof" \
  -o "$dir/stream.test" ./tests/integration
go tool pprof -top "$dir/stream.test" "$dir/cpu.prof"
go tool pprof -top -alloc_space "$dir/stream.test" "$dir/heap.prof"
```

## 边界与演进

当前使用任务状态仓库协调执行，未实现选主、DAG、Cron、多租户鉴权或 Redis 驱动。SQLite 的验证范围限于本机文件。未来 Redis 适配器需通过 Lua 和 `EVALSHA` 原子处理续租与分布式令牌桶。遍历使用 `SCAN`，禁止 `KEYS *`。采用有界 Pipeline、带随机抖动的 TTL 和调用超时。
