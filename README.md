# shardflow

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
| 旧 Worker 在租约过期后还能提交吗？ | [续租与回收](watchdog.go) · [条件更新](driver/sqlite/lease.go) | [两种驱动共用的过期与并发提交测试](driver/drivertest/suite.go) |
| 写入第二个失败项时报错，游标会提前推进吗？ | [SQLite 事务](driver/sqlite/checkpoint.go) | [TestCheckpointRollback](driver/sqlite/checkpoint_test.go) |
| 重启后如何找到原页中的失败项？ | [检查点与重试](worker.go) | [TestRetryAfterRestart](tests/integration/recovery_test.go) |
| 重启后如何关联请求和重试日志？ | [日志字段](docs/operations.md) | [TestHTTPTraceAcrossRestart](tests/integration/trace_test.go) |
| 日志写入阻塞时，Worker 能继续提交吗？ | [有界日志队列](logging.go) | [TestBlockedLogAfterCommit](logging_test.go)、[TestLogOverflowAndDrain](logging_test.go) |

运行 `make check` 执行静态检查和完整单测，或用 `make verify-recovery` 单独验证文件重开、双引擎协作、事务回滚和重试恢复。

## 数据库设计

![SQLite 任务和分片表的字段、主外键及索引](docs/images/sqlite-schema.svg)

[建表脚本](driver/sqlite/schema.sql) 用 `slices.job_id` 关联 `jobs.id`。一个任务对应多条工作记录。原分片的 `item_id` 为空，拆出的单条重试有独立主键，沿用原范围和原页游标。三个索引分别支持按到期时间领取、回收过期租约和按任务汇总。业务明细不在这两张表内。

## 作为 SDK 使用

完整的分页和单条重试逻辑见[对账处理器](examples/reconciliation/main.go)。初始化时注入任务状态仓库和业务处理器，提交时指定分片方式。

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
- **租约**由分片 ID 和单调递增的领取版本组成。抢占使用 CAS，每隔 TTL/3 续期和回收。以调用方传入的时间判断是否到期，已过期的持有者无法续期或提交。续期失败会取消当前回调。多进程部署应保持时钟同步，并为存储写入延迟留足 TTL。
- **生命周期**允许先提交后启动，每个 Engine 只启动一次。`Stop(ctx)` 取消执行并等待回收，可重复调用。若回调忽略取消，等待可能超时，尚未提交的页在租约过期后重新可用。关闭数据库前先停止引擎。新实例处理已有任务时只需启动，无需重新提交。
- **多实例协作**要求共享任务状态仓库的引擎使用兼容的处理器、游标与 ID 规则，可通过 `Batch.Name` 分流。
- **异常隔离**会将业务 panic 转为 `ErrCallbackPanic`，堆栈保留在内部错误中。分片器异常在发布前返回，处理器异常会终止当前分片或失败项。默认日志静默，使用 `WithLogger(slog.Default())` 接收运行日志。

### 分页与重试契约

| 处理器返回值 | 引擎行为 |
| --- | --- |
| `Count: 100, Next: "101"` | 提交 100 条成功记录，下次从游标 101 继续 |
| `Count: 100` 且 `Failures` 含 2 条，批次错误为 nil | 计入 98 条成功记录，另外 2 条独立保存。永久错误或禁用重试时直接计入 `RetryFailed` |
| 整批返回非 nil 错误 | 丢弃本次结果，保留已提交的游标 |
| `Fatal(err)` | 对应分片或单条记录直接失败 |
| `Retryable(err)` 或未分类错误 | 在重试预算内按指数退避重新调度 |

`Count` 包含失败项，不能超过 `Limit`。空 `Next` 表示最后一页。非空游标必须向前推进。每条 `ItemFailure` 都要有非空、页内唯一的 ID 和非 nil 的错误。单条重试时 `ItemID` 非空，`Limit=1`，保留原分片范围和原页游标，业务方需按 ID 取数。成功返回 `BatchResult{Count: 1}`，失败返回错误。单条重试使用独立工作记录，其 `SliceID` 可与原分片不同。

`Job.Done()` 包含终态失败。判断全部成功还需确认 `Failed == 0` 和 `RetryFailed == 0`。`Processed` 统计成功条数，单条重试成功只累加一次。`RetryPending` 包括待执行和执行中的单条记录。

### 配置与中间件

默认 4 个 Worker、每页 100 条、租约 30 秒、空闲轮询 100 毫秒。默认额外重试 5 次，第 n 次重试上界为 `min(1s × 2^(n-1), 1min)`，实际延迟随机取上界的 50% 至 100%。到期时间随检查点持久化，重试和普通分片共享并发上限。

```go
sf.WithMiddleware(
    sf.RateLimitMiddleware(40, 6),
    sf.CircuitBreakerMiddleware(4, 3*time.Second),
)
```

第一个中间件在最外层。示例按批次每秒放行 40 次，突发容量 6。连续 4 次整批错误后熔断，3 秒后只放行一次半开探测，成功关闭，失败重新打开。部分失败按批次成功处理。拦截返回 `ErrCircuitOpen`，会消耗重试预算。限流和熔断状态由单个引擎共享。测试可通过 `WithClock` 替换调度时钟，熔断器可额外传入同一个 Clock，令牌桶使用 x/time/rate 的实时时钟。

## 存储与面板

- `memory.New()` 使用最小堆调度到期工作，适合单进程和测试。
- `sqlite.Open(ctx, "jobs.db")` 自动建表，使用单连接池、5 秒 busy timeout 和 IMMEDIATE 事务。多个本机进程可打开同一文件。SQLite 写入会串行化。以 `sqlite.Open` 替换示例中的内存驱动时，记得在启动 Engine 前注册 `defer repo.Close()`。
- `sqlite.New(db)` 可包装已有 `*sql.DB`。DML 使用参数化占位符和 CAS。MySQL 接入需调用方提供驱动、连接池及等价建表脚本，ID 使用自增主键，纳秒时间使用有符号 BIGINT。仓库内置 DDL 和实际集成测试仅覆盖 SQLite。
- 根包仅使用标准库和 `golang.org/x/time/rate`。数据库、控制台分别按需导入。新的任务状态仓库实现可复用 [drivertest.Run](driver/drivertest/suite.go) 和 [drivertest.Contend](driver/drivertest/concurrency.go)。默认保留历史任务。使用 `PruneCompleted` 可按创建时间分批清理终态任务。查询面板时按任务页聚合，运行成本随所选任务的分片和失败项数量增长。

```go
mux.Handle("/ops/", http.StripPrefix("/ops", dashboard.NewHandler(engine)))
```

访问 `/ops/` 可查看本机调用趋势、忙碌 Worker、熔断拦截和共享任务进度。页面的脚本和样式全部嵌入二进制，运行时不依赖 CDN。面板用任务 ID 展示进度，任务名在 HTTP 和 SSE 中返回空字符串，错误仅展示固定代码。宿主负责鉴权和限制访问范围。代理 SSE 时请关闭响应缓冲。

| 相对接口 | 行为 |
| --- | --- |
| `GET api/jobs?before=42&limit=20` | 任务集合，按 ID 降序取小于 42 的任务。省略 before 从最新开始，limit 为 1–100，没有更多任务时返回空数组 |
| `GET api/jobs/{id}` | 按正整数 ID 返回单个任务，找不到返回 404 |
| `GET api/snapshot` | 同样支持 before、limit，同时返回本机指标和任务进度 |
| `GET api/events` | 首次立即推送，随后每 500 毫秒推送最近 20 个任务 |
| `POST api/jobs` | 仅沙盒，JSON 请求体 `{"count":20000}`，单次最多 100,000 条，每秒 1 次，突发 3 次。返回 201、id 和相对 Location |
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

Apple M1 Pro，darwin/arm64，Go 1.25.6，执行 `make bench`。每轮串行领取一次并提交同一分片的下一页检查点，成功条数增加 100。计时不包含建库、业务回调、网络、心跳或磁盘同步。

| BenchmarkPage-10 | 迭代次数 | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: | ---: |
| memory | 9,007,368 | 117.7 | 0 | 0 |
| SQLite `:memory:` | 19,578 | 60,442 | 3,590 | 91 |

这是存储操作的微基准。实际同步吞吐还取决于业务 I/O、事务持久化、并发冲突和故障比例。

## 边界与演进

当前使用任务状态仓库协调执行，未实现选主、DAG、Cron、多租户鉴权或 Redis 驱动。SQLite 的验证范围限于本机文件。未来 Redis 适配器需通过 Lua 和 `EVALSHA` 原子处理续租与分布式令牌桶。遍历使用 `SCAN`，禁止 `KEYS *`。采用有界 Pipeline、带随机抖动的 TTL 和调用超时。
