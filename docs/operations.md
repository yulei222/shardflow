# 运行与故障定位

[执行模型](../README.md#执行模型) · [日志实现](../logging.go) · [追踪实现](../trace.go) · [可运行用例](../tests/integration/trace_test.go)

## 将一次提交关联到后台处理

每个 HTTP 请求生成独立的 32 位小写十六进制 `X-Trace-ID`，忽略客户端传入的同名头。请求和执行 ID 仅用于上下文、日志与运行时追踪，任务表和 API 的任务对象只保留任务状态。

1. 从 POST 返回的 `id` 确定任务。若只知道响应头，可在 Info 级 `job submitted` 日志中用 `trace_id` 查到 `job_id`。
2. 按同一仓库的 `job_id` 检索各进程日志。每次领取都生成新的执行 ID。用 `slice_id` 和 `lease_version` 区分同一分片的多次领取，用 `attempt` 查看重试次数。
3. Debug 级 `checkpoint committed` 表示该页的处理结果已提交，可能包含单条失败。整批失败会记录 `batch failed`。最终结果请查任务的 `Failed` 和 `RetryFailed`。后续 GET 拥有自己的请求 ID。

直接使用 SDK 时，可在调用 `SubmitJob` 前用 `ctx = sf.NewTrace(ctx)` 创建提交范围并读取 `sf.TraceID(ctx)`。未设置时由引擎生成。处理器与中间件用 `sf.TraceID(ctx)` 读取当前执行 ID。跨重启排查依赖宿主保留各次运行的日志。

```sh
make trace
make view-trace
```

`make trace` 仅生成文件。`make view-trace` 会重新生成并打开本地查看器。示例测试从 HTTP 发起提交，关闭 SQLite 后用新引擎恢复执行。Go 运行时追踪包含 shardflow.http、shardflow.submit、shardflow.batch 任务和 handle、commit 区间。用 trace_id 对照同一次请求或执行的日志。未内置 OpenTelemetry 导出、远端追踪服务或完整访问审计。追踪文件可能包含源码路径和运行细节，只在受控环境中分析。

## 调度、日志与停机

N 个 Worker 共同处理普通页与重试，最多并行 N 个心跳。另有回收和等待协程。业务回调必须响应取消，业务 I/O 应有超时。快照的 Busy 是本机执行数，Calls 包含重试和中间件拦截，Rejected 统计熔断。每个面板订阅独立拉取快照，需控制连接数量。

默认静默。注入有效日志器后，创建引擎时分配 256 个排队位置，Start 时启动单个写协程。先提交后启动的事件会暂存到启动时。仅提交而从不启动的引擎不会输出这些日志。批次失败先尝试提交，续租失败先取消回调。调度者只尝试入队，已满时丢弃新事件。DroppedLogs 是溢出累计数，LogErrors 是处理器报错或 panic 的累计数。日志等级过滤在消费端执行。它们都随引擎重建归零。

日志只使用固定事件和调度标识。业务错误、堆栈、任务名、游标、单项键不进入日志。传入的 Logger 也应避免附加敏感属性。Worker 编号仅在单引擎内有效。不要用操作系统线程号作为业务标识。

Stop 先取消调度并等待 Worker、心跳与回收协程退出，再停止接收提交日志，关闭队列并等待写协程退出。停机后仍可发布任务，但本机不再收集日志。超时后可再次等待。Go 无法强制终止不响应取消的回调或永久阻塞的日志写入。

## 容量解释

`make capacity` 使用四个 Worker、1,000 个分片和 100,000 条合成计数。每十个分片生成一个独立重试，检查 100 次成功恢复。分别运行内存和内存 SQLite。未模拟真实业务读写，不能据此承诺生产吞吐。提交时会一次构造全部分片，宿主应限制区间与步长，必要时拆成多次任务。
