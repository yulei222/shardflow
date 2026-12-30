# 包职责与调用流程

[快速开始](../README.md#快速开始) · [数据库设计](storage.md) · [HTTP 契约](http.md) · [运行与故障定位](operations.md)

![任务从提交、领取到检查点提交的路径](images/architecture.svg)

## 包与依赖方向

宿主选择驱动和业务处理器，一起传给 `shardflow.New`。根包只导入标准库和 `golang.org/x/time/rate`。驱动与控制台依赖根包，二者可独立使用。

| 入口 | 负责的行为 |
| --- | --- |
| [引擎](../engine.go) | 校验选项，组装中间件，协调提交、启动、查询和停止 |
| [分片器](../slicer.go) 和 [批处理器](../batch.go) | 描述区间、页游标、单条失败和处理结果。业务方负责读写下游 |
| [任务状态仓库](../repository.go) | 约定发布、领取、续租、提交、回收和进度查询。维护器可通过独立的 `HistoryPruner` 显式清理 |
| [driver/memory](../driver/memory/repository.go) | 用互斥锁和[最小堆](../driver/memory/queue.go)协调共享实例，进程退出后状态消失 |
| [driver/sqlite](../driver/sqlite/repository.go) | 用参数化 SQL、版本条件和事务维护内存或文件数据库。文件模式支持重启恢复 |
| [dashboard](../dashboard/handler.go) | 嵌入静态页面，通过 Engine 查询任务并用 [SSE](../dashboard/events.go) 推送快照。写入口只在沙盒注册 |

## 一页数据如何完成

1. `SubmitJob` 在请求上下文内切分全部区间。`CreateJob` 一次发布任务和原分片。调用方收到任务 ID 后即可结束请求。
2. [Worker](../worker.go) 使用独立的领取上下文获取到期记录。只有状态、版本和就绪时间仍匹配才能领取。领取成功后，从执行上下文派生本页的追踪 ID 和取消信号。
3. [心跳](../watchdog.go) 在处理和提交期间续租。续租失败会取消回调。处理器应响应取消，并用业务主键保证重复写入安全。
4. 引擎校验返回值，构造[检查点](../checkpoint.go)。整批错误保留本页游标，按[预算与退避](../retry.go)重新调度或结束。部分失败时，任务及分片的成功增量、下一页游标和单条失败记录[一起提交](storage.md#事务和成功计数)。永久错误、禁用重试或退避后无法表示下一次租约时，失败项直接进入终态。
5. 心跳退出后，Worker 通常会继续领取下一条记录。[排空停机](operations.md#宿主停机顺序)时，引擎先取消领取和回收，已领取的页仍能续租并提交。进程中断后，其他引擎可在租约过期并回收后接管。旧版本无法覆盖新进度。业务写入成功但检查点未提交时可能重放。

## 如何验证

单测与实现同目录。[共享驱动套件](../driver/drivertest/suite.go)由两种驱动各自调用。跨包测试覆盖[双引擎竞争](../tests/integration/concurrency_test.go)、[重启恢复](../tests/integration/recovery_test.go)、[单条重试策略](../tests/integration/retry_test.go)及[日志关联](../tests/integration/trace_test.go)。运行命令见[贡献指南](../CONTRIBUTING.md)。
