# 控制台 HTTP 契约

[中文首页](../README.md) · [实现](../dashboard/handler.go) · [协议测试](../dashboard/handler_test.go)

`dashboard.NewHandler(engine)` 提供只读路由。挂载到子目录时使用 `http.StripPrefix`，从末尾带斜杠的入口访问。仅沙盒通过 `NewSandboxHandler` 注入写入能力。生产宿主需要自行配置鉴权和访问范围。

| 资源 | 方法 | 语义 |
| --- | --- | --- |
| `api/jobs` | GET | 降序任务页，空页返回 `{"jobs":[]}` |
| `api/jobs/{id}` | GET | 按正 int64 ID 查询快照，未找到返回 404 |
| `api/snapshot` | GET | 本机指标与同一页任务 |
| `api/events` | GET | SSE 立即发送快照，随后每 500 ms 更新最新 20 个任务 |
| `api/jobs` | POST | 沙盒提交 `{"count":20000}`，201 返回 ID 及相对 Location |
| `api/faults` | GET、PUT | 沙盒查询或替换故障开关 slow、partial、outage |

每个响应通过 `X-Trace-ID` 返回服务端生成的本次请求标识。客户端传入的同名头会被忽略。任务对象、快照及 SSE 不包含追踪字段。按任务 ID [关联提交与执行日志](operations.md)。

## 请求边界

- GET 支持 HEAD。集合与快照接受 `before` 和 `limit`。before 默认 0，从最新开始，其余取严格小于该正整数的 ID。用最后一个 ID 请求下一页。limit 默认 20，范围 1–100。重复、未知、空值或编码错误的分页参数返回 400。其他路由忽略未使用的查询参数。
- [沙盒写入校验](../dashboard/validation.go)要求 application/json，最大 1024 字节。只接受一个对象，拒绝未知、重复、null 和错误类型的字段。count 范围 1–100000。POST 重放可创建第二个任务。PUT 省略的开关重置为 false。
- 任务名在公开响应中固定为空，错误仅保留分类码。快照及事件流的 droppedLogs、logErrors 是本机累计计数。一个 SSE 连接对应一个刷新循环，建议限制订阅数并关闭代理缓冲。

## 错误响应

使用 `application/problem+json`，提供 type、title、status 和固定 detail。400 表示参数错误，404 表示未知资源，405 附带 Allow，413 表示请求体过大，415 表示介质类型不支持。429 返回 Retry-After，503 表示服务暂不可用。创建请求中断后应先核对任务进度，避免重复提交。
