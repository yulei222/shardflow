# 贡献指南

需要 Go 1.24 或更新版本和 Make。首次构建需要下载 go.mod 中的依赖。SQLite 使用纯 Go 驱动。运行竞态检测时还需要受支持的平台和 C 工具链。

`make lint` 和 `make check` 需要 golangci-lint v2。CI 在 Go 1.24 上使用 [v2.8.0](https://github.com/golangci/golangci-lint/releases/tag/v2.8.0)。可将匹配本机平台的二进制放在 PATH 中，或通过 `make check GOLANGCI_LINT="/path/to/golangci-lint"` 指定位置。运行 SDK 和普通测试无需安装检查器。

## Go 注释

生产代码、测试、基准和示例都用中文写说明性注释。注释独立成行，紧贴对应声明、字段、语句或代码块上方，与代码同级缩进。不要在代码行尾追加说明。

导出声明的文档注释以标识符开头，说明调用者需要知道的约束。实现注释优先解释操作顺序和失败边界。例如，[Worker](worker.go) 在读取续租结果前必须等待心跳退出。

```go
// 心跳协程可能写入 lateLoss，等它退出后再读取。
<-done
```

保留 `//go:embed` 和 `//nolint` 的格式及作用范围。示例的 `// Output:` 保留在函数末尾。调整公开注释后，用 `go doc` 检查显示效果。

## 本地验证

| 命令 | 覆盖内容 |
| --- | --- |
| `make unit` | 根包、驱动、控制台和示例的包内测试 |
| `make integration` | 跨引擎、跨驱动、重启恢复和 HTTP 日志关联 |
| `make verify-recovery` | 验证 SQLite 文件重开、提交遇锁、回滚、并发计数和重试恢复 |
| `make verify` | 检查格式、模块校验和、依赖差异和 vet |
| `make lint` | 执行[静态检查](.golangci.yml) |
| `make check` | 运行 verify、lint 和不使用测试缓存的普通测试 |
| `make race` | 全包竞态检测，根包和集成测试同时运行 goleak |
| `make stress` | 随机顺序执行五轮全包竞态测试，失败时保留 shuffle 种子 |
| `make bench` | [流式内存与并发基准](README.md#实测-benchmark)及两个驱动的串行基准 |
| `CGO_ENABLED=0 make test` | 纯 Go 构建与测试 |
| `make capacity` | 两种驱动的大批量发布和执行检查 |
| `make demo` | 按日对账示例 |
| `make run-sandbox` | 只监听本机的交互面板 |

数据库测试遵循[验证用库约定](docs/demo.md#验证用库)。需要文件锁或重启时，在 `t.TempDir()` 中创建独立 SQLite 文件，不读取业务连接配置。

提交前检查 `git status --short`。不要附带真实请求、连接参数、本机配置、数据库、追踪文件或客户数据。复现问题优先提供合成输入和可运行的最小测试。

### 停机和检查点回归

在仓库根目录运行以下两组测试。第一组核对[停机顺序](docs/operations.md#宿主停机顺序)和回调错误树的遍历上限。第二组在两个驱动上核对[单条重试与计数溢出](docs/storage.md#事务和成功计数)，包括拒绝写入后能否使用原租约提交。

```sh
go test -race -count=1 -run '^Test(StoppedEngine|ShutdownDrainsCurrentPage|ShutdownInterrupted|CallbackErrorTraversal)$' .
go test -race -count=1 -run '^TestTaskRepository$/(bad_checkpoint_preserves_lease_and_progress|progress_overflow)' ./driver/memory ./driver/sqlite
```

## 修改边界

- 单测与被测代码同目录，按主题命名为 `*_test.go`。优先从外部测试包验证公开行为。需要访问私有状态时使用同包测试。跨模块场景归入 [tests/integration](tests/integration)。
- 根包定义调用方需要的接口。驱动和控制台依赖根包，核心调度不导入具体适配器。
- 变更任务状态时，在 [共享测试](driver/drivertest/suite.go) 同时覆盖内存和 SQLite。验证失败后的可见状态、过期边界和重复操作。
- 并发测试用注入时钟和通道控制顺序。新增协程应有退出信号、等待路径和容量限制。
- SQL 固定表名与列名，参数绑定传入值。事务失败回滚。每次领取、续租及提交都要确认影响行数。
- 修改 [HTTP 契约](docs/http.md) 时覆盖错误码、响应头和挂载前缀。新增诊断字段须通过隐私测试。
- 变更说明写清问题、复现、预期行为与兼容性。更新对应文档及 [更新记录](CHANGELOG.md)。
