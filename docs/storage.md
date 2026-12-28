# 任务状态、恢复与保留

[架构](../README.md#整体架构) · [数据库设计](sqlite-schema.svg) · [建表脚本](../store/sqlite/schema.sql) · [共享契约](../store/storetest/suite.go)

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

## 一致性边界

引擎传入有符号 Unix 纳秒时间，多进程需要同步时钟。处理器按业务键幂等写入。外部成功而检查点未提交时，下次可能重放。非空 Next 应持续前进。Count 包含失败项，页内失败 ID 要唯一。单条失败重试只允许一个业务 ID，不再派生下一层。终态可能含失败，必须同时检查 Failed 和 RetryFailed。

SQL 固定表名、列和排序规则，值通过占位符传递。用 ExecContext、QueryContext 和 BeginTx，检查行数和迭代错误。连接路径必须来自可信配置。内置驱动只保存分类错误码。任务名、游标和单项键应使用不含敏感内容的标识。

## 驱动和重启

- 共享同一个 memory 实例可以协调多个引擎。就绪队列按最小堆组织，汇总和清理要扫描记录。进程退出后状态丢失。
- sqlite.Open 使用单连接池、外键、5 秒 busy timeout 和 IMMEDIATE 事务。数据库文件可以在本机多进程共享。重启时打开同一文件并启动兼容处理器，避免再次提交相同任务。内存 SQLite 随连接关闭而消失。
- 新库的 jobs.trace_id 保存提交链路。jobs 与 slices 主键使用 AUTOINCREMENT，防止清理后旧租约错误命中新记录。旧版文件保持原结构，仍支持领取、提交和查询。没有 trace_id 时不持久化追踪 ID，主键可能复用时拒绝清理。
- sqlite.New(db) 为外部连接池保留基础 SQL 接口，不假定新字段或 ID 策略。需要持久化追踪与历史清理时使用 sqlite.Open 和新库。MySQL 没有经过实库验证。

## 清理历史

默认保留所有历史，不启动清理定时器。内置驱动实现独立的 [HistoryPruner](../store.go)。调用方在维护窗口调用 `repo.PruneCompleted(ctx, createdBefore, limit)`，返回实际清理的任务数及错误。只在已明确保留策略且已归档所需记录后调用。

- 按**创建时间**严格早于截止点筛选，按任务 ID 升序，每次 1–1000 个任务。一个刚结束的长任务可能已经满足时间条件。
- 清理包括成功和失败的终态任务及其全部子项。存在 pending 或 running 的原分片或重试时整个任务保留。清理不可撤销，没有公开 HTTP 删除端点。
- SQLite 在同一写事务内选择任务并依次移除工作记录、任务记录。释放的页可供后续写入使用，文件大小不保证立即缩小。旧库或未验证的外部池返回 sqlite.ErrPruneUnsupported。
- 任务数限制不等于明细行数限制。大任务宜小批执行并核对返回值。用 [生命周期测试](../store/lifecycle_test.go) 验证时间边界、活跃重试保护、清理后的分页及 ID 隔离。
