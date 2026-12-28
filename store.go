package shardflow

import (
	"context"
	"strings"
	"time"
)

// TaskRepository 在多个引擎之间协调分片和单条重试。实现必须支持并发访问，并按传入时间判断租约。
// 续租和提交都要校验 ID、版本、运行状态及有效期。租约到期的瞬间即失效。
type TaskRepository interface {
	// CreateJob 原子发布任务及其全部分片。
	CreateJob(ctx context.Context, name string, specs []SliceSpec, now time.Time) (int64, error)
	// Claim 领取一条已到期的待处理记录。没有可领取记录时返回 [ErrNoAvailableSlice]。
	Claim(ctx context.Context, now time.Time, ttl time.Duration) (Slice, error)
	// Renew 将当前租约延长至 now 加 ttl，失去执行权时返回 [ErrLeaseLost]。
	Renew(ctx context.Context, lease Lease, now time.Time, ttl time.Duration) error
	// Commit 在一次原子操作中更新父记录并写入所有失败项，失去执行权时返回 [ErrLeaseLost]。
	Commit(ctx context.Context, lease Lease, now time.Time, change Checkpoint) error
	// Reap 将到期租约对应的工作重新置为待领取，返回回收数量。
	Reap(ctx context.Context, now time.Time) (int64, error)
	// Job 按任务 ID 汇总进度，找不到时返回 [ErrJobNotFound]。
	Job(ctx context.Context, id int64) (Job, error)
	// Jobs 按 ID 降序返回最多 limit 个任务。before 为 0 表示从最新开始，否则排除该 ID 及更大的 ID。
	Jobs(ctx context.Context, before int64, limit int) ([]Job, error)
}

// Store 是 [TaskRepository] 的兼容别名。
//
// Deprecated: 请使用 [TaskRepository]。
type Store = TaskRepository

// ValidateJob 检查名称、分片数量和各区间的边界。分片之间的覆盖关系由分片器保证。
func ValidateJob(name string, specs []SliceSpec) error {
	if strings.TrimSpace(name) == "" || len(specs) == 0 {
		return invalid("job")
	}
	for _, spec := range specs {
		if spec.Start >= spec.End {
			return invalid("slice bounds")
		}
	}
	return nil
}

// ValidateLeaseTime 检查 ttl 为正且当前时间和到期时间均可用有符号 Unix 纳秒表示。
func ValidateLeaseTime(now time.Time, ttl time.Duration) error {
	if ttl <= 0 || !ValidUnixNano(now) || !ValidUnixNano(now.Add(ttl)) {
		return invalid("lease time")
	}
	return nil
}

// ValidUnixNano 判断 t 转为有符号 Unix 纳秒后能否无损还原。
func ValidUnixNano(t time.Time) bool { return time.Unix(0, t.UnixNano()).Equal(t) }

// ValidStoreTime 保留旧版的时间校验入口。
//
// Deprecated: 请使用 [ValidUnixNano]。
func ValidStoreTime(t time.Time) bool { return ValidUnixNano(t) }

// Validate 检查状态、计数、调度时间和失败项。仓库还需校验租约并禁止重试项派生新的重试项。
func (c Checkpoint) Validate() error {
	if c.Attempt < 0 || c.Processed < 0 || (c.Status != Pending && c.Status != Succeeded && c.Status != Failed) {
		return invalid("checkpoint")
	}
	if c.Status == Pending && !ValidUnixNano(c.ReadyAt) {
		return invalid("checkpoint due time")
	}
	seen := make(map[string]bool, len(c.Items))
	for _, item := range c.Items {
		if item.ID == "" || seen[item.ID] || (item.Status != Pending && item.Status != Failed) || (item.Status == Pending && !ValidUnixNano(item.ReadyAt)) {
			return invalid("failed item")
		}
		seen[item.ID] = true
	}
	return nil
}

// HistoryPruner 是可选的历史清理接口。默认保留全部任务，由调用方决定清理时机。
type HistoryPruner interface {
	// PruneCompleted 按 ID 升序永久删除创建时间早于 createdBefore 的终态任务和全部子项。
	// 成功、失败的任务均可删除，limit 限制任务数，范围为 1 到 1000。
	PruneCompleted(ctx context.Context, createdBefore time.Time, limit int) (int, error)
}

// ValidatePrune 检查清理截止时间和单次允许删除的任务数。
func ValidatePrune(before time.Time, limit int) error {
	if limit < 1 || limit > 1000 || !ValidUnixNano(before) {
		return invalid("history cutoff or limit")
	}
	return nil
}
