package shardflow

import "time"

// Status 表示原分片或单条重试的当前状态。
type Status string

const (
	// Pending 表示等待领取，到达 ReadyAt 后才能执行。
	Pending Status = "pending"
	// Running 表示已经领取，过期后可被回收。
	Running Status = "running"
	// Succeeded 表示本条工作成功结束，独立失败项仍可能在重试。
	Succeeded Status = "succeeded"
	// Failed 表示永久失败或重试次数已耗尽。
	Failed Status = "failed"
)

// Job 分别汇总原分片和单条重试。Total 只计原分片，RetryPending 包含等待中和执行中的重试。
// Processed 累计成功记录数。Name 是业务路由键，LastError 仅包含诊断码。
type Job struct {
	ID             int64     `json:"id"`
	Name           string    `json:"name"`
	CreatedAt      time.Time `json:"createdAt"`
	Total          int64     `json:"total"`
	Pending        int64     `json:"pending"`
	Running        int64     `json:"running"`
	Succeeded      int64     `json:"succeeded"`
	Failed         int64     `json:"failed"`
	RetryPending   int64     `json:"retryPending"`
	RetrySucceeded int64     `json:"retrySucceeded"`
	RetryFailed    int64     `json:"retryFailed"`
	Processed      int64     `json:"processed"`
	LastError      string    `json:"lastError,omitempty"`
}

// Done 报告所有分片和独立重试是否均已结束。判断全部成功还需检查 Failed 和 RetryFailed 均为零。
func (j Job) Done() bool {
	return j.Total > 0 && j.Total == j.Succeeded+j.Failed && j.RetryPending == 0
}

// Lease 用工作记录 ID 和领取版本标识一次领取。每次重新领取都会递增版本，使旧租约失效。
type Lease struct {
	ID, Version int64
}

// Slice 保存工作记录及上次提交的游标。ItemID 非空时，记录代表单条重试。
type Slice struct {
	Lease
	JobID              int64
	Name               string
	Spec               SliceSpec
	Cursor             string
	ItemID             string
	Attempt            int
	Status             Status
	ReadyAt, ExpiresAt time.Time
	Processed          int64
	LastError          string
}
