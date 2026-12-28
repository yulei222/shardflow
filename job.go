package shardflow

import (
	"context"
	"time"
)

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
	TraceID        string    `json:"traceId,omitempty"`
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

// SliceSpec 描述左闭右开区间 [Start, End)。时间边界使用 Unix 纳秒。
type SliceSpec struct {
	Start, End int64
}

// Lease 用工作记录 ID 和领取版本标识一次领取。每次重新领取都会递增版本，使旧租约失效。
type Lease struct {
	ID, Version int64
}

// Slice 保存工作记录及上次提交的游标。ItemID 非空时，记录代表单条重试。
type Slice struct {
	Lease
	JobID              int64
	TraceID            string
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

// Batch 描述一次处理请求。普通页从 Cursor 开始，最多读取 Limit 条。
// ItemID 非空时只重读该记录，Cursor 仍指向原页，SliceID 可能与原分片不同。
type Batch struct {
	JobID, SliceID int64
	Name           string
	Spec           SliceSpec
	Cursor, ItemID string
	Limit, Attempt int
}

// ItemFailure 标识页内的一条失败记录。ID 必须非空、页内唯一且可用于重新取数，Err 不能为 nil。
type ItemFailure struct {
	ID  string
	Err error
}

// BatchResult 描述一页的处理结果。Count 包含失败项且不能超过 Limit。
// Next 为空表示分片结束，否则游标应向前推进。返回批次错误时整个结果被丢弃。
type BatchResult struct {
	Count    int
	Next     string
	Failures []ItemFailure
}

// BatchHandler 按页处理业务数据。多个 Worker 可并发调用同一实例，处理器应响应取消并支持幂等重放。
type BatchHandler interface {
	// HandleBatch 通过 Failures 返回单条失败项，通过 error 报告整批失败。
	// 单条重试成功时返回 BatchResult{Count: 1}，失败时返回错误。
	HandleBatch(ctx context.Context, batch Batch) (BatchResult, error)
}

// BatchHandlerFunc 将普通函数适配为 [BatchHandler]。
type BatchHandlerFunc func(context.Context, Batch) (BatchResult, error)

// HandleBatch 将当前批次原样传给 f。
func (f BatchHandlerFunc) HandleBatch(ctx context.Context, b Batch) (BatchResult, error) {
	return f(ctx, b)
}

var _ BatchHandler = BatchHandlerFunc(nil)

// FailedItem 与父分片的检查点在同一原子操作中写入。
// 永久错误或禁用重试时，Status 直接设为 [Failed]，否则设为 [Pending]，到达 ReadyAt 后可独立领取。
// Reason 只应保存 [ErrorCode] 返回的诊断码。
type FailedItem struct {
	ID      string
	Status  Status
	ReadyAt time.Time
	Reason  string
}

// Checkpoint 描述一次租约内的状态变更。Processed 是本次新增的成功条数。
// Cursor 保存下一页的起点，Items 中的记录则继承提交前的游标。LastError 只应保存诊断码。
type Checkpoint struct {
	Status    Status
	Cursor    string
	Attempt   int
	ReadyAt   time.Time
	Processed int64
	LastError string
	Items     []FailedItem
}
