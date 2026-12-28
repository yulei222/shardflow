package shardflow

import "context"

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
