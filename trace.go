package shardflow

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"runtime/trace"
)

type traceKey struct{}

// NewTrace 返回带有新随机追踪 ID 的子上下文。每次调用都会生成新 ID，不沿用客户端请求头。
func NewTrace(ctx context.Context) context.Context {
	var id [16]byte
	_, _ = rand.Read(id[:]) // Go 1.24 起 Read 保证填满且不返回错误。
	return context.WithValue(ctx, traceKey{}, hex.EncodeToString(id[:]))
}

// TraceID 返回上下文中的追踪 ID。分片器使用提交请求的 ID，每次领取工作后中间件和处理器共用新的执行 ID。
// 上下文未设置追踪 ID 时返回空字符串。
func TraceID(ctx context.Context) string {
	id, _ := ctx.Value(traceKey{}).(string)
	return id
}

func traceTask(ctx context.Context, name string) (context.Context, func()) {
	if !trace.IsEnabled() {
		return ctx, func() {}
	}
	ctx, task := trace.NewTask(ctx, name)
	trace.Log(ctx, "trace_id", TraceID(ctx))
	return ctx, task.End
}
