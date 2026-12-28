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
	rand.Read(id[:])
	return context.WithValue(ctx, traceKey{}, hex.EncodeToString(id[:]))
}

// TraceID 返回上下文中的追踪 ID。分片器、中间件和处理器可用它关联一次提交。
// 上下文未设置追踪 ID 或恢复的旧记录缺少该字段时返回空字符串。
func TraceID(ctx context.Context) string {
	id, _ := ctx.Value(traceKey{}).(string)
	return id
}

func validTrace(id string) string {
	if len(id) != 32 || id == "00000000000000000000000000000000" {
		return ""
	}
	for _, c := range id {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return ""
		}
	}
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
