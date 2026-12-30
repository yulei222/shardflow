package shardflow

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

const (
	codePanic    = "callback_panic"
	codeInvalid  = "invalid_argument"
	codeCircuit  = "circuit_open"
	codeMissing  = "job_not_found"
	codeLease    = "lease_lost"
	codeTimeout  = "timeout"
	codeCanceled = "canceled"
	codeFatal    = "fatal"
	codeRetry    = "retryable"
	codeUnknown  = "unknown"
)

// SafeErrorCode 只保留引擎已知的诊断码，空字符串表示无错误。未识别的文本统一映射为 unknown。
func SafeErrorCode(code string) string {
	switch code {
	case "", codePanic, codeInvalid, codeCircuit, codeMissing, codeLease, codeTimeout, codeCanceled, codeFatal, codeRetry:
		return code
	default:
		return codeUnknown
	}
}

// ErrorCode 返回固定诊断码，不格式化原始错误。重试决策应使用 [IsFatal]。
func ErrorCode(err error) string {
	var c *classified
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrCallbackPanic):
		return codePanic
	case errors.Is(err, ErrInvalid):
		return codeInvalid
	case errors.Is(err, ErrCircuitOpen):
		return codeCircuit
	case errors.Is(err, ErrJobNotFound):
		return codeMissing
	case errors.Is(err, ErrLeaseLost):
		return codeLease
	case errors.Is(err, context.DeadlineExceeded):
		return codeTimeout
	case errors.Is(err, context.Canceled):
		return codeCanceled
	case errors.As(err, &c):
		if d, ok := c.cause.(diagnostic); ok {
			return d.code
		}
		if c.fatal {
			return codeFatal
		}
		return codeRetry
	default:
		return codeUnknown
	}
}

// 日志仅使用调度标识，不把业务上下文、批次数据或错误原文传给宿主的日志处理器。
type logScope struct {
	traceID         string
	worker, attempt int
	job             int64
	lease           Lease
}

const logCapacity = 256

// 队列只保存已过滤的值，避免持有原始错误或请求上下文。
type logEvent struct {
	at            time.Time
	level         slog.Level
	message, code string
	scope         logScope
	count         int64
}

// 消费协程与引擎一起启动。停机时先等待调度协程退出，再停止接收提交日志。
func (e *Engine) startLogs() func() {
	queue := e.logs
	if queue == nil {
		return func() {}
	}
	h := e.cfg.logger.Handler()
	done := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		defer close(done)
		for event := range queue {
			if !event.write(ctx, h) {
				e.logErrors.Add(1)
			}
		}
	}()
	return func() {
		e.mu.Lock()
		e.logs = nil
		e.mu.Unlock()
		close(queue)
		cancel() // 通知处理器开始停机，写协程仍会消费剩余事件。
		<-done
	}
}

// SubmitJob 可以与停机并发。锁只保护队列交接，不在锁内读取时钟或调用日志处理器。
func (e *Engine) logSubmission(ctx context.Context, id int64) {
	if e.cfg.logger.Handler() == slog.DiscardHandler {
		return
	}
	event := logEvent{at: e.cfg.clock.Now(), level: slog.LevelInfo, message: "job submitted",
		scope: logScope{job: id, traceID: TraceID(ctx)}}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.logs != nil {
		e.enqueue(event)
	}
}

// 队列满时丢弃新事件并计数，避免慢日志写入阻塞 Worker、心跳和租约回收。
func (e *Engine) enqueue(event logEvent) {
	select {
	case e.logs <- event:
	default:
		e.droppedLogs.Add(1)
	}
}

func (e *Engine) logFailure(level slog.Level, event string, scope logScope, err error) {
	if err == nil || e.logs == nil {
		return
	}
	e.enqueue(logEvent{at: e.cfg.clock.Now(), level: level, message: event, scope: scope, code: ErrorCode(err)})
}

func (e *Engine) logReclaimed(n int64) {
	if e.logs != nil {
		e.enqueue(logEvent{at: e.cfg.clock.Now(), level: slog.LevelInfo, message: "reclaimed slices", count: n})
	}
}

// 仅在写协程中调用宿主的 Enabled 和 Handle。处理器自身出错只计数，避免递归写日志。
func (event logEvent) write(ctx context.Context, h slog.Handler) (ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	if !h.Enabled(ctx, event.level) {
		return true
	}
	record := slog.NewRecord(event.at, event.level, event.message, 0)
	if event.count > 0 {
		record.AddAttrs(slog.Int64("count", event.count))
	} else if event.code != "" {
		record.AddAttrs(slog.String("error_code", event.code))
	}
	scope := event.scope
	if scope.traceID != "" {
		record.AddAttrs(slog.String("trace_id", scope.traceID))
	}
	if scope.worker != 0 {
		record.AddAttrs(slog.Int("worker_id", scope.worker))
	}
	if scope.job != 0 {
		record.AddAttrs(slog.Int64("job_id", scope.job))
	}
	if scope.lease.ID != 0 {
		record.AddAttrs(slog.Int64("slice_id", scope.lease.ID),
			slog.Int64("lease_version", scope.lease.Version), slog.Int("attempt", scope.attempt))
	}
	return h.Handle(ctx, record) == nil
}
