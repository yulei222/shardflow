package shardflow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/trace"
)

func (e *Engine) worker(ctx context.Context, workerID int) {
	ticker := e.cfg.clock.NewTicker(e.cfg.poll)
	defer ticker.Stop()
	for ctx.Err() == nil {
		s, err := e.repository.Claim(ctx, e.cfg.clock.Now(), e.cfg.ttl)
		if err == nil {
			e.busy.Add(1)
			run := NewTrace(ctx)
			scope := logScope{worker: workerID, job: s.JobID, lease: s.Lease, attempt: s.Attempt, traceID: TraceID(run)}
			batchErr, commitErr := e.execute(run, s, scope)
			e.busy.Add(-1)
			// 在提交检查点并回收心跳协程后再报告错误，避免日志处理延迟影响续租。
			if batchErr != nil {
				e.logFailure(slog.LevelWarn, "batch failed", scope, batchErr)
			}
			if commitErr != nil {
				e.logFailure(slog.LevelError, "commit checkpoint", scope, commitErr)
			}
			continue
		}
		if !errors.Is(err, ErrNoAvailableSlice) && ctx.Err() == nil {
			e.logFailure(slog.LevelError, "claim slice", logScope{worker: workerID}, err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C():
		}
	}
}

// 每次领取只执行一页。心跳覆盖业务调用和检查点提交，返回前必须等待心跳退出。
func (e *Engine) execute(ctx context.Context, s Slice, scope logScope) (batchErr, commitErr error) {
	if ctx.Err() != nil || !e.cfg.clock.Now().Before(s.ExpiresAt) {
		return
	}
	ctx, end := traceTask(ctx, "shardflow.batch")
	defer end()
	if trace.IsEnabled() {
		trace.Logf(ctx, "lease", "worker=%d job=%d slice=%d version=%d attempt=%d", scope.worker, s.JobID, s.ID, s.Version, s.Attempt)
	}
	run, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); e.heartbeat(run, scope, cancel) }()
	defer func() { cancel(); <-done }()
	b := Batch{JobID: s.JobID, SliceID: s.ID, Name: s.Name, Spec: s.Spec, Cursor: s.Cursor,
		ItemID: s.ItemID, Limit: e.cfg.batchSize, Attempt: s.Attempt}
	if b.ItemID != "" {
		b.Limit = 1
	}
	e.calls.Add(1)
	handle := trace.StartRegion(run, "shardflow.handle")
	// 限流、熔断和业务处理都使用同一个可取消的上下文。
	change, err := e.invoke(run, b)
	handle.End()
	if run.Err() != nil {
		return
	}
	if err != nil {
		if errors.Is(err, ErrCircuitOpen) {
			e.rejected.Add(1)
		}
		// 整批失败时保留上次提交的游标，丢弃本次回调返回的进度。
		change = e.retry(s, err)
	}
	commit := trace.StartRegion(run, "shardflow.commit")
	// 取消信号和提交可能同时发生，最终写入权限由仓库在提交时校验。
	commitErr = e.repository.Commit(run, s.Lease, e.cfg.clock.Now(), change)
	commit.End()
	if e.logs != nil && err == nil && commitErr == nil {
		e.enqueue(logEvent{at: e.cfg.clock.Now(), level: slog.LevelDebug, message: "checkpoint committed", scope: scope})
	}
	if trace.IsEnabled() {
		trace.Logf(run, "checkpoint", "status=%s error=%s", change.Status, ErrorCode(commitErr))
	}
	if run.Err() != nil {
		commitErr = nil
	}
	return err, commitErr
}

func (e *Engine) invoke(ctx context.Context, b Batch) (change Checkpoint, err error) {
	defer recoverCallback(&err)
	r, err := e.handler.HandleBatch(ctx, b)
	if err != nil {
		return Checkpoint{}, fmt.Errorf("handle batch: %w", privateCause{err})
	}
	if r.Count < 0 || r.Count > b.Limit || len(r.Failures) > r.Count ||
		(r.Next != "" && r.Next == b.Cursor) || (b.ItemID != "" && (r.Next != "" || r.Count != 1)) {
		return Checkpoint{}, Fatal(invalid("batch result"))
	}
	now := e.cfg.clock.Now()
	// 原页只累加成功数。单条重试成功时再计入对应记录，避免重复统计。
	change = Checkpoint{Status: Succeeded, Cursor: r.Next, ReadyAt: now, Processed: int64(r.Count - len(r.Failures))}
	if r.Next != "" {
		change.Status = Pending
	}
	seen := make(map[string]bool, len(r.Failures))
	for _, f := range r.Failures {
		if f.ID == "" || f.Err == nil || seen[f.ID] {
			return Checkpoint{}, Fatal(invalid("item failure"))
		}
		if b.ItemID != "" {
			// 同一条记录的再次失败沿用已有重试记录，避免递归派生新的子项。
			if f.ID != b.ItemID {
				return Checkpoint{}, Fatal(invalid("retry ID"))
			}
			return Checkpoint{}, fmt.Errorf("retry item: %w", privateCause{f.Err})
		}
		seen[f.ID] = true
		item := FailedItem{ID: f.ID, Status: Pending, Reason: ErrorCode(f.Err), ReadyAt: now.Add(e.backoff(0))}
		if IsFatal(f.Err) || e.cfg.retries == 0 {
			item.Status = Failed
		}
		change.Items = append(change.Items, item)
	}
	return change, nil
}
