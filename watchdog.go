package shardflow

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"time"
)

// 续租失败时先取消当前批次。业务回调可能忽略取消，因此仓库仍须拒绝过期提交。
func (e *Engine) heartbeat(ctx context.Context, scope logScope, cancel context.CancelFunc) {
	t := e.cfg.clock.NewTicker(e.cfg.ttl / 3)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
			if err := e.repository.Renew(ctx, scope.lease, e.cfg.clock.Now(), e.cfg.ttl); err != nil {
				if ctx.Err() == nil {
					cancel()
					e.logFailure(slog.LevelWarn, "renew lease", scope, err)
				}
				return
			}
		}
	}
}

// 启动时立即扫描一次，让重启前已到期的工作无需再等一个回收周期。
func (e *Engine) reaper(ctx context.Context) {
	t := e.cfg.clock.NewTicker(e.cfg.ttl / 3)
	defer t.Stop()
	for ctx.Err() == nil {
		n, err := e.repository.Reap(ctx, e.cfg.clock.Now())
		if err != nil && ctx.Err() == nil {
			e.logFailure(slog.LevelError, "reap expired leases", logScope{}, err)
		}
		if n > 0 {
			e.logReclaimed(n)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C():
		}
	}
}

// 重试保留上次提交的游标，与普通页共享 Worker。将下次执行时间写入仓库，
// 进程重启后也能继续调度，无需为每条失败记录创建定时器。
func (e *Engine) retry(s Slice, err error) Checkpoint {
	c := Checkpoint{Status: Failed, Attempt: s.Attempt, Cursor: s.Cursor, LastError: ErrorCode(err), ReadyAt: e.cfg.clock.Now()}
	if !IsFatal(err) && s.Attempt < e.cfg.retries {
		c.Status = Pending
		c.Attempt++
		c.ReadyAt = c.ReadyAt.Add(e.backoff(s.Attempt))
	}
	return c
}

// 先限制指数增长以防时长溢出，再从上限的一半到上限之间随机取值，分散同时到期的重试。
func (e *Engine) backoff(attempt int) time.Duration {
	d := e.cfg.base
	for ; attempt > 0 && d < e.cfg.cap; attempt-- {
		d += min(d, e.cfg.cap-d)
	}
	return d - time.Duration(rand.Int64N(int64(d/2)+1))
}
