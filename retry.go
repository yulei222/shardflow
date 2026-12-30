package shardflow

import (
	"math/rand/v2"
	"time"
)

// 重试保留上次提交的游标，与普通页共享 Worker。将下次执行时间写入仓库，
// 进程重启后也能继续调度，无需为每条失败记录创建定时器。
func (e *Engine) retry(s Slice, err error) Checkpoint {
	status, readyAt := e.retryAt(e.cfg.clock.Now(), s.Attempt, err)
	c := Checkpoint{Status: status, Attempt: s.Attempt, Cursor: s.Cursor, LastError: ErrorCode(err), ReadyAt: readyAt}
	if status == Pending {
		c.Attempt++
	}
	return c
}

// 整批和单条失败共用退避边界。到期时间或下一次租约无法持久化时直接记录终态，
// 避免非法检查点反复被拒绝，导致每次租约回收后都从同一尝试次数重放。
func (e *Engine) retryAt(now time.Time, attempt int, err error) (Status, time.Time) {
	if attempt < e.cfg.retries && !IsFatal(err) {
		if due := now.Add(e.backoff(attempt)); ValidateLeaseTime(due, e.cfg.ttl) == nil {
			return Pending, due
		}
	}
	return Failed, now
}

// 先限制指数增长以防时长溢出，再从上限的一半到上限之间随机取值，分散同时到期的重试。
func (e *Engine) backoff(attempt int) time.Duration {
	d := e.cfg.base
	for ; attempt > 0 && d < e.cfg.cap; attempt-- {
		d += min(d, e.cfg.cap-d)
	}
	return d - time.Duration(rand.Int64N(int64(d/2)+1))
}
