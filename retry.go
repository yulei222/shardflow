package shardflow

import (
	"math/rand/v2"
	"time"
)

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
