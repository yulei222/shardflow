package shardflow

import (
	"context"
	"log/slog"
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
