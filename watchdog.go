package shardflow

import (
	"context"
	"log/slog"
)

// 正常停止时结束续租。续租失败交给执行方取消批次，并结合提交结果判断是否失去租约。
func (e *Engine) heartbeat(ctx context.Context, lease Lease) error {
	t := e.cfg.clock.NewTicker(e.cfg.ttl / 3)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C():
			if err := e.repository.Renew(ctx, lease, e.cfg.clock.Now(), e.cfg.ttl); err != nil {
				// 停机或提交结束只解释本轮取消，不能掩盖同时返回的仓库异常。
				if canceled := ctx.Err(); canceled != nil && soleCause(err, canceled) {
					return nil
				}
				return err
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
