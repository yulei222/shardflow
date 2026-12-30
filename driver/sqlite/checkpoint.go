package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"

	sf "github.com/yulei222/shardflow"
)

// Commit 校验执行权，并在同一事务内推进游标、累计成功数和写入失败项。
// 任一子项插入失败都会回滚父记录，防止游标越过尚未保存的失败项。
func (s *TaskRepository) Commit(ctx context.Context, l sf.Lease, now time.Time, c sf.Checkpoint) error {
	if !sf.ValidUnixNano(now) {
		return sf.ErrInvalid
	}
	if err := c.Validate(); err != nil {
		return err
	}
	return s.write(ctx, "checkpoint", func(tx *sql.Tx) error {
		return checkpoint(ctx, tx, l, now, c)
	})
}

func checkpoint(ctx context.Context, tx *sql.Tx, l sf.Lease, now time.Time, c sf.Checkpoint) error {
	var job, start, end int64
	var cursor, itemID string
	// 单条重试成功必须增加 1，零增量成功也要读取记录类型。
	if len(c.Items) > 0 || c.Processed > 0 || c.Status == sf.Succeeded {
		err := tx.QueryRowContext(ctx, "SELECT job_id,range_start,range_end,page_cursor,item_id FROM slices"+owned,
			l.ID, sf.Running, l.Version, now.UnixNano()).Scan(&job, &start, &end, &cursor, &itemID)
		if errors.Is(err, sql.ErrNoRows) {
			return sf.ErrLeaseLost
		}
		if err != nil {
			return fmt.Errorf("read parent: %w", err)
		}
		if itemID != "" && (len(c.Items) > 0 ||
			(c.Status == sf.Succeeded && c.Processed != 1) || (c.Status != sf.Succeeded && c.Processed != 0)) {
			return sf.ErrInvalid
		}
	}
	if c.Processed > 0 {
		// 在加法之前检查任务总数，防止 SQLite 把溢出的整数提升为浮点数。
		// 后续租约更新或子项插入失败时，这次增量也随事务回滚。
		err := checkOne(tx.ExecContext(ctx, "UPDATE jobs SET processed=processed+? WHERE id=? AND processed<=?",
			c.Processed, job, math.MaxInt64-c.Processed))
		if errors.Is(err, errNoChange) {
			// 只有确认剩余容量不足时才允许 Worker 补写失败终态。
			var total int64
			if err := tx.QueryRowContext(ctx, "SELECT processed FROM jobs WHERE id=?", job).Scan(&total); err != nil {
				return fmt.Errorf("verify progress limit: %w", err)
			}
			if total > math.MaxInt64-c.Processed {
				return sf.ErrProgressOverflow
			}
		}
		if err != nil {
			return fmt.Errorf("advance job progress: %w", err)
		}
	}
	err := checkCAS(tx.ExecContext(ctx, `UPDATE slices SET status=?,page_cursor=?,attempt=?,ready_at=?,
  processed=processed+?,last_error=?,expires_at=0`+owned, c.Status, c.Cursor, c.Attempt,
		c.ReadyAt.UnixNano(), c.Processed, sf.SafeErrorCode(c.LastError), l.ID, sf.Running, l.Version, now.UnixNano()))
	if err != nil {
		return fmt.Errorf("checkpoint: %w", err)
	}
	for _, item := range c.Items {
		err := checkOne(tx.ExecContext(ctx, `INSERT INTO slices(job_id,range_start,range_end,page_cursor,
   item_id,attempt,status,ready_at,last_error) VALUES(?,?,?,?,?,?,?,?,?)`,
			job, start, end, cursor, item.ID, 1, item.Status, item.ReadyAt.UnixNano(), sf.SafeErrorCode(item.Reason)))
		if err != nil {
			return fmt.Errorf("insert failed item: %w", err)
		}
	}
	return nil
}
