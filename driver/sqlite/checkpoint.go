package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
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
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin checkpoint: %w", err)
	}
	defer tx.Rollback()
	var job, start, end int64
	var cursor, itemID string
	// 单条重试必须从原页取数，因此先读取旧游标，再将父记录推进到下一页。
	if len(c.Items) > 0 {
		err := tx.QueryRowContext(ctx, "SELECT job_id,range_start,range_end,page_cursor,item_id FROM slices"+owned,
			l.ID, sf.Running, l.Version, now.UnixNano()).Scan(&job, &start, &end, &cursor, &itemID)
		if errors.Is(err, sql.ErrNoRows) {
			return sf.ErrLeaseLost
		}
		if err != nil {
			return fmt.Errorf("read parent: %w", err)
		}
		if itemID != "" {
			return sf.ErrInvalid
		}
	}
	err = checkCAS(tx.ExecContext(ctx, `UPDATE slices SET status=?,page_cursor=?,attempt=?,ready_at=?,
  processed=processed+?,last_error=?,expires_at=0`+owned, c.Status, c.Cursor, c.Attempt,
		c.ReadyAt.UnixNano(), c.Processed, sf.SafeErrorCode(c.LastError), l.ID, sf.Running, l.Version, now.UnixNano()))
	if err != nil {
		return fmt.Errorf("checkpoint: %w", err)
	}
	for _, item := range c.Items {
		_, err := tx.ExecContext(ctx, `INSERT INTO slices(job_id,range_start,range_end,page_cursor,
   item_id,attempt,status,ready_at,last_error) VALUES(?,?,?,?,?,?,?,?,?)`,
			job, start, end, cursor, item.ID, 1, item.Status, item.ReadyAt.UnixNano(), sf.SafeErrorCode(item.Reason))
		if err != nil {
			return fmt.Errorf("insert failed item: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit page: %w", err)
	}
	return nil
}
