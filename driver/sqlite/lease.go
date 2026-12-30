package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	sf "github.com/yulei222/shardflow"
)

// 只有条件更新恰好命中一行才能确认执行权。SQL 执行成功也可能意味着租约已失效。
func checkCAS(result sql.Result, err error) error {
	err = checkOne(result, err)
	if errors.Is(err, errNoChange) {
		return sf.ErrLeaseLost
	}
	if err != nil {
		return fmt.Errorf("update lease: %w", err)
	}
	return nil
}

// Claim 优先领取最早就绪的工作，同一时刻按 ID 排序。竞争失败后重新选择，无可领取记录时返回 ErrNoAvailableSlice。
func (s *TaskRepository) Claim(ctx context.Context, now time.Time, ttl time.Duration) (sf.Slice, error) {
	if err := sf.ValidateLeaseTime(now, ttl); err != nil {
		return sf.Slice{}, err
	}
	var missed sf.Lease
	for {
		var work sf.Slice
		var at int64
		err := s.db.QueryRowContext(ctx, `SELECT s.id,s.version,s.job_id,j.name,s.range_start,s.range_end,
   s.page_cursor,s.item_id,s.attempt,s.ready_at,s.processed,s.last_error
   FROM slices s JOIN jobs j ON s.job_id=j.id
   WHERE s.status=? AND s.ready_at<=? ORDER BY s.ready_at,s.id LIMIT 1`, sf.Pending, now.UnixNano()).
			Scan(&work.ID, &work.Version, &work.JobID, &work.Name, &work.Spec.Start, &work.Spec.End,
				&work.Cursor, &work.ItemID, &work.Attempt, &at, &work.Processed, &work.LastError)
		if errors.Is(err, sql.ErrNoRows) {
			return sf.Slice{}, sf.ErrNoAvailableSlice
		}
		if err != nil {
			return sf.Slice{}, fmt.Errorf("find work: %w", err)
		}
		work.LastError = sf.SafeErrorCode(work.LastError)
		work.ReadyAt = time.Unix(0, at).UTC()
		work.ExpiresAt = now.Add(ttl)
		// 查询只选出候选记录。状态和版本仍匹配时才能领取，防止读到旧页后抢走下一轮工作。
		err = checkOne(s.db.ExecContext(ctx, `UPDATE slices SET status=?,expires_at=?,version=version+1
   WHERE id=? AND status=? AND version=? AND ready_at<=?`,
			sf.Running, work.ExpiresAt.UnixNano(), work.ID, sf.Pending, work.Version, now.UnixNano()))
		// 竞争者领取必定改变版本。同一版本连续未命中说明写入被跳过，交还 Worker 退避。
		if errors.Is(err, errNoChange) && missed != work.Lease {
			missed = work.Lease
			continue
		}
		if err != nil {
			return sf.Slice{}, fmt.Errorf("claim: %w", err)
		}
		work.Version++
		work.Status = sf.Running
		return work, nil
	}
}

// 续租和提交共用同一条件。严格大于当前时间才能写入，与回收时的小于等于互补。
const owned = " WHERE id=? AND status=? AND version=? AND expires_at>?"

// Renew 将有效租约的到期时间更新为 now 加 ttl，版本不符或已过期时返回 ErrLeaseLost。
func (s *TaskRepository) Renew(ctx context.Context, l sf.Lease, now time.Time, ttl time.Duration) error {
	if err := sf.ValidateLeaseTime(now, ttl); err != nil {
		return err
	}
	return checkCAS(s.db.ExecContext(ctx, "UPDATE slices SET expires_at=?"+owned,
		now.Add(ttl).UnixNano(), l.ID, sf.Running, l.Version, now.UnixNano()))
}

// Reap 批量回收已到期的运行记录，保留已提交进度并返回本次回收数量。
func (s *TaskRepository) Reap(ctx context.Context, now time.Time) (int64, error) {
	if !sf.ValidUnixNano(now) {
		return 0, sf.ErrInvalid
	}
	result, err := s.db.ExecContext(ctx, `UPDATE slices SET status=?,ready_at=?,expires_at=0
  WHERE status=? AND expires_at<=?`, sf.Pending, now.UnixNano(), sf.Running, now.UnixNano())
	if err != nil {
		return 0, fmt.Errorf("reap: %w", err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("reaped rows: %w", err)
	}
	return n, nil
}
