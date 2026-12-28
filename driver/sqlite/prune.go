package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	sf "github.com/yulei222/shardflow"
)

// PruneCompleted 永久删除创建时间早于 before 的终态任务及其全部子项，最多删除 limit 个任务。
// 筛选和删除共用一个 IMMEDIATE 事务。通过 New 包装的外部连接池返回 [ErrPruneUnsupported]。
func (s *TaskRepository) PruneCompleted(ctx context.Context, before time.Time, limit int) (int, error) {
	if err := sf.ValidatePrune(before, limit); err != nil {
		return 0, err
	}
	if !s.prunable {
		return 0, ErrPruneUnsupported
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin prune: %w", err)
	}
	defer tx.Rollback()
	// 只认可建表模板中首列 ID 的自增声明，避免将其他列或注释中的关键字误判为主键约束。
	var protected int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_schema
		WHERE type='table' AND name IN ('jobs','slices')
		AND ltrim(substr(sql, instr(sql, '(') + 1), char(9,10,13,32))
		    LIKE 'id INTEGER PRIMARY KEY AUTOINCREMENT,%'`).Scan(&protected); err != nil {
		return 0, fmt.Errorf("verify prune keys: %w", err)
	}
	if protected != 2 {
		return 0, ErrPruneUnsupported
	}
	ids, err := completed(ctx, tx, before, limit)
	if err != nil {
		return 0, err
	}
	for _, id := range ids {
		if _, err := tx.ExecContext(ctx, "DELETE FROM slices WHERE job_id=?", id); err != nil {
			return 0, fmt.Errorf("prune work: %w", err)
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM jobs WHERE id=?", id); err != nil {
			return 0, fmt.Errorf("prune job: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit prune: %w", err)
	}
	return len(ids), nil
}

// 同时检查原分片和独立重试，任何待领取或运行中的工作都会阻止清理整个任务。
func completed(ctx context.Context, tx *sql.Tx, before time.Time, limit int) ([]int64, error) {
	rows, err := tx.QueryContext(ctx, `SELECT j.id FROM jobs j WHERE j.created_at<?
        AND NOT EXISTS (SELECT 1 FROM slices s WHERE s.job_id=j.id AND s.status IN (?,?))
        ORDER BY j.id LIMIT ?`, before.UnixNano(), sf.Pending, sf.Running, limit)
	if err != nil {
		return nil, fmt.Errorf("select terminal jobs: %w", err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("read job ID: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list terminal jobs: %w", err)
	}
	return ids, nil
}
