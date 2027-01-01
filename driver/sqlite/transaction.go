package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"
)

// write 在清理完成前独占连接。提交遇锁时，database/sql 已结束 Tx，SQLite 却可能仍保留未提交的事务。
func (s *TaskRepository) write(ctx context.Context, operation string, apply func(*sql.Tx) error) (err error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("connect for %s: %w", operation, err)
	}
	// 事务结果已确定，丢弃坏连接后 Close 可能返回 ErrConnDone。
	defer func() { _ = conn.Close() }()
	// 仅事务生命周期与请求取消脱钩，避免后台回滚吞掉驱动错误。取连接和执行 SQL 仍使用 ctx。
	tx, err := conn.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return fmt.Errorf("begin %s: %w", operation, err)
	}
	committing := false
	defer func() {
		if rb := tx.Rollback(); !committing && rb != nil {
			err = discard(conn, err, rb)
		}
	}()
	if err := apply(tx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("cancel %s: %w", operation, err)
	}
	committing = true
	if err := tx.Commit(); err != nil {
		cause := fmt.Errorf("commit %s: %w", operation, err)
		// 驱动已尝试提交，必须在原连接上清理，不能依赖已取消的请求或重放业务写入。
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, rb := conn.ExecContext(cleanup, "ROLLBACK"); rb != nil {
			return discard(conn, cause, rb)
		}
		return cause
	}
	return nil
}

var errNoChange = errors.New("sqlite: no row affected")

// SQLite 触发器可静默跳过写入。只有实际命中预期行数才允许提交。
func checkOne(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("check affected rows: %w", err)
	}
	if n == 0 {
		return errNoChange
	}
	if n != 1 {
		return fmt.Errorf("expected one affected row, got %d", n)
	}
	return nil
}

// 回滚失败时连接状态未知。通知连接池丢弃它，并保留原始操作及清理错误。
func discard(conn *sql.Conn, cause, rollback error) error {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	return errors.Join(cause, fmt.Errorf("rollback: %w", rollback))
}
