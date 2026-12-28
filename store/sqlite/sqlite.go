// Package sqlite 提供纯 Go 的 SQLite 任务状态仓库。内置建表脚本仅适用于 SQLite。
// 其他数据库需自行提供驱动、表结构并验证 SQL 兼容性。
package sqlite

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	sf "github.com/yulei222/shardflow"
	_ "modernc.org/sqlite"
)

//go:embed schema.sql
var schema string

// TaskRepository 用数据库事务保存任务进度，通过带版本条件的更新协调多个执行者。
type TaskRepository struct {
	db               *sql.DB
	traced, prunable bool
}

// Store 是 [TaskRepository] 的兼容别名。
//
// Deprecated: 请使用 [TaskRepository]。
type Store = TaskRepository

// ErrPruneUnsupported 表示无法确认主键不会复用，因此拒绝清理历史任务。
var ErrPruneUnsupported = errors.New("sqlite: pruning requires Open and non-reusable IDs")

var _ sf.HistoryPruner = (*TaskRepository)(nil)
var _ sf.TaskRepository = (*TaskRepository)(nil)

// Open 打开受信任的 SQLite 文件路径或 :memory:，初始化缺失的表和索引。
// 每个连接池只使用一个连接。IMMEDIATE 事务在读取旧游标前取得写权限，避免并发写入改变父记录。
// 调用方应在引擎停止后调用 [TaskRepository.Close]。
func Open(ctx context.Context, path string) (*TaskRepository, error) {
	if path == "" {
		return nil, sf.ErrInvalid
	}
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	db, err := sql.Open("sqlite", path+sep+"_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)&_txlock=immediate")
	if err != nil {
		return nil, fmt.Errorf("open SQLite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	db.SetConnMaxIdleTime(0)
	if _, err := db.ExecContext(ctx, schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("initialize schema: %w", err)
	}
	repo := New(db)
	// 建表语句不会升级旧表。分别探测追踪列和主键策略，避免清理后复用 ID 使旧租约误中新记录。
	if err := db.QueryRowContext(ctx, `SELECT
    EXISTS(SELECT 1 FROM pragma_table_info('jobs') WHERE name='trace_id'),
    (SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('jobs','slices')
        AND instr(upper(sql),'INTEGER PRIMARY KEY AUTOINCREMENT')>0)=2`).Scan(&repo.traced, &repo.prunable); err != nil {
		db.Close()
		return nil, fmt.Errorf("inspect schema: %w", err)
	}
	return repo, nil
}

// New 包装由调用方配置并建好表的连接池。此入口不探测表结构，禁用追踪 ID 持久化和历史清理。
func New(db *sql.DB) *TaskRepository { return &TaskRepository{db: db} }

// Close 关闭底层连接池，包括通过 [New] 传入的连接池。关闭前应停止所有使用它的引擎。
func (s *TaskRepository) Close() error {
	if err := s.db.Close(); err != nil {
		return fmt.Errorf("close task repository: %w", err)
	}
	return nil
}

// CreateJob 将任务和所有原分片写入同一事务，任一分片写入失败时整体回滚。
func (s *TaskRepository) CreateJob(ctx context.Context, name string, specs []sf.SliceSpec, now time.Time) (int64, error) {
	if err := sf.ValidateJob(name, specs); err != nil {
		return 0, err
	}
	if !sf.ValidUnixNano(now) {
		return 0, sf.ErrInvalid
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin job: %w", err)
	}
	defer tx.Rollback()
	stmtJob := "INSERT INTO jobs(name,created_at,total) VALUES(?,?,?)"
	args := []any{name, now.UnixNano(), len(specs)}
	if s.traced {
		stmtJob = "INSERT INTO jobs(name,created_at,total,trace_id) VALUES(?,?,?,?)"
		args = append(args, sf.TraceID(ctx))
	}
	result, err := tx.ExecContext(ctx, stmtJob, args...)
	if err != nil {
		return 0, fmt.Errorf("insert job: %w", err)
	}
	id, err := result.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("job ID: %w", err)
	}
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO slices(job_id,range_start,range_end,status,ready_at)
 VALUES(?,?,?,?,?)`)
	if err != nil {
		return 0, fmt.Errorf("prepare slices: %w", err)
	}
	defer stmt.Close()
	for _, spec := range specs {
		if _, err := stmt.ExecContext(ctx, id, spec.Start, spec.End, sf.Pending, now.UnixNano()); err != nil {
			return 0, fmt.Errorf("insert slice: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("publish job: %w", err)
	}
	return id, nil
}

// 只有条件更新恰好命中一行才能确认执行权。SQL 执行成功也可能意味着租约已失效。
func checkCAS(result sql.Result, err error) error {
	if err != nil {
		return fmt.Errorf("update lease: %w", err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("lease rows: %w", err)
	}
	if n != 1 {
		return sf.ErrLeaseLost
	}
	return nil
}

// 追踪列只能取预定义的 SQL 表达式。旧表用空字符串补齐查询结果，不拼接外部输入。
func (s *TaskRepository) traceColumn() string {
	if s.traced {
		return "j.trace_id"
	}
	return "''"
}

// Claim 优先领取最早就绪的工作，同一时刻按 ID 排序。竞争失败后重新选择，无可领取记录时返回 ErrNoAvailableSlice。
func (s *TaskRepository) Claim(ctx context.Context, now time.Time, ttl time.Duration) (sf.Slice, error) {
	if err := sf.ValidateLeaseTime(now, ttl); err != nil {
		return sf.Slice{}, err
	}
	for {
		var work sf.Slice
		var at int64
		err := s.db.QueryRowContext(ctx, `SELECT s.id,s.version,s.job_id,j.name,`+s.traceColumn()+`,s.range_start,s.range_end,
   s.page_cursor,s.item_id,s.attempt,s.ready_at,s.processed,s.last_error
   FROM slices s JOIN jobs j ON s.job_id=j.id
   WHERE s.status=? AND s.ready_at<=? ORDER BY s.ready_at,s.id LIMIT 1`, sf.Pending, now.UnixNano()).
			Scan(&work.ID, &work.Version, &work.JobID, &work.Name, &work.TraceID, &work.Spec.Start, &work.Spec.End,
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
		err = checkCAS(s.db.ExecContext(ctx, `UPDATE slices SET status=?,expires_at=?,version=version+1
   WHERE id=? AND status=? AND version=? AND ready_at<=?`,
			sf.Running, work.ExpiresAt.UnixNano(), work.ID, sf.Pending, work.Version, now.UnixNano()))
		if errors.Is(err, sf.ErrLeaseLost) {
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

// Job 按 ID 汇总原分片与单条重试的进度，任务不存在或已清理时返回 ErrJobNotFound。
func (s *TaskRepository) Job(ctx context.Context, id int64) (sf.Job, error) {
	if id < 1 {
		return sf.Job{}, sf.ErrJobNotFound
	}
	jobs, err := s.page(ctx, id, id, 1)
	if err != nil {
		return sf.Job{}, fmt.Errorf("job: %w", err)
	}
	if len(jobs) == 0 {
		return sf.Job{}, sf.ErrJobNotFound
	}
	return jobs[0], nil
}

// Jobs 按 ID 降序返回最多 limit 个任务。before 为 0 时从最新开始，否则仅返回更小的 ID。
func (s *TaskRepository) Jobs(ctx context.Context, before int64, limit int) ([]sf.Job, error) {
	if limit < 1 || before < 0 {
		return nil, sf.ErrInvalid
	}
	hi := int64(math.MaxInt64)
	if before > 0 {
		hi = before - 1
	}
	return s.page(ctx, 1, hi, limit)
}

// 先按任务 ID 分页，再聚合页内的分片和重试。若在关联后限制行数，任务的汇总结果可能不完整。
func (s *TaskRepository) page(ctx context.Context, lo, hi int64, limit int) ([]sf.Job, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT j.id,j.name,j.created_at,j.total,j.trace_id,
 SUM(CASE WHEN s.item_id='' AND s.status='pending' THEN 1 ELSE 0 END),
 SUM(CASE WHEN s.item_id='' AND s.status='running' THEN 1 ELSE 0 END),
 SUM(CASE WHEN s.item_id='' AND s.status='succeeded' THEN 1 ELSE 0 END),
 SUM(CASE WHEN s.item_id='' AND s.status='failed' THEN 1 ELSE 0 END),
 SUM(CASE WHEN s.item_id<>'' AND s.status IN ('pending','running') THEN 1 ELSE 0 END),
 SUM(CASE WHEN s.item_id<>'' AND s.status='succeeded' THEN 1 ELSE 0 END),
 SUM(CASE WHEN s.item_id<>'' AND s.status='failed' THEN 1 ELSE 0 END),
 SUM(s.processed),
 COALESCE((SELECT x.last_error FROM slices x WHERE x.job_id=j.id AND x.last_error<>'' ORDER BY x.id DESC LIMIT 1),'')
 FROM (SELECT id,name,created_at,total,`+s.traceColumn()+` AS trace_id FROM jobs j WHERE id BETWEEN ? AND ? ORDER BY id DESC LIMIT ?) j
 JOIN slices s ON s.job_id=j.id GROUP BY j.id,j.name,j.created_at,j.total,j.trace_id ORDER BY j.id DESC`, lo, hi, limit)
	if err != nil {
		return nil, fmt.Errorf("query jobs: %w", err)
	}
	defer rows.Close()
	out := make([]sf.Job, 0)
	for rows.Next() {
		var j sf.Job
		var created int64
		if err := rows.Scan(&j.ID, &j.Name, &created, &j.Total, &j.TraceID, &j.Pending, &j.Running, &j.Succeeded,
			&j.Failed, &j.RetryPending, &j.RetrySucceeded, &j.RetryFailed, &j.Processed, &j.LastError); err != nil {
			return nil, fmt.Errorf("scan job: %w", err)
		}
		j.LastError = sf.SafeErrorCode(j.LastError)
		j.CreatedAt = time.Unix(0, created).UTC()
		out = append(out, j)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate jobs: %w", err)
	}
	return out, nil
}
