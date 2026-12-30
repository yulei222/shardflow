package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"time"

	sf "github.com/yulei222/shardflow"
)

// CreateJob 将任务和所有原分片写入同一事务，任一分片写入失败时整体回滚。
func (s *TaskRepository) CreateJob(ctx context.Context, name string, specs []sf.SliceSpec, now time.Time) (int64, error) {
	if err := sf.ValidateJob(name, specs); err != nil {
		return 0, err
	}
	if !sf.ValidUnixNano(now) {
		return 0, sf.ErrInvalid
	}
	var id int64
	err := s.write(ctx, "job", func(tx *sql.Tx) error {
		var err error
		id, err = insertJob(ctx, tx, name, specs, now)
		return err
	})
	if err != nil {
		return 0, err
	}
	return id, nil
}

func insertJob(ctx context.Context, tx *sql.Tx, name string, specs []sf.SliceSpec, now time.Time) (int64, error) {
	result, err := tx.ExecContext(ctx, "INSERT INTO jobs(name,created_at,total) VALUES(?,?,?)", name, now.UnixNano(), len(specs))
	if err := checkOne(result, err); err != nil {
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
	defer func() { _ = stmt.Close() }()
	for _, spec := range specs {
		if err := checkOne(stmt.ExecContext(ctx, id, spec.Start, spec.End, sf.Pending, now.UnixNano())); err != nil {
			return 0, fmt.Errorf("insert slice: %w", err)
		}
	}
	return id, nil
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
	rows, err := s.db.QueryContext(ctx, `SELECT j.id,j.name,j.created_at,j.total,
 SUM(CASE WHEN s.item_id='' AND s.status='pending' THEN 1 ELSE 0 END),
 SUM(CASE WHEN s.item_id='' AND s.status='running' THEN 1 ELSE 0 END),
 SUM(CASE WHEN s.item_id='' AND s.status='succeeded' THEN 1 ELSE 0 END),
 SUM(CASE WHEN s.item_id='' AND s.status='failed' THEN 1 ELSE 0 END),
 SUM(CASE WHEN s.item_id<>'' AND s.status IN ('pending','running') THEN 1 ELSE 0 END),
 SUM(CASE WHEN s.item_id<>'' AND s.status='succeeded' THEN 1 ELSE 0 END),
 SUM(CASE WHEN s.item_id<>'' AND s.status='failed' THEN 1 ELSE 0 END),
 j.processed,
 COALESCE((SELECT x.last_error FROM slices x WHERE x.job_id=j.id AND x.last_error<>'' ORDER BY x.id DESC LIMIT 1),'')
 FROM (SELECT id,name,created_at,total,processed FROM jobs j WHERE id BETWEEN ? AND ? ORDER BY id DESC LIMIT ?) j
 JOIN slices s ON s.job_id=j.id GROUP BY j.id,j.name,j.created_at,j.total,j.processed ORDER BY j.id DESC`, lo, hi, limit)
	if err != nil {
		return nil, fmt.Errorf("query jobs: %w", err)
	}
	defer func() { _ = rows.Close() }() // 遍历结束后统一检查 rows.Err。
	out := make([]sf.Job, 0)
	for rows.Next() {
		var j sf.Job
		var created int64
		if err := rows.Scan(&j.ID, &j.Name, &created, &j.Total, &j.Pending, &j.Running, &j.Succeeded,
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
