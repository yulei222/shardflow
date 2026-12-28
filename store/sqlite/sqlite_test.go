package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/store/sqlite"
	"github.com/yulei222/shardflow/store/storetest"
	driver "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

func TestSharedEngines(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "shared.db")
	var single, pages atomic.Int32
	handle := sf.BatchHandlerFunc(func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
		if b.ItemID != "" {
			single.Add(1)
			return sf.BatchResult{Count: 1}, nil
		}
		pages.Add(1)
		if b.Cursor == "" {
			return sf.BatchResult{Count: 2, Next: "second", Failures: []sf.ItemFailure{
				{ID: fmt.Sprint(b.Spec.Start), Err: sf.Retryable(fmt.Errorf("transient"))},
			}}, nil
		}
		return sf.BatchResult{Count: 2}, nil
	})
	var engines [2]*sf.Engine
	for i := range engines {
		e, err := sf.New(open(t, path), handle, sf.WithWorkers(2), sf.WithBatchSize(2),
			sf.WithPollInterval(5*time.Millisecond), sf.WithRetry(1, time.Millisecond, time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		if err := e.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer e.Stop(context.Background())
		engines[i] = e
	}
	id, err := engines[0].SubmitJob(ctx, "shared", sf.IDRangeSlicer{Start: 0, End: 40, Step: 4})
	if err != nil {
		t.Fatal(err)
	}
	poll := time.NewTicker(5 * time.Millisecond)
	defer poll.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-poll.C:
			j, err := engines[1].Job(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			if j.Done() {
				if j.Processed != 40 || j.Succeeded != 10 || j.RetrySucceeded != 10 || single.Load() != 10 || pages.Load() != 20 {
					t.Fatalf("shared progress %+v, calls %d/%d", j, pages.Load(), single.Load())
				}
				return
			}
		}
	}
}

func open(t *testing.T, path string) *sqlite.TaskRepository {
	t.Helper()
	s, err := sqlite.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func TestTaskRepository(t *testing.T) {
	storetest.Run(t, func(t *testing.T) sf.TaskRepository { return open(t, ":memory:") })
}

func TestFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")
	ctx, now := t.Context(), time.Now()
	a, b := open(t, path), open(t, path)
	if _, err := a.CreateJob(ctx, "shared", []sf.SliceSpec{{Start: 0, End: 100}}, now); err != nil {
		t.Fatal(err)
	}
	storetest.Contend(t, now, a, b)
	later := now.Add(time.Minute)
	if n, err := b.Reap(ctx, later); n != 1 || err != nil {
		t.Fatalf("reap %d %v", n, err)
	}
	w, err := a.Claim(ctx, later, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	c := sf.Checkpoint{Status: sf.Pending, Cursor: "50", ReadyAt: later, Processed: 50}
	if err := b.Commit(ctx, w.Lease, later, c); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	w, err = open(t, path).Claim(ctx, later, time.Minute)
	if err != nil || w.Cursor != "50" || w.Processed != 50 {
		t.Fatalf("restart %+v %v", w, err)
	}
}

func BenchmarkPage(b *testing.B) {
	ctx, now := b.Context(), time.Now()
	s, err := sqlite.Open(ctx, ":memory:")
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	if _, err := s.CreateJob(ctx, "bench", []sf.SliceSpec{{Start: 0, End: 100}}, now); err != nil {
		b.Fatal(err)
	}
	c := sf.Checkpoint{Status: sf.Pending, ReadyAt: now, Processed: 100}
	b.ReportAllocs()
	for b.Loop() {
		work, err := s.Claim(ctx, now, time.Minute)
		if err != nil {
			b.Fatal(err)
		}
		if err := s.Commit(ctx, work.Lease, now, c); err != nil {
			b.Fatal(err)
		}
	}
}

// TestCheckpointRollback 在父记录和首个子项写入后使第二次插入失败，验证回滚后原租约仍能提交。
func TestCheckpointRollback(t *testing.T) {
	ctx, now := t.Context(), time.Now()
	path := filepath.Join(t.TempDir(), "rollback.db")
	open(t, path)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	db.SetConnMaxIdleTime(0)
	// 临时触发器仅对这条测试连接生效。
	if _, err := db.ExecContext(ctx, `CREATE TEMP TRIGGER fail_second BEFORE INSERT ON slices
 WHEN NEW.last_error='fatal' BEGIN SELECT RAISE(ABORT,'injected failure'); END`); err != nil {
		t.Fatal(err)
	}
	s := sqlite.New(db)
	id, err := s.CreateJob(ctx, "atomic", []sf.SliceSpec{{Start: 1, End: 4}}, now)
	if err != nil {
		t.Fatal(err)
	}
	w, err := s.Claim(ctx, now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	c := sf.Checkpoint{Status: sf.Succeeded, Processed: 1, Items: []sf.FailedItem{
		{ID: "2", Status: sf.Pending, ReadyAt: now},
		{ID: "3", Status: sf.Pending, Reason: "fatal", ReadyAt: now},
	}}
	var cause *driver.Error
	if err := s.Commit(ctx, w.Lease, now, c); !errors.As(err, &cause) || cause.Code() != sqlite3.SQLITE_CONSTRAINT_TRIGGER {
		t.Fatalf("expected injected failure: %v", err)
	}
	j, err := s.Job(ctx, id)
	if err != nil || j.Running != 1 || j.Processed != 0 || j.RetryPending != 0 {
		t.Fatalf("partial checkpoint %+v %v", j, err)
	}
	c.Items[1].Reason = "retryable"
	if err := s.Commit(ctx, w.Lease, now, c); err != nil {
		t.Fatal(err)
	}
	j, err = s.Job(ctx, id)
	if err != nil || j.RetryPending != 2 || j.Processed != 1 || j.Succeeded != 1 {
		t.Fatalf("replay %+v %v", j, err)
	}
}

func TestRetryAfterRestart(t *testing.T) {
	ctx, now := t.Context(), time.Unix(1700000000, 0)
	path := filepath.Join(t.TempDir(), "retry.db")
	a := open(t, path)
	id, err := a.CreateJob(ctx, "resume", []sf.SliceSpec{{End: 20}}, now)
	if err != nil {
		t.Fatal(err)
	}
	w, err := a.Claim(ctx, now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Commit(ctx, w.Lease, now, sf.Checkpoint{Status: sf.Pending, Cursor: "page-2", Processed: 10, ReadyAt: now}); err != nil {
		t.Fatal(err)
	}
	w, err = a.Claim(ctx, now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	due := now.Add(time.Second)
	c := sf.Checkpoint{Status: sf.Succeeded, Processed: 9, Items: []sf.FailedItem{{ID: "13", Status: sf.Pending, Reason: "timeout", ReadyAt: due}}}
	if err := a.Commit(ctx, w.Lease, now, c); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	b := open(t, path)
	if _, err := b.Claim(ctx, due.Add(-1), time.Minute); !errors.Is(err, sf.ErrNoAvailableSlice) {
		t.Fatal(err)
	}
	retry, err := b.Claim(ctx, due, time.Minute)
	if err != nil || retry.ItemID != "13" || retry.Attempt != 1 || retry.Cursor != "page-2" || retry.LastError != "timeout" {
		t.Fatal(retry, err)
	}
	if err := b.Commit(ctx, retry.Lease, due, sf.Checkpoint{Status: sf.Succeeded, Processed: 1}); err != nil {
		t.Fatal(err)
	}
	if j, err := b.Job(ctx, id); err != nil || !j.Done() || j.Processed != 20 || j.RetrySucceeded != 1 || j.LastError != "" {
		t.Fatal(j, err)
	}
}

// TestBoundTextRoundTrip 验证业务标识按原值读回，诊断字段只保留错误码。
func TestBoundTextRoundTrip(t *testing.T) {
	ctx, now := t.Context(), time.Unix(1700000000, 0)
	path := filepath.Join(t.TempDir(), "binding.db")
	repo := open(t, path)
	const name = "O'Reilly 的订单 / ?"
	const cursor = "page '42'; ?"
	const item = "工单 'A' / ?"
	const reason = "can't deliver; check \"address\""
	id, err := repo.CreateJob(ctx, name, []sf.SliceSpec{{Start: 1, End: 4}}, now)
	if err != nil {
		t.Fatal(err)
	}
	first, err := repo.Claim(ctx, now, time.Minute)
	if err != nil || first.Name != name {
		t.Fatal(first, err)
	}
	if err := repo.Commit(ctx, first.Lease, now, sf.Checkpoint{Status: sf.Pending, Cursor: cursor, ReadyAt: now, Processed: 1}); err != nil {
		t.Fatal(err)
	}
	second, err := repo.Claim(ctx, now, time.Minute)
	if err != nil || second.Cursor != cursor {
		t.Fatal(second, err)
	}
	change := sf.Checkpoint{Status: sf.Succeeded, Processed: 1, LastError: reason, Items: []sf.FailedItem{{ID: item, Status: sf.Pending, ReadyAt: now, Reason: reason}}}
	if err := repo.Commit(ctx, second.Lease, now, change); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var stored int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM slices WHERE job_id=? AND last_error=?", id, "unknown").Scan(&stored); err != nil || stored != 2 {
		t.Fatal("unexpected diagnostic on disk", err)
	}
	// 模拟旧版写入的未分类诊断文本。
	if _, err := db.ExecContext(ctx, "UPDATE slices SET last_error=? WHERE item_id=?", reason, item); err != nil {
		t.Fatal(err)
	}
	child, err := repo.Claim(ctx, now, time.Minute)
	if err != nil || child.ItemID != item || child.LastError != "unknown" || child.Cursor != cursor {
		t.Fatal(child, err)
	}
	job, err := repo.Job(ctx, id)
	if err != nil || job.Name != name || job.LastError != "unknown" || job.Processed != 2 {
		t.Fatal(job, err)
	}
}
