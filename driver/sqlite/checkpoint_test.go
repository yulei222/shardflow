package sqlite_test

import (
	"database/sql"
	"errors"
	"math"
	"path/filepath"
	"sync"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/sqlite"
	driver "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// 绕过 Job 的汇总逻辑，直接在同一个读快照中核对任务和明细。
func checkProgress(t *testing.T, db *sql.DB, id, want int64) {
	t.Helper()
	var total, detail int64
	err := db.QueryRowContext(t.Context(), `SELECT j.processed,SUM(s.processed)
		FROM jobs j JOIN slices s ON j.id=s.job_id WHERE j.id=? GROUP BY j.id,j.processed`, id).Scan(&total, &detail)
	if err != nil || total != want || detail != want {
		t.Fatalf("job=%d sum=%d want=%d err=%v", total, detail, want, err)
	}
}

// 两个独立连接池各持一份有效租约，任务只剩一条可用计数。
func TestConcurrentProgressLimit(t *testing.T) {
	ctx, now := t.Context(), time.Now()
	path := filepath.Join(t.TempDir(), "limit.db")
	repos := []*sqlite.TaskRepository{open(t, path), open(t, path)}
	specs := []sf.SliceSpec{{End: 1}, {Start: 1, End: 2}, {Start: 2, End: 3}}
	id, err := repos[0].CreateJob(ctx, "limit", specs, now)
	if err != nil {
		t.Fatal(err)
	}
	claim := func(r *sqlite.TaskRepository) sf.Lease {
		t.Helper()
		w, err := r.Claim(ctx, now, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return w.Lease
	}
	if err := repos[0].Commit(ctx, claim(repos[0]), now, sf.Checkpoint{Status: sf.Succeeded, Processed: math.MaxInt64 - 1}); err != nil {
		t.Fatal(err)
	}
	leases := []sf.Lease{claim(repos[0]), claim(repos[1])}
	var results [2]error
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, r := range repos {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results[i] = r.Commit(ctx, leases[i], now, sf.Checkpoint{Status: sf.Succeeded, Processed: 1})
		}()
	}
	close(start)
	wg.Wait()
	rejected := 0
	if results[0] == nil {
		rejected = 1
	}
	if results[1-rejected] != nil || !errors.Is(results[rejected], sf.ErrInvalid) {
		t.Fatal(results)
	}
	db := openDB(t, path)
	checkProgress(t, db, id, math.MaxInt64)
	if err := repos[rejected].Commit(ctx, leases[rejected], now, sf.Checkpoint{Status: sf.Failed}); err != nil {
		t.Fatal(err)
	}
	if j, err := open(t, path).Job(ctx, id); err != nil || !j.Done() || j.Processed != math.MaxInt64 || j.Failed != 1 || j.Succeeded != 2 {
		t.Fatal(j, err)
	}
}

// TestCheckpointRollback 在父记录和首个子项写入后使第二次插入失败，验证回滚后原租约仍能提交。
func TestCheckpointRollback(t *testing.T) {
	ctx, now := t.Context(), time.Now()
	path := filepath.Join(t.TempDir(), "rollback.db")
	open(t, path)
	db := openDB(t, path)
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
	checkProgress(t, db, id, 0)
	c.Items[1].Reason = "retryable"
	if err := s.Commit(ctx, w.Lease, now, c); err != nil {
		t.Fatal(err)
	}
	j, err = s.Job(ctx, id)
	if err != nil || j.RetryPending != 2 || j.Processed != 1 || j.Succeeded != 1 {
		t.Fatalf("replay %+v %v", j, err)
	}
	checkProgress(t, db, id, 1)
}
