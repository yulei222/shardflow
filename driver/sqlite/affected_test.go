package sqlite

import (
	"context"
	"errors"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
)

// 领取被静默跳过后，同一版本仍是队首。仓库应返回错误，不能一直把它当成竞争。
func TestIgnoredClaim(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	r, err := Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer checkCleanup(t, r.Close)
	now := time.Now()
	id, err := r.CreateJob(ctx, "claim", []sf.SliceSpec{{End: 1}}, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.db.ExecContext(ctx, "CREATE TEMP TRIGGER skip BEFORE UPDATE ON slices BEGIN SELECT RAISE(IGNORE); END"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Claim(ctx, now, time.Minute); !errors.Is(err, errNoChange) {
		t.Fatalf("ignored claim: %v", err)
	}
	if j, err := r.Job(ctx, id); err != nil || j.Pending != 1 || j.Running != 0 {
		t.Fatal(j, err)
	}
}

// RAISE(IGNORE) 跳过当前行且不返回 SQL 错误。验证仓库不会把未完成的写入当作成功。
func TestIgnoredWrite(t *testing.T) {
	for _, tc := range []struct{ name, trigger string }{
		{"job", "CREATE TEMP TRIGGER skip BEFORE INSERT ON jobs BEGIN SELECT RAISE(IGNORE); END"},
		{"slice", "CREATE TEMP TRIGGER skip BEFORE INSERT ON slices WHEN NEW.range_start=1 BEGIN SELECT RAISE(IGNORE); END"},
		{"counter", "CREATE TEMP TRIGGER skip BEFORE UPDATE OF processed ON jobs BEGIN SELECT RAISE(IGNORE); END"},
		{"child", "CREATE TEMP TRIGGER skip BEFORE INSERT ON slices WHEN NEW.item_id='second' BEGIN SELECT RAISE(IGNORE); END"},
		{"prune slice", "CREATE TEMP TRIGGER skip BEFORE DELETE ON slices WHEN OLD.range_start=1 BEGIN SELECT RAISE(IGNORE); END"},
		{"prune job", "CREATE TEMP TRIGGER skip BEFORE DELETE ON jobs WHEN OLD.name='sample' BEGIN SELECT RAISE(IGNORE); END"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, now := t.Context(), time.Now()
			r, err := Open(ctx, ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer checkCleanup(t, r.Close)
			// 先提交一个任务，检查被忽略的 INSERT 不会沿用上一次的 ID，
			// 清理第二个任务失败时也必须恢复第一个任务。
			first, err := r.CreateJob(ctx, "first", []sf.SliceSpec{{End: 1}}, now)
			if err != nil {
				t.Fatal(err)
			}
			w, err := r.Claim(ctx, now, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if err := r.Commit(ctx, w.Lease, now, sf.Checkpoint{Status: sf.Succeeded, Processed: 1}); err != nil {
				t.Fatal(err)
			}
			if _, err := r.db.ExecContext(ctx, tc.trigger); err != nil {
				t.Fatal(err)
			}
			specs := []sf.SliceSpec{{End: 1}, {Start: 1, End: 2}}
			id, err := r.CreateJob(ctx, "sample", specs, now)
			if tc.name == "job" || tc.name == "slice" {
				if err == nil || id != 0 {
					t.Errorf("published incomplete job %d err=%v", id, err)
				}
				var n int
				if err := r.db.QueryRowContext(ctx, "SELECT (SELECT COUNT(*) FROM jobs)+COUNT(*) FROM slices").Scan(&n); err != nil || n != 2 {
					t.Fatal(n, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for range specs {
				w, err := r.Claim(ctx, now, time.Minute)
				if err != nil {
					t.Fatal(err)
				}
				c := sf.Checkpoint{Status: sf.Succeeded, Processed: 1}
				if tc.name == "child" || tc.name == "counter" {
					c.Items = []sf.FailedItem{{ID: "first", Status: sf.Failed}, {ID: "second", Status: sf.Failed}}
					err = r.Commit(ctx, w.Lease, now, c)
					if err == nil || errors.Is(err, sf.ErrProgressOverflow) {
						t.Errorf("incorrect write result: %v", err)
					}
					j, err := r.Job(ctx, id)
					if err != nil || j.Processed != 0 || j.Running != 1 || j.RetryFailed != 0 {
						t.Fatal(j, err)
					}
					if err := r.Commit(ctx, w.Lease, now, sf.Checkpoint{Status: sf.Failed}); err != nil {
						t.Fatalf("lease lost after rollback: %v", err)
					}
					return
				}
				if err := r.Commit(ctx, w.Lease, now, c); err != nil {
					t.Fatal(err)
				}
			}
			if n, err := r.PruneCompleted(ctx, now.Add(time.Second), 2); err == nil || n != 0 {
				t.Errorf("partial prune count=%d err=%v", n, err)
			}
			if j, err := r.Job(ctx, first); err != nil || j.Succeeded != 1 || j.Processed != 1 {
				t.Fatal(j, err)
			}
			if j, err := r.Job(ctx, id); err != nil || j.Succeeded != 2 || j.Processed != 2 {
				t.Fatal(j, err)
			}
		})
	}
}
