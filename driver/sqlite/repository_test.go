package sqlite_test

import (
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/drivertest"
	"github.com/yulei222/shardflow/driver/sqlite"
)

func open(t testing.TB, path string) *sqlite.TaskRepository {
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

func openDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

func TestTaskRepository(t *testing.T) {
	drivertest.Run(t, func(t *testing.T) sf.TaskRepository { return open(t, ":memory:") })
}

func BenchmarkPage(b *testing.B) {
	ctx, now := b.Context(), time.Now()
	s := open(b, ":memory:")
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
	db := openDB(t, path)
	var matches int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM slices WHERE job_id=? AND last_error=?", id, "unknown").Scan(&matches); err != nil || matches != 2 {
		t.Fatal("unexpected diagnostic on disk", err)
	}
	// 模拟外部写入的未分类诊断文本。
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
