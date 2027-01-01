package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	driver "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

func checkCleanup(t *testing.T, cleanup func() error) {
	t.Helper()
	if err := cleanup(); err != nil {
		t.Error(err)
	}
}

// 在最后一条写入之后取消，覆盖 database/sql 自动回滚和显式清理之间的竞争。
func TestTransactionCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r, err := Open(ctx, filepath.Join(t.TempDir(), "cancel.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer checkCleanup(t, r.Close)
	now, specs := time.Now(), []sf.SliceSpec{{End: 1}}
	err = r.write(ctx, "cancel", func(tx *sql.Tx) error {
		_, err := insertJob(ctx, tx, "unfinished", specs, now)
		cancel()
		return err
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if jobs, err := r.Jobs(t.Context(), 0, 10); err != nil || len(jobs) != 0 {
		t.Fatal(jobs, err)
	}
	if _, err := r.CreateJob(t.Context(), "next", specs, now); err != nil {
		t.Fatal(err)
	}
}

func TestRollbackFailure(t *testing.T) {
	ctx, now := t.Context(), time.Now()
	r, err := Open(ctx, filepath.Join(t.TempDir(), "discard.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer checkCleanup(t, r.Close)
	// 触发器先让 SQLite 自行回滚，随后 Tx.Rollback 会因事务已结束而失败。
	if _, err := r.db.ExecContext(ctx, `CREATE TEMP TRIGGER reject_insert BEFORE INSERT ON slices
		BEGIN SELECT RAISE(ROLLBACK,'forced rollback'); END`); err != nil {
		t.Fatal(err)
	}
	specs := []sf.SliceSpec{{End: 1}}
	id, err := r.CreateJob(ctx, "unfinished", specs, now)
	var cause *driver.Error
	if id != 0 || !errors.As(err, &cause) || cause.Code() != sqlite3.SQLITE_CONSTRAINT_TRIGGER ||
		!strings.Contains(err.Error(), "rollback:") {
		t.Fatalf("missing write or rollback error: id=%d err=%v", id, err)
	}
	// 临时触发器随连接销毁。如果连接被复用，下次发布会再次失败。
	if _, err := r.CreateJob(ctx, "next", specs, now); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := r.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM jobs").Scan(&n); err != nil || n != 1 {
		t.Fatal(n, err)
	}
}

// 在回滚日志模式下持有独立读锁。写事务可以修改数据，但提交时无法升级为独占锁。
func commitWhileReading(t *testing.T, reader *sql.DB, write func() error) int {
	t.Helper()
	ctx := t.Context()
	tx, err := reader.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer checkCleanup(t, tx.Rollback)
	var count int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM slices").Scan(&count); err != nil {
		t.Fatal(err)
	}
	err = write()
	var cause *driver.Error
	if !errors.As(err, &cause) || cause.Code() != sqlite3.SQLITE_BUSY ||
		!strings.HasPrefix(err.Error(), "commit ") {
		t.Fatalf("expected SQLITE_BUSY during commit, got %v", err)
	}
	return count
}

// TestCommitBusy 验证发布、检查点和清理在 COMMIT 失败后不会污染连接池。
func TestCommitBusy(t *testing.T) {
	for op, after := range map[string]int{"CreateJob": 1, "Commit": 2, "PruneCompleted": 0} {
		t.Run(op, func(t *testing.T) {
			ctx, now := t.Context(), time.Unix(1700000000, 0)
			path := filepath.Join(t.TempDir(), "busy.db")
			r, err := Open(ctx, path)
			if err != nil {
				t.Fatal(err)
			}
			defer checkCleanup(t, r.Close)
			if _, err := r.db.ExecContext(ctx, "PRAGMA busy_timeout=5"); err != nil {
				t.Fatal(err)
			}
			if op == "CreateJob" {
				// 外部传入的连接池也必须清理提交失败的事务。
				r = New(r.db)
			}
			specs := []sf.SliceSpec{{End: 2}}
			change := sf.Checkpoint{Status: sf.Succeeded, Processed: 1,
				Items: []sf.FailedItem{{ID: "item", Status: sf.Failed}}}
			var work sf.Slice
			if op != "CreateJob" {
				if _, err := r.CreateJob(ctx, "sample", specs, now); err != nil {
					t.Fatal(err)
				}
				work, err = r.Claim(ctx, now, time.Minute)
				if err != nil {
					t.Fatal(err)
				}
				if op == "PruneCompleted" {
					if err := r.Commit(ctx, work.Lease, now, change); err != nil {
						t.Fatal(err)
					}
				}
			}
			write := func() error {
				t.Helper()
				switch op {
				case "CreateJob":
					id, err := r.CreateJob(ctx, "sample", specs, now)
					if (err == nil && id <= 0) || (err != nil && id != 0) {
						t.Fatalf("id=%d err=%v", id, err)
					}
					return err
				case "Commit":
					change.Status, change.ReadyAt, change.Cursor = sf.Pending, now, "next"
					return r.Commit(ctx, work.Lease, now, change)
				default:
					n, err := r.PruneCompleted(ctx, now.Add(time.Second), 1)
					if (err == nil && n != 1) || (err != nil && n != 0) {
						t.Fatalf("pruned=%d err=%v", n, err)
					}
					return err
				}
			}
			want, err := r.Jobs(ctx, 0, 10)
			if err != nil {
				t.Fatal(err)
			}
			reader, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer checkCleanup(t, reader.Close)
			count := commitWhileReading(t, reader, write)
			// 先检查原池。若先关闭写连接，SQLite 的隐式回滚会掩盖残留事务。
			check := func(label string, repo *TaskRepository) {
				t.Helper()
				if got, err := repo.Jobs(ctx, 0, 10); err != nil || !slices.Equal(got, want) {
					t.Errorf("%s: jobs=%+v want=%+v err=%v", label, got, want, err)
				}
				var jobs, n int
				var cursor string
				err := repo.db.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM jobs), COUNT(*),
					COALESCE(MAX(page_cursor),'') FROM slices`).Scan(&jobs, &n, &cursor)
				if err != nil || jobs != len(want) || n != count || cursor != "" {
					t.Errorf("%s: jobs=%d slices=%d cursor=%q err=%v", label, jobs, n, cursor, err)
				}
			}
			check("writer", r)
			if _, err := r.Claim(ctx, now, time.Minute); !errors.Is(err, sf.ErrNoAvailableSlice) {
				t.Errorf("uncommitted work available: %v", err)
			}
			check("reader", New(reader))
			reopened, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer checkCleanup(t, reopened.Close)
			check("reopened", New(reopened))
			if err := write(); err != nil {
				t.Fatalf("retry on original pool: %v", err)
			}
			var n int
			if err := reader.QueryRowContext(ctx, "SELECT COUNT(*) FROM slices").Scan(&n); err != nil || n != after {
				t.Fatalf("retry: slices=%d want=%d err=%v", n, after, err)
			}
		})
	}
}
