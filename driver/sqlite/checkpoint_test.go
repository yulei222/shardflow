package sqlite_test

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/sqlite"
	driver "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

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
