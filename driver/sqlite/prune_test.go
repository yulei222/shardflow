package sqlite_test

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/sqlite"
)

func TestPruneSafety(t *testing.T) {
	ctx, now := t.Context(), time.Now()
	path := filepath.Join(t.TempDir(), "keys.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// 即使外部表允许正常写入，也不能让历史清理导致任务 ID 被复用。
	if _, err := db.ExecContext(ctx, `CREATE TABLE jobs (
		id INTEGER PRIMARY KEY, name TEXT NOT NULL, created_at INTEGER NOT NULL, total INTEGER NOT NULL
		/* id INTEGER PRIMARY KEY AUTOINCREMENT */)`); err != nil {
		t.Fatal(err)
	}
	r := open(t, path)
	id, err := r.CreateJob(ctx, "sample", []sf.SliceSpec{{End: 1}}, now)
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
	for _, repo := range []*sqlite.TaskRepository{r, sqlite.New(db)} {
		if n, err := repo.PruneCompleted(ctx, now.Add(time.Second), 1); n != 0 || !errors.Is(err, sqlite.ErrPruneUnsupported) {
			t.Fatal(n, err)
		}
	}
	if j, err := r.Job(ctx, id); err != nil || !j.Done() || j.Processed != 1 {
		t.Fatal(j, err)
	}
}

func TestPruneRollback(t *testing.T) {
	ctx, now := t.Context(), time.Now()
	path := filepath.Join(t.TempDir(), "rollback.db")
	r := open(t, path)
	id, err := r.CreateJob(ctx, "sample", []sf.SliceSpec{{End: 1}}, now)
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
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// 在临时库删除子项后故意拒绝删除父任务，验证整批回滚。
	if _, err := db.ExecContext(ctx, `CREATE TRIGGER reject_prune BEFORE DELETE ON jobs
	BEGIN SELECT RAISE(ABORT,'test fault'); END`); err != nil {
		t.Fatal(err)
	}
	if n, err := r.PruneCompleted(ctx, now.Add(time.Second), 1); err == nil || n != 0 {
		t.Fatal(n, err)
	}
	if j, err := r.Job(ctx, id); err != nil || !j.Done() || j.Processed != 1 {
		t.Fatal(j, err)
	}
}
