package store_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/store/memory"
	"github.com/yulei222/shardflow/store/sqlite"
)

type repository interface {
	sf.TaskRepository
	sf.HistoryPruner
}

func open(t *testing.T, path string) *sqlite.TaskRepository {
	t.Helper()
	r, err := sqlite.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	return r
}

func drivers(t *testing.T, run func(*testing.T, repository)) {
	t.Run("memory", func(t *testing.T) { run(t, memory.New()) })
	t.Run("sqlite", func(t *testing.T) { run(t, open(t, ":memory:")) })
}

func TestPruneCompleted(t *testing.T) {
	drivers(t, func(t *testing.T, r repository) {
		ctx := t.Context()
		now := time.Unix(1700000000, 0)
		create := func() int64 {
			t.Helper()
			id, err := r.CreateJob(ctx, "work", []sf.SliceSpec{{End: 1}}, now)
			if err != nil {
				t.Fatal(err)
			}
			return id
		}
		claim := func() sf.Slice {
			t.Helper()
			s, err := r.Claim(ctx, now, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			return s
		}
		finish := func(w sf.Slice, c sf.Checkpoint) {
			t.Helper()
			if err := r.Commit(ctx, w.Lease, now, c); err != nil {
				t.Fatal(err)
			}
		}
		prune := func(before time.Time, limit, want int) {
			t.Helper()
			if n, err := r.PruneCompleted(ctx, before, limit); err != nil || n != want {
				t.Fatalf("pruned %d want %d: %v", n, want, err)
			}
		}
		first, second, third, fourth := create(), create(), create(), create()
		finish(claim(), sf.Checkpoint{Status: sf.Succeeded, Processed: 1})
		running := claim()
		finish(claim(), sf.Checkpoint{Status: sf.Failed})
		finish(claim(), sf.Checkpoint{Status: sf.Succeeded, Items: []sf.FailedItem{{ID: "retry", Status: sf.Pending, ReadyAt: now}}})
		cutoff := now.Add(time.Nanosecond)
		for _, limit := range []int{0, 1001} {
			if _, err := r.PruneCompleted(ctx, cutoff, limit); !errors.Is(err, sf.ErrInvalid) {
				t.Fatal(err)
			}
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := r.PruneCompleted(canceled, cutoff, 1); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		prune(now, 1000, 0)
		prune(cutoff, 1, 1)
		if _, err := r.Job(ctx, first); !errors.Is(err, sf.ErrJobNotFound) {
			t.Fatal(err)
		}
		prune(cutoff, 1000, 1)
		page, err := r.Jobs(ctx, third, 10)
		if err != nil || len(page) != 1 || page[0].ID != second || page[0].Running != 1 {
			t.Fatal(page, err)
		}
		item := claim()
		if item.JobID != fourth || item.ItemID != "retry" {
			t.Fatal(item)
		}
		prune(cutoff, 1000, 0)
		finish(running, sf.Checkpoint{Status: sf.Succeeded, Processed: 1})
		finish(item, sf.Checkpoint{Status: sf.Succeeded, Processed: 1})
		prune(cutoff, 1000, 2)
		prune(cutoff, 1, 0)
		if create() <= fourth || claim().ID <= item.ID {
			t.Fatal("reused ID after pruning")
		}
		if err := r.Renew(ctx, item.Lease, now, time.Minute); !errors.Is(err, sf.ErrLeaseLost) {
			t.Fatal(err)
		}
	})
}

func TestLegacyFile(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "legacy.db")
	ddl, err := os.ReadFile("sqlite/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	old := strings.ReplaceAll(string(ddl), " AUTOINCREMENT", "")
	old = strings.Replace(old, ",\n    trace_id TEXT NOT NULL DEFAULT ''", "", 1)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, old); err != nil {
		t.Fatal(err)
	}
	r := open(t, path)
	now := time.Now()
	id, err := r.CreateJob(sf.NewTrace(ctx), "old", []sf.SliceSpec{{End: 1}}, now)
	if err != nil {
		t.Fatal(err)
	}
	w, err := r.Claim(ctx, now, time.Minute)
	if err != nil || w.TraceID != "" {
		t.Fatal(w, err)
	}
	if err := r.Commit(ctx, w.Lease, now, sf.Checkpoint{Status: sf.Succeeded}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.PruneCompleted(ctx, now.Add(time.Second), 1); !errors.Is(err, sqlite.ErrPruneUnsupported) {
		t.Fatal(err)
	}
	if j, err := r.Job(ctx, id); err != nil || !j.Done() || j.TraceID != "" {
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

// 在 Commit 成功后通知测试进度，避免反复聚合查询与四个 Worker 争用同一连接。
type completionCounter struct {
	sf.TaskRepository
	remaining atomic.Int64
	done      chan struct{}
}

var _ sf.TaskRepository = (*completionCounter)(nil)

func (c *completionCounter) Commit(ctx context.Context, l sf.Lease, now time.Time, change sf.Checkpoint) error {
	if err := c.TaskRepository.Commit(ctx, l, now, change); err != nil {
		return fmt.Errorf("count commit: %w", err)
	}
	if change.Processed > 0 && c.remaining.Add(-change.Processed) == 0 {
		close(c.done)
	}
	return nil
}

func TestCapacity(t *testing.T) {
	drivers(t, func(t *testing.T, r repository) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		const n = 1000
		handler := sf.BatchHandlerFunc(func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
			if sf.TraceID(ctx) == "" {
				return sf.BatchResult{}, sf.Fatal(errors.New("missing trace"))
			}
			if b.ItemID != "" {
				return sf.BatchResult{Count: 1}, nil
			}
			result := sf.BatchResult{Count: b.Limit}
			if b.Spec.Start%1000 == 0 {
				result.Failures = []sf.ItemFailure{{ID: fmt.Sprint(b.Spec.Start), Err: errors.New("retry")}}
			}
			return result, nil
		})
		counted := &completionCounter{TaskRepository: r, done: make(chan struct{})}
		counted.remaining.Store(n * 100)
		e, err := sf.New(counted, handler, sf.WithWorkers(4), sf.WithPollInterval(time.Millisecond), sf.WithRetry(1, time.Millisecond, time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		id, err := e.SubmitJob(ctx, "capacity", sf.IDRangeSlicer{End: n * 100, Step: 100})
		if err != nil {
			t.Fatal(err)
		}
		if err := e.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer e.Stop(context.Background())
		select {
		case <-ctx.Done():
			t.Fatalf("remaining=%d: %v", counted.remaining.Load(), ctx.Err())
		case <-counted.done:
		}
		j, err := e.Job(ctx, id)
		if err != nil || !j.Done() || j.Processed != n*100 || j.RetrySucceeded != n/10 || j.Succeeded != n {
			t.Fatal(j, err)
		}
		t.Logf("slices=%d simulated=%d recovered=%d", j.Succeeded, j.Processed, j.RetrySucceeded)
	})
}
