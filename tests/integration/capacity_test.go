package integration_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
)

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
