package shardflow_test

import (
	"context"
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/memory"
)

// 即使最短退避也越过 Unix 纳秒上界时，检查点仍须一次提交并保留上一页的进度。
func TestRetryTimeOverflow(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		processed, failed, retryFailed int64
	}{
		{"batch", 1, 1, 0},
		{"item", 2, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := clock()
			c.now = time.Unix(0, math.MaxInt64-int64(10*time.Second))
			failure := sf.Retryable(errors.New("downstream"))
			e := engine(t, memory.New(), func(_ context.Context, b sf.Batch) (sf.BatchResult, error) {
				if b.Cursor == "" {
					return sf.BatchResult{Count: 1, Next: "page2"}, nil
				}
				if tc.failed > 0 {
					return sf.BatchResult{}, failure
				}
				return sf.BatchResult{Count: 2, Failures: []sf.ItemFailure{{ID: "bad", Err: failure}}}, nil
			}, sf.WithClock(c), sf.WithLeaseTTL(time.Second), sf.WithWorkers(1), sf.WithRetry(2, time.Minute, time.Minute))
			id := submit(t, e)
			until(t, func() bool {
				s, err := e.Snapshot(t.Context(), 0, 1)
				return err == nil && s.Calls == 2 && s.Busy == 0
			})
			j, err := e.Job(t.Context(), id)
			if err != nil || !j.Done() || j.Processed != tc.processed || j.Failed != tc.failed ||
				j.RetryFailed != tc.retryFailed || j.LastError != sf.ErrorCode(failure) {
				t.Fatal(j, err)
			}
		})
	}
}

func TestPartialRetry(t *testing.T) {
	c := clock()
	seen := make(chan sf.Batch, 10)
	errBusy := errors.New("busy")
	e := engine(t, memory.New(), func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
		seen <- b
		switch {
		case b.ItemID == "2" && b.Attempt == 1:
			return sf.BatchResult{}, sf.Retryable(errBusy)
		case b.ItemID == "2":
			return sf.BatchResult{Count: 1}, nil
		case b.Cursor == "3":
			return sf.BatchResult{Count: 2, Failures: []sf.ItemFailure{{ID: "4", Err: sf.Fatal(errBusy)}}}, nil
		default:
			return sf.BatchResult{Count: 2, Next: "3", Failures: []sf.ItemFailure{{ID: "2", Err: errBusy}}}, nil
		}
	}, sf.WithClock(c), sf.WithWorkers(1), sf.WithBatchSize(2), sf.WithRetry(2, time.Second, 4*time.Second))
	id := submit(t, e)
	job := func() sf.Job {
		j, err := e.Job(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		return j
	}
	until(t, func() bool { return job().Succeeded == 1 })
	if j := job(); j.Processed != 2 || j.RetryFailed != 1 || j.RetryPending != 1 || j.Done() {
		t.Fatal(j)
	}
	c.advance(400 * time.Millisecond)
	c.advance(600 * time.Millisecond)
	until(t, func() bool {
		snap, err := e.Snapshot(t.Context(), 0, 1)
		return err == nil && snap.Calls == 3 && snap.Busy == 0
	})
	c.advance(2 * time.Second)
	until(t, func() bool { return job().Done() })
	if j := job(); j.Processed != 3 || j.RetryFailed != 1 || j.RetrySucceeded != 1 || len(seen) != 4 {
		t.Fatal(j)
	}
	for i := range 4 {
		b := <-seen
		if i >= 2 && (b.ItemID != "2" || b.Attempt != i-1 || b.Limit != 1) {
			t.Fatal(b)
		}
	}
}

func TestRetryBudget(t *testing.T) {
	c := clock()
	var count atomic.Int32
	e := engine(t, memory.New(), func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
		count.Add(1)
		return sf.BatchResult{}, sf.Retryable(errors.New("offline"))
	}, sf.WithClock(c), sf.WithWorkers(1), sf.WithRetry(2, time.Second, 2*time.Second))
	id := submit(t, e)
	for i := range 2 {
		until(t, func() bool {
			snap, err := e.Snapshot(t.Context(), 0, 1)
			return err == nil && snap.Busy == 0 && snap.Calls == int64(i+1)
		})
		c.advance(time.Second << i)
	}
	until(t, func() bool { j, err := e.Job(t.Context(), id); return err == nil && j.Failed == 1 && j.Done() })
	if count.Load() != 3 {
		t.Fatalf("unexpected calls %d", count.Load())
	}
}
