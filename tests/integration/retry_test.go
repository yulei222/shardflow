package integration_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
)

// 预置已提交的成功总数，验证 Worker 不会在租约回收后反复执行无法计入的一页。
func TestProgressOverflowStopsReplay(t *testing.T) {
	drivers(t, func(t *testing.T, r repository) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		now := time.Now()
		id, err := r.CreateJob(ctx, "full", []sf.SliceSpec{{End: 1}}, now)
		if err != nil {
			t.Fatal(err)
		}
		w, err := r.Claim(ctx, now, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		full := sf.Checkpoint{Status: sf.Pending, Cursor: "last", ReadyAt: now, Processed: math.MaxInt64}
		if err := r.Commit(ctx, w.Lease, now, full); err != nil {
			t.Fatal(err)
		}
		handle := sf.BatchHandlerFunc(func(_ context.Context, b sf.Batch) (sf.BatchResult, error) {
			if b.Cursor != "last" {
				t.Errorf("unexpected cursor %q", b.Cursor)
			}
			return sf.BatchResult{Count: 2, Failures: []sf.ItemFailure{{ID: "item", Err: errors.New("offline")}}}, nil
		})
		e, err := sf.New(r, handle, sf.WithWorkers(1))
		if err != nil {
			t.Fatal(err)
		}
		startEngine(t, ctx, e)
		j := waitJob(t, ctx, e, id)
		s, err := e.Snapshot(ctx, 0, 1)
		if err != nil || s.Calls != 1 || j.Failed != 1 || j.Processed != math.MaxInt64 ||
			j.RetryPending+j.RetrySucceeded+j.RetryFailed != 0 || j.LastError != sf.ErrorCode(sf.ErrInvalid) {
			t.Fatalf("job=%+v calls=%d err=%v", j, s.Calls, err)
		}
	})
}

// 原页完成与单条恢复是独立的状态。永久错误和禁用重试都应保留失败项，且不再调度。
func TestItemRetryPolicy(t *testing.T) {
	failure := errors.New("item failure")
	for _, tc := range []struct {
		name      string
		err       error
		retries   int
		recovered int64
	}{
		{"fatal", sf.Fatal(failure), 1, 0},
		{"disabled", failure, 0, 0},
		{"retry", failure, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			drivers(t, func(t *testing.T, r repository) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				handle := sf.BatchHandlerFunc(func(_ context.Context, b sf.Batch) (sf.BatchResult, error) {
					if b.ItemID != "" {
						return sf.BatchResult{Count: 1}, nil
					}
					return sf.BatchResult{Count: 1, Failures: []sf.ItemFailure{{ID: "item", Err: tc.err}}}, nil
				})
				e, err := sf.New(r, handle, sf.WithWorkers(1), sf.WithPollInterval(time.Millisecond),
					sf.WithRetry(tc.retries, time.Millisecond, time.Millisecond))
				if err != nil {
					t.Fatal(err)
				}
				id, err := e.SubmitJob(ctx, "sample", sf.IDRangeSlicer{End: 1, Step: 1})
				if err != nil {
					t.Fatal(err)
				}
				startEngine(t, ctx, e)
				j := waitJob(t, ctx, e, id)
				s, err := e.Snapshot(ctx, 0, 1)
				if err != nil || s.Calls != 1+tc.recovered || j.Succeeded != 1 || j.RetrySucceeded != tc.recovered ||
					j.RetryFailed != 1-tc.recovered || j.Processed != tc.recovered {
					t.Fatalf("job=%+v calls=%d err=%v", j, s.Calls, err)
				}
			})
		})
	}
}
