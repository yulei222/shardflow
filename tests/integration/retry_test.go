package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
)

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
				if err := e.Start(ctx); err != nil {
					t.Fatal(err)
				}
				defer e.Stop(context.Background())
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
