package drivertest

import (
	"errors"
	"math"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
)

// 分片自身能容纳增量时，整个任务仍可能溢出。失败不能发布子项或消耗租约。
func progressLimits(t *testing.T, fresh func(*testing.T) sf.TaskRepository) {
	for _, tc := range []struct {
		name  string
		specs []sf.SliceSpec
		first sf.Checkpoint
	}{
		{"same slice", []sf.SliceSpec{{End: 1}}, sf.Checkpoint{Status: sf.Pending, Cursor: "page2"}},
		{"other slice", []sf.SliceSpec{{End: 1}, {Start: 1, End: 2}}, sf.Checkpoint{Status: sf.Succeeded}},
		{"retry item", []sf.SliceSpec{{End: 1}}, sf.Checkpoint{Status: sf.Succeeded, Items: []sf.FailedItem{{ID: "item", Status: sf.Pending}}}},
	} {
		t.Run("progress overflow/"+tc.name, func(t *testing.T) {
			ctx, r := t.Context(), fresh(t)
			now := time.Unix(1700000000, 0)
			id, err := r.CreateJob(ctx, "limits", tc.specs, now)
			if err != nil {
				t.Fatal(err)
			}
			claim := func() sf.Slice {
				t.Helper()
				w, err := r.Claim(ctx, now, time.Minute)
				if err != nil {
					t.Fatal(err)
				}
				return w
			}
			first := tc.first
			first.ReadyAt, first.Processed = now, math.MaxInt64-1
			bad := sf.Checkpoint{Status: sf.Succeeded, Processed: 2, Items: []sf.FailedItem{{ID: "extra", Status: sf.Pending, ReadyAt: now}}}
			valid := sf.Checkpoint{Status: sf.Succeeded, Processed: 1}
			if len(first.Items) > 0 {
				// 单条重试只能增加 1。让原页耗尽计数，溢出后用原租约提交失败终态。
				first.Items[0].ReadyAt = now
				first.Processed = math.MaxInt64
				bad, valid = valid, sf.Checkpoint{Status: sf.Failed}
			}
			if err := r.Commit(ctx, claim().Lease, now, first); err != nil {
				t.Fatal(err)
			}
			w := claim()
			before, err := r.Job(ctx, id)
			if err != nil || before.Processed != first.Processed {
				t.Fatal(before, err)
			}
			if err := r.Commit(ctx, w.Lease, now, bad); !errors.Is(err, sf.ErrProgressOverflow) || !errors.Is(err, sf.ErrInvalid) {
				t.Fatalf("overflow accepted: %v", err)
			}
			if after, err := r.Job(ctx, id); err != nil || before != after {
				t.Fatal(before, after, err)
			}
			if err := r.Commit(ctx, w.Lease, now, valid); err != nil {
				t.Fatal(err)
			}
			if job, err := r.Job(ctx, id); err != nil || !job.Done() || job.Processed != math.MaxInt64 {
				t.Fatal(job, err)
			}
		})
	}
}
