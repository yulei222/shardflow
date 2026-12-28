package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
)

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
