// Package drivertest 提供可复用的任务状态仓库契约测试。
package drivertest

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
)

// BenchmarkPage 在空仓库中反复领取同一分片并提交下一页检查点。
func BenchmarkPage(b *testing.B, s sf.TaskRepository) {
	ctx, now := b.Context(), time.Unix(1700000000, 0)
	if _, err := s.CreateJob(ctx, "bench", []sf.SliceSpec{{End: 100}}, now); err != nil {
		b.Fatal(err)
	}
	c := sf.Checkpoint{Status: sf.Pending, ReadyAt: now, Processed: 100}
	b.ReportAllocs()
	for b.Loop() {
		work, err := s.Claim(ctx, now, time.Minute)
		if err != nil {
			b.Fatal(err)
		}
		if err := s.Commit(ctx, work.Lease, now, c); err != nil {
			b.Fatal(err)
		}
	}
}

// Run 检查任务发布、租约隔离、检查点和重试行为。fresh 必须为每个子测试提供空仓库。
func Run(t *testing.T, fresh func(*testing.T) sf.TaskRepository) {
	t.Helper()
	boundaries(t, fresh)
	progressLimits(t, fresh)
	now := time.Unix(1700000000, 0).UTC()
	const ttl = time.Minute
	create := func(t *testing.T, s sf.TaskRepository) int64 {
		t.Helper()
		id, err := s.CreateJob(t.Context(), "sales", []sf.SliceSpec{{Start: 1, End: 21}}, now)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	t.Run("private checkpoint", func(t *testing.T) {
		ctx, s := t.Context(), fresh(t)
		id := create(t, s)
		w, err := s.Claim(ctx, now, ttl)
		if err != nil {
			t.Fatal(err)
		}
		c := sf.Checkpoint{Status: sf.Pending, ReadyAt: now, LastError: "private parent", Items: []sf.FailedItem{{ID: "item", Status: sf.Pending, ReadyAt: now, Reason: "private child"}}}
		if err := s.Commit(ctx, w.Lease, now, c); err != nil {
			t.Fatal(err)
		}
		for _, item := range []string{"", "item"} {
			work, err := s.Claim(ctx, now, ttl)
			if err != nil || work.ItemID != item || work.LastError != "unknown" {
				t.Fatal("free text in claimed work")
			}
		}
		if j, err := s.Job(ctx, id); err != nil || j.LastError != "unknown" {
			t.Fatal("free text in summary")
		}
	})
	t.Run("exclusive claim", func(t *testing.T) {
		s := fresh(t)
		create(t, s)
		Contend(t, now, s)
	})
	t.Run("expiry and fencing", func(t *testing.T) {
		ctx, s := t.Context(), fresh(t)
		create(t, s)
		first, err := s.Claim(ctx, now, ttl)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Renew(ctx, first.Lease, now.Add(ttl/2), ttl); err != nil {
			t.Fatal(err)
		}
		if n, err := s.Reap(ctx, now.Add(ttl)); n != 0 || err != nil {
			t.Fatalf("early reap %d %v", n, err)
		}
		expired := now.Add(ttl + ttl/2)
		if err := s.Renew(ctx, first.Lease, expired, ttl); !errors.Is(err, sf.ErrLeaseLost) {
			t.Fatalf("expired renewal %v", err)
		}
		if err := s.Commit(ctx, first.Lease, expired, sf.Checkpoint{Status: sf.Succeeded}); !errors.Is(err, sf.ErrLeaseLost) {
			t.Fatalf("expired commit %v", err)
		}
		if n, err := s.Reap(ctx, expired); n != 1 || err != nil {
			t.Fatalf("reap %d %v", n, err)
		}
		next, err := s.Claim(ctx, expired, ttl)
		if err != nil || first.ID != next.ID || first.Version >= next.Version {
			t.Fatalf("reclaim %+v %v", next, err)
		}
		if err := s.Renew(ctx, first.Lease, expired, ttl); !errors.Is(err, sf.ErrLeaseLost) {
			t.Fatalf("stale renew %v", err)
		}
		c := sf.Checkpoint{Status: sf.Succeeded, Items: []sf.FailedItem{{ID: "x", Status: sf.Failed}}}
		if err := s.Commit(ctx, first.Lease, expired, c); !errors.Is(err, sf.ErrLeaseLost) {
			t.Fatalf("stale commit %v", err)
		}
		if err := s.Commit(ctx, next.Lease, expired, sf.Checkpoint{Status: sf.Succeeded}); err != nil {
			t.Fatal(err)
		}
		j, err := s.Job(ctx, next.JobID)
		if err != nil || !j.Done() || j.RetryFailed != 0 {
			t.Fatalf("stale writes %+v %v", j, err)
		}
	})
	t.Run("checkpoint and isolated retry", func(t *testing.T) {
		ctx, s := t.Context(), fresh(t)
		id := create(t, s)
		first, err := s.Claim(ctx, now, ttl)
		if err != nil {
			t.Fatal(err)
		}
		c := sf.Checkpoint{Status: sf.Pending, Cursor: "11", ReadyAt: now, Processed: 8, Items: []sf.FailedItem{
			{ID: "5", ReadyAt: now.Add(ttl), Status: sf.Pending, Reason: "busy"},
			{ID: "8", ReadyAt: now, Status: sf.Failed, Reason: "bad"},
		}}
		if err := s.Commit(ctx, first.Lease, now, c); err != nil {
			t.Fatal(err)
		}
		if err := s.Commit(ctx, first.Lease, now, c); !errors.Is(err, sf.ErrLeaseLost) {
			t.Fatalf("duplicate commit %v", err)
		}
		page, err := s.Claim(ctx, now, ttl)
		if err != nil || page.Cursor != "11" || page.ID != first.ID || page.Processed != 8 {
			t.Fatalf("next page %+v %v", page, err)
		}
		if err := s.Commit(ctx, page.Lease, now, sf.Checkpoint{Status: sf.Succeeded, Processed: 10}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Claim(ctx, now, ttl); !errors.Is(err, sf.ErrNoAvailableSlice) {
			t.Fatalf("early retry %v", err)
		}
		j, err := s.Job(ctx, id)
		if err != nil || j.Done() || j.RetryPending != 1 || j.RetryFailed != 1 {
			t.Fatalf("pending %+v %v", j, err)
		}
		item, err := s.Claim(ctx, now.Add(ttl), ttl)
		if err != nil || item.ItemID != "5" || item.Attempt != 1 || item.Cursor != "" || item.Spec != first.Spec {
			t.Fatalf("retry %+v %v", item, err)
		}
		if err := s.Commit(ctx, item.Lease, now.Add(ttl), sf.Checkpoint{Status: sf.Succeeded, Processed: 1}); err != nil {
			t.Fatal(err)
		}
		j, err = s.Job(ctx, id)
		if err != nil || !j.Done() || j.Processed != 19 || j.RetrySucceeded != 1 || j.RetryFailed != 1 || j.Succeeded != 1 {
			t.Fatalf("summary %+v %v", j, err)
		}
	})
	t.Run("page and cancellation", func(t *testing.T) {
		ctx, s := t.Context(), fresh(t)
		older, newer := create(t, s), create(t, s)
		jobs, err := s.Jobs(ctx, 0, 1)
		if err != nil || len(jobs) != 1 || jobs[0].ID != newer {
			t.Fatalf("newest %+v %v", jobs, err)
		}
		jobs, err = s.Jobs(ctx, newer, 10)
		if err != nil || len(jobs) != 1 || jobs[0].ID != older {
			t.Fatalf("older %+v %v", jobs, err)
		}
		if _, err := s.Job(ctx, newer+1); !errors.Is(err, sf.ErrJobNotFound) {
			t.Fatalf("missing %v", err)
		}
		stopped, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := s.Claim(stopped, now, ttl); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel %v", err)
		}
	})
}

// 两种内置驱动共用这些边界用例，每个用例单独创建仓库。
func boundaries(t *testing.T, fresh func(*testing.T) sf.TaskRepository) {
	now := time.Unix(1700000000, 0).UTC()
	const ttl = time.Second
	t.Run("reject invalid work before publication", func(t *testing.T) {
		ctx, s := t.Context(), fresh(t)
		for _, specs := range [][]sf.SliceSpec{nil, {{Start: 0, End: 1}, {Start: 2, End: 2}}, {{Start: 2, End: 1}}} {
			if _, err := s.CreateJob(ctx, "bad", specs, now); !errors.Is(err, sf.ErrInvalid) {
				t.Errorf("spec %v: %v", specs, err)
			}
		}
		if _, err := s.CreateJob(ctx, " ", []sf.SliceSpec{{End: 1}}, now); !errors.Is(err, sf.ErrInvalid) {
			t.Error(err)
		}
		if jobs, err := s.Jobs(ctx, 0, 1); err != nil || len(jobs) != 0 {
			t.Fatalf("published invalid jobs %v %v", jobs, err)
		}
	})
	t.Run("time overflow", func(t *testing.T) {
		ctx, s := t.Context(), fresh(t)
		edge := time.Unix(0, math.MaxInt64)
		if _, err := s.CreateJob(ctx, "test", []sf.SliceSpec{{End: 1}}, edge.Add(1)); !errors.Is(err, sf.ErrInvalid) {
			t.Fatal(err)
		}
		if _, err := s.Claim(ctx, edge, 1); !errors.Is(err, sf.ErrInvalid) {
			t.Fatal(err)
		}
		if _, err := s.Reap(ctx, edge.Add(1)); !errors.Is(err, sf.ErrInvalid) {
			t.Fatal(err)
		}
		if err := s.Commit(ctx, sf.Lease{}, edge.Add(1), sf.Checkpoint{Status: sf.Succeeded}); !errors.Is(err, sf.ErrInvalid) {
			t.Fatal(err)
		}
	})
	t.Run("ordered ready work", func(t *testing.T) {
		ctx, s := t.Context(), fresh(t)
		if _, err := s.CreateJob(ctx, "later", []sf.SliceSpec{{End: 1}}, now.Add(1)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.CreateJob(ctx, "earlier", []sf.SliceSpec{{Start: 1, End: 2}, {Start: 2, End: 3}}, now); err != nil {
			t.Fatal(err)
		}
		for _, start := range []int64{1, 2, 0} {
			w, err := s.Claim(ctx, now.Add(1), ttl)
			if err != nil || w.Spec.Start != start {
				t.Fatal(w, err)
			}
		}
	})
	t.Run("concurrent commit once", func(t *testing.T) {
		ctx, s := t.Context(), fresh(t)
		id, err := s.CreateJob(ctx, "test", []sf.SliceSpec{{End: 2}}, now)
		if err != nil {
			t.Fatal(err)
		}
		w, err := s.Claim(ctx, now, ttl)
		if err != nil {
			t.Fatal(err)
		}
		change := sf.Checkpoint{Status: sf.Succeeded, Processed: 1, Items: []sf.FailedItem{{ID: "1", Status: sf.Pending, ReadyAt: now}}}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if err := s.Commit(canceled, w.Lease, now, change); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if err := s.Renew(canceled, w.Lease, now, ttl); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if _, err := s.Reap(canceled, now.Add(ttl)); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		start := make(chan struct{})
		results := make(chan error, 8)
		var wg sync.WaitGroup
		for range cap(results) {
			wg.Add(1)
			go func() { defer wg.Done(); <-start; results <- s.Commit(ctx, w.Lease, now, change) }()
		}
		close(start)
		wg.Wait()
		close(results)
		wins := 0
		for err := range results {
			if err == nil {
				wins++
			} else if !errors.Is(err, sf.ErrLeaseLost) {
				t.Fatal(err)
			}
		}
		j, err := s.Job(ctx, id)
		if err != nil || wins != 1 || j.Processed != 1 || j.Succeeded != 1 || j.RetryPending != 1 {
			t.Fatal(wins, j, err)
		}
	})
	t.Run("lease input and nanosecond boundaries", func(t *testing.T) {
		ctx, s := t.Context(), fresh(t)
		if _, err := s.CreateJob(ctx, "valid", []sf.SliceSpec{{End: 1}}, now); err != nil {
			t.Fatal(err)
		}
		for _, d := range []time.Duration{0, -1} {
			if _, err := s.Claim(ctx, now, d); !errors.Is(err, sf.ErrInvalid) {
				t.Fatalf("ttl %v: %v", d, err)
			}
		}
		if _, err := s.Claim(ctx, now.Add(-1), ttl); !errors.Is(err, sf.ErrNoAvailableSlice) {
			t.Fatal(err)
		}
		w, err := s.Claim(ctx, now, ttl)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Renew(ctx, w.Lease, now, 0); !errors.Is(err, sf.ErrInvalid) {
			t.Fatal(err)
		}
		if n, err := s.Reap(ctx, w.ExpiresAt.Add(-1)); err != nil || n != 0 {
			t.Fatal(n, err)
		}
		if err := s.Commit(ctx, w.Lease, w.ExpiresAt.Add(-1), sf.Checkpoint{Status: sf.Succeeded}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("bad checkpoint preserves lease and progress", func(t *testing.T) {
		ctx, s := t.Context(), fresh(t)
		id, err := s.CreateJob(ctx, "test", []sf.SliceSpec{{End: 10}}, now)
		if err != nil {
			t.Fatal(err)
		}
		w, err := s.Claim(ctx, now, ttl)
		if err != nil {
			t.Fatal(err)
		}
		item := sf.FailedItem{ID: "x", Status: sf.Pending, ReadyAt: now}
		for _, c := range []sf.Checkpoint{
			{}, {Status: sf.Running}, {Status: sf.Succeeded, Processed: -1}, {Status: sf.Failed, Attempt: -1},
			{Status: sf.Succeeded, Items: []sf.FailedItem{item, item}},
			{Status: sf.Succeeded, Items: []sf.FailedItem{item, {ID: "y", Status: sf.Running}}},
			{Status: sf.Succeeded, Items: []sf.FailedItem{{Status: sf.Failed}}},
		} {
			if err := s.Commit(ctx, w.Lease, now, c); !errors.Is(err, sf.ErrInvalid) {
				t.Fatalf("%+v: %v", c, err)
			}
		}
		if j, err := s.Job(ctx, id); err != nil || j.Running != 1 || j.Processed+j.RetryPending+j.RetryFailed != 0 {
			t.Fatal(j, err)
		}
		if err := s.Commit(ctx, w.Lease, now, sf.Checkpoint{Status: sf.Succeeded, Items: []sf.FailedItem{item}}); err != nil {
			t.Fatal(err)
		}
		child, err := s.Claim(ctx, now, ttl)
		if err != nil {
			t.Fatal(err)
		}
		for _, bad := range []sf.Checkpoint{
			{Status: sf.Succeeded, Processed: 1, Items: []sf.FailedItem{item}},
			{Status: sf.Succeeded, Processed: 99},
			{Status: sf.Succeeded},
			{Status: sf.Pending, ReadyAt: now, Processed: 1},
			{Status: sf.Failed, Processed: 1},
		} {
			if err := s.Commit(ctx, child.Lease, now, bad); !errors.Is(err, sf.ErrInvalid) {
				t.Fatalf("invalid retry %+v: %v", bad, err)
			}
		}
		if err := s.Commit(ctx, child.Lease, now, sf.Checkpoint{Status: sf.Succeeded, Processed: 1}); err != nil {
			t.Fatal(err)
		}
		if j, err := s.Job(ctx, id); err != nil || !j.Done() || j.Processed != 1 || j.RetrySucceeded != 1 {
			t.Fatal(j, err)
		}
	})
}
