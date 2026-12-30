package integration_test

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
)

// 等所有 Worker 到达第一次 Claim 才放行，避免少量先启动的 Worker 做完全部工作。
type simultaneousClaims struct {
	sf.TaskRepository
	remaining atomic.Int64
	start     chan struct{}
}

var _ sf.TaskRepository = (*simultaneousClaims)(nil)

func (r *simultaneousClaims) Claim(ctx context.Context, now time.Time, ttl time.Duration) (sf.Slice, error) {
	if r.remaining.Add(-1) == 0 {
		close(r.start)
	}
	select {
	case <-ctx.Done():
		return sf.Slice{}, ctx.Err()
	case <-r.start:
		return r.TaskRepository.Claim(ctx, now, ttl)
	}
}

// 每个区间恰好一页。先发布任务再启动，让首轮领取直接参与竞争。
func runSinglePageSlices(t *testing.T, r sf.TaskRepository, handle sf.BatchHandler, count, size int, opts ...sf.Option) sf.Job {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	e, err := sf.New(r, handle, append(opts, sf.WithBatchSize(size))...)
	if err != nil {
		t.Fatal(err)
	}
	id, err := e.SubmitJob(ctx, "test", sf.IDRangeSlicer{End: int64(count * size), Step: int64(size)})
	if err != nil {
		t.Fatal(err)
	}
	startEngine(t, ctx, e)
	j := waitJob(t, ctx, e, id)
	if err := e.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	return j
}

// 无故障、无租约过期时逐片验证独占执行。只检查总数会漏掉重复与遗漏相互抵消的情况。
func TestConcurrentSliceExecution(t *testing.T) {
	drivers(t, func(t *testing.T, r repository) {
		const workers, slices, size = 50, 30, 10
		gate := &simultaneousClaims{TaskRepository: r, start: make(chan struct{})}
		gate.remaining.Store(workers)
		var calls [slices]atomic.Int64
		handle := sf.BatchHandlerFunc(func(_ context.Context, b sf.Batch) (sf.BatchResult, error) {
			calls[b.Spec.Start/size].Add(1)
			return sf.BatchResult{Count: int(b.Spec.End - b.Spec.Start)}, nil
		})
		j := runSinglePageSlices(t, gate, handle, slices, size, sf.WithWorkers(workers))
		if j.Succeeded != slices || j.Processed != slices*size {
			t.Fatalf("unexpected totals %+v", j)
		}
		for i := range calls {
			if n := calls[i].Load(); n != 1 {
				t.Errorf("slice %d executed %d times", i, n)
			}
		}
	})
}

func TestStaleLeaseAfterTakeover(t *testing.T) {
	drivers(t, func(t *testing.T, r repository) {
		ctx, now := t.Context(), time.Unix(1700000000, 0)
		const ttl = time.Second
		id, err := r.CreateJob(ctx, "takeover", []sf.SliceSpec{{End: 10}}, now)
		if err != nil {
			t.Fatal(err)
		}
		a, err := r.Claim(ctx, now, ttl)
		if err != nil || a.Version != 1 {
			t.Fatal(a, err)
		}
		now = a.ExpiresAt
		if n, err := r.Reap(ctx, now); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		b, err := r.Claim(ctx, now, ttl)
		if err != nil || b.ID != a.ID || b.Version != 2 {
			t.Fatal(b, err)
		}
		rejectOld := func() {
			t.Helper()
			if err := r.Renew(ctx, a.Lease, now, ttl); !errors.Is(err, sf.ErrLeaseLost) {
				t.Fatalf("stale renewal: %v", err)
			}
			for _, status := range []sf.Status{sf.Pending, sf.Succeeded} {
				stale := sf.Checkpoint{Status: status, Cursor: "old", Processed: 1, ReadyAt: now,
					Items: []sf.FailedItem{{ID: "old-item", Status: sf.Failed}}}
				if err := r.Commit(ctx, a.Lease, now, stale); !errors.Is(err, sf.ErrLeaseLost) {
					t.Fatalf("stale %s: %v", status, err)
				}
			}
		}
		// 先在 running 状态下单独验证版本，再验证 B 写入的新游标。每页提交会释放租约。
		rejectOld()
		page := sf.Checkpoint{Status: sf.Pending, Cursor: "7", Processed: 7, ReadyAt: now}
		if err := r.Commit(ctx, b.Lease, now, page); err != nil {
			t.Fatal(err)
		}
		rejectOld()
		next, err := r.Claim(ctx, now, ttl)
		if err != nil || next.ID != b.ID || next.Version != 3 || next.Cursor != "7" || next.Processed != 7 {
			t.Fatalf("next page %+v: %v", next, err)
		}
		rejectOld()
		if err := r.Commit(ctx, next.Lease, now, sf.Checkpoint{Status: sf.Succeeded, Processed: 3}); err != nil {
			t.Fatal(err)
		}
		j, err := r.Job(ctx, id)
		if err != nil || !j.Done() || j.Succeeded != 1 || j.Processed != 10 || j.RetryFailed != 0 {
			t.Fatal(j, err)
		}
	})
}

func TestMixedItemAccounting(t *testing.T) {
	drivers(t, func(t *testing.T, r repository) {
		var retries [100]atomic.Int64
		var pages atomic.Int64
		transient, invalid := sf.Retryable(errors.New("busy")), sf.Fatal(errors.New("invalid"))
		handle := sf.BatchHandlerFunc(func(_ context.Context, b sf.Batch) (sf.BatchResult, error) {
			if b.ItemID != "" {
				id, err := strconv.Atoi(b.ItemID)
				if err != nil || id < 0 || id >= len(retries) || b.Limit != 1 {
					return sf.BatchResult{}, invalid
				}
				n := retries[id].Add(1)
				if n != int64(b.Attempt) {
					return sf.BatchResult{}, invalid
				}
				if n == 1 {
					return sf.BatchResult{}, transient
				}
				return sf.BatchResult{Count: 1}, nil
			}
			pages.Add(1)
			// 每页 17 条成功、2 条临时失败、1 条永久失败。
			start := int(b.Spec.Start)
			return sf.BatchResult{Count: 20, Failures: []sf.ItemFailure{
				{ID: strconv.Itoa(start), Err: transient},
				{ID: strconv.Itoa(start + 1), Err: transient},
				{ID: strconv.Itoa(start + 2), Err: invalid},
			}}, nil
		})
		j := runSinglePageSlices(t, r, handle, 5, 20, sf.WithPollInterval(time.Millisecond),
			sf.WithRetry(2, time.Millisecond, 2*time.Millisecond))
		if pages.Load() != 5 || j.Succeeded != 5 || j.Processed != 95 || j.RetrySucceeded != 10 || j.RetryFailed != 5 {
			t.Fatalf("pages=%d job=%+v", pages.Load(), j)
		}
		for id := range retries {
			var want int64
			if id%20 < 2 {
				want = 2
			}
			if got := retries[id].Load(); got != want {
				t.Errorf("item %d retried %d times, want %d", id, got, want)
			}
		}
	})
}
