package shardflow_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/memory"
)

// 同一轮请求同时起跑。每个调用独占结果槽，返回前等待全部调用退出。
func concurrentCalls(ctx context.Context, h sf.BatchHandler, name string, n int) []error {
	results := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(n)
	for i := range results {
		go func() {
			defer wg.Done()
			select {
			case <-ctx.Done():
				results[i] = ctx.Err()
			case <-start:
				_, results[i] = h.HandleBatch(ctx, sf.Batch{Name: name})
			}
		}()
	}
	close(start)
	wg.Wait()
	return results
}

func TestConcurrentCircuitProbes(t *testing.T) {
	const n = 30
	for _, fail := range []bool{true, false} {
		name := "close"
		if fail {
			name = "reopen"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			c := clock()
			down := errors.New("down")
			var calls, denied atomic.Int64
			release := make(chan struct{})
			h := sf.CircuitBreakerMiddleware(n, time.Second, c)(sf.BatchHandlerFunc(func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
				calls.Add(1)
				switch b.Name {
				case "fail":
					return sf.BatchResult{}, down
				case "probe":
					// 等其他请求全部被拒绝，避免探针过早成功后合法放行后续请求。
					select {
					case <-ctx.Done():
						return sf.BatchResult{}, ctx.Err()
					case <-release:
					}
					if fail {
						return sf.BatchResult{}, down
					}
				}
				return sf.BatchResult{}, nil
			}))
			for _, err := range concurrentCalls(ctx, h, "fail", n) {
				if !errors.Is(err, down) {
					t.Fatalf("before threshold: %v", err)
				}
			}
			if _, err := h.HandleBatch(ctx, sf.Batch{}); !errors.Is(err, sf.ErrCircuitOpen) || calls.Load() != n {
				t.Fatalf("open: calls=%d err=%v", calls.Load(), err)
			}
			c.advance(time.Second)
			probe := sf.BatchHandlerFunc(func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
				r, err := h.HandleBatch(ctx, b)
				if errors.Is(err, sf.ErrCircuitOpen) && denied.Add(1) == n-1 {
					close(release)
				}
				return r, err
			})
			var wantProbe, wantNext error
			if fail {
				wantProbe, wantNext = down, sf.ErrCircuitOpen
			}
			for _, err := range concurrentCalls(ctx, probe, "probe", n) {
				if !errors.Is(err, sf.ErrCircuitOpen) && !errors.Is(err, wantProbe) {
					t.Fatalf("probe: %v", err)
				}
			}
			if denied.Load() != n-1 || calls.Load() != n+1 {
				t.Fatalf("denied=%d downstream=%d", denied.Load(), calls.Load())
			}
			if _, err := h.HandleBatch(ctx, sf.Batch{}); !errors.Is(err, wantNext) {
				t.Fatalf("after probe: %v", err)
			}
		})
	}
}

func TestConcurrentRateLimitBurst(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// 补充一个令牌需要 100 秒，超过请求截止时间，避免依赖调度速度和 Sleep。
	var calls atomic.Int64
	h := sf.RateLimitMiddleware(0.01, 3)(sf.BatchHandlerFunc(func(context.Context, sf.Batch) (sf.BatchResult, error) {
		calls.Add(1)
		return sf.BatchResult{}, nil
	}))
	var allowed int
	for _, err := range concurrentCalls(ctx, h, "burst", 30) {
		if err == nil {
			allowed++
		}
	}
	if ctx.Err() != nil || allowed != 3 || calls.Load() != 3 {
		t.Fatalf("allowed=%d downstream=%d ctx=%v", allowed, calls.Load(), ctx.Err())
	}
}

func TestSlowBatchKeepsLease(t *testing.T) {
	c := clock()
	repo := &observed{TaskRepository: memory.New()}
	started, finish := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	e := engine(t, repo, func(ctx context.Context, _ sf.Batch) (sf.BatchResult, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-ctx.Done():
			return sf.BatchResult{}, ctx.Err()
		case <-finish:
			return sf.BatchResult{Count: 4}, nil
		}
	}, sf.WithWorkers(2), sf.WithClock(c), sf.WithLeaseTTL(150*time.Millisecond))
	id := submit(t, e)
	awaitSignal(t, started)
	until(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return len(c.tickers) == 4 // 两个 Worker、回收器、一个心跳。
	})
	for i := range 8 {
		c.advance(50 * time.Millisecond)
		until(t, func() bool { return repo.renewals.Load() == int32(i+1) })
		if n, err := repo.Reap(t.Context(), c.Now()); err != nil || n != 0 {
			t.Fatalf("reaped live batch: %d %v", n, err)
		}
	}
	close(finish)
	until(t, func() bool {
		j, err := e.Job(t.Context(), id)
		return err == nil && j.Done() && j.Succeeded == 1 && j.Processed == 4
	})
	if err := e.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || len(c.tickers) != 0 {
		t.Fatalf("calls=%d tickers=%d", calls.Load(), len(c.tickers))
	}
}
