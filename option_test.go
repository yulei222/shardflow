package shardflow_test

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/memory"
)

func TestTypedNilDependencies(t *testing.T) {
	repo := memory.New()
	handle := sf.BatchHandlerFunc(func(context.Context, sf.Batch) (sf.BatchResult, error) { return sf.BatchResult{}, nil })
	var noRepo *memory.TaskRepository
	var noHandler sf.BatchHandlerFunc
	var noClock *fakeClock
	var noLogHandler *slog.JSONHandler
	for _, tc := range []struct {
		name    string
		repo    sf.TaskRepository
		handler sf.BatchHandler
		opts    []sf.Option
	}{
		{"repository", noRepo, handle, nil},
		{"handler", repo, noHandler, nil},
		{"clock", repo, handle, []sf.Option{sf.WithClock(noClock)}},
		{"logger handler", repo, handle, []sf.Option{sf.WithLogger(slog.New(noLogHandler))}},
		{"breaker clock", repo, handle, []sf.Option{sf.WithMiddleware(sf.CircuitBreakerMiddleware(1, time.Second, noClock))}},
		{"middleware result", repo, handle, []sf.Option{sf.WithMiddleware(sf.RateLimitMiddleware(1, 1),
			func(sf.BatchHandler) sf.BatchHandler { return noHandler })}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if e, err := sf.New(tc.repo, tc.handler, tc.opts...); e != nil || !errors.Is(err, sf.ErrInvalid) {
				t.Fatalf("invalid dependency accepted: %v", err)
			}
		})
	}

	e := engine(t, repo, handle)
	var noSlicer *sf.IDRangeSlicer
	if id, err := e.SubmitJob(t.Context(), "test", noSlicer); id != 0 || !errors.Is(err, sf.ErrInvalid) {
		t.Fatalf("invalid slicer: id=%d err=%v", id, err)
	}
	if jobs, err := repo.Jobs(t.Context(), 0, 1); err != nil || len(jobs) != 0 {
		t.Fatalf("unexpected publication: jobs=%v err=%v", jobs, err)
	}
}

// 只验证构造阶段的边界，避免为极端配置实际启动 Worker。
func TestWorkerCountBounds(t *testing.T) {
	handle := sf.BatchHandlerFunc(func(context.Context, sf.Batch) (sf.BatchResult, error) { return sf.BatchResult{}, nil })
	for _, n := range []int{-1, 0, math.MaxInt32, math.MaxInt} {
		if e, err := sf.New(memory.New(), handle, sf.WithWorkers(n)); e != nil || !errors.Is(err, sf.ErrInvalid) {
			t.Fatalf("workers=%d accepted, err=%v", n, err)
		}
	}
	for _, n := range []int{1, math.MaxInt32 - 1} {
		e := engine(t, memory.New(), handle, sf.WithWorkers(n))
		if s, err := e.Snapshot(t.Context(), 0, 1); err != nil || s.Workers != n {
			t.Fatalf("workers=%d got=%d err=%v", n, s.Workers, err)
		}
	}
}

func TestOptionBoundaries(t *testing.T) {
	handle := sf.BatchHandlerFunc(func(context.Context, sf.Batch) (sf.BatchResult, error) { return sf.BatchResult{}, nil })
	for _, opt := range []sf.Option{
		nil, sf.WithWorkers(0), sf.WithBatchSize(-1), sf.WithPollInterval(0), sf.WithLeaseTTL(2), sf.WithLeaseTTL(math.MaxInt64),
		sf.WithRetry(-1, 1, 2), sf.WithRetry(1, 0, 2), sf.WithRetry(1, 3, 2), sf.WithClock(nil), sf.WithLogger(nil),
		sf.WithMiddleware(nil), sf.WithMiddleware(sf.RateLimitMiddleware(math.NaN(), 1)),
		sf.WithMiddleware(sf.RateLimitMiddleware(1, 0)), sf.WithMiddleware(sf.CircuitBreakerMiddleware(0, time.Second)),
		sf.WithMiddleware(func(sf.BatchHandler) sf.BatchHandler { return nil }),
	} {
		if _, err := sf.New(memory.New(), handle, opt); !errors.Is(err, sf.ErrInvalid) {
			t.Fatal(err)
		}
	}
}
