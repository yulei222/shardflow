package shardflow_test

import (
	"context"
	"errors"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/memory"
)

// 从仓库入口观察领取上下文，避免依赖空闲 Worker 和回收器持有几个定时器。
type shutdownRepo struct {
	*observed
	claims chan (<-chan struct{})
}

var _ sf.TaskRepository = (*shutdownRepo)(nil)

func (r *shutdownRepo) Claim(ctx context.Context, now time.Time, ttl time.Duration) (sf.Slice, error) {
	select {
	case r.claims <- ctx.Done():
	default:
	}
	return r.TaskRepository.Claim(ctx, now, ttl)
}

func TestStoppedEngine(t *testing.T) {
	e := engine(t, memory.New(), func(context.Context, sf.Batch) (sf.BatchResult, error) {
		return sf.BatchResult{}, nil
	})
	if err := e.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := e.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, stop := range []func(context.Context) error{e.Shutdown, e.Stop} {
		if err := stop(canceled); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Start(t.Context()); !errors.Is(err, sf.ErrStarted) {
		t.Fatalf("restarted stopped engine: %v", err)
	}
}

func TestShutdownDrainsCurrentPage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c := clock()
	repo := &shutdownRepo{&observed{TaskRepository: memory.New()}, make(chan (<-chan struct{}), 1)}
	started, release := make(chan struct{}), make(chan struct{})
	e := engine(t, repo, func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
		if b.Cursor != "" {
			t.Error("claimed the next page during shutdown")
			return sf.BatchResult{}, sf.Fatal(sf.ErrInvalid)
		}
		close(started)
		select {
		case <-release:
			return sf.BatchResult{Count: 2, Next: "3"}, nil
		case <-ctx.Done():
			return sf.BatchResult{}, ctx.Err()
		}
	}, sf.WithClock(c), sf.WithWorkers(2), sf.WithLeaseTTL(3*time.Second))
	if err := e.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	id := submit(t, e)
	awaitSignal(t, started)
	c.advance(time.Second)
	until(t, func() bool { return repo.renewals.Load() == 1 })
	done := make(chan error, 1)
	go func() { done <- e.Shutdown(ctx) }()
	awaitSignal(t, <-repo.claims)
	for i := range 4 {
		c.advance(time.Second)
		until(t, func() bool { return repo.renewals.Load() == int32(i+2) })
	}
	select {
	case err := <-done:
		t.Fatalf("returned before checkpoint: %v", err)
	default:
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(c.tickers) != 0 {
		t.Fatal("leaked ticker")
	}
	if err := e.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	next, err := repo.Claim(ctx, c.Now(), time.Second)
	if err != nil || next.JobID != id || next.Cursor != "3" || next.Processed != 2 || next.Version != 2 {
		t.Fatalf("next page %+v err=%v", next, err)
	}
}

func TestShutdownInterrupted(t *testing.T) {
	for _, mode := range []string{"deadline", "cancel wait", "Stop", "parent"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			started, canceled := make(chan struct{}), make(chan struct{})
			repo := &shutdownRepo{&observed{TaskRepository: memory.New()}, make(chan (<-chan struct{}), 1)}
			e := engine(t, repo, func(ctx context.Context, _ sf.Batch) (sf.BatchResult, error) {
				close(started)
				<-ctx.Done()
				close(canceled)
				return sf.BatchResult{Count: 1}, nil
			}, sf.WithWorkers(1))
			id, err := e.SubmitJob(ctx, "cancel", sf.IDRangeSlicer{End: 1, Step: 1})
			if err != nil {
				t.Fatal(err)
			}
			if err := e.Start(ctx); err != nil {
				t.Fatal(err)
			}
			awaitSignal(t, started)
			wait, stop := context.WithTimeout(t.Context(), 3*time.Second)
			defer stop()
			if mode == "deadline" {
				expired, end := context.WithDeadline(wait, time.Now().Add(-time.Second))
				defer end()
				if err := e.Shutdown(expired); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal(err)
				}
			} else {
				drain, interrupt := context.WithCancel(wait)
				defer interrupt()
				done := make(chan error, 1)
				go func() { done <- e.Shutdown(drain) }()
				awaitSignal(t, <-repo.claims)
				select {
				case <-canceled:
					t.Fatal("shutdown canceled the active batch before interruption")
				default:
				}
				var want error
				switch mode {
				case "cancel wait":
					want = context.Canceled
					interrupt()
				case "parent":
					cancel()
				case "Stop":
					if err := e.Stop(wait); err != nil {
						t.Fatal(err)
					}
				}
				if err := <-done; !errors.Is(err, want) {
					t.Fatal(err)
				}
			}
			awaitSignal(t, canceled)
			if err := e.Stop(wait); err != nil {
				t.Fatal(err)
			}
			if j, err := e.Job(wait, id); err != nil || j.Processed != 0 || j.Running != 1 {
				t.Fatal(j, err)
			}
		})
	}
}
