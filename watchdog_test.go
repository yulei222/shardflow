package shardflow_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/memory"
)

// 把写入和返回分开，确保下一次续租发生在 Commit 返回之前。
type delayedCommit struct {
	sf.TaskRepository
	entered   chan struct{}
	commitErr error
	renewErr  error
}

var _ sf.TaskRepository = delayedCommit{}

func (d delayedCommit) Commit(ctx context.Context, l sf.Lease, now time.Time, c sf.Checkpoint) error {
	err := d.commitErr
	if err == nil {
		err = d.TaskRepository.Commit(ctx, l, now, c)
	}
	close(d.entered)
	<-ctx.Done()
	return err
}

func (d delayedCommit) Renew(ctx context.Context, l sf.Lease, now time.Time, ttl time.Duration) error {
	if d.renewErr != nil {
		return d.renewErr
	}
	if err := d.TaskRepository.Renew(ctx, l, now, ttl); err != nil {
		return fmt.Errorf("delayed renewal: %w", err)
	}
	return nil
}

func TestHeartbeatDuringCommit(t *testing.T) {
	for _, tc := range []struct {
		name      string
		commitErr error
		renewErr  error
		wantWarn  bool
		wantError bool
	}{
		{"committed before renewal", nil, nil, false, false},
		{"unrelated renewal failure", nil, sf.ErrInvalid, true, false},
		{"lost during failed commit", sf.ErrInvalid, sf.ErrLeaseLost, true, true},
		{"lost cancels commit", fmt.Errorf("commit: %w", context.Canceled), sf.ErrLeaseLost, true, false},
		{"canceled with rollback error", errors.Join(context.Canceled, sf.ErrInvalid), sf.ErrLeaseLost, true, true},
		{"lost with unrelated renewal error", nil, errors.Join(sf.ErrLeaseLost, sf.ErrInvalid), true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := clock()
			repo := delayedCommit{memory.New(), make(chan struct{}), tc.commitErr, tc.renewErr}
			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			e := engine(t, repo, func(context.Context, sf.Batch) (sf.BatchResult, error) {
				return sf.BatchResult{Count: 1}, nil
			}, sf.WithClock(c), sf.WithWorkers(1), sf.WithLeaseTTL(3*time.Second), sf.WithLogger(logger))
			id := submit(t, e)
			awaitSignal(t, repo.entered)
			until(t, func() bool { c.mu.Lock(); defer c.mu.Unlock(); return len(c.tickers) == 3 })
			c.advance(time.Second)
			until(t, func() bool {
				s, err := e.Snapshot(t.Context(), 0, 1)
				return err == nil && s.Busy == 0
			})
			if err := e.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			j, err := e.Job(t.Context(), id)
			if err != nil || j.Done() != (tc.commitErr == nil) {
				t.Fatal(j, err)
			}
			if strings.Contains(logs.String(), "renew lease") != tc.wantWarn ||
				strings.Contains(logs.String(), "commit checkpoint") != tc.wantError ||
				strings.Contains(logs.String(), "checkpoint committed") != j.Done() {
				t.Fatalf("unexpected events %s", logs.String())
			}
		})
	}
}

// 确保续租已经进入仓库，等 Stop 取消上下文后再返回续租结果。
type stoppingRenewal struct {
	sf.TaskRepository
	entered chan struct{}
	err     error
}

var _ sf.TaskRepository = stoppingRenewal{}

func (r stoppingRenewal) Renew(ctx context.Context, _ sf.Lease, _ time.Time, _ time.Duration) error {
	close(r.entered)
	<-ctx.Done()
	return r.err
}

func TestHeartbeatDuringStop(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		warn bool
	}{
		{"wrapped cancellation", fmt.Errorf("renew: %w", context.Canceled), false},
		{"independent failure", sf.ErrInvalid, true},
		{"independent timeout", context.DeadlineExceeded, true},
		{"cancellation and failure", fmt.Errorf("renew: %w", errors.Join(context.Canceled, sf.ErrInvalid)), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := clock()
			repo := stoppingRenewal{memory.New(), make(chan struct{}), tc.err}
			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, nil))
			e := engine(t, repo, func(ctx context.Context, _ sf.Batch) (sf.BatchResult, error) {
				<-ctx.Done()
				return sf.BatchResult{}, ctx.Err()
			}, sf.WithClock(c), sf.WithWorkers(1), sf.WithLeaseTTL(3*time.Second), sf.WithLogger(logger))
			submit(t, e)
			until(t, func() bool { c.mu.Lock(); defer c.mu.Unlock(); return len(c.tickers) == 3 })
			c.advance(time.Second)
			awaitSignal(t, repo.entered)
			if err := e.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(logs.String(), "renew lease") != tc.warn ||
				(tc.warn && !strings.Contains(logs.String(), sf.ErrorCode(tc.err))) {
				t.Fatalf("unexpected events %s", logs.String())
			}
		})
	}
}

type observed struct {
	sf.TaskRepository
	renewals atomic.Int32
}

var _ sf.TaskRepository = (*observed)(nil)

func (s *observed) Renew(ctx context.Context, l sf.Lease, now time.Time, ttl time.Duration) error {
	if err := s.TaskRepository.Renew(ctx, l, now, ttl); err != nil {
		return fmt.Errorf("test renewal: %w", err)
	}
	s.renewals.Add(1)
	return nil
}

func TestHeartbeatStopReap(t *testing.T) {
	c, s := clock(), &observed{TaskRepository: memory.New()}
	started := make(chan struct{}, 1)
	e := engine(t, s, func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
		started <- struct{}{}
		<-ctx.Done()
		return sf.BatchResult{}, ctx.Err()
	}, sf.WithWorkers(1), sf.WithClock(c), sf.WithLeaseTTL(3*time.Second))
	id := submit(t, e)
	until(t, func() bool { c.mu.Lock(); defer c.mu.Unlock(); return len(c.tickers) == 3 && len(started) == 1 })
	if err := e.Start(t.Context()); !errors.Is(err, sf.ErrStarted) {
		t.Fatal(err)
	}
	for i := range 4 {
		c.advance(time.Second)
		until(t, func() bool { return s.renewals.Load() == int32(i+1) })
	}
	if err := e.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(c.tickers) != 0 {
		t.Fatal("leaked ticker")
	}
	c.advance(3 * time.Second)
	next := engine(t, s, func(context.Context, sf.Batch) (sf.BatchResult, error) { return sf.BatchResult{Count: 4}, nil },
		sf.WithClock(c), sf.WithWorkers(1))
	if err := next.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	until(t, func() bool {
		c.advance(100 * time.Millisecond)
		j, err := next.Job(t.Context(), id)
		return err == nil && j.Done()
	})
}
