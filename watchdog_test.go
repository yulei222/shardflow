package shardflow_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/memory"
)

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
