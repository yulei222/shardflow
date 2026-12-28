package shardflow_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
)

func TestMiddleware(t *testing.T) {
	ctx := t.Context()
	c := clock()
	down := errors.New("down")
	var calls atomic.Int32
	probe, release := make(chan struct{}), make(chan struct{})
	h := sf.CircuitBreakerMiddleware(1, time.Second, c)(sf.BatchHandlerFunc(func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
		switch calls.Add(1) {
		case 1:
			return sf.BatchResult{}, down
		case 2:
			close(probe)
			select {
			case <-release:
			case <-ctx.Done():
				return sf.BatchResult{}, ctx.Err()
			}
		}
		return sf.BatchResult{}, nil
	}))
	call := func() error { _, err := h.HandleBatch(ctx, sf.Batch{}); return err }
	if !errors.Is(call(), down) || !errors.Is(call(), sf.ErrCircuitOpen) {
		t.Fatal("did not open")
	}
	c.advance(time.Second)
	done := make(chan error, 1)
	go func() { done <- call() }()
	<-probe
	denied := call()
	close(release)
	if err := <-done; err != nil || !errors.Is(denied, sf.ErrCircuitOpen) || call() != nil {
		t.Fatal("half-open probe failure")
	}
	limited := sf.RateLimitMiddleware(1, 1)(h)
	if _, err := limited.HandleBatch(ctx, sf.Batch{}); err != nil {
		t.Fatal(err)
	}
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := limited.HandleBatch(stopped, sf.Batch{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestCircuitGeneration(t *testing.T) {
	c := clock()
	entered, release := make(chan struct{}), make(chan struct{})
	down := errors.New("down")
	h := sf.CircuitBreakerMiddleware(1, time.Second, c)(sf.BatchHandlerFunc(func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
		if b.Name == "late" {
			close(entered)
			select {
			case <-ctx.Done():
				return sf.BatchResult{}, ctx.Err()
			case <-release:
			}
		}
		if b.Name == "fail" {
			return sf.BatchResult{}, down
		}
		return sf.BatchResult{}, nil
	}))
	call := func(name string) error { _, err := h.HandleBatch(t.Context(), sf.Batch{Name: name}); return err }
	done := make(chan error, 1)
	go func() { done <- call("late") }()
	<-entered
	first := call("fail")
	close(release)
	if err := <-done; err != nil || !errors.Is(first, down) || !errors.Is(call("ok"), sf.ErrCircuitOpen) {
		t.Fatal("old success closed the new circuit")
	}
	c.advance(time.Second)
	if !errors.Is(call("fail"), down) || !errors.Is(call("ok"), sf.ErrCircuitOpen) {
		t.Fatal("probe did not reopen")
	}
	c.advance(time.Second)
	if err := call("ok"); err != nil {
		t.Fatal(err)
	}
}
