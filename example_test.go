package shardflow_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/store/memory"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func ExampleEngine() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	handler := sf.BatchHandlerFunc(func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
		return sf.BatchResult{Count: int(b.Spec.End - b.Spec.Start)}, nil
	})
	engine, err := sf.New(memory.New(), handler)
	if err != nil {
		fmt.Println(err)
		return
	}
	id, err := engine.SubmitJob(ctx, "orders", sf.IDRangeSlicer{Start: 1, End: 251, Step: 100})
	if err != nil {
		fmt.Println(err)
		return
	}
	if err := engine.Start(ctx); err != nil {
		fmt.Println(err)
		return
	}
	defer engine.Stop(context.Background())
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		job, err := engine.Job(ctx, id)
		if err != nil {
			fmt.Println(err)
			return
		}
		if job.Done() {
			fmt.Printf("%d slices, %d items\n", job.Succeeded, job.Processed)
			return
		}
		<-tick.C
	}
	// Output: 3 slices, 250 items
}

type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	tickers map[*fakeTicker]time.Time
}
type fakeTicker struct {
	clock    *fakeClock
	interval time.Duration
	ch       chan time.Time
}

var _ sf.Clock = (*fakeClock)(nil)
var _ sf.Ticker = (*fakeTicker)(nil)

func clock() *fakeClock {
	return &fakeClock{now: time.Unix(1700000000, 0), tickers: make(map[*fakeTicker]time.Time)}
}
func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *fakeClock) NewTicker(d time.Duration) sf.Ticker {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTicker{c, d, make(chan time.Time, 1)}
	c.tickers[t] = c.now.Add(d)
	return t
}
func (t *fakeTicker) C() <-chan time.Time { return t.ch }
func (t *fakeTicker) Stop()               { t.clock.mu.Lock(); delete(t.clock.tickers, t); t.clock.mu.Unlock() }
func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	for t, at := range c.tickers {
		if c.now.Before(at) {
			continue
		}
		c.tickers[t] = c.now.Add(t.interval)
		select {
		case t.ch <- c.now:
		default:
		}
	}
}

func until(t *testing.T, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatal("condition timed out")
		}
		runtime.Gosched()
	}
}

func engine(t *testing.T, s sf.TaskRepository, h sf.BatchHandlerFunc, opts ...sf.Option) *sf.Engine {
	t.Helper()
	e, err := sf.New(s, h, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := e.Stop(ctx); err != nil {
			t.Error(err)
		}
	})
	return e
}

func submit(t *testing.T, e *sf.Engine) int64 {
	t.Helper()
	id, err := e.SubmitJob(t.Context(), "test", sf.IDRangeSlicer{Start: 1, End: 5, Step: 4})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestPartialRetry(t *testing.T) {
	c := clock()
	seen := make(chan sf.Batch, 10)
	errBusy := errors.New("busy")
	e := engine(t, memory.New(), func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
		seen <- b
		switch {
		case b.ItemID == "2" && b.Attempt == 1:
			return sf.BatchResult{}, sf.Retryable(errBusy)
		case b.ItemID == "2":
			return sf.BatchResult{Count: 1}, nil
		case b.Cursor == "3":
			return sf.BatchResult{Count: 2, Failures: []sf.ItemFailure{{ID: "4", Err: sf.Fatal(errBusy)}}}, nil
		default:
			return sf.BatchResult{Count: 2, Next: "3", Failures: []sf.ItemFailure{{ID: "2", Err: errBusy}}}, nil
		}
	}, sf.WithClock(c), sf.WithWorkers(1), sf.WithBatchSize(2), sf.WithRetry(2, time.Second, 4*time.Second))
	id := submit(t, e)
	job := func() sf.Job {
		j, err := e.Job(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		return j
	}
	until(t, func() bool { return job().Succeeded == 1 })
	if j := job(); j.Processed != 2 || j.RetryFailed != 1 || j.RetryPending != 1 || j.Done() {
		t.Fatal(j)
	}
	c.advance(400 * time.Millisecond)
	c.advance(600 * time.Millisecond)
	until(t, func() bool {
		snap, err := e.Snapshot(t.Context(), 0, 1)
		return err == nil && snap.Calls == 3 && snap.Busy == 0
	})
	c.advance(2 * time.Second)
	until(t, func() bool { return job().Done() })
	if j := job(); j.Processed != 3 || j.RetryFailed != 1 || j.RetrySucceeded != 1 || len(seen) != 4 {
		t.Fatal(j)
	}
	for i := range 4 {
		b := <-seen
		if i >= 2 && (b.ItemID != "2" || b.Attempt != i-1 || b.Limit != 1) {
			t.Fatal(b)
		}
	}
}

type badSlicer struct{}

var _ sf.Slicer = badSlicer{}

func (badSlicer) Split(context.Context) ([]sf.SliceSpec, error) { panic("split bug") }

func TestCallbackFailure(t *testing.T) {
	for _, tc := range []struct {
		name string
		fn   sf.BatchHandlerFunc
		want string
	}{
		{"panic", func(context.Context, sf.Batch) (sf.BatchResult, error) { panic("handler bug") }, "callback_panic"},
		{"bad result", func(context.Context, sf.Batch) (sf.BatchResult, error) { return sf.BatchResult{Count: 101}, nil }, "invalid_argument"},
		{"fatal", func(context.Context, sf.Batch) (sf.BatchResult, error) {
			return sf.BatchResult{}, sf.Fatal(errors.New("permanent"))
		}, "fatal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := engine(t, memory.New(), tc.fn)
			if _, err := e.SubmitJob(t.Context(), "boom", badSlicer{}); !errors.Is(err, sf.ErrCallbackPanic) || strings.Contains(err.Error(), "goroutine") || strings.Contains(err.Error(), "split bug") || strings.Contains(err.Error(), "boom") {
				t.Fatal(err)
			}
			id := submit(t, e)
			until(t, func() bool {
				j, err := e.Job(t.Context(), id)
				return err == nil && j.Failed == 1 && j.LastError == tc.want
			})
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

func TestSlicers(t *testing.T) {
	ctx := t.Context()
	ids, err := (sf.IDRangeSlicer{Start: math.MaxInt64 - 3, End: math.MaxInt64, Step: 2}).Split(ctx)
	if err != nil || len(ids) != 2 || ids[1].End != math.MaxInt64 || ids[0].End != ids[1].Start {
		t.Fatal(ids, err)
	}
	zone, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	day := time.Date(2025, 3, 9, 0, 0, 0, 0, zone)
	dates := sf.DateRangeSlicer{Start: day, End: day.Add(24 * time.Hour), Step: 24 * time.Hour}
	days, err := dates.Split(ctx)
	if err != nil || len(days) != 2 || days[0].End-days[0].Start != int64(23*time.Hour) {
		t.Fatal(days, err)
	}
	dates.Step = time.Hour
	if hours, err := dates.Split(ctx); err != nil || len(hours) != 24 {
		t.Fatal(hours, err)
	}
}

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

func TestBoundedWorkers(t *testing.T) {
	const workers = 3
	var active, peak atomic.Int32
	release := make(chan struct{})
	e := engine(t, memory.New(), func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
		n := active.Add(1)
		defer active.Add(-1)
		for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
		}
		select {
		case <-ctx.Done():
			return sf.BatchResult{}, ctx.Err()
		case <-release:
			return sf.BatchResult{Count: 1}, nil
		}
	}, sf.WithWorkers(workers))
	id, err := e.SubmitJob(t.Context(), "bounded", sf.IDRangeSlicer{Start: 0, End: 100, Step: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	until(t, func() bool { return active.Load() == workers })
	close(release)
	until(t, func() bool { j, err := e.Job(t.Context(), id); return err == nil && j.Done() && j.Processed == 100 })
	if peak.Load() != workers {
		t.Fatalf("peak workers %d", peak.Load())
	}
}

func TestRetryBudget(t *testing.T) {
	c := clock()
	var count atomic.Int32
	e := engine(t, memory.New(), func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
		count.Add(1)
		return sf.BatchResult{}, sf.Retryable(errors.New("offline"))
	}, sf.WithClock(c), sf.WithWorkers(1), sf.WithRetry(2, time.Second, 2*time.Second))
	id := submit(t, e)
	for i := range 2 {
		until(t, func() bool {
			snap, err := e.Snapshot(t.Context(), 0, 1)
			return err == nil && snap.Busy == 0 && snap.Calls == int64(i+1)
		})
		c.advance(time.Second << i)
	}
	until(t, func() bool { j, err := e.Job(t.Context(), id); return err == nil && j.Failed == 1 && j.Done() })
	if count.Load() != 3 {
		t.Fatalf("unexpected calls %d", count.Load())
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
