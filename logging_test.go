package shardflow_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/memory"
)

type privateSplit struct{ err error }

func (s privateSplit) Split(context.Context) ([]sf.SliceSpec, error) { return nil, s.err }

func TestDiagnosticCodes(t *testing.T) {
	cause := errors.New("private")
	for _, tc := range []struct {
		err  error
		want string
	}{
		{nil, ""}, {cause, "unknown"}, {sf.ErrJobNotFound, "job_not_found"},
		{sf.ErrLeaseLost, "lease_lost"}, {sf.ErrCircuitOpen, "circuit_open"},
		{sf.ErrInvalid, "invalid_argument"}, {sf.ErrCallbackPanic, "callback_panic"},
		{context.Canceled, "canceled"}, {context.DeadlineExceeded, "timeout"},
		{sf.Retryable(sf.Fatal(cause)), "retryable"}, {sf.Fatal(cause), "fatal"},
		{sf.Fatal(fmt.Errorf("private: %w", sf.ErrInvalid)), "invalid_argument"},
	} {
		got := sf.ErrorCode(tc.err)
		if got != tc.want || sf.SafeErrorCode(got) != got {
			t.Fatalf("code = %q, want %q", got, tc.want)
		}
	}
	for _, v := range []string{"fatal\nprivate", " fatal", "timeout: private", "FATAL"} {
		if sf.SafeErrorCode(v) != "unknown" {
			t.Fatal("accepted non-code")
		}
	}
}

func TestPrivateDiagnostics(t *testing.T) {
	const marker = "private-fixture"
	cause := errors.New(marker + "\nforged log")
	var logs bytes.Buffer
	h := func(_ context.Context, b sf.Batch) (sf.BatchResult, error) {
		switch b.Spec.Start {
		case 0:
			panic(marker)
		case 1:
			return sf.BatchResult{Count: 1, Failures: []sf.ItemFailure{{ID: marker, Err: sf.Fatal(cause)}}}, nil
		default:
			return sf.BatchResult{}, sf.Fatal(cause)
		}
	}
	repo := memory.New()
	e := engine(t, repo, h, sf.WithWorkers(3), sf.WithLogger(slog.New(slog.NewJSONHandler(&logs, nil))))
	ctx := t.Context()
	if _, err := e.SubmitJob(ctx, marker, privateSplit{cause}); !errors.Is(err, cause) || strings.Contains(fmt.Sprint(err), marker) {
		t.Fatal("split cause not protected")
	}
	id, err := e.SubmitJob(ctx, marker, sf.IDRangeSlicer{End: 3, Step: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	until(t, func() bool {
		j, err := repo.Job(ctx, id)
		return err == nil && j.Failed == 2 && j.RetryFailed == 1 && j.LastError == "fatal"
	})
	if err := e.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String(), marker) || strings.Contains(logs.String(), "goroutine") {
		t.Fatal("private value reached log")
	}
	seen := map[string]bool{}
	for _, line := range bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte("\n")) {
		var event map[string]any
		if err := json.Unmarshal(line, &event); err != nil {
			t.Fatal(err)
		}
		for key := range event {
			switch key {
			case "time", "level", "msg", "job_id", "worker_id", "slice_id", "lease_version", "attempt", "error_code", "trace_id":
			default:
				t.Fatalf("unexpected log attribute %s", key)
			}
		}
		if event["msg"] == "job submitted" {
			if event["job_id"] != float64(id) || event["trace_id"] == nil || event["error_code"] != nil {
				t.Fatal("invalid submission metadata")
			}
			continue
		}
		if event["job_id"] != float64(id) || event["worker_id"] == nil || event["slice_id"] == nil || event["lease_version"] != float64(1) || event["attempt"] != float64(0) {
			t.Fatal("missing execution metadata")
		}
		seen[fmt.Sprint(event["error_code"])] = true
	}
	if len(seen) != 2 || !seen["fatal"] || !seen["callback_panic"] {
		t.Fatal("unexpected batch codes")
	}
}

type blockedOutput struct{ entered, release chan struct{} }

func (w blockedOutput) Write(p []byte) (int, error) {
	select {
	case w.entered <- struct{}{}:
	default:
	}
	<-w.release
	return len(p), nil
}

func slowLogger(t *testing.T) (sf.Option, blockedOutput) {
	t.Helper()
	w := blockedOutput{make(chan struct{}, 1), make(chan struct{})}
	return sf.WithLogger(slog.New(slog.NewJSONHandler(w, nil))), w
}

func awaitSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("expected signal")
	}
}

func TestBlockedLogAfterCommit(t *testing.T) {
	ctx := t.Context()
	opt, w := slowLogger(t)
	defer close(w.release)
	repo := memory.New()
	e := engine(t, repo, func(_ context.Context, b sf.Batch) (sf.BatchResult, error) {
		if b.Name == "bad" {
			return sf.BatchResult{}, sf.Fatal(errors.New("private"))
		}
		return sf.BatchResult{Count: 1}, nil
	}, sf.WithWorkers(1), sf.WithPollInterval(time.Millisecond), opt)
	spec := sf.IDRangeSlicer{End: 1, Step: 1}
	id, err := repo.CreateJob(ctx, "bad", []sf.SliceSpec{{End: 1}}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	awaitSignal(t, w.entered)
	if j, err := e.Job(ctx, id); err != nil || j.Failed != 1 {
		t.Fatal("logging preceded commit")
	}
	id, err = e.SubmitJob(ctx, "good", spec)
	if err != nil {
		t.Fatal(err)
	}
	until(t, func() bool { j, err := e.Job(ctx, id); return err == nil && j.Succeeded == 1 })
	stop, stopCancel := context.WithCancel(ctx)
	stopCancel()
	if err := e.Stop(stop); !errors.Is(err, context.Canceled) {
		t.Fatal("stop must respect its caller's cancellation while draining")
	}
}

func TestLogOverflowAndDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	w := blockedOutput{make(chan struct{}, 1), make(chan struct{})}
	release := sync.OnceFunc(func() { close(w.release) })
	defer release()
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(io.MultiWriter(w, &buf), nil))
	repo := memory.New()
	e := engine(t, repo, func(context.Context, sf.Batch) (sf.BatchResult, error) {
		return sf.BatchResult{}, sf.Fatal(errors.New("private"))
	}, sf.WithWorkers(1), sf.WithPollInterval(time.Millisecond), sf.WithLogger(logger))
	// 直接发布到仓库，隔离本用例要计数的 Worker 日志。
	if _, err := repo.CreateJob(ctx, "first", []sf.SliceSpec{{End: 1}}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	awaitSignal(t, w.entered) // 写协程已取走第一条事件，此时队列的 256 个位置均为空。
	specs, err := (sf.IDRangeSlicer{End: 300, Step: 1}).Split(ctx)
	if err != nil {
		t.Fatal(err)
	}
	id, err := repo.CreateJob(ctx, "private-name", specs, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	until(t, func() bool {
		s, err := e.Snapshot(ctx, 0, 1)
		return err == nil && len(s.Jobs) == 1 && s.Jobs[0].ID == id && s.Jobs[0].Failed == 300 && s.DroppedLogs == 44 && s.LogErrors == 0
	})
	// 即使写协程仍被阻塞，所有生产者也应能退出，调用方随后可以再次等待。
	stop, stopCancel := context.WithCancel(ctx)
	stopCancel()
	if err := e.Stop(stop); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	results := make(chan error, 4)
	for range cap(results) {
		go func() { results <- e.Stop(ctx) }()
	}
	release()
	for range cap(results) {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	lines := bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n"))
	if len(lines) != 257 || bytes.Contains(buf.Bytes(), []byte("private")) {
		t.Fatalf("unexpected output, %d records", len(lines))
	}
	for i, line := range lines {
		var r struct {
			Slice int `json:"slice_id"`
		}
		if err := json.Unmarshal(line, &r); err != nil || r.Slice != i+1 {
			t.Fatalf("event %d out of order", i)
		}
	}
}

type faultyHandler struct {
	slog.Handler
	calls int
}

var _ slog.Handler = (*faultyHandler)(nil)

func (h *faultyHandler) Enabled(context.Context, slog.Level) bool {
	h.calls++
	switch h.calls {
	case 1:
		panic("private")
	case 2:
		return false
	}
	return true
}

func (h *faultyHandler) Handle(ctx context.Context, r slog.Record) error {
	switch h.calls {
	case 3:
		return errors.New("private")
	case 4:
		panic("private")
	}
	return h.Handler.Handle(ctx, r)
}

func TestLogHandlerFailures(t *testing.T) {
	var buf bytes.Buffer
	h := &faultyHandler{Handler: slog.NewJSONHandler(&buf, nil)}
	e := engine(t, memory.New(), func(context.Context, sf.Batch) (sf.BatchResult, error) {
		return sf.BatchResult{}, sf.Fatal(errors.New("private"))
	}, sf.WithLogger(slog.New(h)))
	ctx := t.Context()
	id, err := e.SubmitJob(ctx, "errors", sf.IDRangeSlicer{End: 5, Step: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	until(t, func() bool { j, err := e.Job(ctx, id); return err == nil && j.Failed == 5 })
	if err := e.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	s, err := e.Snapshot(ctx, 0, 1)
	if err != nil || s.LogErrors != 3 || s.DroppedLogs != 0 || h.calls != 6 || bytes.Count(buf.Bytes(), []byte("\n")) != 2 || strings.Contains(buf.String(), "private") {
		t.Fatal("handler failures must be counted and isolated", s, err)
	}
}

type failedRenewal struct{ sf.TaskRepository }

func (failedRenewal) Renew(context.Context, sf.Lease, time.Time, time.Duration) error {
	return sf.ErrLeaseLost
}

func TestBlockedLogAfterLeaseLoss(t *testing.T) {
	c := clock()
	canceled := make(chan struct{})
	opt, w := slowLogger(t)
	defer close(w.release)
	ctx := t.Context()
	repo := failedRenewal{memory.New()}
	e := engine(t, repo, func(ctx context.Context, _ sf.Batch) (sf.BatchResult, error) {
		<-ctx.Done()
		close(canceled)
		return sf.BatchResult{}, ctx.Err()
	}, sf.WithWorkers(1), sf.WithClock(c), sf.WithLeaseTTL(3*time.Second), opt)
	if _, err := repo.CreateJob(ctx, "job", []sf.SliceSpec{{End: 1}}, c.Now()); err != nil {
		t.Fatal(err)
	}
	if err := e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	until(t, func() bool { c.mu.Lock(); defer c.mu.Unlock(); return len(c.tickers) == 3 })
	c.advance(time.Second)
	awaitSignal(t, w.entered)
	awaitSignal(t, canceled)
}

func TestBlockedLogDuringReap(t *testing.T) {
	ctx, c := t.Context(), clock()
	repo := &observed{TaskRepository: memory.New()}
	// 两个租约相隔一个时钟周期到期，首条回收日志写入时阻塞。
	id, err := repo.CreateJob(ctx, "orphan", []sf.SliceSpec{{End: 1}, {Start: 1, End: 2}}, c.Now())
	if err != nil {
		t.Fatal(err)
	}
	for _, ttl := range []time.Duration{time.Second, 2 * time.Second} {
		if _, err := repo.Claim(ctx, c.Now(), ttl); err != nil {
			t.Fatal(err)
		}
	}
	opt, w := slowLogger(t)
	defer close(w.release)
	e := engine(t, repo, func(ctx context.Context, _ sf.Batch) (sf.BatchResult, error) {
		<-ctx.Done()
		return sf.BatchResult{}, ctx.Err()
	}, sf.WithWorkers(1), sf.WithClock(c), sf.WithLeaseTTL(3*time.Second), opt)
	if _, err := repo.CreateJob(ctx, "active", []sf.SliceSpec{{End: 1}}, c.Now()); err != nil {
		t.Fatal(err)
	}
	if err := e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	until(t, func() bool { c.mu.Lock(); defer c.mu.Unlock(); return len(c.tickers) == 3 })
	for i := 1; i <= 2; i++ {
		c.advance(time.Second)
		until(t, func() bool {
			j, err := e.Job(ctx, id)
			return err == nil && j.Pending == int64(i) && repo.renewals.Load() == int32(i)
		})
		if i == 1 {
			awaitSignal(t, w.entered)
		}
	}
}
