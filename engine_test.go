package shardflow_test

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"runtime"
	"strings"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/memory"
)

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

type badSlicer struct{}

var _ sf.Slicer = badSlicer{}

func (badSlicer) Split(context.Context) ([]sf.SliceSpec, error) { panic("split bug") }

// 错误接口非空，但解包后可能是空指针。引擎应拒绝整页并能继续接收后续工作。
func TestCallbackTypedNilError(t *testing.T) {
	var missing *url.Error
	for _, tc := range []struct {
		name string
		err  error
		item bool
	}{
		{"batch", missing, false},
		{"wrapped", fmt.Errorf("private: %w", missing), false},
		{"joined", errors.Join(sf.ErrCircuitOpen, missing), false},
		{"item", missing, true},
		{"wrapped item", sf.Retryable(missing), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := memory.New()
			e := engine(t, repo, func(_ context.Context, b sf.Batch) (sf.BatchResult, error) {
				if b.Name == "next" {
					return sf.BatchResult{Count: 1}, nil
				}
				r := sf.BatchResult{Count: 2, Next: "unsafe"}
				if tc.item {
					r.Failures = []sf.ItemFailure{{ID: "a", Err: tc.err}}
					return r, nil
				}
				return r, tc.err
			}, sf.WithWorkers(1), sf.WithPollInterval(time.Millisecond))
			id := submit(t, e)
			ctx := t.Context()
			until(t, func() bool {
				j, err := e.Job(ctx, id)
				return err == nil && j.Done() && j.Failed == 1 && j.LastError == "invalid_argument" &&
					j.Processed == 0 && j.RetryFailed+j.RetryPending+j.RetrySucceeded == 0
			})
			if id, err := e.SubmitJob(ctx, "bad", privateSplit{tc.err}); id != 0 || !errors.Is(err, sf.ErrInvalid) || !sf.IsFatal(err) {
				t.Fatalf("unexpected split result: %d %v", id, err)
			}
			next, err := e.SubmitJob(ctx, "next", sf.IDRangeSlicer{End: 1, Step: 1})
			if err != nil {
				t.Fatal(err)
			}
			until(t, func() bool {
				j, err := e.Job(ctx, next)
				return err == nil && j.Succeeded == 1
			})
			if s, err := e.Snapshot(ctx, 0, 10); err != nil || len(s.Jobs) != 2 || s.Calls != 2 || s.Rejected != 0 {
				t.Fatal(s, err)
			}
		})
	}
}

type brokenMatch struct{}

var _ error = brokenMatch{}

func (brokenMatch) Error() string { return "private" }
func (brokenMatch) Is(error) bool { panic("broken matcher") }

func TestSplitClassificationPanic(t *testing.T) {
	e := engine(t, memory.New(), func(context.Context, sf.Batch) (sf.BatchResult, error) {
		return sf.BatchResult{}, nil
	})
	id, err := e.SubmitJob(t.Context(), "bad", privateSplit{brokenMatch{}})
	if id != 0 || err == nil || strings.Contains(err.Error(), "broken matcher") ||
		!errors.Is(err, sf.ErrCallbackPanic) || !sf.IsFatal(err) {
		t.Fatalf("unexpected split result: id=%d err=%v", id, err)
	}
}

func TestRetryItemCallbackError(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"nil cause", sf.Fatal((*url.Error)(nil)), "invalid_argument"},
		{"matcher panic", brokenMatch{}, "callback_panic"},
		{"ordinary", sf.Fatal(errors.New("permanent")), "fatal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := engine(t, memory.New(), func(_ context.Context, b sf.Batch) (sf.BatchResult, error) {
				f := sf.ItemFailure{ID: "a", Err: errors.New("retry")}
				if b.ItemID == "" {
					return sf.BatchResult{Count: 2, Failures: []sf.ItemFailure{f}}, nil
				}
				f.Err = tc.err
				return sf.BatchResult{Count: 1, Failures: []sf.ItemFailure{f}}, nil
			}, sf.WithWorkers(1), sf.WithRetry(1, time.Nanosecond, time.Nanosecond))
			id := submit(t, e)
			until(t, func() bool {
				j, err := e.Job(t.Context(), id)
				return err == nil && j.Done() && j.Succeeded == 1 && j.Processed == 1 &&
					j.RetryFailed == 1 && j.LastError == tc.want
			})
		})
	}
}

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
