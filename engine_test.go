package shardflow_test

import (
	"context"
	"errors"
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
