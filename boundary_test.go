package shardflow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"testing"
	"time"
)

type gatedLevel struct {
	slog.Handler
	entered chan struct{}
}

var _ slog.Handler = gatedLevel{}

func (g gatedLevel) Enabled(ctx context.Context, _ slog.Level) bool {
	close(g.entered)
	<-ctx.Done()
	return false
}

func TestLogQueueLifecycle(t *testing.T) {
	e := &Engine{cfg: config{logger: slog.New(slog.DiscardHandler), clock: realClock{}}}
	finish := e.startLogs()
	if e.logs != nil {
		t.Fatal("silent engines must not allocate a queue")
	}
	e.logReclaimed(1)
	finish()
	gate := gatedLevel{slog.DiscardHandler, make(chan struct{})}
	e.cfg.logger = slog.New(gate)
	finish = e.startLogs()
	sent := make(chan struct{})
	go func() {
		e.logReclaimed(1)
		close(sent)
	}()
	select {
	case <-sent:
	case <-time.After(time.Second):
		t.Fatal("Enabled blocked producer")
	}
	select {
	case <-gate.entered:
	case <-time.After(time.Second):
		t.Fatal("writer did not run")
	}
	finish()
	if e.logs != nil || e.droppedLogs.Load() != 0 || e.logErrors.Load() != 0 {
		t.Fatal("stopped engine retained queue or counted a filtered event")
	}
}

func TestBatchValidation(t *testing.T) {
	item := ItemFailure{ID: "a", Err: errors.New("retry")}
	for _, tc := range []struct {
		name, id string
		r        BatchResult
	}{
		{"negative", "", BatchResult{Count: -1}},
		{"limit", "", BatchResult{Count: 3}},
		{"same cursor", "", BatchResult{Count: 1, Next: "p"}},
		{"excess failures", "", BatchResult{Failures: []ItemFailure{item}}},
		{"missing ID", "", BatchResult{Count: 1, Failures: []ItemFailure{{Err: item.Err}}}},
		{"nil error", "", BatchResult{Count: 1, Failures: []ItemFailure{{ID: "a"}}}},
		{"duplicate", "", BatchResult{Count: 2, Failures: []ItemFailure{item, item}}},
		{"wrong retry", "b", BatchResult{Count: 1, Failures: []ItemFailure{item}}},
		{"empty retry", "a", BatchResult{}},
		{"paged retry", "a", BatchResult{Count: 1, Next: "q"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := Engine{cfg: config{clock: realClock{}, base: time.Second, cap: time.Minute}, handler: BatchHandlerFunc(func(context.Context, Batch) (BatchResult, error) { return tc.r, nil })}
			got, err := e.invoke(t.Context(), Batch{ItemID: tc.id, Limit: 2, Cursor: "p"})
			if !errors.Is(err, ErrInvalid) || !IsFatal(err) || got.Processed != 0 || len(got.Items) != 0 {
				t.Fatalf("checkpoint %+v, err %v", got, err)
			}
		})
	}
}

func TestBackoffBounds(t *testing.T) {
	for _, tc := range []struct {
		base, cap time.Duration
		attempt   int
		upper     time.Duration
	}{
		{1, 1, 0, 1}, {100, 500, 0, 100}, {100, 500, 1, 200}, {100, 500, 2, 400}, {100, 500, 3, 500},
		{1, math.MaxInt64, 1000, math.MaxInt64},
	} {
		e := Engine{cfg: config{base: tc.base, cap: tc.cap}}
		for range 64 {
			if d := e.backoff(tc.attempt); d < tc.upper-tc.upper/2 || d > tc.upper {
				t.Fatalf("%+v got %v", tc, d)
			}
		}
	}
}

func TestErrorClassification(t *testing.T) {
	cause := errors.New("down")
	err := fmt.Errorf("handler: %w", Fatal(Retryable(cause)))
	if !IsFatal(err) || !errors.Is(err, cause) || IsFatal(Retryable(err)) || IsFatal(cause) || Fatal(nil) != nil || Retryable(nil) != nil {
		t.Fatal(err)
	}
}

func TestDateBoundaries(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	day := time.Date(2025, 11, 2, 0, 0, 0, 0, loc)
	s := DateRangeSlicer{Start: day, End: day.AddDate(0, 0, 1), Step: 24 * time.Hour}
	out, err := s.Split(t.Context())
	if err != nil || len(out) != 1 || out[0].End-out[0].Start != int64(25*time.Hour) {
		t.Fatal(out, err)
	}
	for _, bad := range []DateRangeSlicer{{day, day, time.Hour}, {day, s.End, 0}, {day, s.End, 2 * time.Hour}, {day, time.Date(2500, 1, 1, 0, 0, 0, 0, loc), time.Hour}} {
		if _, err := bad.Split(t.Context()); !errors.Is(err, ErrInvalid) {
			t.Fatal(bad, err)
		}
	}
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	for _, split := range []Slicer{s, IDRangeSlicer{End: 1, Step: 1}} {
		if _, err := split.Split(stopped); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
}

// 限制生成的分片数量，同时保留 Start 与 Step 相加可能出现的 int64 溢出边界。
func FuzzIDRange(f *testing.F) {
	f.Add(int64(math.MaxInt64-4), uint8(4), int64(math.MaxInt64))
	f.Add(int64(math.MinInt64), uint8(10), int64(3))
	f.Add(int64(0), uint8(1), int64(0))
	f.Fuzz(func(t *testing.T, start int64, span uint8, step int64) {
		end := start + int64(span)
		out, err := (IDRangeSlicer{Start: start, End: end, Step: step}).Split(t.Context())
		if step <= 0 || end <= start {
			if !errors.Is(err, ErrInvalid) {
				t.Fatal(err)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		cursor := start
		for _, part := range out {
			if part.Start != cursor || part.End <= cursor || part.End > end || part.End-cursor != min(step, end-cursor) {
				t.Fatal(part)
			}
			cursor = part.End
		}
		if cursor != end {
			t.Fatal(cursor, end)
		}
	})
}
