package shardflow_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"sync"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/memory"
)

func TestTraceScope(t *testing.T) {
	ctx := t.Context()
	a := sf.NewTrace(ctx)
	b := sf.NewTrace(a)
	if sf.TraceID(ctx) != "" || sf.TraceID(a) == sf.TraceID(b) {
		t.Fatal("trace scope leaked")
	}
	for _, c := range []context.Context{a, b} {
		id, err := hex.DecodeString(sf.TraceID(c))
		if err != nil || len(id) != 16 {
			t.Fatal("invalid trace ID")
		}
	}
}

func TestSubmissionAndExecutionLogs(t *testing.T) {
	ctx, cancel := context.WithTimeout(sf.NewTrace(t.Context()), 3*time.Second)
	defer cancel()
	var logs bytes.Buffer
	var execution string
	e := engine(t, memory.New(), func(run context.Context, _ sf.Batch) (sf.BatchResult, error) {
		execution = sf.TraceID(run)
		return sf.BatchResult{Count: 1}, nil
	}, sf.WithWorkers(1), sf.WithLogger(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))))
	id, err := e.SubmitJob(ctx, "private", sf.IDRangeSlicer{End: 1, Step: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	until(t, func() bool { j, err := e.Job(ctx, id); return err == nil && j.Done() })
	if err := e.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if execution == "" || execution == sf.TraceID(ctx) {
		t.Fatal("execution reused the submission ID")
	}
	want := map[string]string{"job submitted": sf.TraceID(ctx), "checkpoint committed": execution}
	for _, line := range bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte("\n")) {
		var rec struct {
			Msg   string `json:"msg"`
			Job   int64  `json:"job_id"`
			Trace string `json:"trace_id"`
		}
		if err := json.Unmarshal(line, &rec); err != nil || rec.Job != id || rec.Trace == "" || rec.Trace != want[rec.Msg] {
			t.Fatalf("unexpected event %s", line)
		}
		delete(want, rec.Msg)
	}
	if len(want) != 0 {
		t.Fatalf("missing events %v", want)
	}
}

func TestSubmitDuringShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var buf bytes.Buffer
	e := engine(t, memory.New(), func(context.Context, sf.Batch) (sf.BatchResult, error) {
		return sf.BatchResult{Count: 1}, nil
	}, sf.WithLogger(slog.New(slog.NewJSONHandler(&buf, nil))))
	if err := e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 20 {
				if _, err := e.SubmitJob(ctx, "test", sf.IDRangeSlicer{End: 1, Step: 1}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	close(start)
	err := e.Stop(ctx)
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
}
