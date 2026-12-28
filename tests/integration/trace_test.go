package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/dashboard"
	"github.com/yulei222/shardflow/driver/sqlite"
)

// 让提交端只负责发布，确保关闭连接前任务不会被本进程抢走。
type publisher struct{ sf.TaskRepository }

var _ sf.TaskRepository = publisher{}

func (publisher) Claim(context.Context, time.Time, time.Duration) (sf.Slice, error) {
	return sf.Slice{}, sf.ErrNoAvailableSlice
}

type sandbox struct{ engine *sf.Engine }

var _ dashboard.Sandbox = sandbox{}

func (sandbox) MaxItems() int64            { return 1 }
func (sandbox) Faults() dashboard.Faults   { return dashboard.Faults{} }
func (sandbox) SetFaults(dashboard.Faults) {}
func (s sandbox) Submit(ctx context.Context, count int64) (int64, error) {
	return s.engine.SubmitJob(ctx, "private", sf.IDRangeSlicer{End: count, Step: 1})
}

// TestHTTPTraceAcrossRestart 验证任务 ID 跨重启保持不变，HTTP 请求、原页与重试各使用独立的追踪 ID。
func TestHTTPTraceAcrossRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "jobs.db")
	a, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	var logs bytes.Buffer
	logger := sf.WithLogger(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	producer, err := sf.New(publisher{a}, sf.BatchHandlerFunc(func(context.Context, sf.Batch) (sf.BatchResult, error) {
		return sf.BatchResult{}, sf.Fatal(errors.New("unexpected claim"))
	}), logger, sf.WithWorkers(1))
	if err != nil {
		t.Fatal(err)
	}
	h := dashboard.NewSandboxHandler(producer, sandbox{producer})
	req := httptest.NewRequest("POST", "/api/jobs", strings.NewReader(`{"count":1}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Trace-ID", "private")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	id := w.Header().Get("X-Trace-ID")
	if w.Code != 201 || len(id) != 32 || strings.Contains(id, "private") {
		t.Fatal("missing generated trace ID")
	}
	if err := producer.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := producer.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	seen := make(chan string, 2)
	run, err := sf.New(b, sf.BatchHandlerFunc(func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
		select {
		case seen <- sf.TraceID(ctx):
		case <-ctx.Done():
			return sf.BatchResult{}, ctx.Err()
		}
		if b.ItemID == "" {
			return sf.BatchResult{Count: 1, Failures: []sf.ItemFailure{{ID: "record", Err: errors.New("private")}}}, nil
		}
		return sf.BatchResult{}, sf.Fatal(errors.New("private"))
	}), sf.WithPollInterval(time.Millisecond), sf.WithRetry(1, time.Millisecond, time.Millisecond), logger)
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer run.Stop(context.Background())
	ids := map[string]bool{id: true}
	for range 2 {
		select {
		case got := <-seen:
			if len(got) != 32 || ids[got] {
				t.Fatal("execution IDs must be fresh")
			}
			ids[got] = true
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	waitJob(t, ctx, run, 1)
	if err := run.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	get := httptest.NewRecorder()
	dashboard.NewHandler(run).ServeHTTP(get, httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/jobs/1", nil))
	if get.Code != http.StatusOK {
		t.Fatal(get.Code)
	}
	var result sf.Job
	if err := json.Unmarshal(get.Body.Bytes(), &result); err != nil || result.ID != 1 || result.RetryFailed != 1 {
		t.Fatal("unexpected task state", result, err)
	}
	if request := get.Header().Get("X-Trace-ID"); len(request) != 32 || ids[request] || strings.Contains(strings.ToLower(get.Body.String()), "trace") {
		t.Fatal("query trace must be independent and confined to the response header")
	}
	for _, line := range bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte("\n")) {
		var rec struct {
			Msg   string `json:"msg"`
			Trace string `json:"trace_id"`
			Job   int64  `json:"job_id"`
		}
		if err := json.Unmarshal(line, &rec); err != nil || rec.Job != result.ID || !ids[rec.Trace] {
			t.Fatalf("invalid execution record %s", line)
		}
		if (rec.Msg == "job submitted") != (rec.Trace == id) {
			t.Fatal("wrong submission scope")
		}
		delete(ids, rec.Trace)
	}
	if len(ids) != 0 || strings.Contains(logs.String(), "private") {
		t.Fatal("log correlation or privacy failed")
	}
}
