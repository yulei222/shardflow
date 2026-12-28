package dashboard_test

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
	"github.com/yulei222/shardflow/store/sqlite"
)

// TestHTTPTraceAcrossRestart 验证请求结束后另一个引擎仍能从文件恢复追踪 ID，无需保留原请求上下文。
func TestHTTPTraceAcrossRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "jobs.db")
	a, err := sqlite.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	d := fixture(t, a)
	h := dashboard.NewSandboxHandler(d.engine, d)
	req := httptest.NewRequest("POST", "/api/jobs", strings.NewReader(`{"count":1}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Trace-ID", "private")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	id := w.Header().Get("X-Trace-ID")
	if w.Code != 201 || len(id) != 32 || strings.Contains(id, "private") {
		t.Fatal("missing generated trace ID")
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
	var logs bytes.Buffer
	run, err := sf.New(b, sf.BatchHandlerFunc(func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
		seen <- sf.TraceID(ctx)
		if b.ItemID == "" {
			return sf.BatchResult{Count: 1, Failures: []sf.ItemFailure{{ID: "record", Err: errors.New("private")}}}, nil
		}
		return sf.BatchResult{}, sf.Fatal(errors.New("private"))
	}), sf.WithPollInterval(time.Millisecond), sf.WithRetry(1, time.Millisecond, time.Millisecond), sf.WithLogger(slog.New(slog.NewJSONHandler(&logs, nil))))
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer run.Stop(context.Background())
	for range 2 {
		select {
		case got := <-seen:
			if got != id {
				t.Fatal("lost trace in handler")
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		j, err := run.Job(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		if j.Done() {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-tick.C:
		}
	}
	if err := run.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	get := request(t, dashboard.NewHandler(run), http.MethodGet, "/api/jobs/1", "", 200)
	var result sf.Job
	if err := json.Unmarshal(get.Body.Bytes(), &result); err != nil || result.TraceID != id || result.RetryFailed != 1 || get.Header().Get("X-Trace-ID") == id {
		t.Fatal("invalid request or submission trace")
	}
	if !strings.Contains(logs.String(), id) || strings.Contains(logs.String(), "private") {
		t.Fatal("log correlation or privacy failed")
	}
}
