package dashboard_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/yulei222/shardflow/dashboard"
	"github.com/yulei222/shardflow/driver/memory"
)

// 在 Flush 内取消请求，避免测试并发轮询仍在写入的响应记录器。
type stream struct {
	*httptest.ResponseRecorder
	cancel context.CancelFunc
	frames int
}

var _ http.Flusher = (*stream)(nil)
var _ http.ResponseWriter = (*stream)(nil)

func (s *stream) Flush() {
	s.ResponseRecorder.Flush()
	s.frames++
	if s.frames == 2 {
		s.cancel()
	}
}

func firstEvent(t *testing.T, h http.Handler) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	w := &stream{ResponseRecorder: httptest.NewRecorder(), cancel: cancel, frames: 1}
	h.ServeHTTP(w, httptest.NewRequestWithContext(ctx, "GET", "/api/events", nil))
	data, ok := strings.CutPrefix(w.Body.String(), "data: ")
	if !ok {
		t.Fatal("missing event")
	}
	return data
}

func TestEvents(t *testing.T) {
	d := fixture(t, memory.New())
	h := dashboard.NewSandboxHandler(d.engine, d)
	checkLogMetrics := func(payload string) {
		t.Helper()
		if !strings.Contains(payload, `"droppedLogs":0`) || !strings.Contains(payload, `"logErrors":0`) {
			t.Fatal("missing local logging counters")
		}
	}
	checkLogMetrics(request(t, h, "GET", "/api/snapshot", "", 200).Body.String())
	if w := request(t, h, "HEAD", "/api/events", "", 200); w.Body.Len() != 0 {
		t.Fatal("unexpected HEAD body")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	w := &stream{ResponseRecorder: httptest.NewRecorder(), cancel: cancel}
	h.ServeHTTP(w, httptest.NewRequestWithContext(ctx, "GET", "/api/events", nil))
	if w.frames != 2 || w.Header().Get("Content-Type") != "text/event-stream" || !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatal(w.frames, w.Header(), ctx.Err())
	}
	for _, frame := range strings.Split(strings.TrimSuffix(w.Body.String(), "\n\n"), "\n\n") {
		checkLogMetrics(frame)
		var snap struct {
			Workers int
			Jobs    []httpJob
		}
		if !strings.HasPrefix(frame, "data: ") || json.Unmarshal([]byte(strings.TrimPrefix(frame, "data: ")), &snap) != nil || snap.Workers != 4 || snap.Jobs == nil {
			t.Fatal(frame)
		}
	}
}
