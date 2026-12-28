package dashboard_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/dashboard"
	"github.com/yulei222/shardflow/store/memory"
)

type demo struct {
	engine *sf.Engine
	f      dashboard.Faults
	err    error
}

var _ dashboard.Sandbox = (*demo)(nil)

func (*demo) MaxItems() int64                { return 10 }
func (d *demo) Faults() dashboard.Faults     { return d.f }
func (d *demo) SetFaults(f dashboard.Faults) { d.f = f }
func (d *demo) Submit(ctx context.Context, n int64) (int64, error) {
	if d.err != nil {
		return 0, d.err
	}
	return d.engine.SubmitJob(ctx, "orders", sf.IDRangeSlicer{End: n, Step: 1})
}

func fixture(t *testing.T, repo sf.TaskRepository) *demo {
	t.Helper()
	e, err := sf.New(repo, sf.BatchHandlerFunc(func(context.Context, sf.Batch) (sf.BatchResult, error) { return sf.BatchResult{}, nil }))
	if err != nil {
		t.Fatal(err)
	}
	return &demo{engine: e}
}

func request(t *testing.T, h http.Handler, method, path, body string, status int) *httptest.ResponseRecorder {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	r := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json; charset=utf-8")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != status {
		t.Fatalf("%s %s: got %d, want %d: %.150s", method, path, w.Code, status, w.Body.String())
	}
	if status >= 400 {
		var p struct {
			Type, Title, Detail string
			Status              int
		}
		if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil {
			t.Fatal(err)
		}
		if w.Header().Get("Content-Type") != "application/problem+json" ||
			p.Status != status || p.Type != "about:blank" || p.Title != http.StatusText(status) ||
			p.Detail == "" || strings.Contains(w.Body.String(), "private") {
			t.Fatalf("bad problem response %v %s", w.Header(), w.Body.String())
		}
	}
	return w
}

func TestJobResources(t *testing.T) {
	d := fixture(t, memory.New())
	h := http.StripPrefix("/ops", dashboard.NewSandboxHandler(d.engine, d))
	const path = "/ops/api/jobs"
	for i, n := range []int{1, 10} {
		w := request(t, h, "POST", path, fmt.Sprintf(`{"count":%d}`, n), 201)
		if w.Body.String() != fmt.Sprintf("{\"id\":%d}\n", i+1) || w.Header().Get("Content-Type") != "application/json; charset=utf-8" {
			t.Fatal(w.Body, w.Header())
		}
		u, err := url.Parse(path)
		if err != nil {
			t.Fatal(err)
		}
		loc, err := u.Parse(w.Header().Get("Location"))
		if err != nil || loc.String() != fmt.Sprintf("%s/%d", path, i+1) {
			t.Fatalf("location %v %v", loc, err)
		}
		var j sf.Job
		if err := json.Unmarshal(request(t, h, "GET", loc.String(), "", 200).Body.Bytes(), &j); err != nil || j.Total != int64(n) || j.ID != int64(i+1) {
			t.Fatal(j, err)
		}
	}
	for q, id := range map[string]int64{"?limit=1": 2, "?before=2&limit=100": 1, "?before=1": 0} {
		var page struct{ Jobs []sf.Job }
		w := request(t, h, "GET", path+q, "", 200)
		if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil || page.Jobs == nil || (id == 0 && len(page.Jobs) != 0) || (id != 0 && (len(page.Jobs) != 1 || page.Jobs[0].ID != id)) {
			t.Fatal(q, page, err)
		}
	}
	request(t, h, "GET", path+"/3", "", 404)
	request(t, h, "GET", path+"/0", "", 400)
	request(t, h, "GET", path+"/9223372036854775808", "", 400)
}

func TestDashboardReadOnly(t *testing.T) {
	h := dashboard.NewHandler(fixture(t, memory.New()).engine)
	for _, path := range []string{"/", "/api/jobs", "/api/snapshot"} {
		request(t, h, "GET", path, "", 200)
	}
	for _, method := range []string{"POST", "DELETE"} {
		w := request(t, h, method, "/api/jobs", "{}", 405)
		if w.Header().Get("Allow") != "GET, HEAD" {
			t.Fatal(w.Header())
		}
	}
	request(t, h, "PUT", "/api/faults", "{}", 404)
	request(t, h, "GET", "/api/faults", "", 404)
	request(t, h, "GET", "/api/unknown", "", 404)
	for _, q := range []string{"limit=0", "limit=101", "limit=1&limit=1", "before=-1", "before=", "limit=abc", "before=%xx", "page=1"} {
		request(t, h, "GET", "/api/snapshot?"+q, "", 400)
	}
}

func TestWriteBoundaries(t *testing.T) {
	d := fixture(t, memory.New())
	h := dashboard.NewSandboxHandler(d.engine, d)
	const valid = `{"count":1}`
	for _, body := range []string{"", "null", "{", "[]", "{}", valid + "{}", `{"count":0}`, `{"count":11}`, `{"count":-1}`, `{"count":1.5}`, `{"count":1,"x":2}`, `{"count":1,"count":2}`} {
		request(t, h, "POST", "/api/jobs", body, 400)
	}
	request(t, h, "POST", "/api/jobs", valid+strings.Repeat(" ", 1025-len(valid)), 413)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/api/jobs", strings.NewReader(valid)))
	if w.Code != 415 {
		t.Fatal(w.Code)
	}
	if snap, err := d.engine.Snapshot(t.Context(), 0, 1); err != nil || len(snap.Jobs) != 0 {
		t.Fatal(snap, err)
	}
	request(t, h, "POST", "/api/jobs", valid+strings.Repeat(" ", 1024-len(valid)), 201)
	d.err = errors.New("private submission failure")
	request(t, h, "POST", "/api/jobs", valid, 503)
}

func TestFaultReplacement(t *testing.T) {
	d := fixture(t, memory.New())
	h := dashboard.NewSandboxHandler(d.engine, d)
	const path = "/api/faults"
	request(t, h, "PUT", path, `{"slow":true,"outage":true}`, 200)
	for range 2 {
		w := request(t, h, "PUT", path, `{"partial":true}`, 200)
		if d.f != (dashboard.Faults{Partial: true}) || request(t, h, "GET", path, "", 200).Body.String() != w.Body.String() {
			t.Fatal(d.f)
		}
	}
	for _, body := range []string{"null", `{"slow":null}`, `{"unknown":true}`, `{"partial":1}`} {
		request(t, h, "PUT", path, body, 400)
		if !d.f.Partial {
			t.Fatal("invalid PUT mutated state")
		}
	}
}

type unavailable struct{ sf.TaskRepository }

var _ sf.TaskRepository = unavailable{}

func (unavailable) Jobs(context.Context, int64, int) ([]sf.Job, error) {
	return nil, errors.New("private repository failure")
}
func (unavailable) Job(context.Context, int64) (sf.Job, error) {
	return sf.Job{}, errors.New("private repository failure")
}

func TestServiceErrors(t *testing.T) {
	d := fixture(t, unavailable{memory.New()})
	d.err = fmt.Errorf("busy: %w", dashboard.ErrRateLimited)
	h := dashboard.NewSandboxHandler(d.engine, d)
	w := request(t, h, "POST", "/api/jobs", `{"count":1}`, 429)
	if w.Header().Get("Retry-After") != "1" {
		t.Fatal(w.Header())
	}
	for _, path := range []string{"/api/jobs", "/api/jobs/1", "/api/events", "/api/snapshot"} {
		request(t, h, "GET", path, "", 503)
	}
}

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

type legacyJobs struct {
	sf.TaskRepository
	page []sf.Job
}

func (l legacyJobs) Job(context.Context, int64) (sf.Job, error)         { return l.page[0], nil }
func (l legacyJobs) Jobs(context.Context, int64, int) ([]sf.Job, error) { return l.page, nil }

func TestPrivateJobFields(t *testing.T) {
	legacy := legacyJobs{page: []sf.Job{{ID: 1, Name: "private-name", LastError: "private-error"}}}
	h := dashboard.NewHandler(fixture(t, legacy).engine)
	check := func(body string) {
		t.Helper()
		if strings.Contains(body, "private") || !strings.Contains(body, `"lastError":"unknown"`) || !strings.Contains(body, `"name":""`) {
			t.Fatal("unsafe job fields")
		}
	}
	for _, path := range []string{"/api/jobs/1", "/api/jobs", "/api/snapshot"} {
		check(request(t, h, "GET", path, "", 200).Body.String())
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	w := &stream{ResponseRecorder: httptest.NewRecorder(), cancel: cancel, frames: 1}
	h.ServeHTTP(w, httptest.NewRequestWithContext(ctx, "GET", "/api/events", nil))
	check(w.Body.String())
	if legacy.page[0].Name != "private-name" || legacy.page[0].LastError != "private-error" {
		t.Fatal("shared repository data changed")
	}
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
		var snap sf.Snapshot
		if !strings.HasPrefix(frame, "data: ") || json.Unmarshal([]byte(strings.TrimPrefix(frame, "data: ")), &snap) != nil || snap.Workers != 4 || snap.Jobs == nil {
			t.Fatal(frame)
		}
	}
}
