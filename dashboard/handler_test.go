package dashboard_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/dashboard"
	"github.com/yulei222/shardflow/driver/memory"
)

type demo struct {
	engine *sf.Engine
	f      dashboard.Faults
	err    error
	reads  int
}

var _ dashboard.Sandbox = (*demo)(nil)

func (d *demo) MaxItems() int64 {
	d.reads++
	return 10
}
func (d *demo) Faults() dashboard.Faults {
	d.reads++
	return d.f
}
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
		if w.Header().Get("Content-Type") != "application/problem+json" {
			t.Fatal("unexpected problem response", w.Header())
		}
		// net/http 在发送 HEAD 响应时省略正文，ResponseRecorder 不会代为省略。
		if method == http.MethodHead {
			return w
		}
		var p struct {
			Type, Title, Detail string
			Status              int
		}
		if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil {
			t.Fatal(err)
		}
		if p.Status != status || p.Type != "about:blank" || p.Title != http.StatusText(status) ||
			p.Detail == "" || strings.Contains(w.Body.String(), "private") {
			t.Fatalf("bad problem response %v %s", w.Header(), w.Body.String())
		}
	}
	return w
}

type httpJob struct {
	ID        string `json:"id"`
	Processed string `json:"processed"`
	Total     int64  `json:"total"`
}

func TestJobResources(t *testing.T) {
	d := fixture(t, memory.New())
	h := http.StripPrefix("/ops", dashboard.NewSandboxHandler(d.engine, d))
	const path = "/ops/api/jobs"
	for i, n := range []int{1, 10} {
		w := request(t, h, "POST", path, fmt.Sprintf(`{"count":%d}`, n), 201)
		if w.Body.String() != fmt.Sprintf("{\"id\":\"%d\"}\n", i+1) || w.Header().Get("Content-Type") != "application/json; charset=utf-8" {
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
		var j httpJob
		if err := json.Unmarshal(request(t, h, "GET", loc.String(), "", 200).Body.Bytes(), &j); err != nil || j.Total != int64(n) || j.ID != fmt.Sprint(i+1) || j.Processed != "0" {
			t.Fatal(j, err)
		}
	}
	d.reads = 0
	request(t, h, "HEAD", path, "", 200)
	for q, id := range map[string]string{"?limit=1": "2", "?before=2&limit=100": "1", "?before=1": ""} {
		var page struct{ Jobs []httpJob }
		w := request(t, h, "GET", path+q, "", 200)
		if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil || page.Jobs == nil || (id == "" && len(page.Jobs) != 0) || (id != "" && (len(page.Jobs) != 1 || page.Jobs[0].ID != id)) {
			t.Fatal(q, page, err)
		}
	}
	if d.reads != 0 {
		t.Fatalf("job list read sandbox state %d times", d.reads)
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
	for _, path := range []string{"/api/jobs", "/api/snapshot"} {
		for _, q := range []string{
			"limit=0", "limit=101", "limit=1&limit=1", "limit=", "limit=abc", "page=1",
			"before=-1", "before=", "before=%xx", "before=9223372036854775808", "before=1&before=2",
		} {
			request(t, h, "GET", path+"?"+q, "", 400)
		}
	}
}

// 即使方法本身允许空切片，带类型的 nil 也不能启用沙盒权限。
type sandboxSlice []int

var _ dashboard.Sandbox = sandboxSlice(nil)

func (sandboxSlice) MaxItems() int64                              { return 1 }
func (sandboxSlice) Submit(context.Context, int64) (int64, error) { return 1, nil }
func (sandboxSlice) Faults() dashboard.Faults                     { return dashboard.Faults{} }
func (sandboxSlice) SetFaults(dashboard.Faults)                   {}

func TestSandboxNilReadOnly(t *testing.T) {
	for _, sandbox := range []dashboard.Sandbox{nil, (*demo)(nil), sandboxSlice(nil)} {
		t.Run(fmt.Sprintf("%T", sandbox), func(t *testing.T) {
			engine := fixture(t, memory.New()).engine
			h := dashboard.NewSandboxHandler(engine, sandbox)
			request(t, h, "GET", "/api/jobs/1", "", 404)
			for _, path := range []string{"/api/jobs", "/api/snapshot", "/api/events"} {
				request(t, h, "HEAD", path, "", 200)
			}
			snapshot := request(t, h, "GET", "/api/snapshot", "", 200)
			for _, payload := range []string{snapshot.Body.String(), firstEvent(t, h)} {
				var fields map[string]json.RawMessage
				if err := json.Unmarshal([]byte(payload), &fields); err != nil || fields["jobs"] == nil ||
					fields["faults"] != nil || fields["maxItems"] != nil {
					t.Fatalf("unexpected read-only frame %s: %v", payload, err)
				}
			}
			w := request(t, h, "POST", "/api/jobs", `{"count":1}`, 405)
			if w.Header().Get("Allow") != "GET, HEAD" {
				t.Fatal(w.Header())
			}
			for _, method := range []string{"GET", "HEAD", "PUT"} {
				request(t, h, method, "/api/faults", `{"slow":true}`, 404)
			}
			if body := request(t, h, "GET", "/api/jobs", "", 200).Body.String(); strings.TrimSpace(body) != `{"jobs":[]}` {
				t.Fatalf("unexpected jobs after rejected write: %s", body)
			}
		})
	}
}

// 空切片和结构体零值都是有效实现，不能用 IsZero 代替 nil 判断。
func TestSandboxNonNilValues(t *testing.T) {
	for _, sandbox := range []dashboard.Sandbox{sandboxSlice{}, struct{ sandboxSlice }{}} {
		h := dashboard.NewSandboxHandler(fixture(t, memory.New()).engine, sandbox)
		request(t, h, "GET", "/api/faults", "", 200)
		request(t, h, "POST", "/api/jobs", `{"count":1}`, 201)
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

type sharedJobs struct {
	sf.TaskRepository
	page []sf.Job
}

func (l sharedJobs) Job(context.Context, int64) (sf.Job, error)         { return l.page[0], nil }
func (l sharedJobs) Jobs(context.Context, int64, int) ([]sf.Job, error) { return l.page, nil }
func (l sharedJobs) CreateJob(context.Context, string, []sf.SliceSpec, time.Time) (int64, error) {
	return l.page[0].ID, nil
}

// 这两个相邻的任务 ID 转成 JavaScript Number 后会重合。
func TestJobIntegerPrecision(t *testing.T) {
	d := fixture(t, sharedJobs{page: []sf.Job{
		{ID: 1<<53 + 1, Processed: math.MaxInt64},
		{ID: 1 << 53, Processed: 1<<53 + 1},
	}})
	h := dashboard.NewSandboxHandler(d.engine, d)
	want := []httpJob{
		{ID: "9007199254740993", Processed: "9223372036854775807"},
		{ID: "9007199254740992", Processed: "9007199254740993"},
	}
	post := request(t, h, "POST", "/api/jobs", `{"count":1}`, 201)
	var created struct{ ID string }
	if err := json.Unmarshal(post.Body.Bytes(), &created); err != nil || created.ID != want[0].ID || post.Header().Get("Location") != "jobs/"+want[0].ID {
		t.Errorf("created=%v location=%s err=%v", created, post.Header().Get("Location"), err)
	}
	var detail httpJob
	body := request(t, h, "GET", "/api/jobs/"+want[0].ID, "", 200).Body
	if err := json.Unmarshal(body.Bytes(), &detail); err != nil || detail != want[0] {
		t.Errorf("detail=%v err=%v", detail, err)
	}
	check := func(path, payload string) {
		t.Helper()
		var page struct{ Jobs []httpJob }
		if err := json.Unmarshal([]byte(payload), &page); err != nil || !slices.Equal(page.Jobs, want) {
			t.Errorf("%s jobs=%v err=%v", path, page.Jobs, err)
		}
	}
	for _, path := range []string{"/api/jobs", "/api/snapshot"} {
		check(path, request(t, h, "GET", path, "", 200).Body.String())
	}
	check("SSE", firstEvent(t, h))
}

func TestPrivateJobFields(t *testing.T) {
	shared := sharedJobs{page: []sf.Job{{ID: 1, Name: "private-name", LastError: "private-error"}}}
	h := dashboard.NewHandler(fixture(t, shared).engine)
	check := func(body string) {
		t.Helper()
		if strings.Contains(body, "private") || !strings.Contains(body, `"lastError":"unknown"`) || !strings.Contains(body, `"name":""`) {
			t.Fatal("unsafe job fields")
		}
	}
	for _, path := range []string{"/api/jobs/1", "/api/jobs", "/api/snapshot"} {
		check(request(t, h, "GET", path, "", 200).Body.String())
	}
	check(firstEvent(t, h))
	if shared.page[0].Name != "private-name" || shared.page[0].LastError != "private-error" {
		t.Fatal("shared repository data changed")
	}
}
