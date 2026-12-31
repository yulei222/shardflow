// Package dashboard 提供可嵌入宿主 HTTP 服务的监控面板，页面和接口使用同一来源。
package dashboard

import (
	_ "embed"
	"net/http"
	"reflect"
	"runtime/trace"

	sf "github.com/yulei222/shardflow"
)

//go:embed ui/index.html
var index []byte

type handler struct {
	engine *sf.Engine
	demo   Sandbox
}

type frame struct {
	sf.Snapshot
	Jobs     []jobView `json:"jobs"`
	MaxItems int64     `json:"maxItems,omitempty"`
	Faults   *Faults   `json:"faults,omitempty"`
}

// NewHandler 创建只读面板，宿主负责鉴权和访问控制。
func NewHandler(engine *sf.Engine) http.Handler {
	return NewSandboxHandler(engine, nil)
}

// NewSandboxHandler 仅在受控演示环境开放任务提交和故障注入。demo 为 nil（含带类型的 nil）时保持只读。
func NewSandboxHandler(engine *sf.Engine, demo Sandbox) http.Handler {
	switch v := reflect.ValueOf(demo); v.Kind() {
	case reflect.Pointer, reflect.Func, reflect.Chan, reflect.Map, reflect.Slice:
		if v.IsNil() {
			demo = nil
		}
	}
	h := handler{engine, demo}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(index)
	})
	mux.HandleFunc("/api/snapshot", resource(h.page(false), "", nil))
	mux.HandleFunc("/api/events", resource(h.events, "", nil))
	mux.HandleFunc("/api/jobs/{id}", resource(h.job, "", nil))
	var submit http.HandlerFunc
	if demo != nil {
		submit = h.submit
		mux.HandleFunc("/api/faults", resource(func(w http.ResponseWriter, r *http.Request) {
			respond(w, http.StatusOK, demo.Faults())
		}, "PUT", h.faults))
	}
	mux.HandleFunc("/api/jobs", resource(handler{engine: engine}.page(true), "POST", submit))
	mux.HandleFunc("/api/", func(w http.ResponseWriter, r *http.Request) { problem(w, http.StatusNotFound, "unknown resource") })
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 每次请求生成独立的追踪 ID。同一任务的后续查询使用新的请求 ID。
		ctx := sf.NewTrace(r.Context())
		if trace.IsEnabled() {
			traced, task := trace.NewTask(ctx, "shardflow.http")
			defer task.End()
			ctx = traced
			trace.Log(ctx, "trace_id", sf.TraceID(ctx))
		}
		w.Header().Set("X-Trace-ID", sf.TraceID(ctx))
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
}

// Allow 只列出当前挂载方式实际开放的方法，避免只读面板宣告写权限。
func resource(read http.HandlerFunc, method string, write http.HandlerFunc) http.HandlerFunc {
	allow := "GET, HEAD"
	if write != nil {
		allow += ", " + method
	}
	return func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet || r.Method == http.MethodHead:
			read(w, r)
		case write != nil && r.Method == method:
			write(w, r)
		default:
			w.Header().Set("Allow", allow)
			problem(w, http.StatusMethodNotAllowed, "method not allowed for this resource")
		}
	}
}
