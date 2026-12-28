// Package dashboard 提供可嵌入宿主 HTTP 服务的监控面板，页面和接口使用同一来源。
package dashboard

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"runtime/trace"
	"strconv"
	"time"

	sf "github.com/yulei222/shardflow"
)

//go:embed ui/index.html
var index []byte

// Faults 描述沙盒的全部故障开关，分别模拟延迟、单条失败和下游中断。
type Faults struct {
	Slow    bool `json:"slow"`
	Partial bool `json:"partial"`
	Outage  bool `json:"outage"`
}

// ErrRateLimited 表示沙盒提交频率超限，HTTP 层将其映射为 429。
var ErrRateLimited = errors.New("dashboard: submission rate exceeded")

// Sandbox 提供可选的模拟任务和故障注入能力。实现需支持并发 HTTP 请求。
type Sandbox interface {
	// MaxItems 返回单次提交允许的最大记录数。
	MaxItems() int64
	// Submit 创建模拟任务并返回任务 ID。
	Submit(ctx context.Context, count int64) (int64, error)
	// Faults 返回当前开关的快照。
	Faults() Faults
	// SetFaults 完整替换开关状态，未指定的开关恢复为关闭。
	SetFaults(Faults)
}

type handler struct {
	engine *sf.Engine
	demo   Sandbox
}

type frame struct {
	sf.Snapshot
	MaxItems int64   `json:"maxItems,omitempty"`
	Faults   *Faults `json:"faults,omitempty"`
}

// NewHandler 创建只读面板，宿主负责鉴权和访问控制。
func NewHandler(engine *sf.Engine) http.Handler {
	return NewSandboxHandler(engine, nil)
}

// NewSandboxHandler 在 demo 非 nil 时开放任务提交和故障注入接口，仅用于受控演示环境。
func NewSandboxHandler(engine *sf.Engine, demo Sandbox) http.Handler {
	h := handler{engine, demo}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(index)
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
	mux.HandleFunc("/api/jobs", resource(h.page(true), "POST", submit))
	mux.HandleFunc("/api/", func(w http.ResponseWriter, r *http.Request) { problem(w, http.StatusNotFound, "unknown resource") })
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 每次请求生成独立的追踪 ID。查询响应头标识本次请求，任务中的 ID 标识原始提交。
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
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			read(w, r)
		} else if write != nil && r.Method == method {
			write(w, r)
		} else {
			w.Header().Set("Allow", allow)
			problem(w, http.StatusMethodNotAllowed, "method not allowed for this resource")
		}
	}
}

func problem(w http.ResponseWriter, status int, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{"type": "about:blank", "title": http.StatusText(status), "status": status, "detail": detail})
}

func (h handler) job(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		problem(w, http.StatusBadRequest, "expected a positive job ID")
		return
	}
	j, err := h.engine.Job(r.Context(), id)
	if errors.Is(err, sf.ErrJobNotFound) {
		problem(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		problem(w, http.StatusServiceUnavailable, "job unavailable")
		return
	}
	j.Name = ""
	respond(w, http.StatusOK, j)
}

func (h handler) read(ctx context.Context, before int64, limit int) (frame, error) {
	snap, err := h.engine.Snapshot(ctx, before, limit)
	if err != nil {
		return frame{}, fmt.Errorf("snapshot: %w", err)
	}
	if snap.Jobs == nil {
		snap.Jobs = []sf.Job{}
	}
	// 列表和事件流共用这份快照，统一隐藏可能包含业务信息的任务名。
	for i := range snap.Jobs {
		snap.Jobs[i].Name = ""
	}
	data := frame{Snapshot: snap}
	if h.demo != nil {
		faults := h.demo.Faults()
		data.Faults = &faults
		data.MaxItems = h.demo.MaxItems()
	}
	return data, nil
}

func respond(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func (h handler) page(jobsOnly bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			problem(w, http.StatusBadRequest, "invalid query string")
			return
		}
		for key, values := range q {
			if len(values) != 1 || (key != "limit" && key != "before") {
				problem(w, http.StatusBadRequest, "expected unique before and limit parameters")
				return
			}
		}
		var before int64
		if q.Has("before") {
			before, err = strconv.ParseInt(q.Get("before"), 10, 64)
		}
		if err != nil || before < 0 {
			problem(w, http.StatusBadRequest, "invalid cursor")
			return
		}
		limit := 20
		if q.Has("limit") {
			limit, err = strconv.Atoi(q.Get("limit"))
		}
		if err != nil || limit < 1 || limit > 100 {
			problem(w, http.StatusBadRequest, "invalid limit")
			return
		}
		data, err := h.read(r.Context(), before, limit)
		if err != nil {
			problem(w, http.StatusServiceUnavailable, "snapshot unavailable")
			return
		}
		if jobsOnly {
			respond(w, http.StatusOK, map[string]any{"jobs": data.Jobs})
			return
		}
		respond(w, http.StatusOK, data)
	}
}

func (h handler) events(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	rc := http.NewResponseController(w)
	data, err := h.read(ctx, 0, 20)
	if err != nil {
		problem(w, http.StatusServiceUnavailable, "snapshot unavailable")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("X-Accel-Buffering", "no")
	if r.Method == http.MethodHead {
		return
	}
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		payload, err := json.Marshal(data)
		if err != nil {
			return
		}
		_ = rc.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
			return
		}
		if err := rc.Flush(); err != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			data, err = h.read(ctx, 0, 20)
			if err != nil {
				return
			}
		}
	}
}

// 逐个读取扁平 JSON 对象的键，消费后即从允许集合移除，防止重复字段覆盖已校验的值。
func decode(w http.ResponseWriter, r *http.Request, fields map[string]any) bool {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		problem(w, http.StatusUnsupportedMediaType, "expected application/json")
		return false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1024))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		problem(w, http.StatusRequestEntityTooLarge, "body exceeds 1024 bytes")
		return false
	}
	if err != nil || !object(body, fields) {
		problem(w, http.StatusBadRequest, "invalid JSON object or field")
		return false
	}
	return true
}

func object(body []byte, fields map[string]any) bool {
	d := json.NewDecoder(bytes.NewReader(body))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return false
	}
	for d.More() {
		key, err := d.Token()
		name, ok := key.(string)
		if err != nil || !ok || fields[name] == nil {
			return false
		}
		var raw json.RawMessage
		if d.Decode(&raw) != nil || string(raw) == "null" || json.Unmarshal(raw, fields[name]) != nil {
			return false
		}
		delete(fields, name)
	}
	tok, err := d.Token()
	return err == nil && tok == json.Delim('}') && errors.Is(d.Decode(new(any)), io.EOF)
}

func (h handler) submit(w http.ResponseWriter, r *http.Request) {
	var count int64
	if !decode(w, r, map[string]any{"count": &count}) {
		return
	}
	if count < 1 || count > h.demo.MaxItems() {
		problem(w, http.StatusBadRequest, "count out of bounds")
		return
	}
	id, err := h.demo.Submit(r.Context(), count)
	if errors.Is(err, ErrRateLimited) {
		w.Header().Set("Retry-After", "1")
		problem(w, http.StatusTooManyRequests, "submission rate exceeded")
		return
	}
	if err != nil {
		problem(w, http.StatusServiceUnavailable, "submission failed")
		return
	}
	// 相对地址由客户端基于原始请求解析，可保留 http.StripPrefix 移除的挂载前缀。
	w.Header().Set("Location", "jobs/"+strconv.FormatInt(id, 10))
	respond(w, http.StatusCreated, map[string]int64{"id": id})
}

func (h handler) faults(w http.ResponseWriter, r *http.Request) {
	var f Faults
	if !decode(w, r, map[string]any{"slow": &f.Slow, "partial": &f.Partial, "outage": &f.Outage}) {
		return
	}
	h.demo.SetFaults(f)
	respond(w, http.StatusOK, f)
}
