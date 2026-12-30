package dashboard

import (
	"context"
	"errors"
	"net/http"
	"strconv"
)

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
	key := strconv.FormatInt(id, 10)
	w.Header().Set("Location", "jobs/"+key)
	respond(w, http.StatusCreated, map[string]string{"id": key})
}

func (h handler) faults(w http.ResponseWriter, r *http.Request) {
	var f Faults
	if !decode(w, r, map[string]any{"slow": &f.Slow, "partial": &f.Partial, "outage": &f.Outage}) {
		return
	}
	h.demo.SetFaults(f)
	respond(w, http.StatusOK, f)
}
