package dashboard

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"

	sf "github.com/yulei222/shardflow"
)

// HTTP 和 SSE 均用十进制字符串传输任务 ID 和成功数，避免浏览器按浮点数解析时丢失精度。
type jobView struct {
	sf.Job
	ID        int64 `json:"id,string"`
	Processed int64 `json:"processed,string"`
}

func publicJob(j sf.Job) jobView {
	j.Name = ""
	return jobView{Job: j, ID: j.ID, Processed: j.Processed}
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
	respond(w, http.StatusOK, publicJob(j))
}

func (h handler) read(ctx context.Context, before int64, limit int) (frame, error) {
	snap, err := h.engine.Snapshot(ctx, before, limit)
	if err != nil {
		return frame{}, fmt.Errorf("snapshot: %w", err)
	}
	data := frame{Snapshot: snap, Jobs: make([]jobView, len(snap.Jobs))}
	for i, j := range snap.Jobs {
		data.Jobs[i] = publicJob(j)
	}
	// 快照和事件流只保留已隐藏任务名的公开视图。
	data.Snapshot.Jobs = nil
	if h.demo != nil {
		faults := h.demo.Faults()
		data.Faults = &faults
		data.MaxItems = h.demo.MaxItems()
	}
	return data, nil
}

func (h handler) page(jobsOnly bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			problem(w, http.StatusBadRequest, "invalid query string")
			return
		}
		for key, values := range q {
			if len(values) != 1 || values[0] == "" || (key != "limit" && key != "before") {
				problem(w, http.StatusBadRequest, "expected unique non-empty before and limit parameters")
				return
			}
		}
		before, cursorErr := strconv.ParseInt(cmp.Or(q.Get("before"), "0"), 10, 64)
		limit, limitErr := strconv.Atoi(cmp.Or(q.Get("limit"), "20"))
		if cursorErr != nil || limitErr != nil || before < 0 || limit < 1 || limit > 100 {
			problem(w, http.StatusBadRequest, "expected a non-negative cursor and a limit from 1 to 100")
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
