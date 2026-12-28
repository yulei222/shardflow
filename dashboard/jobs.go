package dashboard

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"

	sf "github.com/yulei222/shardflow"
)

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
