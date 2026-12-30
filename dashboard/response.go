package dashboard

import (
	"encoding/json"
	"net/http"
)

func problem(w http.ResponseWriter, status int, detail string) {
	respond(w, status, map[string]any{"type": "about:blank", "title": http.StatusText(status), "status": status, "detail": detail})
}

func respond(w http.ResponseWriter, status int, data any) {
	contentType := "application/json; charset=utf-8"
	if status >= 400 {
		contentType = "application/problem+json"
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data) // 响应头已发送，写失败后不能再发送第二份响应。
}
