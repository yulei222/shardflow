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
	// 响应头已发送，编码或写入失败时无法再改发错误响应。
	_ = json.NewEncoder(w).Encode(data)
}
