package dashboard

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
)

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
