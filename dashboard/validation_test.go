package dashboard_test

import (
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/yulei222/shardflow/dashboard"
	"github.com/yulei222/shardflow/driver/memory"
)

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
