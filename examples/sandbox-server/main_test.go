package main

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/dashboard"
	"github.com/yulei222/shardflow/driver/memory"
	"golang.org/x/time/rate"
)

func TestSandboxQuota(t *testing.T) {
	s := &sandbox{submissions: rate.NewLimiter(0, 1)}
	s.SetFaults(dashboard.Faults{})
	e, err := sf.New(memory.New(), s)
	if err != nil {
		t.Fatal(err)
	}
	s.engine = e
	h := dashboard.NewSandboxHandler(e, s)
	for _, tc := range []struct {
		body   string
		status int
	}{
		{`{"count":100001}`, 400}, {`{"count":100000}`, 201}, {`{"count":1}`, 429},
	} {
		r := httptest.NewRequest("POST", "/api/jobs", strings.NewReader(tc.body))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Fatalf("%s: %d %s", tc.body, w.Code, w.Body.String())
		}
	}
	if snap, err := e.Snapshot(t.Context(), 0, 10); err != nil || len(snap.Jobs) != 1 || snap.Jobs[0].Total != 100 {
		t.Fatal(snap, err)
	}
}

func TestInjectedFaults(t *testing.T) {
	s := &sandbox{}
	b := sf.Batch{Spec: sf.SliceSpec{Start: 1, End: 102}, Limit: 100}
	s.SetFaults(dashboard.Faults{Partial: true})
	r, err := s.HandleBatch(t.Context(), b)
	if err != nil || r.Next != "101" || len(r.Failures) != 1 || r.Failures[0].ID != "100" {
		t.Fatal(r, err)
	}
	b.ItemID = "100"
	if r, err := s.HandleBatch(t.Context(), b); err != nil || r.Count != 1 || len(r.Failures) != 0 {
		t.Fatal(r, err)
	}
	s.SetFaults(dashboard.Faults{Outage: true})
	if _, err := s.HandleBatch(t.Context(), b); err == nil || sf.IsFatal(err) {
		t.Fatal(err)
	}
	s.SetFaults(dashboard.Faults{Slow: true})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.HandleBatch(ctx, b); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
