package main

import (
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
)

func TestLedgerBoundary(t *testing.T) {
	day := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	b := sf.Batch{Spec: sf.SliceSpec{Start: day.UnixNano()}, Cursor: "64", Limit: 64}
	r, err := compare(t.Context(), b)
	if err != nil || r.Count != 64 || r.Next != "128" || len(r.Failures) != 1 || r.Failures[0].ID != "2026-01-01/73" {
		t.Fatal(r, err)
	}
	b.ItemID, b.Attempt = r.Failures[0].ID, 1
	if r, err := compare(t.Context(), b); err != nil || r.Count != 1 || r.Next != "" || len(r.Failures) != 0 {
		t.Fatal(r, err)
	}
	b.ItemID = "2026-01-02/73"
	if _, err := compare(t.Context(), b); !sf.IsFatal(err) {
		t.Fatal(err)
	}
	b.ItemID, b.Cursor = "", "249"
	if r, err := compare(t.Context(), b); err != nil || r.Count != 1 || r.Next != "" {
		t.Fatal(r, err)
	}
}
