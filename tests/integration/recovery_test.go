package integration_test

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/drivertest"
)

func TestFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")
	ctx, now := t.Context(), time.Now()
	a, b := open(t, path), open(t, path)
	if _, err := a.CreateJob(ctx, "shared", []sf.SliceSpec{{Start: 0, End: 100}}, now); err != nil {
		t.Fatal(err)
	}
	drivertest.Contend(t, now, a, b)
	later := now.Add(time.Minute)
	if n, err := b.Reap(ctx, later); n != 1 || err != nil {
		t.Fatalf("reap %d %v", n, err)
	}
	w, err := a.Claim(ctx, later, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	c := sf.Checkpoint{Status: sf.Pending, Cursor: "50", ReadyAt: later, Processed: 50}
	if err := b.Commit(ctx, w.Lease, later, c); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	w, err = open(t, path).Claim(ctx, later, time.Minute)
	if err != nil || w.Cursor != "50" || w.Processed != 50 {
		t.Fatalf("restart %+v %v", w, err)
	}
}

func TestRetryAfterRestart(t *testing.T) {
	ctx, now := t.Context(), time.Unix(1700000000, 0)
	path := filepath.Join(t.TempDir(), "retry.db")
	a := open(t, path)
	id, err := a.CreateJob(ctx, "resume", []sf.SliceSpec{{End: 20}}, now)
	if err != nil {
		t.Fatal(err)
	}
	w, err := a.Claim(ctx, now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Commit(ctx, w.Lease, now, sf.Checkpoint{Status: sf.Pending, Cursor: "page-2", Processed: 10, ReadyAt: now}); err != nil {
		t.Fatal(err)
	}
	w, err = a.Claim(ctx, now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	due := now.Add(time.Second)
	c := sf.Checkpoint{Status: sf.Succeeded, Processed: 9, Items: []sf.FailedItem{{ID: "13", Status: sf.Pending, Reason: "timeout", ReadyAt: due}}}
	if err := a.Commit(ctx, w.Lease, now, c); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	b := open(t, path)
	if _, err := b.Claim(ctx, due.Add(-1), time.Minute); !errors.Is(err, sf.ErrNoAvailableSlice) {
		t.Fatal(err)
	}
	retry, err := b.Claim(ctx, due, time.Minute)
	if err != nil || retry.ItemID != "13" || retry.Attempt != 1 || retry.Cursor != "page-2" || retry.LastError != "timeout" {
		t.Fatal(retry, err)
	}
	if err := b.Commit(ctx, retry.Lease, due, sf.Checkpoint{Status: sf.Succeeded, Processed: 1}); err != nil {
		t.Fatal(err)
	}
	if j, err := b.Job(ctx, id); err != nil || !j.Done() || j.Processed != 20 || j.RetrySucceeded != 1 || j.LastError != "" {
		t.Fatal(j, err)
	}
}
