package shardflow_test

import (
	"context"
	"sync/atomic"
	"testing"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/memory"
)

func TestBoundedWorkers(t *testing.T) {
	const workers = 3
	var active, peak atomic.Int32
	release := make(chan struct{})
	e := engine(t, memory.New(), func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
		n := active.Add(1)
		defer active.Add(-1)
		for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
		}
		select {
		case <-ctx.Done():
			return sf.BatchResult{}, ctx.Err()
		case <-release:
			return sf.BatchResult{Count: 1}, nil
		}
	}, sf.WithWorkers(workers))
	id, err := e.SubmitJob(t.Context(), "bounded", sf.IDRangeSlicer{Start: 0, End: 100, Step: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	until(t, func() bool { return active.Load() == workers })
	close(release)
	until(t, func() bool { j, err := e.Job(t.Context(), id); return err == nil && j.Done() && j.Processed == 100 })
	if peak.Load() != workers {
		t.Fatalf("peak workers %d", peak.Load())
	}
}
