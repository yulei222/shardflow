package integration_test

import (
	"context"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
)

func TestSharedEngines(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "shared.db")
	var single, pages atomic.Int32
	handle := sf.BatchHandlerFunc(func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
		if b.ItemID != "" {
			single.Add(1)
			return sf.BatchResult{Count: 1}, nil
		}
		pages.Add(1)
		if b.Cursor == "" {
			return sf.BatchResult{Count: 2, Next: "second", Failures: []sf.ItemFailure{
				{ID: fmt.Sprint(b.Spec.Start), Err: sf.Retryable(fmt.Errorf("transient"))},
			}}, nil
		}
		return sf.BatchResult{Count: 2}, nil
	})
	var engines [2]*sf.Engine
	for i := range engines {
		e, err := sf.New(open(t, path), handle, sf.WithWorkers(2), sf.WithBatchSize(2),
			sf.WithPollInterval(5*time.Millisecond), sf.WithRetry(1, time.Millisecond, time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		if err := e.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer e.Stop(context.Background())
		engines[i] = e
	}
	id, err := engines[0].SubmitJob(ctx, "shared", sf.IDRangeSlicer{Start: 0, End: 40, Step: 4})
	if err != nil {
		t.Fatal(err)
	}
	j := waitJob(t, ctx, engines[1], id)
	if j.Processed != 40 || j.Succeeded != 10 || j.RetrySucceeded != 10 || single.Load() != 10 || pages.Load() != 20 {
		t.Fatalf("shared progress %+v, calls %d/%d", j, pages.Load(), single.Load())
	}
}
