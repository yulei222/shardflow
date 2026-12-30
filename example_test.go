package shardflow_test

import (
	"context"
	"fmt"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/memory"
)

func ExampleEngine() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	handler := sf.BatchHandlerFunc(func(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
		return sf.BatchResult{Count: int(b.Spec.End - b.Spec.Start)}, nil
	})
	engine, err := sf.New(memory.New(), handler)
	if err != nil {
		fmt.Println(err)
		return
	}
	id, err := engine.SubmitJob(ctx, "orders", sf.IDRangeSlicer{Start: 1, End: 251, Step: 100})
	if err != nil {
		fmt.Println(err)
		return
	}
	if err := engine.Start(ctx); err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = engine.Stop(context.Background()) }()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		job, err := engine.Job(ctx, id)
		if err != nil {
			fmt.Println(err)
			return
		}
		if job.Done() {
			fmt.Printf("%d slices, %d items\n", job.Succeeded, job.Processed)
			return
		}
		<-tick.C
	}
	// Output: 3 slices, 250 items
}
