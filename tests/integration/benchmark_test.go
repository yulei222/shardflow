package integration_test

import (
	"context"
	"errors"
	"runtime"
	"strconv"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/memory"
)

func BenchmarkEngine_Stream100kItems(b *testing.B) {
	benchmarkStream(b, 100_000, 100_000, false)
}

// 与单分片、10 万条、无失败的基线相比，每次只改变一个因素。
func BenchmarkEngine_StreamScale(b *testing.B) {
	b.Run("10k", func(b *testing.B) { benchmarkStream(b, 10_000, 10_000, false) })
	b.Run("1M", func(b *testing.B) { benchmarkStream(b, 1_000_000, 1_000_000, false) })
	b.Run("100k-1000slices", func(b *testing.B) { benchmarkStream(b, 100_000, 100, false) })
	b.Run("100k-1pctFailed", func(b *testing.B) { benchmarkStream(b, 100_000, 100_000, true) })
}

func benchmarkStream(b *testing.B, items, step int64, partial bool) {
	b.ReportAllocs()
	for b.Loop() {
		runStream(b, items, step, partial, nil)
	}

	// Loop 已停表。另跑一次，每 10% 采样，避免 ReadMemStats 和强制 GC 干扰计时。
	runtime.GC()
	var stats runtime.MemStats
	var peak uint64
	sample := func() {
		runtime.ReadMemStats(&stats)
		peak = max(peak, stats.HeapAlloc)
	}
	repo := runStream(b, items, step, partial, sample)
	sample()
	runtime.GC()
	runtime.ReadMemStats(&stats)
	// 模拟宿主在任务结束后继续持有仓库，让堆采样包含分片和失败记录。
	runtime.KeepAlive(repo)
	b.ReportMetric(float64(peak), "sampled-peak-HeapAlloc-B")
	b.ReportMetric(float64(stats.HeapAlloc), "post-GC-HeapAlloc-B")
}

// 单 Worker 顺序读页，游标决定下一页起点。每轮使用新仓库，避免历史任务叠加。
func runStream(b *testing.B, items, step int64, partial bool, sample func()) *memory.TaskRepository {
	const size = 100
	ctx, cancel := context.WithTimeout(b.Context(), 30*time.Second)
	defer cancel()
	var failures, checksum, seen int64
	if partial {
		failures = items / size
	}
	repo := memory.New()
	counted := &completionCounter{TaskRepository: repo, done: make(chan struct{})}
	counted.remaining.Store(items - failures)
	invalid := sf.Fatal(errors.New("invalid item"))
	handle := sf.BatchHandlerFunc(func(_ context.Context, batch sf.Batch) (sf.BatchResult, error) {
		start := batch.Spec.Start
		if batch.Cursor != "" {
			n, err := strconv.ParseInt(batch.Cursor, 10, 64)
			if err != nil {
				return sf.BatchResult{}, sf.Fatal(err)
			}
			start = n
		}
		end := min(start+int64(batch.Limit), batch.Spec.End)
		for id := start; id < end; id++ {
			checksum += id
		}
		result := sf.BatchResult{Count: int(end - start)}
		if end < batch.Spec.End {
			result.Next = strconv.FormatInt(end, 10)
		}
		if partial {
			result.Failures = []sf.ItemFailure{{ID: strconv.FormatInt(start, 10), Err: invalid}}
		}
		seen += end - start
		if sample != nil && seen%(items/10) == 0 {
			sample()
		}
		return result, nil
	})
	e, err := sf.New(counted, handle, sf.WithWorkers(1), sf.WithBatchSize(size))
	if err != nil {
		b.Fatal(err)
	}
	id, err := e.SubmitJob(ctx, "stream", sf.IDRangeSlicer{End: items, Step: step})
	if err != nil {
		b.Fatal(err)
	}
	if err := e.Start(ctx); err != nil {
		b.Fatal(err)
	}
	select {
	case <-ctx.Done():
		b.Error(ctx.Err())
	case <-counted.done:
	}
	if err := e.Stop(b.Context()); err != nil {
		b.Fatal(err)
	}
	j, err := e.Job(b.Context(), id)
	if err != nil || !j.Done() || j.Succeeded != items/step || j.Processed != items-failures ||
		j.RetryFailed != failures || seen != items || checksum != items*(items-1)/2 {
		b.Fatalf("job=%+v seen=%d checksum=%d err=%v", j, seen, checksum, err)
	}
	return repo
}

func BenchmarkCircuitBreaker_Parallel(b *testing.B) {
	ctx := b.Context()
	h := sf.CircuitBreakerMiddleware(5, time.Second)(sf.BatchHandlerFunc(func(context.Context, sf.Batch) (sf.BatchResult, error) {
		return sf.BatchResult{}, nil
	}))
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := h.HandleBatch(ctx, sf.Batch{}); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkMemoryStore_ClaimParallel(b *testing.B) {
	ctx, now := b.Context(), time.Unix(1700000000, 0)
	r := memory.New()
	// 每个并发调用最多持有一份租约。提交后重新入堆，避免测到空队列的快速返回。
	specs := make([]sf.SliceSpec, runtime.GOMAXPROCS(0))
	for i := range specs {
		specs[i] = sf.SliceSpec{Start: int64(i), End: int64(i + 1)}
	}
	if _, err := r.CreateJob(ctx, "parallel", specs, now); err != nil {
		b.Fatal(err)
	}
	change := sf.Checkpoint{Status: sf.Pending, ReadyAt: now, Processed: 100}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			s, err := r.Claim(ctx, now, time.Minute)
			if err != nil {
				b.Error(err)
				return
			}
			if err := r.Commit(ctx, s.Lease, now, change); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
