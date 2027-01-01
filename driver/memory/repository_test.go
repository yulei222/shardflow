package memory_test

import (
	"strconv"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/drivertest"
	"github.com/yulei222/shardflow/driver/memory"
)

func TestTaskRepository(t *testing.T) {
	drivertest.Run(t, func(*testing.T) sf.TaskRepository { return memory.New() })
}

func BenchmarkPage(b *testing.B) {
	drivertest.BenchmarkPage(b, memory.New())
}

// 每轮使用空仓库，仅计入仓库创建和任务发布，排除分片器与历史任务的影响。
func BenchmarkCreateJob(b *testing.B) {
	for _, n := range []int64{1, 1000} {
		b.Run(strconv.FormatInt(n, 10), func(b *testing.B) {
			ctx, now := b.Context(), time.Unix(1700000000, 0)
			specs, err := (sf.IDRangeSlicer{End: n, Step: 1}).Split(ctx)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := memory.New().CreateJob(ctx, "bench", specs, now); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
