package memory_test

import (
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
	ctx := b.Context()
	now := time.Unix(1700000000, 0)
	s := memory.New()
	if _, err := s.CreateJob(ctx, "bench", []sf.SliceSpec{{Start: 0, End: 100}}, now); err != nil {
		b.Fatal(err)
	}
	c := sf.Checkpoint{Status: sf.Pending, ReadyAt: now, Processed: 100}
	b.ReportAllocs()
	for b.Loop() {
		work, err := s.Claim(ctx, now, time.Minute)
		if err != nil {
			b.Fatal(err)
		}
		if err := s.Commit(ctx, work.Lease, now, c); err != nil {
			b.Fatal(err)
		}
	}
}
