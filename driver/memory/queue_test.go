package memory

import (
	"container/heap"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
)

func TestQueueOrderAndRelease(t *testing.T) {
	now := time.Unix(1, 0)
	q := queue{
		{Lease: sf.Lease{ID: 1}, ReadyAt: now.Add(time.Nanosecond)},
		{Lease: sf.Lease{ID: 3}, ReadyAt: now},
		{Lease: sf.Lease{ID: 2}, ReadyAt: now},
	}
	heap.Init(&q)
	backing := q
	for _, want := range []int64{2, 3, 1} {
		if got := heap.Pop(&q).(*sf.Slice).ID; got != want {
			t.Fatalf("got ID %d, want %d", got, want)
		}
		if backing[len(q)] != nil {
			t.Fatal("queue retained a removed record")
		}
	}
}
