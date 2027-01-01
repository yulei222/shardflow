package memory

import (
	"cmp"
	"container/heap"

	sf "github.com/yulei222/shardflow"
)

// 最小堆按可领取时间排序，同一时刻按记录 ID 排序。只需检查堆顶即可判断是否有可执行的工作。
type queue []*sf.Slice

var _ heap.Interface = (*queue)(nil)

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	return cmp.Or(q[i].ReadyAt.Compare(q[j].ReadyAt), cmp.Compare(q[i].ID, q[j].ID)) < 0
}
func (q queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(v any)   { *q = append(*q, v.(*sf.Slice)) }
func (q *queue) Pop() any {
	n := len(*q) - 1
	s := (*q)[n]
	// 清除底层数组中的引用，避免已出堆的记录在任务清理后仍被队列持有。
	(*q)[n] = nil
	*q = (*q)[:n]
	return s
}
