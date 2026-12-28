// Package memory 提供进程内的任务状态仓库，适合测试和临时任务。进程退出后数据丢失。
package memory

import (
	"cmp"
	"container/heap"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	sf "github.com/yulei222/shardflow"
)

// 最小堆按可领取时间排序，同一时刻按记录 ID 排序。只需检查堆顶即可判断是否有可执行的工作。
type queue []*sf.Slice

var _ heap.Interface = (*queue)(nil)

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	if q[i].ReadyAt.Equal(q[j].ReadyAt) {
		return q[i].ID < q[j].ID
	}
	return q[i].ReadyAt.Before(q[j].ReadyAt)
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

type record struct {
	job    sf.Job
	slices []*sf.Slice
}

// TaskRepository 用同一把锁维护任务列表、就绪堆和运行中的租约，可由多个引擎并发共享。
type TaskRepository struct {
	mu      sync.Mutex
	jobs    []*record
	lastJob int64
	nextID  int64
	ready   queue
	running map[int64]*sf.Slice
}

// Store 是 [TaskRepository] 的兼容别名。
//
// Deprecated: 请使用 [TaskRepository]。
type Store = TaskRepository

var _ sf.HistoryPruner = (*TaskRepository)(nil)
var _ sf.TaskRepository = (*TaskRepository)(nil)

// New 创建空的任务状态仓库。需要协调执行的引擎必须共用同一实例。
func New() *TaskRepository { return &TaskRepository{running: make(map[int64]*sf.Slice)} }

func (m *TaskRepository) add(r *record, s *sf.Slice) {
	m.nextID++
	s.TraceID = r.job.TraceID
	s.ID = m.nextID
	r.slices = append(r.slices, s)
	if s.Status == sf.Pending {
		heap.Push(&m.ready, s)
	}
}

// CreateJob 在同一临界区发布任务和所有原分片，其他 Worker 只能看到完整任务。
func (m *TaskRepository) CreateJob(ctx context.Context, name string, specs []sf.SliceSpec, now time.Time) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("create: %w", err)
	}
	if err := sf.ValidateJob(name, specs); err != nil {
		return 0, err
	}
	if !sf.ValidUnixNano(now) {
		return 0, sf.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastJob++
	id := m.lastJob
	r := &record{job: sf.Job{ID: id, TraceID: sf.TraceID(ctx), Name: name, CreatedAt: now, Total: int64(len(specs))}}
	for _, spec := range specs {
		m.add(r, &sf.Slice{JobID: id, Name: name, Spec: spec, Status: sf.Pending, ReadyAt: now})
	}
	m.jobs = append(m.jobs, r)
	return id, nil
}

// Claim 将堆顶已就绪的记录移入运行表，递增版本并返回副本。无可领取记录时返回 ErrNoAvailableSlice。
func (m *TaskRepository) Claim(ctx context.Context, now time.Time, ttl time.Duration) (sf.Slice, error) {
	if err := sf.ValidateLeaseTime(now, ttl); err != nil {
		return sf.Slice{}, err
	}
	if err := ctx.Err(); err != nil {
		return sf.Slice{}, fmt.Errorf("claim: %w", err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.ready) == 0 || m.ready[0].ReadyAt.After(now) {
		return sf.Slice{}, sf.ErrNoAvailableSlice
	}
	s := heap.Pop(&m.ready).(*sf.Slice)
	s.Status = sf.Running
	s.Version++
	s.ExpiresAt = now.Add(ttl)
	m.running[s.ID] = s
	return *s, nil
}

// 调用方持锁查验执行权。即使回收协程还没运行，到达过期时间的租约也已失效。
func (m *TaskRepository) owned(l sf.Lease, now time.Time) *sf.Slice {
	s := m.running[l.ID]
	if s == nil || s.Version != l.Version || !now.Before(s.ExpiresAt) {
		return nil
	}
	return s
}

// Renew 将有效租约的到期时间设为 now 加 ttl，版本不符或已过期时返回 ErrLeaseLost。
func (m *TaskRepository) Renew(ctx context.Context, l sf.Lease, now time.Time, ttl time.Duration) error {
	if err := sf.ValidateLeaseTime(now, ttl); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("renew: %w", err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.owned(l, now)
	if s == nil {
		return sf.ErrLeaseLost
	}
	s.ExpiresAt = now.Add(ttl)
	return nil
}

// Commit 持锁校验租约、创建独立失败项并推进父记录。单条重试不能派生新的失败项。
func (m *TaskRepository) Commit(ctx context.Context, l sf.Lease, now time.Time, c sf.Checkpoint) error {
	if !sf.ValidUnixNano(now) {
		return sf.ErrInvalid
	}
	if err := c.Validate(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.owned(l, now)
	if s == nil {
		return sf.ErrLeaseLost
	}
	if s.ItemID != "" && len(c.Items) > 0 {
		return sf.ErrInvalid
	}
	// 失败项需要从发生故障的那一页重新取数，必须先复制原游标再推进父记录。
	i, _ := m.position(s.JobID)
	r := m.jobs[i]
	for _, item := range c.Items {
		m.add(r, &sf.Slice{JobID: s.JobID, Name: s.Name, Spec: s.Spec, Cursor: s.Cursor,
			ItemID: item.ID, Attempt: 1, ReadyAt: item.ReadyAt, Status: item.Status, LastError: sf.SafeErrorCode(item.Reason)})
	}
	delete(m.running, s.ID)
	s.Status, s.Cursor, s.Attempt = c.Status, c.Cursor, c.Attempt
	s.LastError, s.ReadyAt = sf.SafeErrorCode(c.LastError), c.ReadyAt
	s.Processed += c.Processed
	if s.Status == sf.Pending {
		heap.Push(&m.ready, s)
	}
	return nil
}

// Reap 将租约已到期的记录放回就绪堆，保留已提交的游标和成功计数。
func (m *TaskRepository) Reap(ctx context.Context, now time.Time) (int64, error) {
	if !sf.ValidUnixNano(now) {
		return 0, sf.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("reap: %w", err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var count int64
	for id, s := range m.running {
		if !now.Before(s.ExpiresAt) {
			delete(m.running, id)
			s.Status = sf.Pending
			s.ReadyAt = now
			heap.Push(&m.ready, s)
			count++
		}
	}
	return count, nil
}

func (r *record) summary() sf.Job {
	j := r.job
	for _, s := range r.slices {
		j.Processed += s.Processed
		if s.LastError != "" {
			j.LastError = s.LastError
		}
		if s.ItemID != "" {
			switch s.Status {
			case sf.Succeeded:
				j.RetrySucceeded++
			case sf.Failed:
				j.RetryFailed++
			default:
				j.RetryPending++
			}
			continue
		}
		switch s.Status {
		case sf.Pending:
			j.Pending++
		case sf.Running:
			j.Running++
		case sf.Succeeded:
			j.Succeeded++
		case sf.Failed:
			j.Failed++
		}
	}
	return j
}

// 清理会使 ID 出现空洞，但不会改变排序。二分查找同时给出分页所需的插入位置。
func (m *TaskRepository) position(id int64) (int, bool) {
	return slices.BinarySearchFunc(m.jobs, id, func(r *record, id int64) int { return cmp.Compare(r.job.ID, id) })
}

// Job 汇总原分片与单条重试的当前进度。任务不存在或已清理时返回 ErrJobNotFound。
func (m *TaskRepository) Job(ctx context.Context, id int64) (sf.Job, error) {
	if err := ctx.Err(); err != nil {
		return sf.Job{}, fmt.Errorf("job: %w", err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	i, found := m.position(id)
	if !found {
		return sf.Job{}, sf.ErrJobNotFound
	}
	return m.jobs[i].summary(), nil
}

// Jobs 按 ID 降序返回最多 limit 个任务。before 为 0 时从最新开始，否则仅返回更小的 ID。
func (m *TaskRepository) Jobs(ctx context.Context, before int64, limit int) ([]sf.Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("jobs: %w", err)
	}
	if limit < 1 || before < 0 {
		return nil, sf.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	end := len(m.jobs)
	if before > 0 {
		end, _ = m.position(before)
	}
	out := make([]sf.Job, 0, min(limit, end))
	for ; end > 0 && len(out) < limit; end-- {
		out = append(out, m.jobs[end-1].summary())
	}
	return out, nil
}

// PruneCompleted 按 ID 升序删除创建时间早于 before 的终态任务，最多删除 limit 个。
// 任何尚未结束的分片或重试都会保留整个任务。已删除记录的 ID 不会复用。
func (m *TaskRepository) PruneCompleted(ctx context.Context, before time.Time, limit int) (int, error) {
	if err := sf.ValidatePrune(before, limit); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("prune: %w", err)
	}
	n := 0
	m.jobs = slices.DeleteFunc(m.jobs, func(r *record) bool {
		if n == limit || !r.job.CreatedAt.Before(before) || !r.summary().Done() {
			return false
		}
		n++
		return true
	})
	if n > 0 && len(m.jobs) < cap(m.jobs)/2 {
		m.jobs = slices.Clone(m.jobs)
	}
	return n, nil
}
