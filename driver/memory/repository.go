// Package memory 提供进程内的任务状态仓库，适合测试和临时任务。进程退出后数据丢失。
package memory

import (
	"cmp"
	"container/heap"
	"context"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	sf "github.com/yulei222/shardflow"
)

type record struct {
	job    sf.Job
	slices []*sf.Slice
}

// TaskRepository 用同一把锁维护任务列表、就绪堆和运行中的租约，可由多个引擎并发共享。
type TaskRepository struct {
	mu              sync.Mutex
	jobs            []*record
	lastJob, nextID int64
	ready           queue
	running         map[int64]*sf.Slice
}

var _ sf.HistoryPruner = (*TaskRepository)(nil)
var _ sf.TaskRepository = (*TaskRepository)(nil)

// New 创建空的任务状态仓库。需要协调执行的引擎必须共用同一实例。
func New() *TaskRepository { return &TaskRepository{running: make(map[int64]*sf.Slice)} }

// lock 获锁后通过取消通道复查请求状态，避免持锁调用外部方法。成功时由调用方解锁。
func (m *TaskRepository) lock(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	done := ctx.Done()
	m.mu.Lock()
	select {
	case <-done:
		m.mu.Unlock()
		return ctx.Err()
	default:
		return nil
	}
}

func (m *TaskRepository) add(r *record, s *sf.Slice) {
	m.nextID++
	s.ID = m.nextID
	r.slices = append(r.slices, s)
	if s.Status == sf.Pending {
		heap.Push(&m.ready, s)
	}
}

// CreateJob 在同一临界区发布任务和所有原分片，其他 Worker 只能看到完整任务。
func (m *TaskRepository) CreateJob(ctx context.Context, name string, specs []sf.SliceSpec, now time.Time) (int64, error) {
	if err := sf.ValidateJob(name, specs); err != nil {
		return 0, err
	}
	if !sf.ValidUnixNano(now) {
		return 0, sf.ErrInvalid
	}
	if err := m.lock(ctx); err != nil {
		return 0, fmt.Errorf("create: %w", err)
	}
	defer m.mu.Unlock()
	m.lastJob++
	r := &record{slices: make([]*sf.Slice, 0, len(specs))}
	r.job = sf.Job{ID: m.lastJob, Name: name, CreatedAt: now, Total: int64(len(specs))}
	m.ready = slices.Grow(m.ready, len(specs))
	// 原分片共用一块存储，追加重试只扩展指针列表，不会改变原分片的地址。
	work := make([]sf.Slice, len(specs))
	for i, spec := range specs {
		work[i] = sf.Slice{JobID: r.job.ID, Name: name, Spec: spec, Status: sf.Pending, ReadyAt: now}
		m.add(r, &work[i])
	}
	m.jobs = append(m.jobs, r)
	return r.job.ID, nil
}

// Claim 将堆顶已就绪的记录移入运行表，递增版本并返回副本。无可领取记录时返回 ErrNoAvailableSlice。
func (m *TaskRepository) Claim(ctx context.Context, now time.Time, ttl time.Duration) (sf.Slice, error) {
	if err := sf.ValidateLeaseTime(now, ttl); err != nil {
		return sf.Slice{}, err
	}
	if err := m.lock(ctx); err != nil {
		return sf.Slice{}, fmt.Errorf("claim: %w", err)
	}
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
	if err := m.lock(ctx); err != nil {
		return fmt.Errorf("renew: %w", err)
	}
	defer m.mu.Unlock()
	s := m.owned(l, now)
	if s == nil {
		return sf.ErrLeaseLost
	}
	s.ExpiresAt = now.Add(ttl)
	return nil
}

// Commit 在锁内校验租约和任务进度上限，再写入失败项并推进父记录。单条重试不能派生新项。
func (m *TaskRepository) Commit(ctx context.Context, l sf.Lease, now time.Time, c sf.Checkpoint) error {
	if !sf.ValidUnixNano(now) {
		return sf.ErrInvalid
	}
	if err := c.Validate(); err != nil {
		return err
	}
	if err := m.lock(ctx); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	defer m.mu.Unlock()
	s := m.owned(l, now)
	if s == nil {
		return sf.ErrLeaseLost
	}
	if s.ItemID != "" && (len(c.Items) > 0 ||
		(c.Status == sf.Succeeded && c.Processed != 1) || (c.Status != sf.Succeeded && c.Processed != 0)) {
		return sf.ErrInvalid
	}
	i, _ := m.position(s.JobID)
	r := m.jobs[i]
	if c.Processed > math.MaxInt64-r.job.Processed {
		return sf.ErrProgressOverflow
	}
	r.job.Processed += c.Processed
	// 重试要从原页取数，先把当前游标复制给失败项，再推进父记录。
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
	if err := m.lock(ctx); err != nil {
		return 0, fmt.Errorf("reap: %w", err)
	}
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
		j.LastError = cmp.Or(s.LastError, j.LastError)
		switch {
		case s.ItemID != "" && s.Status == sf.Succeeded:
			j.RetrySucceeded++
		case s.ItemID != "" && s.Status == sf.Failed:
			j.RetryFailed++
		case s.ItemID != "":
			j.RetryPending++
		case s.Status == sf.Pending:
			j.Pending++
		case s.Status == sf.Running:
			j.Running++
		case s.Status == sf.Succeeded:
			j.Succeeded++
		case s.Status == sf.Failed:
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
	if err := m.lock(ctx); err != nil {
		return sf.Job{}, fmt.Errorf("job: %w", err)
	}
	defer m.mu.Unlock()
	i, found := m.position(id)
	if !found {
		return sf.Job{}, sf.ErrJobNotFound
	}
	return m.jobs[i].summary(), nil
}

// Jobs 按 ID 降序返回最多 limit 个任务。before 为 0 时从最新开始，否则仅返回更小的 ID。
func (m *TaskRepository) Jobs(ctx context.Context, before int64, limit int) ([]sf.Job, error) {
	if limit < 1 || before < 0 {
		return nil, sf.ErrInvalid
	}
	if err := m.lock(ctx); err != nil {
		return nil, fmt.Errorf("jobs: %w", err)
	}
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

// PruneCompleted 按 ID 升序删除创建时间早于 before 的终态任务，最多 limit 个。已删除的 ID 不会复用。
func (m *TaskRepository) PruneCompleted(ctx context.Context, before time.Time, limit int) (int, error) {
	if err := sf.ValidatePrune(before, limit); err != nil {
		return 0, err
	}
	if err := m.lock(ctx); err != nil {
		return 0, fmt.Errorf("prune: %w", err)
	}
	defer m.mu.Unlock()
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
