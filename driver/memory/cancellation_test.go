package memory

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
)

// 首次检查先读到未取消状态，再通知持锁方取消。即使此时发生调度切换，
// 锁前检查也一定通过，仓库必须在获得锁后再次确认取消状态。
type lockWaitContext struct {
	checked chan struct{}
	done    chan struct{}
}

var _ context.Context = lockWaitContext{}

func (c lockWaitContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c lockWaitContext) Value(any) any               { return nil }
func (c lockWaitContext) Done() <-chan struct{}       { return c.done }
func (c lockWaitContext) Err() error {
	select {
	case <-c.done:
		return context.Canceled
	default:
	}
	select {
	case c.checked <- struct{}{}:
	default:
	}
	return nil
}

func cancelBeforeUnlock(t *testing.T, m *TaskRepository, call func(context.Context) error) {
	t.Helper()
	ctx := lockWaitContext{make(chan struct{}, 1), make(chan struct{})}
	result := make(chan error, 1)
	if !m.mu.TryLock() {
		t.Fatal("测试开始时仓库仍持锁")
	}
	go func() { result <- call(ctx) }()
	select {
	case <-ctx.checked:
	case <-time.After(2 * time.Second):
		t.Error("未观察到锁前取消检查")
	}
	close(ctx.done)
	m.mu.Unlock()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("等待锁期间取消，返回 %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("释放锁后请求仍未退出")
	}
	if !m.mu.TryLock() {
		t.Fatal("取消后仓库仍持锁")
	}
	m.mu.Unlock()
}

func TestCanceledReadWhileWaitingForLock(t *testing.T) {
	m := New()
	id, err := m.CreateJob(t.Context(), "active", []sf.SliceSpec{{End: 1}}, time.Unix(1700000000, 0))
	if err != nil {
		t.Fatal(err)
	}
	t.Run("Job", func(t *testing.T) {
		cancelBeforeUnlock(t, m, func(ctx context.Context) error {
			job, err := m.Job(ctx, id)
			if job != (sf.Job{}) {
				t.Errorf("已取消的查询返回任务 %v", job)
			}
			return err
		})
	})
	t.Run("Jobs", func(t *testing.T) {
		cancelBeforeUnlock(t, m, func(ctx context.Context) error {
			jobs, err := m.Jobs(ctx, 0, 10)
			if len(jobs) != 0 {
				t.Errorf("已取消的查询返回任务列表 %v", jobs)
			}
			return err
		})
	})
}

func TestCanceledWriteWhileWaitingForLock(t *testing.T) {
	now := time.Unix(1700000000, 0)
	specs := []sf.SliceSpec{{End: 10}, {Start: 10, End: 20}}
	change := sf.Checkpoint{Status: sf.Pending, ReadyAt: now, Cursor: "next", Processed: 3,
		Items: []sf.FailedItem{{ID: "retry", Status: sf.Pending, ReadyAt: now}}}
	for _, op := range []string{"CreateJob", "Claim", "Renew", "Commit", "Reap", "PruneCompleted"} {
		t.Run(op, func(t *testing.T) {
			m, ctx := New(), t.Context()
			// 同时准备可清理的终态任务、可续租的运行分片和可领取的就绪分片。
			if _, err := m.CreateJob(ctx, "done", specs[:1], now); err != nil {
				t.Fatal(err)
			}
			done, err := m.Claim(ctx, now, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Commit(ctx, done.Lease, now, sf.Checkpoint{Status: sf.Succeeded}); err != nil {
				t.Fatal(err)
			}
			id, err := m.CreateJob(ctx, "active", specs, now)
			if err != nil {
				t.Fatal(err)
			}
			work, err := m.Claim(ctx, now, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			before, err := m.Jobs(ctx, 0, 10)
			if err != nil {
				t.Fatal(err)
			}
			ready, nextID := *m.ready[0], m.nextID
			cancelBeforeUnlock(t, m, func(request context.Context) error {
				var err error
				switch op {
				case "CreateJob":
					_, err = m.CreateJob(request, "new", specs, now)
				case "Claim":
					_, err = m.Claim(request, now, time.Minute)
				case "Renew":
					err = m.Renew(request, work.Lease, now, 2*time.Minute)
				case "Commit":
					err = m.Commit(request, work.Lease, now, change)
				case "Reap":
					_, err = m.Reap(request, work.ExpiresAt)
				case "PruneCompleted":
					_, err = m.PruneCompleted(request, now.Add(time.Second), 1)
				}
				return err
			})
			after, err := m.Jobs(ctx, 0, 10)
			if err != nil || !slices.Equal(before, after) || m.lastJob != id || m.nextID != nextID {
				t.Fatalf("取消后任务或 ID 已变化: %v -> %v, %v", before, after, err)
			}
			if len(m.ready) != 1 || *m.ready[0] != ready || len(m.running) != 1 ||
				m.running[work.ID] == nil || *m.running[work.ID] != work {
				t.Fatal("取消后就绪堆或原租约已变化")
			}
			// 原租约仍可完整提交一次，成功增量和失败子项不得重复。
			if err := m.Commit(ctx, work.Lease, now, change); err != nil {
				t.Fatal(err)
			}
			job, err := m.Job(ctx, id)
			if err != nil || job.Processed != 3 || job.RetryPending != 1 || job.Pending != 2 {
				t.Fatal(job, err)
			}
		})
	}
}
