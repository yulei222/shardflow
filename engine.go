package shardflow

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"reflect"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Engine 用同一个处理器执行仓库中的所有任务。共享仓库的引擎应采用一致的
// 任务路由、游标格式和单条记录标识规则。
type Engine struct {
	cfg                    config
	repository             TaskRepository
	handler                BatchHandler
	mu                     sync.Mutex
	cancel, stopClaims     context.CancelFunc
	done                   chan struct{}
	busy, calls, rejected  atomic.Int64
	logs                   chan logEvent
	droppedLogs, logErrors atomic.Int64
}

// 接口可能携带类型已知的空指针或空函数。
func isNil(v any) bool {
	value := reflect.ValueOf(v)
	switch value.Kind() {
	case reflect.Pointer, reflect.Func, reflect.Chan, reflect.Map, reflect.Slice:
		return value.IsNil()
	default:
		return !value.IsValid()
	}
}

// New 校验配置并按注册顺序组装中间件。调用 [Engine.Start] 后才会调度任务。
// 调用方负责在引擎停止后关闭仓库。
func New(repository TaskRepository, handler BatchHandler, options ...Option) (*Engine, error) {
	cfg := config{workers: 4, batchSize: 100, retries: 5, ttl: 30 * time.Second, poll: 100 * time.Millisecond,
		base: time.Second, cap: time.Minute, clock: realClock{}, logger: slog.New(slog.DiscardHandler)}
	for _, opt := range options {
		if opt == nil {
			return nil, invalid("option")
		}
		opt(&cfg)
	}
	if isNil(repository) || isNil(handler) || isNil(cfg.clock) || cfg.logger == nil || isNil(cfg.logger.Handler()) {
		return nil, invalid("engine dependency")
	}
	// Start 的 WaitGroup 使用有符号 32 位计数器，还需为租约回收协程留一位。
	if cfg.workers <= 0 || cfg.workers >= math.MaxInt32 {
		return nil, invalid("worker count")
	}
	if cfg.batchSize <= 0 || cfg.ttl < 3*time.Nanosecond ||
		cfg.poll <= 0 || cfg.retries < 0 || cfg.base <= 0 || cfg.cap < cfg.base {
		return nil, invalid("engine configuration")
	}
	if err := ValidateLeaseTime(cfg.clock.Now(), cfg.ttl); err != nil {
		return nil, err
	}
	for i := len(cfg.middleware) - 1; i >= 0; i-- {
		if cfg.middleware[i] == nil {
			return nil, invalid("middleware")
		}
		handler = cfg.middleware[i](handler)
		if isNil(handler) {
			return nil, invalid("middleware handler")
		}
	}
	cfg.middleware = nil // 链已组装完成，无需再持有工厂闭包。
	e := &Engine{cfg: cfg, repository: repository, handler: handler}
	if cfg.logger.Handler() != slog.DiscardHandler {
		// 任务允许先提交后启动，启动前只缓存有界的日志事件。
		e.logs = make(chan logEvent, logCapacity)
	}
	return e, nil
}

// Start 启动固定数量的 Worker 和租约回收协程。取消 ctx 等同于立即停止，排空请调用 [Engine.Shutdown]。
// 每个引擎只能成功启动一次，重复启动返回 [ErrStarted]。
func (e *Engine) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("start: %w", err)
	}
	run, cancel := context.WithCancel(ctx)
	claims, stopClaims := context.WithCancel(run)
	e.mu.Lock()
	if e.done != nil {
		e.mu.Unlock()
		stopClaims()
		cancel()
		return ErrStarted
	}
	e.cancel, e.stopClaims, e.done = cancel, stopClaims, make(chan struct{})
	e.mu.Unlock()
	finishLogs := e.startLogs() //nolint:contextcheck // 日志处理器不得继承宿主的上下文值，退出由排空信号控制。
	var wg sync.WaitGroup
	wg.Add(e.cfg.workers + 1)
	for i := range e.cfg.workers {
		go func() { defer wg.Done(); e.worker(run, claims, i+1) }()
	}
	go func() { defer wg.Done(); e.reaper(claims) }()
	go func() {
		wg.Wait() // Worker 退出前已经等待各自的心跳结束。
		cancel()
		finishLogs()
		e.mu.Lock()
		e.cancel, e.stopClaims = nil, nil // 释放启动上下文，保留 done 标记已启动。
		close(e.done)
		e.mu.Unlock()
	}()
	return nil
}

// Stop 取消当前执行，等待 Worker、心跳和日志写入协程退出。可重复调用。
// ctx 到期只会结束本次等待，无法强制终止忽略取消的回调。
// 尚未提交检查点的工作可在租约过期后重新领取。
func (e *Engine) Stop(ctx context.Context) error { return e.stop(ctx, false) }

// Shutdown 停止领取与回收，等待已领取的批次完成续租、提交和日志排空。
// ctx 到期后取消剩余执行并返回错误。关闭仓库前可再次调用 Stop 等待退出。
func (e *Engine) Shutdown(ctx context.Context) error { return e.stop(ctx, true) }

func (e *Engine) stop(ctx context.Context, drain bool) error {
	e.mu.Lock()
	cancel, stopClaims, done := e.cancel, e.stopClaims, e.done
	e.mu.Unlock()
	if cancel == nil {
		return nil
	}
	if drain {
		stopClaims()
	} else {
		cancel()
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		cancel()
		return fmt.Errorf("stop: %w", ctx.Err())
	}
}

// 仅在内部保留堆栈。panic 的原始值可能含有业务数据。
type callbackPanic struct{ stack []byte }

func (*callbackPanic) Error() string { return ErrCallbackPanic.Error() }
func (*callbackPanic) Unwrap() error { return ErrCallbackPanic }

func recoverCallback(err *error) {
	if recover() != nil {
		*err = Fatal(&callbackPanic{stack: debug.Stack()})
	}
}

func split(ctx context.Context, s Slicer) (specs []SliceSpec, err error) {
	defer recoverCallback(&err)
	specs, err = s.Split(ctx)
	if err != nil && invalidCause(err) {
		return nil, Fatal(invalid("slicer error"))
	}
	return specs, err
}

// SubmitJob 一次发布全部分片并返回任务 ID，允许先提交后启动。
// name 用于业务路由，同名提交会创建新任务。
func (e *Engine) SubmitJob(ctx context.Context, name string, s Slicer) (int64, error) {
	if strings.TrimSpace(name) == "" || isNil(s) {
		return 0, invalid("job")
	}
	if TraceID(ctx) == "" {
		ctx = NewTrace(ctx)
	}
	ctx, end := traceTask(ctx, "shardflow.submit")
	defer end()
	specs, err := split(ctx, s)
	if err != nil {
		return 0, fmt.Errorf("split job: %w", redact(err))
	}
	if err := ValidateJob(name, specs); err != nil {
		return 0, err
	}
	id, err := e.repository.CreateJob(ctx, name, specs, e.cfg.clock.Now())
	if err != nil {
		return 0, fmt.Errorf("create job: %w", redact(err))
	}
	e.logSubmission(ctx, id)
	return id, nil
}

// Job 按 ID 查询任务进度。任务不存在或已清理时，返回的错误可用 errors.Is 匹配 [ErrJobNotFound]。
func (e *Engine) Job(ctx context.Context, id int64) (Job, error) {
	j, err := e.repository.Job(ctx, id)
	if err != nil {
		return Job{}, fmt.Errorf("job %d: %w", id, redact(err))
	}
	j.LastError = SafeErrorCode(j.LastError)
	return j, nil
}

// Snapshot 同时展示本引擎的运行计数和共享仓库中的任务进度。
// Calls 包含重试和熔断拦截，Busy 统计当前正在处理工作的 Worker。
type Snapshot struct {
	Workers     int   `json:"workers"`
	Busy        int64 `json:"busy"`
	Calls       int64 `json:"calls"`
	Rejected    int64 `json:"rejected"`
	DroppedLogs int64 `json:"droppedLogs"` // 因队列已满而丢弃的日志数。
	LogErrors   int64 `json:"logErrors"`   // 日志处理器报错或发生 panic 的次数。
	Jobs        []Job `json:"jobs"`
}

// Snapshot 按任务 ID 降序返回最多 limit 个任务，limit 取值为 1 到 100。
// before 为 0 时从最新任务开始，否则只取 ID 小于 before 的任务。
func (e *Engine) Snapshot(ctx context.Context, before int64, limit int) (Snapshot, error) {
	if before < 0 || limit < 1 || limit > 100 {
		return Snapshot{}, invalid("page")
	}
	jobs, err := e.repository.Jobs(ctx, before, limit)
	if err != nil {
		return Snapshot{}, fmt.Errorf("list jobs: %w", redact(err))
	}
	// 第三方仓库可能复用切片。先复制再过滤外部记录中的诊断文本。
	jobs = slices.Clone(jobs)
	for i := range jobs {
		jobs[i].LastError = SafeErrorCode(jobs[i].LastError)
	}
	return Snapshot{
		Workers: e.cfg.workers, Busy: e.busy.Load(), Calls: e.calls.Load(),
		Rejected: e.rejected.Load(), DroppedLogs: e.droppedLogs.Load(),
		LogErrors: e.logErrors.Load(), Jobs: jobs,
	}, nil
}
