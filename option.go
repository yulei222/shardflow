package shardflow

import (
	"log/slog"
	"time"
)

type config struct {
	workers, batchSize, retries int
	ttl, poll, base, cap        time.Duration
	clock                       Clock
	logger                      *slog.Logger
	middleware                  []Middleware
}

// Option 在 [New] 构建引擎时设置参数。
type Option func(*config)

// WithWorkers 设置普通页和单条重试共享的并发数，默认 4。须满足 1 ≤ n < math.MaxInt32。
// 每个 Worker 启动一个协程，宿主还应根据内存和下游容量限制并发数。
func WithWorkers(n int) Option { return func(c *config) { c.workers = n } }

// WithLeaseTTL 设置租约有效期，默认 30 秒。心跳和回收周期均为有效期的三分之一，至少 1 纳秒。
func WithLeaseTTL(d time.Duration) Option { return func(c *config) { c.ttl = d } }

// WithBatchSize 设置每页的记录数上限，须为正数，默认 100。单条重试的上限始终为 1。
func WithBatchSize(n int) Option { return func(c *config) { c.batchSize = n } }

// WithPollInterval 设置空闲 Worker 的轮询周期，须为正数，默认 100 毫秒。
func WithPollInterval(d time.Duration) Option { return func(c *config) { c.poll = d } }

// WithLogger 启用异步调度日志，默认静默。每个引擎使用一个写协程，队列满 256 条后丢弃新事件。
// 可通过 [Snapshot] 查看丢弃和写入失败次数。应限制写入耗时并避免附加敏感字段。
func WithLogger(l *slog.Logger) Option { return func(c *config) { c.logger = l } }

// WithClock 替换调度时钟，默认使用系统时间。限流器和控制台刷新仍使用真实时间。
func WithClock(clock Clock) Option { return func(c *config) { c.clock = clock } }

// WithRetry 设置首次失败后的重试次数和指数退避区间。默认额外重试 5 次，基数 1 秒，上限 1 分钟。
// retries 为 0 时禁用重试。base 必须为正，maximum 不能小于 base。
func WithRetry(retries int, base, maximum time.Duration) Option {
	return func(c *config) { c.retries, c.base, c.cap = retries, base, maximum }
}

// WithMiddleware 按注册顺序追加中间件。第一个中间件在最外层，最先收到请求。
func WithMiddleware(m ...Middleware) Option {
	return func(c *config) { c.middleware = append(c.middleware, m...) }
}
