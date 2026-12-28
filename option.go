package shardflow

import (
	"log/slog"
	"time"
)

// Clock 提供调度时间和周期唤醒信号，实现需支持并发调用。
type Clock interface {
	// Now 返回用于计算租约、重试和调度事件时间的当前时刻。
	Now() time.Time
	// NewTicker 创建独立的周期定时器，传入的周期为正数。
	NewTicker(time.Duration) Ticker
}

// Ticker 由调度循环持有。循环退出时调用 Stop 释放定时资源。
type Ticker interface {
	// C 返回周期唤醒通道。
	C() <-chan time.Time
	// Stop 停止后续唤醒。调用方不应依赖通道关闭来结束循环。
	Stop()
}

type realClock struct{}
type realTicker struct{ *time.Ticker }

var _ Clock = realClock{}
var _ Ticker = realTicker{}

func (realClock) Now() time.Time                   { return time.Now() }
func (realClock) NewTicker(d time.Duration) Ticker { return realTicker{time.NewTicker(d)} }
func (t realTicker) C() <-chan time.Time           { return t.Ticker.C }

type config struct {
	workers, batchSize, retries int
	ttl, poll, base, cap        time.Duration
	clock                       Clock
	logger                      *slog.Logger
	middleware                  []Middleware
}

// Option 在 [New] 构建引擎时设置参数。
type Option func(*config)

// WithWorkers 设置并发执行上限，须为正数，默认 4。普通页和单条重试共享这组 Worker。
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
