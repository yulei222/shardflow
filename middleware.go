package shardflow

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// Middleware 包装批次处理器。引擎构建时组装一次，所有 Worker 并发共享返回的处理器。
type Middleware func(BatchHandler) BatchHandler

// RateLimitMiddleware 为同一引擎的 Worker 共用一个令牌桶，每批消耗一个令牌。
// perSecond 是每秒补充量，burst 是突发容量。等待支持上下文取消，参数无效时返回 nil。
func RateLimitMiddleware(perSecond float64, burst int) Middleware {
	if perSecond <= 0 || math.IsNaN(perSecond) || math.IsInf(perSecond, 0) || burst <= 0 {
		return nil
	}
	return func(next BatchHandler) BatchHandler {
		limiter := rate.NewLimiter(rate.Limit(perSecond), burst)
		return BatchHandlerFunc(func(ctx context.Context, b Batch) (BatchResult, error) {
			if err := limiter.Wait(ctx); err != nil {
				return BatchResult{}, fmt.Errorf("rate limit: %w", err)
			}
			return next.HandleBatch(ctx, b)
		})
	}
}

type circuitState uint8

const (
	closed circuitState = iota
	open
	halfOpen
)

type breaker struct {
	mu                  sync.Mutex
	state               circuitState
	failures, threshold int
	cooldown            time.Duration
	until               time.Time
	generation          uint64
	clock               Clock
	next                BatchHandler
}

var _ BatchHandler = (*breaker)(nil)

// CircuitBreakerMiddleware 在连续 threshold 次整批错误后熔断，部分失败按整批成功计。
// 冷却 cooldown 后只允许一个请求探测，成功恢复，失败重新计时。可选传一个时钟，参数无效时返回 nil。
func CircuitBreakerMiddleware(threshold int, cooldown time.Duration, clocks ...Clock) Middleware {
	var clock Clock = realClock{}
	if len(clocks) == 1 {
		clock = clocks[0]
	}
	if len(clocks) > 1 || isNil(clock) || threshold <= 0 || cooldown <= 0 {
		return nil
	}
	return func(next BatchHandler) BatchHandler {
		return &breaker{threshold: threshold, cooldown: cooldown, clock: clock, next: next}
	}
}

func (b *breaker) enter(now time.Time) (uint64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case open:
		if now.Before(b.until) {
			return 0, false
		}
		b.state = halfOpen
	case halfOpen:
		return 0, false
	}
	return b.generation, true
}

func (b *breaker) finish(gen uint64, success bool, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	// 熔断时递增代号。忽略上一轮尚未结束的请求，防止迟到的成功响应提前关闭熔断器。
	if b.generation != gen {
		return
	}
	if success {
		b.state, b.failures = closed, 0
		return
	}
	b.failures++
	if b.state == halfOpen || b.failures >= b.threshold {
		b.state = open
		b.until = now.Add(b.cooldown)
		b.generation++
	}
}

func (b *breaker) HandleBatch(ctx context.Context, batch Batch) (BatchResult, error) {
	gen, ok := b.enter(b.clock.Now())
	if !ok {
		return BatchResult{}, ErrCircuitOpen
	}
	// 业务处理在锁外运行。若下游 panic，先将本次探测记为失败，再由引擎捕获异常。
	success := false
	defer func() { b.finish(gen, success, b.clock.Now()) }()
	result, err := b.next.HandleBatch(ctx, batch)
	success = err == nil
	return result, err
}
