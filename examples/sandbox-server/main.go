// Command sandbox-server 在本机启动使用内存仓库的订单同步沙盒，退出后模拟状态随之清空。
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/dashboard"
	"github.com/yulei222/shardflow/driver/memory"
	"golang.org/x/time/rate"
)

type sandbox struct {
	engine      *sf.Engine
	switches    atomic.Pointer[dashboard.Faults]
	submissions *rate.Limiter
}

var _ dashboard.Sandbox = (*sandbox)(nil)
var _ sf.BatchHandler = (*sandbox)(nil)

// MaxItems 限制单个模拟任务的订单数。
func (*sandbox) MaxItems() int64 { return 100000 }

// Faults 读取当前生效的一组故障开关。
func (s *sandbox) Faults() dashboard.Faults { return *s.switches.Load() }

// SetFaults 一次替换全部开关，使并发批次读到完整配置。
func (s *sandbox) SetFaults(f dashboard.Faults) { s.switches.Store(&f) }

// Submit 在通过数量和频率校验后，每 1000 条订单生成一个分片。
func (s *sandbox) Submit(ctx context.Context, count int64) (int64, error) {
	if count < 1 || count > s.MaxItems() {
		return 0, sf.ErrInvalid
	}
	if !s.submissions.Allow() {
		return 0, dashboard.ErrRateLimited
	}
	return s.engine.SubmitJob(ctx, fmt.Sprintf("订单同步 · %d 条", count), sf.IDRangeSlicer{Start: 1, End: count + 1, Step: 1000})
}

// HandleBatch 模拟下游处理。在部分失败模式下，ID 为 100 的倍数的订单首次失败，单条重试成功。
func (s *sandbox) HandleBatch(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
	faults := s.Faults()
	delay := 80 * time.Millisecond
	if faults.Slow {
		delay = 1800 * time.Millisecond
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return sf.BatchResult{}, fmt.Errorf("downstream: %w", ctx.Err())
	case <-timer.C:
	}
	if faults.Outage {
		return sf.BatchResult{}, sf.Retryable(errors.New("下游服务不可用"))
	}
	if b.ItemID != "" {
		return sf.BatchResult{Count: 1}, nil
	}
	start := b.Spec.Start
	if b.Cursor != "" {
		n, err := strconv.ParseInt(b.Cursor, 10, 64)
		if err != nil {
			return sf.BatchResult{}, sf.Fatal(fmt.Errorf("cursor: %w", err))
		}
		start = n
	}
	end := min(start+int64(b.Limit), b.Spec.End)
	result := sf.BatchResult{Count: int(end - start)}
	if end < b.Spec.End {
		result.Next = strconv.FormatInt(end, 10)
	}
	if faults.Partial {
		for id := start; id < end; id++ {
			if id%100 == 0 {
				result.Failures = append(result.Failures, sf.ItemFailure{ID: strconv.FormatInt(id, 10), Err: sf.Retryable(errors.New("单条写入超时"))})
			}
		}
	}
	return result, nil
}

func run(ctx context.Context) error {
	demo := &sandbox{submissions: rate.NewLimiter(1, 3)}
	demo.SetFaults(dashboard.Faults{})
	engine, err := sf.New(memory.New(), demo, sf.WithWorkers(6), sf.WithBatchSize(100), sf.WithLeaseTTL(3*time.Second),
		sf.WithRetry(8, 500*time.Millisecond, 8*time.Second), sf.WithMiddleware(
			sf.RateLimitMiddleware(40, 6), sf.CircuitBreakerMiddleware(4, 3*time.Second)))
	if err != nil {
		return fmt.Errorf("engine: %w", err)
	}
	demo.engine = engine
	// 信号只取消 HTTP 请求，给已领取的批次留出独立的排空时间。
	if err := engine.Start(context.WithoutCancel(ctx)); err != nil {
		return fmt.Errorf("start: %w", err)
	}
	// HTTP 服务启动失败或排空超时时，仍须等待引擎退出。
	defer func() { _ = engine.Stop(context.WithoutCancel(ctx)) }()
	server := &http.Server{Addr: "127.0.0.1:8080", Handler: dashboard.NewSandboxHandler(engine, demo),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, IdleTimeout: time.Minute}
	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	server.BaseContext = func(net.Listener) context.Context { return ctx }
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	slog.Info("sandbox ready", "url", "http://"+server.Addr)
	select {
	case err := <-done:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		shutdownErr := errors.Join(server.Shutdown(stop), engine.Shutdown(stop))
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			return errors.Join(fmt.Errorf("serve: %w", err), shutdownErr)
		}
		if shutdownErr != nil {
			return fmt.Errorf("shutdown: %w", shutdownErr)
		}
		return nil
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx)
	stop()
	if err != nil {
		slog.Error("sandbox", "error_code", sf.ErrorCode(err))
		os.Exit(1)
	}
}
