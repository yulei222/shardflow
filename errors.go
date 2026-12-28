package shardflow

import (
	"errors"
	"fmt"
)

var (
	// ErrNoAvailableSlice 表示当前无可领取的工作，稍后仍可能有重试到期。
	ErrNoAvailableSlice = errors.New("shardflow: no available slice")
	// ErrLeaseLost 表示执行者已失去该版本的租约，不能继续提交进度。
	ErrLeaseLost = errors.New("shardflow: lease lost")
	// ErrJobNotFound 表示任务不存在或已被清理。
	ErrJobNotFound = errors.New("shardflow: job not found")
	// ErrInvalid 表示传入参数或回调结果不符合约定。
	ErrInvalid = errors.New("shardflow: invalid argument")
	// ErrStarted 表示该引擎已经启动过。
	ErrStarted = errors.New("shardflow: engine already started")
	// ErrCircuitOpen 表示熔断器拦截了本次调用，重试仍会消耗预算。
	ErrCircuitOpen = errors.New("shardflow: circuit open")
	// ErrCallbackPanic 表示引擎捕获了分片或批处理回调中的 panic。
	ErrCallbackPanic = errors.New("shardflow: callback panic")
)

// 保留 errors.Is 和 errors.As 的判断能力，同时避免格式化业务错误原文。
type privateCause struct{ cause error }

func (e privateCause) Error() string { return ErrorCode(e.cause) }
func (e privateCause) Unwrap() error { return e.cause }

type classified struct {
	cause error
	fatal bool
}

func (e *classified) Error() string { return e.cause.Error() }
func (e *classified) Unwrap() error { return e.cause }

var _ error = (*classified)(nil)

// Fatal 将错误标记为永久失败，跳过后续重试。传入 nil 时返回 nil。
func Fatal(err error) error {
	if err == nil {
		return nil
	}
	return &classified{err, true}
}

// Retryable 将错误标记为可重试，实际调度仍受重试预算限制。传入 nil 时返回 nil。
func Retryable(err error) error {
	if err == nil {
		return nil
	}
	return &classified{err, false}
}

// IsFatal 按错误链中最外层的分类判断是否永久失败。未分类的错误默认允许重试。
func IsFatal(err error) bool {
	var c *classified
	return errors.As(err, &c) && c.fatal
}

func invalid(field string) error { return fmt.Errorf("%s: %w", field, ErrInvalid) }
