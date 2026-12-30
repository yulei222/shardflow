package shardflow

import (
	"errors"
	"fmt"
	"slices"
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
	// ErrProgressOverflow 表示本次增量会使任务成功总数超出 int64。驱动拒绝整个检查点并保留原租约。
	// 使用 errors.Is 也可匹配 [ErrInvalid]。
	ErrProgressOverflow = fmt.Errorf("shardflow: progress overflow: %w", ErrInvalid)
	// ErrStarted 表示该引擎已经启动过。
	ErrStarted = errors.New("shardflow: engine already started")
	// ErrCircuitOpen 表示熔断器拦截了本次调用，重试仍会消耗预算。
	ErrCircuitOpen = errors.New("shardflow: circuit open")
	// ErrCallbackPanic 表示引擎捕获了分片或批处理回调中的 panic。
	ErrCallbackPanic = errors.New("shardflow: callback panic")
)

// 只有单一错误链才允许省略告警或补写终态。组合错误可能还包含回滚失败等独立故障。
func soleCause(err, target error) bool {
	type multiError interface{ Unwrap() []error }
	return errors.Is(err, target) && !errors.As(err, new(multiError))
}

// 分类前检查空接收者。所有分支共享遍历上限，防止循环解包或过深递归拖住 Worker。
func invalidCause(err error) bool {
	remaining := 1024
	var bad func(error) bool
	bad = func(err error) bool {
		remaining--
		if remaining < 0 || isNil(err) {
			return true
		}
		if group, ok := err.(interface{ Unwrap() []error }); ok {
			return slices.ContainsFunc(group.Unwrap(), bad)
		}
		child := errors.Unwrap(err)
		return child != nil && bad(child)
	}
	return bad(err)
}

// 对外返回的错误保留原始链，Worker 内部只保留诊断码，不再调用业务错误的方法。
type diagnostic struct {
	code  string
	cause error
}

var _ error = diagnostic{}

func (d diagnostic) Error() string { return d.code }
func (d diagnostic) Unwrap() error { return d.cause }

func redact(cause error) (err error) {
	defer recoverCallback(&err)
	return diagnostic{code: ErrorCode(cause), cause: cause}
}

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
