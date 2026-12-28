package shardflow

import "time"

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
