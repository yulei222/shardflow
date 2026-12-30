package shardflow_test

import (
	"sync"
	"time"

	sf "github.com/yulei222/shardflow"
)

type fakeClock struct {
	mu          sync.Mutex
	now         time.Time
	tickers     map[*fakeTicker]time.Time
	tickOnStart bool // 需要同步到首次续租时，注册定时器就发送一次唤醒。
}
type fakeTicker struct {
	clock    *fakeClock
	interval time.Duration
	ch       chan time.Time
}

var _ sf.Clock = (*fakeClock)(nil)
var _ sf.Ticker = (*fakeTicker)(nil)

func clock() *fakeClock {
	return &fakeClock{now: time.Unix(1700000000, 0), tickers: make(map[*fakeTicker]time.Time)}
}
func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *fakeClock) NewTicker(d time.Duration) sf.Ticker {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTicker{c, d, make(chan time.Time, 1)}
	c.tickers[t] = c.now.Add(d)
	if c.tickOnStart {
		t.ch <- c.now
	}
	return t
}
func (t *fakeTicker) C() <-chan time.Time { return t.ch }
func (t *fakeTicker) Stop()               { t.clock.mu.Lock(); delete(t.clock.tickers, t); t.clock.mu.Unlock() }
func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	for t, at := range c.tickers {
		if c.now.Before(at) {
			continue
		}
		c.tickers[t] = c.now.Add(t.interval)
		select {
		case t.ch <- c.now:
		default:
		}
	}
}
