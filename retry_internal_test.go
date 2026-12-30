package shardflow

import (
	"errors"
	"math"
	"testing"
	"time"
)

func TestRetryAtUnixNanoLimit(t *testing.T) {
	e := Engine{cfg: config{retries: 1, base: time.Nanosecond, cap: time.Nanosecond, ttl: 3 * time.Nanosecond}}
	limit := time.Unix(0, math.MaxInt64).Add(-e.cfg.ttl)
	err := errors.New("offline")
	if status, due := e.retryAt(limit.Add(-time.Nanosecond), 0, err); status != Pending || !due.Equal(limit) {
		t.Fatal(status, due)
	}
	if status, due := e.retryAt(limit, 0, err); status != Failed || !due.Equal(limit) {
		t.Fatal(status, due)
	}
}

func TestBackoffBounds(t *testing.T) {
	for _, tc := range []struct {
		base, cap time.Duration
		attempt   int
		upper     time.Duration
	}{
		{1, 1, 0, 1}, {100, 500, 0, 100}, {100, 500, 1, 200}, {100, 500, 2, 400}, {100, 500, 3, 500},
		{1, math.MaxInt64, 1000, math.MaxInt64},
	} {
		e := Engine{cfg: config{base: tc.base, cap: tc.cap}}
		for range 64 {
			if d := e.backoff(tc.attempt); d < tc.upper-tc.upper/2 || d > tc.upper {
				t.Fatalf("%+v got %v", tc, d)
			}
		}
	}
}
