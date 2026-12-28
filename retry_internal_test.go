package shardflow

import (
	"math"
	"testing"
	"time"
)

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
