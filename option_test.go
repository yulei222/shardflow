package shardflow_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/memory"
)

func TestOptionBoundaries(t *testing.T) {
	handle := sf.BatchHandlerFunc(func(context.Context, sf.Batch) (sf.BatchResult, error) { return sf.BatchResult{}, nil })
	for _, opt := range []sf.Option{
		nil, sf.WithWorkers(0), sf.WithBatchSize(-1), sf.WithPollInterval(0), sf.WithLeaseTTL(2), sf.WithLeaseTTL(math.MaxInt64),
		sf.WithRetry(-1, 1, 2), sf.WithRetry(1, 0, 2), sf.WithRetry(1, 3, 2), sf.WithClock(nil), sf.WithLogger(nil),
		sf.WithMiddleware(nil), sf.WithMiddleware(sf.RateLimitMiddleware(math.NaN(), 1)),
		sf.WithMiddleware(sf.RateLimitMiddleware(1, 0)), sf.WithMiddleware(sf.CircuitBreakerMiddleware(0, time.Second)),
		sf.WithMiddleware(func(sf.BatchHandler) sf.BatchHandler { return nil }),
	} {
		if _, err := sf.New(memory.New(), handle, opt); !errors.Is(err, sf.ErrInvalid) {
			t.Fatal(err)
		}
	}
}
