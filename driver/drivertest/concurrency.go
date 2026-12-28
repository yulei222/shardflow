package drivertest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
)

// Contend 让多个协程竞争唯一可领取的分片，验证只有一个执行者成功。传入的仓库需共享同一份数据。
func Contend(t *testing.T, now time.Time, repositories ...sf.TaskRepository) {
	t.Helper()
	if len(repositories) == 0 {
		t.Fatal("Contend requires at least one repository")
	}
	var wins atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := repositories[i%len(repositories)].Claim(ctx, now, time.Minute)
			if err == nil {
				wins.Add(1)
			} else if !errors.Is(err, sf.ErrNoAvailableSlice) {
				t.Errorf("claim: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("got %d owners", wins.Load())
	}
}
