package integration_test

import (
	"context"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/memory"
	"github.com/yulei222/shardflow/driver/sqlite"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type repository interface {
	sf.TaskRepository
	sf.HistoryPruner
}

func open(t *testing.T, path string) *sqlite.TaskRepository {
	t.Helper()
	r, err := sqlite.Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	return r
}

func drivers(t *testing.T, run func(*testing.T, repository)) {
	t.Run("memory", func(t *testing.T) { run(t, memory.New()) })
	t.Run("sqlite", func(t *testing.T) { run(t, open(t, ":memory:")) })
}

func startEngine(t *testing.T, ctx context.Context, e *sf.Engine) {
	t.Helper()
	if err := e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Stop(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
}

func waitJob(t *testing.T, ctx context.Context, e *sf.Engine, id int64) sf.Job {
	t.Helper()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		j, err := e.Job(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if j.Done() {
			return j
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-tick.C:
		}
	}
}
