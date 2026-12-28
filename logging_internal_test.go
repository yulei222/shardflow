package shardflow

import (
	"context"
	"log/slog"
	"testing"
	"time"
)

type gatedLevel struct {
	slog.Handler
	entered chan struct{}
}

var _ slog.Handler = gatedLevel{}

func (g gatedLevel) Enabled(ctx context.Context, _ slog.Level) bool {
	close(g.entered)
	<-ctx.Done()
	return false
}

func TestLogQueueLifecycle(t *testing.T) {
	e := &Engine{cfg: config{logger: slog.New(slog.DiscardHandler), clock: realClock{}}}
	finish := e.startLogs()
	if e.logs != nil {
		t.Fatal("silent engines must not allocate a queue")
	}
	e.logReclaimed(1)
	finish()
	gate := gatedLevel{slog.DiscardHandler, make(chan struct{})}
	e.cfg.logger = slog.New(gate)
	e.logs = make(chan logEvent, logCapacity)
	finish = e.startLogs()
	sent := make(chan struct{})
	go func() {
		e.logReclaimed(1)
		close(sent)
	}()
	select {
	case <-sent:
	case <-time.After(time.Second):
		t.Fatal("Enabled blocked producer")
	}
	select {
	case <-gate.entered:
	case <-time.After(time.Second):
		t.Fatal("writer did not run")
	}
	finish()
	if e.logs != nil || e.droppedLogs.Load() != 0 || e.logErrors.Load() != 0 {
		t.Fatal("stopped engine retained queue or counted a filtered event")
	}
}
