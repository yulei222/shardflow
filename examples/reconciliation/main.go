// Command reconciliation 按日切分两份模拟账单，逐页核对金额并单独重试差异记录。
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/memory"
)

// 每天首次读取行号 73 时模拟金额不符。重试时按日期和行号定位，只核对这一条记录。
func compare(ctx context.Context, b sf.Batch) (sf.BatchResult, error) {
	day := time.Unix(0, b.Spec.Start).UTC().Format(time.DateOnly)
	const rows = 250
	start, end := 0, rows
	if b.ItemID != "" {
		if b.ItemID != day+"/73" {
			return sf.BatchResult{}, sf.Fatal(sf.ErrInvalid)
		}
		start, end = 73, 74
	} else if b.Cursor != "" {
		n, err := strconv.Atoi(b.Cursor)
		if err != nil {
			return sf.BatchResult{}, sf.Fatal(fmt.Errorf("parse ledger cursor: %w", err))
		}
		start = n
	}
	end = min(end, start+b.Limit)
	var result sf.BatchResult
	for i := start; i < end; i++ {
		if err := ctx.Err(); err != nil {
			return sf.BatchResult{}, fmt.Errorf("compare ledger: %w", err)
		}
		source := 1000 + i
		target := 1000 + i
		if i == 73 && b.Attempt == 0 {
			target = 0
		}
		result.Count++
		if source != target {
			result.Failures = append(result.Failures, sf.ItemFailure{ID: fmt.Sprintf("%s/%d", day, i),
				Err: sf.Retryable(fmt.Errorf("expected %d cents, found %d", source, target))})
		}
	}
	if b.ItemID == "" && end < rows {
		result.Next = strconv.Itoa(end)
	}
	return result, nil
}

func run(ctx context.Context) error {
	e, err := sf.New(memory.New(), sf.BatchHandlerFunc(compare), sf.WithBatchSize(64),
		sf.WithRetry(3, 100*time.Millisecond, time.Second))
	if err != nil {
		return fmt.Errorf("build engine: %w", err)
	}
	if err := e.Start(ctx); err != nil {
		return fmt.Errorf("start engine: %w", err)
	}
	defer func() { _ = e.Stop(context.WithoutCancel(ctx)) }()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	id, err := e.SubmitJob(ctx, "ledger", sf.DateRangeSlicer{Start: start, End: start.AddDate(0, 0, 7), Step: 24 * time.Hour})
	if err != nil {
		return fmt.Errorf("submit ledger: %w", err)
	}
	poll := time.NewTicker(50 * time.Millisecond)
	defer poll.Stop()
	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("reconciliation: %w", ctx.Err())
		case <-poll.C:
			job, err := e.Job(ctx, id)
			if err != nil {
				return fmt.Errorf("progress: %w", err)
			}
			if job.Done() {
				if job.Failed+job.RetryFailed > 0 {
					return fmt.Errorf("ledger incomplete: %s", job.LastError)
				}
				slog.Info("reconciled", "days", job.Succeeded, "rows", job.Processed, "recovered", job.RetrySucceeded)
				return nil
			}
		}
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	err := run(ctx)
	cancel()
	if err != nil {
		slog.Error("reconciliation", "error_code", sf.ErrorCode(err))
		os.Exit(1)
	}
}
