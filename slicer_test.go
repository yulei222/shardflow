package shardflow

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"
)

func TestSlicers(t *testing.T) {
	ctx := t.Context()
	ids, err := (IDRangeSlicer{Start: math.MaxInt64 - 3, End: math.MaxInt64, Step: 2}).Split(ctx)
	if err != nil || len(ids) != 2 || ids[1].End != math.MaxInt64 || ids[0].End != ids[1].Start {
		t.Fatal(ids, err)
	}
	zone, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	day := time.Date(2025, 3, 9, 0, 0, 0, 0, zone)
	dates := DateRangeSlicer{Start: day, End: day.Add(24 * time.Hour), Step: 24 * time.Hour}
	days, err := dates.Split(ctx)
	if err != nil || len(days) != 2 || days[0].End-days[0].Start != int64(23*time.Hour) {
		t.Fatal(days, err)
	}
	dates.Step = time.Hour
	if hours, err := dates.Split(ctx); err != nil || len(hours) != 24 {
		t.Fatal(hours, err)
	}
}

func TestDateBoundaries(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	day := time.Date(2025, 11, 2, 0, 0, 0, 0, loc)
	s := DateRangeSlicer{Start: day, End: day.AddDate(0, 0, 1), Step: 24 * time.Hour}
	out, err := s.Split(t.Context())
	if err != nil || len(out) != 1 || out[0].End-out[0].Start != int64(25*time.Hour) {
		t.Fatal(out, err)
	}
	for _, bad := range []DateRangeSlicer{{day, day, time.Hour}, {day, s.End, 0}, {day, s.End, 2 * time.Hour}, {day, time.Date(2500, 1, 1, 0, 0, 0, 0, loc), time.Hour}} {
		if _, err := bad.Split(t.Context()); !errors.Is(err, ErrInvalid) {
			t.Fatal(bad, err)
		}
	}
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	for _, split := range []Slicer{s, IDRangeSlicer{End: 1, Step: 1}} {
		if _, err := split.Split(stopped); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
}

// 限制生成的分片数量，同时保留 Start 与 Step 相加可能出现的 int64 溢出边界。
func FuzzIDRange(f *testing.F) {
	f.Add(int64(math.MaxInt64-4), uint8(4), int64(math.MaxInt64))
	f.Add(int64(math.MinInt64), uint8(10), int64(3))
	f.Add(int64(0), uint8(1), int64(0))
	f.Fuzz(func(t *testing.T, start int64, span uint8, step int64) {
		end := start + int64(span)
		out, err := (IDRangeSlicer{Start: start, End: end, Step: step}).Split(t.Context())
		if step <= 0 || end <= start {
			if !errors.Is(err, ErrInvalid) {
				t.Fatal(err)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		cursor := start
		for _, part := range out {
			if part.Start != cursor || part.End <= cursor || part.End > end || part.End-cursor != min(step, end-cursor) {
				t.Fatal(part)
			}
			cursor = part.End
		}
		if cursor != end {
			t.Fatal(cursor, end)
		}
	})
}
