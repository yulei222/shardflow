package shardflow

import (
	"context"
	"fmt"
	"time"
)

// SliceSpec 描述左闭右开区间 [Start, End)。时间边界使用 Unix 纳秒。
type SliceSpec struct {
	Start, End int64
}

// Slicer 在任务发布前一次生成全部分片。调用方应控制分片总数。
type Slicer interface {
	// Split 返回非空的左闭右开区间列表。实现应保证目标范围无遗漏、无重叠。
	Split(ctx context.Context) ([]SliceSpec, error)
}

// IDRangeSlicer 将 [Start, End) 按正数步长 Step 切分为连续 ID 区间。
type IDRangeSlicer struct {
	Start, End, Step int64
}

var _ Slicer = IDRangeSlicer{}

// Split 按 Step 推进，最后一个区间截断至 End，支持上界接近 int64 最大值的范围。
func (s IDRangeSlicer) Split(ctx context.Context) ([]SliceSpec, error) {
	if s.Start >= s.End || s.Step <= 0 {
		return nil, invalid("ID range")
	}
	var out []SliceSpec
	for start := s.Start; start < s.End; {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("split IDs: %w", err)
		}
		end := start + s.Step
		// 正步长相加后若回绕，说明数学上的终点已超过所有可表示的 ID。
		if end <= start || end > s.End {
			end = s.End
		}
		out = append(out, SliceSpec{start, end})
		start = end
	}
	return out, nil
}

// DateRangeSlicer 支持按小时或日历日分片。Step 为 time.Hour 时按实际时长推进，
// 为 24*time.Hour 时按 Start 所在时区逐日推进，跨夏令时的一天可能有 23 或 25 小时。
type DateRangeSlicer struct {
	Start, End time.Time
	Step       time.Duration
}

var _ Slicer = DateRangeSlicer{}

// Split 将时间窗口转换为 Unix 纳秒区间，最后一个窗口截断至 End。
func (s DateRangeSlicer) Split(ctx context.Context) ([]SliceSpec, error) {
	if !s.Start.Before(s.End) || (s.Step != time.Hour && s.Step != 24*time.Hour) ||
		!ValidUnixNano(s.Start) || !ValidUnixNano(s.End) {
		return nil, invalid("date range")
	}
	var out []SliceSpec
	for start := s.Start; start.Before(s.End); {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("split dates: %w", err)
		}
		end := start.Add(s.Step)
		if s.Step == 24*time.Hour {
			end = start.AddDate(0, 0, 1)
		}
		if !end.After(start) {
			return nil, invalid("date step")
		}
		if end.After(s.End) {
			end = s.End
		}
		out = append(out, SliceSpec{start.UnixNano(), end.UnixNano()})
		start = end
	}
	return out, nil
}
