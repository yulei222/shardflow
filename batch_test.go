package shardflow

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestBatchValidation(t *testing.T) {
	item := ItemFailure{ID: "a", Err: errors.New("retry")}
	for _, tc := range []struct {
		name, id string
		r        BatchResult
	}{
		{"negative", "", BatchResult{Count: -1}},
		{"limit", "", BatchResult{Count: 3}},
		{"same cursor", "", BatchResult{Count: 1, Next: "p"}},
		{"excess failures", "", BatchResult{Failures: []ItemFailure{item}}},
		{"missing ID", "", BatchResult{Count: 1, Failures: []ItemFailure{{Err: item.Err}}}},
		{"nil error", "", BatchResult{Count: 1, Failures: []ItemFailure{{ID: "a"}}}},
		{"duplicate", "", BatchResult{Count: 2, Failures: []ItemFailure{item, item}}},
		{"wrong retry", "b", BatchResult{Count: 1, Failures: []ItemFailure{item}}},
		{"empty retry", "a", BatchResult{}},
		{"paged retry", "a", BatchResult{Count: 1, Next: "q"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := Engine{cfg: config{clock: realClock{}, base: time.Second, cap: time.Minute}, handler: BatchHandlerFunc(func(context.Context, Batch) (BatchResult, error) { return tc.r, nil })}
			got, err := e.invoke(t.Context(), Batch{ItemID: tc.id, Limit: 2, Cursor: "p"})
			if !errors.Is(err, ErrInvalid) || !IsFatal(err) || got.Processed != 0 || len(got.Items) != 0 {
				t.Fatalf("checkpoint %+v, err %v", got, err)
			}
		})
	}
}
