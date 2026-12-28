package shardflow_test

import (
	"errors"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
)

func TestCheckpointValidation(t *testing.T) {
	now := time.Unix(0, 0)
	item := sf.FailedItem{ID: "x", Status: sf.Pending, ReadyAt: now}
	for _, tc := range []struct {
		name   string
		change sf.Checkpoint
		valid  bool
	}{
		{"next page", sf.Checkpoint{Status: sf.Pending, ReadyAt: now}, true},
		{"terminal item", sf.Checkpoint{Status: sf.Succeeded, Items: []sf.FailedItem{{ID: "x", Status: sf.Failed}}}, true},
		{"missing due time", sf.Checkpoint{Status: sf.Pending}, false},
		{"invalid item time", sf.Checkpoint{Status: sf.Succeeded, Items: []sf.FailedItem{{ID: "x", Status: sf.Pending}}}, false},
		{"duplicate", sf.Checkpoint{Status: sf.Succeeded, Items: []sf.FailedItem{item, item}}, false},
		{"still running", sf.Checkpoint{Status: sf.Running}, false},
		{"negative progress", sf.Checkpoint{Status: sf.Failed, Processed: -1}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.change.Validate()
			if tc.valid && err != nil || !tc.valid && !errors.Is(err, sf.ErrInvalid) {
				t.Fatalf("unexpected result: %v", err)
			}
		})
	}
}
