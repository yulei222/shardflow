package shardflow

import (
	"errors"
	"fmt"
	"testing"
)

func TestErrorClassification(t *testing.T) {
	cause := errors.New("down")
	err := fmt.Errorf("handler: %w", Fatal(Retryable(cause)))
	if !IsFatal(err) || !errors.Is(err, cause) || IsFatal(Retryable(err)) || IsFatal(cause) || Fatal(nil) != nil || Retryable(nil) != nil {
		t.Fatal(err)
	}
}
