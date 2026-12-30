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

type cycleError struct{}

var _ error = cycleError{}

func (cycleError) Error() string { return "cycle" }
func (cycleError) Unwrap() error { return cycleError{} }

func TestCallbackErrorTraversal(t *testing.T) {
	err := errors.New("end")
	for range 1023 {
		err = fmt.Errorf("%w", err)
	}
	if invalidCause(err) {
		t.Fatal("rejected a finite chain at the limit")
	}
	branches := make([]error, 1024)
	for i := range branches {
		branches[i] = errors.New("item")
	}
	if invalidCause(errors.Join(branches[:1023]...)) || !invalidCause(errors.Join(branches...)) {
		t.Fatal("joined errors must share one traversal limit including the root")
	}
	for _, invalid := range []error{cycleError{}, errors.Join(errors.New("other"), cycleError{}), errors.Join(err)} {
		if !invalidCause(invalid) {
			t.Fatal("unbounded traversal")
		}
	}
}

func TestProgressOverflowCause(t *testing.T) {
	overflow := fmt.Errorf("commit: %w", ErrProgressOverflow)
	if !soleCause(overflow, ErrProgressOverflow) || !errors.Is(overflow, ErrInvalid) {
		t.Fatal(overflow)
	}
	for _, err := range []error{ErrInvalid, ErrLeaseLost, fmt.Errorf("commit: %w", errors.Join(overflow, errors.New("rollback")))} {
		if soleCause(err, ErrProgressOverflow) {
			t.Fatalf("unexpected terminal write for %v", err)
		}
	}
}
