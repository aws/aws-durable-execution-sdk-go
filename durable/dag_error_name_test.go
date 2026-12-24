package durable_test

import (
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-durable-execution-sdk-go/durable"
	"github.com/aws/aws-durable-execution-sdk-go/durable/durabletest"
)

// DagCycleError is a handler's own error type. Its name equals the wire name
// of durable.DagCycleError.
type DagCycleError struct{}

func (*DagCycleError) Error() string { return "handler cycle" }

// TestNativeStepKeepsHandlerErrorNamedLikeDagError checks that a native
// step that fails with a handler type named DagCycleError does not report
// durable.DagCycleError, on the first run and on replay. Only the DAG
// operation rebuilds a DAG error, and only from its own record.
func TestNativeStepKeepsHandlerErrorNamedLikeDagError(t *testing.T) {
	var stepErrs []error
	handler := func(ctx durable.Context, _ any) (string, error) {
		_, err := durable.Step(ctx, "s", func(durable.StepContext) (int, error) {
			return 0, &DagCycleError{}
		}, durable.WithRetry(durable.NoRetry()))
		stepErrs = append(stepErrs, err)
		if err := durable.Wait(ctx, "w", time.Second); err != nil {
			return "", err
		}
		return "done", nil
	}
	if _, err := durabletest.NewLocalRunner(handler).RunUntilComplete(nil); err != nil {
		t.Fatal(err)
	}
	if len(stepErrs) < 2 {
		t.Fatalf("step ran in %d invocations, want a first run and a replay", len(stepErrs))
	}
	for i, err := range stepErrs {
		var stepErr *durable.StepError
		if !errors.As(err, &stepErr) {
			t.Fatalf("invocation %d: error = %T (%v), want *durable.StepError", i, err, err)
		}
		if stepErr.ErrorType != "DagCycleError" {
			t.Fatalf("invocation %d: ErrorType = %q, want DagCycleError", i, stepErr.ErrorType)
		}
		var dagErr *durable.DagCycleError
		if errors.As(err, &dagErr) {
			t.Fatalf("invocation %d: errors.As(*durable.DagCycleError) = true for a handler error", i)
		}
	}
}
