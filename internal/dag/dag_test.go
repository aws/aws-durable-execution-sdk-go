package dag

import (
	"errors"
	"os/exec"
	"strings"
	"testing"

	"github.com/aws/aws-durable-execution-sdk-go/durable"
	"github.com/aws/aws-durable-execution-sdk-go/durable/durabletest"
	"github.com/aws/aws-durable-execution-sdk-go/internal/dagcore"
)

func TestStepRegistersTypedTasks(t *testing.T) {
	handler := func(ctx durable.Context, _ struct{}) (string, error) {
		var builder *durable.DagBuilder
		_, err := Dag(ctx, "typed", func(d *durable.DagBuilder) error {
			builder = d
			fetch := Step(d, "fetch", nil,
				func(durable.Deps, durable.StepContext) (int, error) {
					return 21, nil
				},
				durable.WithRetry(durable.NoRetry()),
			)
			doubled := Step(d, "doubled", []durable.AnyHandle{fetch},
				func(deps durable.Deps, _ durable.StepContext) (int, error) {
					value, err := durable.Get(deps, fetch)
					return value * 2, err
				},
				durable.WithRunIf(func(durable.Deps) bool { return true }),
			)
			doubled.After(fetch)
			doubled.TriggerRule(durable.AllSuccess)
			return nil
		})
		if err == nil {
			t.Fatal("Dag() error = nil, want the not-implemented failure")
		}
		if info := dagcore.RegistrationError(builder); info != nil {
			t.Fatalf("registration error = %+v, want nil for an acyclic graph", info)
		}
		if got := dagcore.TaskID(builder, "fetch"); got != "1-DAG_NODE_T_fetch" {
			t.Errorf("fetch task ID = %q, want 1-DAG_NODE_T_fetch", got)
		}
		if got := dagcore.TaskID(builder, "doubled"); got != "1-DAG_NODE_T_doubled" {
			t.Errorf("doubled task ID = %q, want 1-DAG_NODE_T_doubled", got)
		}
		if dagcore.TaskRunIf(builder, "doubled") == nil {
			t.Error("runIf was not stored")
		}
		native, ok := dagcore.TaskNative(builder, "fetch").([]durable.StepOption)
		if !ok || len(native) != 1 {
			t.Errorf("native step options = %#v, want one WithRetry option", native)
		}
		return "done", nil
	}
	result, err := durabletest.NewLocalRunner(handler).Run(struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != durabletest.Succeeded {
		t.Fatalf("status = %s, error = %+v; want SUCCEEDED", result.Status, result.Error)
	}
	for _, op := range result.Operations {
		if op.Name == "fetch" || op.Name == "doubled" {
			t.Errorf("task operation %q ran during registration", op.Name)
		}
	}
}

func TestLateStepFailsDagWithDagRegistrationClosed(t *testing.T) {
	var dagErr error
	handler := func(ctx durable.Context, _ struct{}) (string, error) {
		_, dagErr = Dag(ctx, "late", func(d *durable.DagBuilder) error {
			Step(d, "task", nil,
				func(durable.Deps, durable.StepContext) (int, error) { return 0, nil })
			dagcore.CloseAndValidate(d)
			Step(d, "late-task", nil,
				func(durable.Deps, durable.StepContext) (int, error) { return 0, nil })
			return nil
		})
		return "", dagErr
	}
	runResult, err := durabletest.NewLocalRunner(handler).Run(struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	if runResult.Status != durabletest.Failed {
		t.Fatalf("status = %s, error = %+v; want FAILED", runResult.Status, runResult.Error)
	}
	var closed *durable.DagRegistrationClosedError
	if !errors.As(dagErr, &closed) {
		t.Fatalf("Dag() error = %T (%v), want *DagRegistrationClosedError", dagErr, dagErr)
	}
	var opErr *durable.OperationError
	if !errors.As(dagErr, &opErr) {
		t.Fatalf("Dag() error = %T (%v), want *OperationError through errors.As", dagErr, dagErr)
	}
}

func TestLateHandleMethodFailsDagWithDagRegistrationClosed(t *testing.T) {
	var dagErr error
	handler := func(ctx durable.Context, _ struct{}) (string, error) {
		_, dagErr = Dag(ctx, "late-handle", func(d *durable.DagBuilder) error {
			handle := Step(d, "task", nil,
				func(durable.Deps, durable.StepContext) (int, error) { return 0, nil })
			dagcore.CloseAndValidate(d)
			handle.After()
			return nil
		})
		return "", dagErr
	}
	runResult, err := durabletest.NewLocalRunner(handler).Run(struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	if runResult.Status != durabletest.Failed {
		t.Fatalf("status = %s, error = %+v; want FAILED", runResult.Status, runResult.Error)
	}
	var closed *durable.DagRegistrationClosedError
	if !errors.As(dagErr, &closed) {
		t.Fatalf("Dag() error = %T (%v), want *DagRegistrationClosedError", dagErr, dagErr)
	}
}

// A stored builder used after Dag returned still panics with the typed
// error. The DAG has already reached its terminal state, so there is no DAG
// left to fail.
func TestStoredBuilderLateStepPanicsWithDagRegistrationClosed(t *testing.T) {
	var recovered any
	handler := func(ctx durable.Context, _ struct{}) (string, error) {
		var builder *durable.DagBuilder
		_, _ = Dag(ctx, "late", func(d *durable.DagBuilder) error {
			builder = d
			return nil
		})
		defer func() {
			recovered = recover()
		}()
		Step(builder, "late-task", nil,
			func(durable.Deps, durable.StepContext) (int, error) { return 0, nil })
		return "no panic", nil
	}
	runResult, err := durabletest.NewLocalRunner(handler).Run(struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	if runResult.Status != durabletest.Succeeded {
		t.Fatalf("status = %s, error = %+v; want SUCCEEDED", runResult.Status, runResult.Error)
	}
	err, ok := recovered.(error)
	if !ok {
		t.Fatalf("recovered panic = %#v, want an error", recovered)
	}
	var closed *durable.DagRegistrationClosedError
	if !errors.As(err, &closed) {
		t.Fatalf("panic = %T (%v), want *DagRegistrationClosedError", err, err)
	}
	var opErr *durable.OperationError
	if !errors.As(err, &opErr) {
		t.Fatalf("panic = %T (%v), want *OperationError through errors.As", err, err)
	}
}

func TestStoredBuilderLateHandleMethodPanicsWithDagRegistrationClosed(t *testing.T) {
	var recovered any
	handler := func(ctx durable.Context, _ struct{}) (string, error) {
		var handle durable.TaskHandle[int]
		_, _ = Dag(ctx, "late-handle", func(d *durable.DagBuilder) error {
			handle = Step(d, "task", nil,
				func(durable.Deps, durable.StepContext) (int, error) { return 0, nil })
			return nil
		})
		defer func() { recovered = recover() }()
		handle.After()
		return "", nil
	}
	_, err := durabletest.NewLocalRunner(handler).Run(struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	err, ok := recovered.(error)
	if !ok {
		t.Fatalf("recovered panic = %#v, want an error", recovered)
	}
	var closed *durable.DagRegistrationClosedError
	if !errors.As(err, &closed) {
		t.Fatalf("panic = %T (%v), want *DagRegistrationClosedError", err, err)
	}
}

func TestStoredBuilderAfterFailingRegisterPanicsWithDagRegistrationClosed(t *testing.T) {
	var builder *durable.DagBuilder
	var handle durable.TaskHandle[int]
	handler := func(ctx durable.Context, _ struct{}) (string, error) {
		_, _ = Dag(ctx, "failing", func(d *durable.DagBuilder) error {
			builder = d
			handle = Step(d, "task", nil,
				func(durable.Deps, durable.StepContext) (int, error) { return 0, nil })
			return errors.New("registration failed")
		})
		return "done", nil
	}
	result, err := durabletest.NewLocalRunner(handler).Run(struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != durabletest.Succeeded {
		t.Fatalf("status = %s, error = %+v; want SUCCEEDED", result.Status, result.Error)
	}

	assertClosed := func(name string, fn func()) {
		t.Helper()
		defer func() {
			recovered := recover()
			err, ok := recovered.(error)
			if !ok {
				t.Fatalf("%s panic = %#v, want an error", name, recovered)
			}
			var closed *durable.DagRegistrationClosedError
			if !errors.As(err, &closed) {
				t.Fatalf("%s panic = %T (%v), want *DagRegistrationClosedError", name, err, err)
			}
		}()
		fn()
	}
	assertClosed("Step", func() {
		Step(builder, "late", nil,
			func(durable.Deps, durable.StepContext) (int, error) { return 0, nil })
	})
	assertClosed("After", func() { handle.After() })
	assertClosed("TriggerRule", func() { handle.TriggerRule(durable.AllDone) })
}

func TestHandleMethodsReturnTheSameHandle(t *testing.T) {
	handler := func(ctx durable.Context, _ struct{}) (string, error) {
		_, _ = Dag(ctx, "chain", func(d *durable.DagBuilder) error {
			first := Step(d, "first", nil,
				func(durable.Deps, durable.StepContext) (int, error) { return 0, nil })
			second := Step(d, "second", nil,
				func(durable.Deps, durable.StepContext) (int, error) { return 0, nil })
			if got := second.After(first); got != second {
				t.Errorf("After returned %#v, want the same handle", got)
			}
			if got := second.TriggerRule(durable.AllSuccess); got != second {
				t.Errorf("TriggerRule returned %#v, want the same handle", got)
			}
			if got := second.After(first).TriggerRule(durable.AllSuccess); got != second {
				t.Errorf("chained call returned %#v, want the same handle", got)
			}
			return nil
		})
		return "done", nil
	}
	result, err := durabletest.NewLocalRunner(handler).Run(struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != durabletest.Succeeded {
		t.Fatalf("status = %s, error = %+v; want SUCCEEDED", result.Status, result.Error)
	}
}

func TestDagPackageIsInternal(t *testing.T) {
	cmd := exec.Command("go", "list", "./...")
	cmd.Dir = "../.."
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, out)
	}
	const module = "github.com/aws/aws-durable-execution-sdk-go"
	foundInternal := false
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if line == module+"/dag" {
			t.Errorf("public dag package exists at %s", line)
		}
		if line == module+"/internal/dag" {
			foundInternal = true
		}
	}
	if !foundInternal {
		t.Errorf("internal dag package not found in go list output:\n%s", out)
	}
}
