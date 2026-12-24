package dag

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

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

// lateCallCases are task calls through a reference stored during
// registration, made after the DAG operation returned.
var lateCallCases = map[string]func(builder *durable.DagBuilder, handle durable.TaskHandle[int]){
	"Step": func(builder *durable.DagBuilder, _ durable.TaskHandle[int]) {
		Step(builder, "late_task", nil,
			func(durable.Deps, durable.StepContext) (int, error) { return 0, nil })
	},
	"After": func(_ *durable.DagBuilder, handle durable.TaskHandle[int]) { handle.After() },
}

// lateCallHandler registers a DAG, optionally waits first, then makes the
// late call and recovers its panic. It records the first recovered value.
// A replaying invocation does not run register for a failed DAG, so it has
// no builder and its late call is a no-op.
func lateCallHandler(late func(*durable.DagBuilder, durable.TaskHandle[int]), waitFirst bool, recovered *any) durable.Handler[struct{}, string] {
	return func(ctx durable.Context, _ struct{}) (string, error) {
		if waitFirst {
			if err := durable.Wait(ctx, "pause", time.Second); err != nil {
				return "", err
			}
		}
		var builder *durable.DagBuilder
		var handle durable.TaskHandle[int]
		_, _ = Dag(ctx, "late", func(d *durable.DagBuilder) error {
			builder = d
			handle = Step(d, "task", nil,
				func(durable.Deps, durable.StepContext) (int, error) { return 0, nil })
			return nil
		})
		func() {
			defer func() {
				if *recovered == nil {
					*recovered = recover()
				} else {
					_ = recover()
				}
			}()
			late(builder, handle)
		}()
		return "recovered", nil
	}
}

func assertLateCallRecovered(t *testing.T, result *durabletest.TestResult, recovered any) {
	t.Helper()
	err, ok := recovered.(error)
	if !ok {
		t.Fatalf("recovered panic = %#v, want an error", recovered)
	}
	var closed *durable.DagRegistrationClosedError
	if !errors.As(err, &closed) {
		t.Fatalf("panic = %T (%v), want *DagRegistrationClosedError", err, err)
	}
	if result.Status != durabletest.Succeeded {
		t.Fatalf("status = %s, error = %+v; want SUCCEEDED after the caller recovers", result.Status, result.Error)
	}
}

// A task call through a stored reference after the DAG ended panics at the
// call. The SDK records nothing, so a caller that recovers the panic lets
// the execution continue.
func TestStoredReferenceLateCallRecovered(t *testing.T) {
	for name, late := range lateCallCases {
		t.Run(name, func(t *testing.T) {
			var recovered any
			result, err := durabletest.NewLocalRunner(lateCallHandler(late, false, &recovered)).Run(struct{}{})
			if err != nil {
				t.Fatal(err)
			}
			assertLateCallRecovered(t, result, recovered)
		})
	}
}

// The same late call behaves the same in an invocation that replays an
// earlier wait.
func TestStoredReferenceLateCallRecoveredAfterReplay(t *testing.T) {
	for name, late := range lateCallCases {
		t.Run(name, func(t *testing.T) {
			var recovered any
			result, err := durabletest.NewLocalRunner(lateCallHandler(late, true, &recovered)).RunUntilComplete(struct{}{})
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Invocations) < 2 {
				t.Fatalf("invocations = %d, want the late call in a replaying invocation", len(result.Invocations))
			}
			assertLateCallRecovered(t, result, recovered)
		})
	}
}

// A recovered late call followed by a wait does not fail the execution:
// the SDK records nothing on execution state.
func TestStoredReferenceLateCallBeforeWaitDoesNotFailExecution(t *testing.T) {
	var recovered any
	handler := func(ctx durable.Context, _ struct{}) (string, error) {
		var builder *durable.DagBuilder
		_, _ = Dag(ctx, "late", func(d *durable.DagBuilder) error {
			builder = d
			return nil
		})
		func() {
			defer func() {
				if recovered == nil {
					recovered = recover()
				} else {
					_ = recover()
				}
			}()
			Step(builder, "late_task", nil,
				func(durable.Deps, durable.StepContext) (int, error) { return 0, nil })
		}()
		if err := durable.Wait(ctx, "pause", time.Second); err != nil {
			return "", err
		}
		return "done", nil
	}
	result, err := durabletest.NewLocalRunner(handler).RunUntilComplete(struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	assertLateCallRecovered(t, result, recovered)
}

// A DAG inside a map item or a parallel branch derives its task IDs from
// the un-hashed logical ID chain of its child context.
func TestNestedDagTaskIDsUseLogicalChain(t *testing.T) {
	ids := map[string]string{}
	record := func(where string) func(*durable.DagBuilder) error {
		return func(d *durable.DagBuilder) error {
			Step(d, "x", nil, func(durable.Deps, durable.StepContext) (int, error) { return 0, nil })
			ids[where] = dagcore.TaskID(d, "x")
			return nil
		}
	}
	handler := func(ctx durable.Context, _ struct{}) (string, error) {
		_, _ = durable.Map(ctx, "m", []int{1}, func(itemCtx durable.Context, _ int, _ int) (int, error) {
			_, _ = Dag(itemCtx, "d", record("map"))
			return 0, nil
		})
		_, _ = durable.Parallel(ctx, "p", []durable.Branch[int]{{Name: "b", Func: func(branchCtx durable.Context) (int, error) {
			_, _ = Dag(branchCtx, "d", record("parallel"))
			return 0, nil
		}}})
		return "done", nil
	}
	if _, err := durabletest.NewLocalRunner(handler).Run(struct{}{}); err != nil {
		t.Fatal(err)
	}
	// Map is operation 1 and its item is operation 2; Parallel is
	// operation 3 and its branch is operation 4. Each DAG is the first
	// operation of its item or branch.
	want := map[string]string{"map": "2-1-DAG_NODE_T_x", "parallel": "4-1-DAG_NODE_T_x"}
	for where, id := range want {
		if ids[where] != id {
			t.Errorf("%s task ID = %q, want %q", where, ids[where], id)
		}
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

func TestStoredStepStartRunsUnderTheTaskID(t *testing.T) {
	var got any
	var startErr, missingErr error
	handler := func(ctx durable.Context, _ struct{}) (string, error) {
		var builder *durable.DagBuilder
		_, _ = Dag(ctx, "d", func(d *durable.DagBuilder) error {
			builder = d
			Step(d, "fetch", nil, func(durable.Deps, durable.StepContext) (int, error) {
				return 21, nil
			}, durable.WithStepSubType("DagProbe"))
			return nil
		})
		got, startErr = dagcore.RunTaskStart(builder, "fetch", ctx, dagcore.NewDeps())
		_, missingErr = dagcore.RunTaskStart(builder, "missing", ctx, dagcore.NewDeps())
		return "done", nil
	}
	result, err := durabletest.NewLocalRunner(handler).Run(struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	if startErr != nil || got != any(21) {
		t.Fatalf("stored start = %T %v, %v; want int 21, nil", got, got, startErr)
	}
	if missingErr == nil {
		t.Fatal("RunTaskStart(missing) error = nil, want an unknown-task error")
	}
	sum := md5.Sum([]byte("1-DAG_NODE_T_fetch"))
	wantID := hex.EncodeToString(sum[:])[:16]
	for _, op := range result.Operations {
		if op.Name == "fetch" {
			if op.Type != "STEP" || op.ID != wantID {
				t.Fatalf("fetch operation = type %s id %s, want STEP %s", op.Type, op.ID, wantID)
			}
			if op.SubType != "DagProbe" {
				t.Fatalf("fetch SubType = %q, want DagProbe", op.SubType)
			}
			return
		}
	}
	t.Fatal("stored start recorded no fetch step")
}

// TestStoredStepStartDecodesTaskType checks that a stored step start
// returns the task's own result type on the first run and on replay. The
// check reads the value through durable.Get[int], the accessor a dependent
// task uses. It runs with the default serdes and with SerdesOf[int].
func TestStoredStepStartDecodesTaskType(t *testing.T) {
	intSerdes := durable.SerdesOf[int](
		func(_ context.Context, _ durable.SerdesContext, v int) ([]byte, error) {
			return []byte(strconv.Itoa(v)), nil
		},
		func(_ context.Context, _ durable.SerdesContext, data []byte) (int, error) {
			return strconv.Atoi(string(data))
		},
	)
	cases := map[string][]durable.Option{
		"default serdes": nil,
		"SerdesOf[int]":  {durable.WithStepSerdes(intSerdes)},
	}
	for name, opts := range cases {
		t.Run(name, func(t *testing.T) {
			var values []int
			var errs []error
			// The DAG operation fails on the first run, so replay does not
			// run register again. The builder and handle from the first
			// run are kept, and replay runs the stored start through them.
			var builder *durable.DagBuilder
			var fetch durable.TaskHandle[int]
			runs := 0
			handler := func(ctx durable.Context, _ struct{}) (string, error) {
				_, _ = Dag(ctx, "d", func(d *durable.DagBuilder) error {
					builder = d
					fetch = Step(d, "fetch", nil, func(durable.Deps, durable.StepContext) (int, error) {
						runs++
						return 21, nil
					}, opts...)
					return nil
				})
				got, err := dagcore.RunTaskStart(builder, "fetch", ctx, dagcore.NewDeps())
				if err != nil {
					values = append(values, 0)
					errs = append(errs, err)
					return "", err
				}
				deps := dagcore.NewDeps()
				dagcore.SetDep(&deps, fetch, dagcore.DepOutcome{Status: dagcore.DepStatusSucceeded, Value: got})
				value, err := durable.Get(deps, fetch)
				values = append(values, value)
				errs = append(errs, err)
				if err := durable.Wait(ctx, "w", time.Second); err != nil {
					return "", err
				}
				return "done", nil
			}
			if _, err := durabletest.NewLocalRunner(handler).RunUntilComplete(struct{}{}); err != nil {
				t.Fatal(err)
			}
			if len(errs) < 2 {
				t.Fatalf("stored start ran in %d invocations, want a first run and a replay", len(errs))
			}
			if runs != 1 {
				t.Fatalf("step body ran %d times, want 1 so replay reads the stored result", runs)
			}
			for i, err := range errs {
				if err != nil || values[i] != 21 {
					t.Fatalf("invocation %d: Get[int] = %v, %v; want 21, nil", i, values[i], err)
				}
			}
		})
	}
}

func TestStoredStepStartReturnsTypedDecodeError(t *testing.T) {
	failingSerdes := durable.SerdesOf[int](
		func(_ context.Context, _ durable.SerdesContext, v int) ([]byte, error) {
			return []byte(strconv.Itoa(v)), nil
		},
		func(context.Context, durable.SerdesContext, []byte) (int, error) {
			return 0, errors.New("decode boom")
		},
	)
	var builder *durable.DagBuilder
	var startErr error
	handler := func(ctx durable.Context, _ struct{}) (string, error) {
		_, _ = Dag(ctx, "d", func(d *durable.DagBuilder) error {
			builder = d
			Step(d, "fetch", nil, func(durable.Deps, durable.StepContext) (int, error) {
				return 21, nil
			}, durable.WithStepSerdes(failingSerdes))
			return nil
		})
		_, startErr = dagcore.RunTaskStart(builder, "fetch", ctx, dagcore.NewDeps())
		return "done", nil
	}
	if _, err := durabletest.NewLocalRunner(handler).Run(struct{}{}); err != nil {
		t.Fatal(err)
	}
	var serdesErr *durable.SerdesError
	if !errors.As(startErr, &serdesErr) {
		t.Fatalf("RunTaskStart error = %v, want a *durable.SerdesError", startErr)
	}
}

func TestDagSkipsNilOption(t *testing.T) {
	handler := func(ctx durable.Context, _ struct{}) (string, error) {
		_, err := Dag(ctx, "d", func(*durable.DagBuilder) error { return nil }, nil)
		if err == nil {
			t.Error("Dag() error = nil, want the not-implemented failure")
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
}
