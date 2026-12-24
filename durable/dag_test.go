package durable

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/aws/aws-durable-execution-sdk-go/internal/dagcore"
)

func registerDagTestTask(d *DagBuilder, name string, deps []AnyHandle) {
	dagcore.RegisterTask(d, dagcore.TaskSpec{
		Name:       name,
		Deps:       deps,
		RawOptions: []Option{},
		Start: func(any, string, dagcore.Deps, any) (any, error) {
			return nil, nil
		},
	})
}

func registerDagTestTaskHandle(d *DagBuilder, name string, deps []AnyHandle) TaskHandle[int] {
	state := dagcore.RegisterTask(d, dagcore.TaskSpec{
		Name:       name,
		Deps:       deps,
		RawOptions: []Option{},
		Start: func(any, string, dagcore.Deps, any) (any, error) {
			return nil, nil
		},
	})
	return dagcore.NewHandle[int](state)
}

func TestDagInvalidTaskNames(t *testing.T) {
	names := []string{
		"",
		"bad-name",
		"has space",
		strings.Repeat("a", 101),
		"badDAG_NODE_T_name",
	}
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			fake := &fakeLambda{}
			var gotErr error
			handler := func(ctx Context, _ any) (string, error) {
				_, err := dag(ctx, "d", func(d *DagBuilder) error {
					registerDagTestTask(d, name, nil)
					return nil
				})
				gotErr = err
				return "", err
			}
			resp := invokeBatch(t, fake, batchPayload(`null`), handler)
			assertFailed(t, resp)
			var nameErr *DagInvalidTaskNameError
			if !errors.As(gotErr, &nameErr) {
				t.Fatalf("error = %T (%v), want *DagInvalidTaskNameError", gotErr, gotErr)
			}
			assertDagOperationError(t, gotErr, dagInvalidTaskNameWire)
			assertNoTaskOperationEvents(t, fake)
		})
	}
}

func TestDagInvalidTaskNameReplay(t *testing.T) {
	exerciseDagRegistrationError(t,
		func(d *DagBuilder) {
			registerDagTestTask(d, "bad-name", nil)
		},
		func(err error) bool {
			var target *DagInvalidTaskNameError
			return errors.As(err, &target)
		})
}

func TestDagDuplicateTaskError(t *testing.T) {
	exerciseDagRegistrationError(t,
		func(d *DagBuilder) {
			registerDagTestTask(d, "same", nil)
			registerDagTestTask(d, "same", nil)
		},
		func(err error) bool {
			var target *DagDuplicateTaskError
			return errors.As(err, &target)
		})
}

func TestDagForeignDependencyError(t *testing.T) {
	cases := map[string]func(*DagBuilder){
		"zero handle": func(d *DagBuilder) {
			registerDagTestTask(d, "a", nil)
			var foreign TaskHandle[int]
			registerDagTestTask(d, "b", []AnyHandle{foreign})
		},
		"typed nil in deps": func(d *DagBuilder) {
			registerDagTestTask(d, "a", nil)
			var foreign *TaskHandle[int]
			registerDagTestTask(d, "b", []AnyHandle{foreign})
		},
		"typed nil in After": func(d *DagBuilder) {
			a := registerDagTestTaskHandle(d, "a", nil)
			var foreign *TaskHandle[int]
			a.After(foreign)
		},
	}
	for name, register := range cases {
		t.Run(name, func(t *testing.T) {
			exerciseDagRegistrationError(t, register,
				func(err error) bool {
					var target *DagForeignDependencyError
					return errors.As(err, &target)
				})
		})
	}
}

func TestDagCycleError(t *testing.T) {
	cases := map[string]struct {
		register func(*DagBuilder)
		wantTask string
	}{
		"two tasks": {
			register: func(d *DagBuilder) {
				a := registerDagTestTaskHandle(d, "a", nil)
				b := registerDagTestTaskHandle(d, "b", nil)
				a.After(b)
				b.After(a)
			},
			wantTask: "a",
		},
		"cycle reachable from an earlier task": {
			register: func(d *DagBuilder) {
				x := registerDagTestTaskHandle(d, "x", nil)
				a := registerDagTestTaskHandle(d, "a", nil)
				b := registerDagTestTaskHandle(d, "b", nil)
				x.After(a)
				a.After(b)
				b.After(a)
			},
			wantTask: "a",
		},
		"cycle through a data dependency": {
			register: func(d *DagBuilder) {
				v2 := registerDagTestTaskHandle(d, "v2", nil)
				v1 := registerDagTestTaskHandle(d, "v1", []AnyHandle{v2})
				v0 := registerDagTestTaskHandle(d, "v0", nil)
				v0.After(v1)
				v2.After(v0)
			},
			wantTask: "v2",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			exerciseDagRegistrationError(t, tc.register,
				func(err error) bool {
					var target *DagCycleError
					if !errors.As(err, &target) {
						return false
					}
					return strings.Contains(err.Error(), fmt.Sprintf("dependency cycle includes task %q", tc.wantTask))
				})
		})
	}
}

var errNoPanic = errors.New("call did not panic")

func catchDagPanic(t *testing.T, fn func()) (err error) {
	t.Helper()
	defer func() {
		recovered := recover()
		if recovered == nil {
			err = errNoPanic
			return
		}
		if recoveredErr, ok := recovered.(error); ok {
			err = recoveredErr
			return
		}
		err = fmt.Errorf("panic value %v", recovered)
	}()
	fn()
	return nil
}

// A register function that recovers a late-registration panic keeps the
// registration it already made. The SDK does not fail the DAG for the
// recovered call; only the not-implemented placeholder failure follows.
func TestDagRecoveredLateCallDoesNotFailDag(t *testing.T) {
	var gotErr error
	var registered []string
	var latePanic error
	handler := func(ctx Context, _ any) (string, error) {
		_, err := dag(ctx, "d", func(d *DagBuilder) error {
			registerDagTestTask(d, "a", nil)
			dagcore.CloseAndValidate(d)
			latePanic = catchDagPanic(t, func() { registerDagTestTask(d, "late", nil) })
			registered = dagcore.TaskNames(d)
			return nil
		})
		gotErr = err
		return "", err
	}
	resp := invokeBatch(t, &fakeLambda{}, batchPayload(`null`), handler)
	assertFailed(t, resp)
	if errors.Is(latePanic, errNoPanic) {
		t.Fatal("late task call did not panic")
	}
	var closed *DagRegistrationClosedError
	if !errors.As(latePanic, &closed) {
		t.Fatalf("panic = %T (%v), want *DagRegistrationClosedError", latePanic, latePanic)
	}
	if gotErr == nil || !strings.Contains(gotErr.Error(), "DAG scheduling is not implemented") {
		t.Fatalf("error = %T (%v), want the not-implemented failure", gotErr, gotErr)
	}
	if len(registered) != 1 || registered[0] != "a" {
		t.Fatalf("registered tasks = %v, want [a]", registered)
	}
}

// A register function that recovers a call-time registration error keeps
// the tasks registered before and after it. The SDK does not check that
// state.
func TestDagCaughtRegistrationErrorContinues(t *testing.T) {
	var gotErr error
	var registered []string
	var registrationPanic error
	handler := func(ctx Context, _ any) (string, error) {
		_, err := dag(ctx, "d", func(d *DagBuilder) error {
			registerDagTestTask(d, "first", nil)
			registrationPanic = catchDagPanic(t, func() { registerDagTestTask(d, "bad-name", nil) })
			registerDagTestTask(d, "second", nil)
			registered = dagcore.TaskNames(d)
			return nil
		})
		gotErr = err
		return "", err
	}
	resp := invokeBatch(t, &fakeLambda{}, batchPayload(`null`), handler)
	assertFailed(t, resp)
	if errors.Is(registrationPanic, errNoPanic) {
		t.Fatal("invalid task name did not panic")
	}
	var nameErr *DagInvalidTaskNameError
	if !errors.As(registrationPanic, &nameErr) {
		t.Fatalf("panic = %T (%v), want *DagInvalidTaskNameError", registrationPanic, registrationPanic)
	}
	if gotErr == nil || !strings.Contains(gotErr.Error(), "DAG scheduling is not implemented") {
		t.Fatalf("error = %T (%v), want the not-implemented failure", gotErr, gotErr)
	}
	if len(registered) != 2 || registered[0] != "first" || registered[1] != "second" {
		t.Fatalf("registered tasks = %v, want [first second]", registered)
	}
}

// exerciseDagRegistrationError runs a failing registration live, replays
// the DAG container's failed checkpoint, and checks that both errors have
// the expected concrete type.
func exerciseDagRegistrationError(t *testing.T, register func(*DagBuilder), check func(error) bool) {
	t.Helper()
	run := func(fake *fakeLambda, payload []byte, onReplay bool) error {
		t.Helper()
		var gotErr error
		handler := func(ctx Context, _ any) (string, error) {
			_, err := dag(ctx, "d", func(d *DagBuilder) error {
				if onReplay {
					t.Fatal("register ran while replaying a failed DAG")
				}
				register(d)
				return nil
			})
			gotErr = err
			return "", err
		}
		resp := invokeBatch(t, fake, payload, handler)
		assertFailed(t, resp)
		return gotErr
	}

	live := &fakeLambda{}
	liveErr := run(live, batchPayload(`null`), false)
	if !check(liveErr) {
		t.Fatalf("live error = %T (%v), want the expected DAG error", liveErr, liveErr)
	}
	assertDagOperationError(t, liveErr, "")
	assertNoTaskOperationEvents(t, live)

	replay := &fakeLambda{}
	replayErr := run(replay, batchPayload(`null`, mergeExplicitReplayOps(nil, updateBatch(t, live))...), true)
	if !check(replayErr) {
		t.Fatalf("replay error = %T (%v), want the expected DAG error", replayErr, replayErr)
	}
	if reflect.TypeOf(replayErr) != reflect.TypeOf(liveErr) {
		t.Errorf("replay error type = %T, live error type = %T", replayErr, liveErr)
	}
	if replayErr.Error() != liveErr.Error() {
		t.Errorf("replay error = %q, live error = %q", replayErr, liveErr)
	}
	if got, want := dagErrorName(replayErr), dagErrorName(liveErr); got != want || want != "d" {
		t.Errorf("replay error Name = %q, live error Name = %q, want %q", got, want, "d")
	}
	assertDagOperationError(t, replayErr, "")
}

// dagErrorName returns the DAG name carried by a DAG registration error.
func dagErrorName(err error) string {
	var invalidName *DagInvalidTaskNameError
	var duplicate *DagDuplicateTaskError
	var foreign *DagForeignDependencyError
	var cycle *DagCycleError
	var closed *DagRegistrationClosedError
	switch {
	case errors.As(err, &invalidName):
		return invalidName.Name
	case errors.As(err, &duplicate):
		return duplicate.Name
	case errors.As(err, &foreign):
		return foreign.Name
	case errors.As(err, &cycle):
		return cycle.Name
	case errors.As(err, &closed):
		return closed.Name
	}
	return ""
}

func TestDagRegisterError(t *testing.T) {
	run := func(fake *fakeLambda, payload []byte, onReplay bool) error {
		t.Helper()
		var gotErr error
		handler := func(ctx Context, _ any) (string, error) {
			_, err := dag(ctx, "d", func(d *DagBuilder) error {
				if onReplay {
					t.Fatal("register ran while replaying a failed DAG")
				}
				return errors.New("registration failed")
			})
			gotErr = err
			return "", err
		}
		resp := invokeBatch(t, fake, payload, handler)
		assertFailed(t, resp)
		return gotErr
	}

	live := &fakeLambda{}
	liveErr := run(live, batchPayload(`null`), false)
	var liveChild *ChildContextError
	if !errors.As(liveErr, &liveChild) {
		t.Fatalf("live error = %T (%v), want *ChildContextError", liveErr, liveErr)
	}
	if !strings.Contains(liveErr.Error(), "registration failed") {
		t.Fatalf("live error = %q, want the register error message", liveErr)
	}

	replay := &fakeLambda{}
	replayErr := run(replay, batchPayload(`null`, mergeExplicitReplayOps(nil, updateBatch(t, live))...), true)
	var replayChild *ChildContextError
	if !errors.As(replayErr, &replayChild) {
		t.Fatalf("replay error = %T (%v), want *ChildContextError", replayErr, replayErr)
	}
	if reflect.TypeOf(replayErr) != reflect.TypeOf(liveErr) {
		t.Errorf("replay error type = %T, live error type = %T", replayErr, liveErr)
	}
	if replayErr.Error() != liveErr.Error() {
		t.Errorf("replay error = %q, live error = %q", replayErr, liveErr)
	}
}

func assertDagOperationError(t *testing.T, err error, wantType string) {
	t.Helper()
	var opErr *OperationError
	if !errors.As(err, &opErr) {
		t.Fatalf("error = %T (%v), want *OperationError through errors.As", err, err)
	}
	if wantType != "" && opErr.ErrorType != wantType {
		t.Errorf("OperationError.ErrorType = %q, want %q", opErr.ErrorType, wantType)
	}
}

func assertNoTaskOperationEvents(t *testing.T, fake *fakeLambda) {
	t.Helper()
	for _, update := range updateBatch(t, fake) {
		if update.Type == OperationTypeStep || update.Type == OperationTypeWait ||
			update.Type == OperationTypeCallback || update.Type == OperationTypeChainedInvoke {
			t.Errorf("unexpected task operation event: type %s name %q", update.Type, awsString(update.Name))
		}
	}
}

func awsString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// TestDagErrorsReconstructFromErrorObject checks that ErrorFromObject does
// not rebuild a DAG error type. A handler's own error type can share the
// name, so only the DAG operation rebuilds a DAG error from its own record.
func TestDagErrorsReconstructFromErrorObject(t *testing.T) {
	errs := []error{
		&DagInvalidTaskNameError{Name: "d", recordedMessage: `durable: dag "d": invalid task name "bad-name"`},
		&DagDuplicateTaskError{Name: "d", recordedMessage: `durable: dag "d": duplicate task name "same"`},
		&DagForeignDependencyError{Name: "d", recordedMessage: `durable: dag "d": task "b" depends on a foreign or unregistered task handle`},
		&DagCycleError{Name: "d", recordedMessage: `durable: dag "d": dependency cycle includes task "a"`},
		&DagRegistrationClosedError{Name: "d"},
	}
	for _, live := range errs {
		t.Run(reflect.TypeOf(live).Elem().Name(), func(t *testing.T) {
			obj := errorObjectFromRecord(recordOf(live))
			rebuilt := ErrorFromObject(obj)
			opErr, ok := rebuilt.(*OperationError)
			if !ok {
				t.Fatalf("rebuilt type = %T, want *OperationError", rebuilt)
			}
			if opErr.ErrorType != awsString(obj.ErrorType) || opErr.Message != live.Error() {
				t.Errorf("rebuilt = %q %q, want %q %q", opErr.ErrorType, opErr.Message, awsString(obj.ErrorType), live.Error())
			}
			if isDagError(errors.Unwrap(rebuilt)) {
				t.Errorf("rebuilt cause is %T, want a stand-in", errors.Unwrap(rebuilt))
			}
		})
	}
}

func TestDagLateRegistrationFailsLiveAndOnReplay(t *testing.T) {
	cases := map[string]func(*DagBuilder){
		"step": func(d *DagBuilder) {
			registerDagTestTask(d, "a", nil)
			dagcore.CloseAndValidate(d)
			registerDagTestTask(d, "late", nil)
		},
		"handle": func(d *DagBuilder) {
			a := registerDagTestTaskHandle(d, "a", nil)
			dagcore.CloseAndValidate(d)
			a.After()
		},
	}
	for name, late := range cases {
		t.Run(name, func(t *testing.T) {
			run := func(fake *fakeLambda, payload []byte, onReplay bool) error {
				t.Helper()
				var gotErr error
				handler := func(ctx Context, _ any) (string, error) {
					_, err := dag(ctx, "d", func(d *DagBuilder) error {
						if onReplay {
							t.Fatal("register ran while replaying a failed DAG")
						}
						late(d)
						return nil
					})
					gotErr = err
					return "", err
				}
				resp := invokeBatch(t, fake, payload, handler)
				assertFailed(t, resp)
				return gotErr
			}

			live := &fakeLambda{}
			liveErr := run(live, batchPayload(`null`), false)
			var liveClosed *DagRegistrationClosedError
			if !errors.As(liveErr, &liveClosed) {
				t.Fatalf("live error = %T (%v), want *DagRegistrationClosedError", liveErr, liveErr)
			}
			assertDagOperationError(t, liveErr, dagRegistrationClosedWire)
			assertDagFailedRecord(t, live)
			assertNoTaskOperationEvents(t, live)

			replay := &fakeLambda{}
			replayErr := run(replay, batchPayload(`null`, mergeExplicitReplayOps(nil, updateBatch(t, live))...), true)
			var replayClosed *DagRegistrationClosedError
			if !errors.As(replayErr, &replayClosed) {
				t.Fatalf("replay error = %T (%v), want *DagRegistrationClosedError", replayErr, replayErr)
			}
			if liveClosed.Name != "d" || replayClosed.Name != liveClosed.Name {
				t.Fatalf("Name live = %q, replay = %q; want both %q", liveClosed.Name, replayClosed.Name, "d")
			}
			assertDagOperationError(t, replayErr, dagRegistrationClosedWire)
		})
	}
}

func assertDagFailedRecord(t *testing.T, fake *fakeLambda) {
	t.Helper()
	for _, u := range updateBatch(t, fake) {
		if u.Type != OperationTypeContext || awsString(u.SubType) != OperationSubTypeDag {
			continue
		}
		if u.Action != OperationActionFail {
			continue
		}
		if u.Error == nil || awsString(u.Error.ErrorType) != dagRegistrationClosedWire {
			t.Fatalf("DAG FAIL error = %#v, want %s", u.Error, dagRegistrationClosedWire)
		}
		return
	}
	t.Fatal("no FAILED DAG container record")
}

func TestDagGet(t *testing.T) {
	builder := dagcore.NewBuilder(nil, "d", "dag-1", nil, nil, nil)
	state := dagcore.RegisterTask(builder, dagcore.TaskSpec{Name: "fetch"})
	if state == nil {
		t.Fatal("RegisterTask returned nil")
	}
	handle := dagcore.NewHandle[int](state)
	if got := dagcore.TaskID(builder, "fetch"); got != "dag-1-DAG_NODE_T_fetch" {
		t.Fatalf("task ID = %q, want dag-1-DAG_NODE_T_fetch", got)
	}

	deps := dagcore.NewDeps()
	dagcore.SetDep(&deps, handle, dagcore.DepOutcome{Status: dagcore.DepStatusSucceeded, Value: 42})
	var nilHandle *TaskHandle[int]
	dagcore.SetDep(&deps, nilHandle, dagcore.DepOutcome{Status: dagcore.DepStatusSucceeded, Value: 99})
	got, err := Get(deps, handle)
	if err != nil || got != 42 {
		t.Fatalf("Get() = %d, %v; want 42, nil", got, err)
	}

	native := errors.New("boom")
	dagcore.SetDep(&deps, handle, dagcore.DepOutcome{Status: dagcore.DepStatusFailed, Err: native})
	if _, err := Get(deps, handle); !errors.Is(err, native) {
		t.Fatalf("failed Get error = %v, want the native error", err)
	}

	dagcore.SetDep(&deps, handle, dagcore.DepOutcome{Status: dagcore.DepStatusSkipped, SkipReason: "TRIGGER_RULE"})
	_, err = Get(deps, handle)
	if !errors.Is(err, ErrTaskSkipped) {
		t.Fatalf("skipped Get error = %v, want ErrTaskSkipped", err)
	}
	if !strings.Contains(err.Error(), `"fetch"`) || !strings.Contains(err.Error(), "TRIGGER_RULE") {
		t.Fatalf("skipped Get error = %q, want task name and skip reason", err)
	}

	dagcore.SetDep(&deps, handle, dagcore.DepOutcome{Status: dagcore.DepStatusSucceeded, Value: nil})
	if got, err := Get(deps, handle); err != nil || got != 0 {
		t.Fatalf("nil-value Get() = %d, %v; want 0, nil", got, err)
	}

	dagcore.SetDep(&deps, handle, dagcore.DepOutcome{Status: dagcore.DepStatusFailed})
	if _, err := Get(deps, handle); err == nil || !strings.Contains(err.Error(), `task "fetch" failed`) {
		t.Fatalf("failed Get without error = %v, want the task failure", err)
	}

	absent := dagcore.NewHandle[int](dagcore.RegisterTask(builder, dagcore.TaskSpec{Name: "absent"}))
	if _, err := Get(deps, absent); err == nil || !strings.Contains(err.Error(), `task "absent" has no result`) {
		t.Fatalf("absent Get error = %v, want no result", err)
	}
}

func TestDagNilRegister(t *testing.T) {
	var gotErr error
	handler := func(ctx Context, _ any) (string, error) {
		_, gotErr = dag(ctx, "d", nil)
		return "", gotErr
	}
	resp := invokeBatch(t, &fakeLambda{}, batchPayload(`null`), handler)
	assertFailed(t, resp)
	if gotErr == nil || !strings.Contains(gotErr.Error(), "register must not be nil") {
		t.Fatalf("error = %v, want the nil register error", gotErr)
	}
}

func TestDagRegisterPanicIsReraised(t *testing.T) {
	sentinel := errors.New("register sentinel")
	builder := dagcore.NewBuilder(nil, "d", "1", nil, func() error {
		return &DagRegistrationClosedError{Name: "d"}
	}, nil)
	recovered := func() (r any) {
		defer func() { r = recover() }()
		_ = callDagRegister(builder, func(*DagBuilder) error {
			panic(sentinel)
		})
		return nil
	}()
	if recovered != sentinel {
		t.Fatalf("recovered = %#v, want the sentinel panic", recovered)
	}
	// The panic did not come from a DAG task method, so callDagRegister
	// re-raised it. Registration must still be closed, so a kept builder
	// rejects a later task call.
	late := catchDagPanic(t, func() { registerDagTestTask(builder, "late", nil) })
	var closedErr *DagRegistrationClosedError
	if !errors.As(late, &closedErr) {
		t.Fatalf("late task call = %T (%v), want *DagRegistrationClosedError", late, late)
	}
}

func TestDagDoesNotExportTaskOrStart(t *testing.T) {
	forbidden := map[string]bool{
		"Dag":          true,
		"Task":         true,
		"TaskStart":    true,
		"DagTask":      true,
		"StartFunc":    true,
		"RegisterTask": true,
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			switch decl := decl.(type) {
			case *ast.FuncDecl:
				if decl.Recv == nil && decl.Name.IsExported() {
					if forbidden[decl.Name.Name] {
						t.Errorf("%s exports %s", path, decl.Name.Name)
					}
				}
			case *ast.GenDecl:
				if decl.Tok != token.TYPE {
					continue
				}
				for _, spec := range decl.Specs {
					typeSpec, ok := spec.(*ast.TypeSpec)
					if ok && typeSpec.Name.IsExported() && forbidden[typeSpec.Name.Name] {
						t.Errorf("%s exports %s", path, typeSpec.Name.Name)
					}
				}
			}
		}
	}
}
