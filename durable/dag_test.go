package durable

import (
	"errors"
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
				_, err := Dag(ctx, "d", func(d *DagBuilder) error {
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
	exerciseDagRegistrationError(t,
		func(d *DagBuilder) {
			registerDagTestTask(d, "a", nil)
			var foreign TaskHandle[int]
			registerDagTestTask(d, "b", []AnyHandle{foreign})
		},
		func(err error) bool {
			var target *DagForeignDependencyError
			return errors.As(err, &target)
		})
}

func TestDagCycleError(t *testing.T) {
	exerciseDagRegistrationError(t,
		func(d *DagBuilder) {
			a := registerDagTestTaskHandle(d, "a", nil)
			b := registerDagTestTaskHandle(d, "b", nil)
			a.After(b)
			b.After(a)
		},
		func(err error) bool {
			var target *DagCycleError
			return errors.As(err, &target)
		})
}

func TestDagInvalidTriggerRuleError(t *testing.T) {
	exerciseDagRegistrationError(t,
		func(d *DagBuilder) {
			a := registerDagTestTaskHandle(d, "a", nil)
			a.TriggerRule(AllDone)
		},
		func(err error) bool {
			var target *DagInvalidTriggerRuleError
			return errors.As(err, &target)
		})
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
			_, err := Dag(ctx, "d", func(d *DagBuilder) error {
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
	assertDagOperationError(t, replayErr, "")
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

func TestDagOuterContextOperationFailsWithErrWrongContext(t *testing.T) {
	run := func(fake *fakeLambda, payload []byte, onReplay bool) error {
		t.Helper()
		var contextErr error
		var dagErr error
		handler := func(ctx Context, _ any) (string, error) {
			_, err := Dag(ctx, "d", func(d *DagBuilder) error {
				if onReplay {
					t.Fatal("register ran while replaying a failed DAG")
				}
				_, contextErr = Step(ctx, "outer", func(StepContext) (string, error) {
					return "unexpected", nil
				})
				return contextErr
			})
			if !onReplay && !errors.Is(contextErr, ErrWrongContext) {
				t.Fatalf("operation error = %v, want ErrWrongContext", contextErr)
			}
			dagErr = err
			return "", err
		}
		resp := invokeBatch(t, fake, payload, handler)
		assertFailed(t, resp)
		return dagErr
	}

	live := &fakeLambda{}
	liveErr := run(live, batchPayload(`null`), false)
	if !errors.Is(liveErr, ErrWrongContext) {
		t.Fatalf("live error = %v, want ErrWrongContext", liveErr)
	}
	assertNoTaskOperationEvents(t, live)

	replay := &fakeLambda{}
	replayErr := run(replay, batchPayload(`null`, mergeExplicitReplayOps(nil, updateBatch(t, live))...), true)
	if !errors.Is(replayErr, ErrWrongContext) {
		t.Fatalf("replay error = %v, want ErrWrongContext", replayErr)
	}
}

func TestDagErrorsReconstructFromErrorObject(t *testing.T) {
	errs := []error{
		&DagInvalidTaskNameError{Name: "d", TaskName: "bad-name"},
		&DagDuplicateTaskError{Name: "d", TaskName: "same"},
		&DagForeignDependencyError{Name: "d", TaskName: "b"},
		&DagCycleError{Name: "d", TaskName: "a"},
		&DagInvalidTriggerRuleError{Name: "d", TaskName: "a", Rule: AllDone},
		&DagRegistrationClosedError{Name: "d"},
	}
	for _, live := range errs {
		t.Run(reflect.TypeOf(live).Elem().Name(), func(t *testing.T) {
			obj := errorObjectFromRecord(recordOf(live))
			rebuilt := ErrorFromObject(obj)
			if reflect.TypeOf(rebuilt) != reflect.TypeOf(live) {
				t.Fatalf("rebuilt type = %T, want %T", rebuilt, live)
			}
			if rebuilt.Error() != live.Error() {
				t.Errorf("rebuilt message = %q, want %q", rebuilt.Error(), live.Error())
			}
			assertDagOperationError(t, rebuilt, awsString(obj.ErrorType))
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
					_, err := Dag(ctx, "d", func(d *DagBuilder) error {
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
	builder := dagcore.NewBuilder(nil, "d", "dag-1", nil, nil)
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
}

func TestDagDoesNotExportTaskOrStart(t *testing.T) {
	forbidden := map[string]bool{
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
	foundDag := false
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
					if decl.Name.Name == "Dag" {
						foundDag = true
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
	if !foundDag {
		t.Error("durable.Dag is not exported")
	}
}
