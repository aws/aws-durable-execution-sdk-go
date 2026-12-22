package durable

import (
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/aws/aws-durable-execution-sdk-go/internal/dagcore"
)

// DagBuilder is the context a DAG registration function receives. The DAG
// entry point creates it, and the typed task methods in the internal dag
// package add tasks to it.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type DagBuilder = dagcore.Builder

// TaskHandle identifies one registered task and carries its result type.
//
// After adds ordering-only dependencies and TriggerRule sets the trigger
// rule. Both methods return the handle, so calls can chain. This release
// accepts only [AllSuccess].
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type TaskHandle[T any] = dagcore.Handle[T]

// AnyHandle is the non-generic view of a task handle. It is the element
// type of a task's dependency list.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type AnyHandle = dagcore.AnyHandle

// Deps holds the resolved values of a task's data dependencies.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type Deps = dagcore.Deps

// TriggerRule decides when the scheduler starts a task.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type TriggerRule = dagcore.TriggerRule

const (
	// AllSuccess starts a task after every upstream task succeeded.
	//
	// EXPERIMENTAL: this constant is experimental and may be changed or
	// removed in a future release.
	AllSuccess TriggerRule = dagcore.AllSuccess

	// AllDone starts a task after every upstream task reached a terminal
	// state.
	//
	// EXPERIMENTAL: this constant is experimental and may be changed or
	// removed in a future release.
	AllDone TriggerRule = dagcore.AllDone

	// AllFailed starts a task after every upstream task failed.
	//
	// EXPERIMENTAL: this constant is experimental and may be changed or
	// removed in a future release.
	AllFailed TriggerRule = dagcore.AllFailed

	// AnyFailed starts a task after at least one upstream task failed.
	//
	// EXPERIMENTAL: this constant is experimental and may be changed or
	// removed in a future release.
	AnyFailed TriggerRule = dagcore.AnyFailed

	// AnySuccess starts a task after at least one upstream task succeeded.
	//
	// EXPERIMENTAL: this constant is experimental and may be changed or
	// removed in a future release.
	AnySuccess TriggerRule = dagcore.AnySuccess

	// NoneFailed starts a task after every upstream task completed without
	// failure.
	//
	// EXPERIMENTAL: this constant is experimental and may be changed or
	// removed in a future release.
	NoneFailed TriggerRule = dagcore.NoneFailed
)

// DagOption configures a DAG operation.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type DagOption interface {
	applyDag(*dagOptions)
}

type dagOptions struct{}

// DagResult is the result of a DAG operation. The scheduler task fills it.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type DagResult struct{}

// errDagNotImplemented is the placeholder failure until the scheduler is
// implemented. It is internal and disappears when the scheduler lands.
var errDagNotImplemented = errors.New("durable: DAG scheduling is not implemented")

// dag runs a DAG registration as a child context with SubType Dag. In this
// release registration is validated and then the DAG fails with an internal
// not-implemented error. No task operation runs.
//
// Inside register and inside a task, use only d and the context the task
// receives. An operation on an outer context returns ErrWrongContext.
//
// EXPERIMENTAL: this function is experimental and may be changed or removed
// in a future release.
func dag(
	ctx Context,
	name string,
	register func(*DagBuilder) error,
	opts ...DagOption,
) (*DagResult, error) {
	ec, ok := ctx.(*execContext)
	if !ok {
		return nil, fmt.Errorf("durable: Dag %q: Context was not created by the SDK", name)
	}
	var options dagOptions
	for _, opt := range opts {
		if opt != nil {
			opt.applyDag(&options)
		}
	}

	// ended is set once the DAG operation returns. A task call through a
	// stored reference after that has no DAG left to fail, so it records
	// the error on the execution, which then fails even if the caller
	// recovers the panic.
	var ended atomic.Bool
	lateError := func() error {
		err := &DagRegistrationClosedError{Name: name}
		if ended.Load() {
			ec.state.recordFatal(err)
		}
		return err
	}
	defer ended.Store(true)

	_, err := runInChildContext(ec, name, counterIDSource(), func(child Context) (any, error) {
		childEC, ok := child.(*execContext)
		if !ok {
			return nil, fmt.Errorf("durable: Dag %q: child context was not created by the SDK", name)
		}
		builder := dagcore.NewBuilder(
			child,
			name,
			childEC.ids.prefix,
			dagStartStep,
			lateError,
		)
		if register == nil {
			return nil, fmt.Errorf("durable: Dag %q: register must not be nil", name)
		}
		registerErr := callDagRegister(builder, register)
		dagcore.CloseAndValidate(builder)
		if registerErr != nil {
			return nil, registerErr
		}
		for _, taskName := range dagcore.TaskNames(builder) {
			raw := dagcore.TaskRawOptions(builder, taskName)
			var taskOpts taskOptions
			if raw != nil {
				taskOptionValues, ok := raw.([]Option)
				if !ok {
					return nil, fmt.Errorf("durable: Dag %q task %q has invalid options", name, taskName)
				}
				for _, opt := range taskOptionValues {
					if opt != nil {
						opt.applyTask(&taskOpts)
					}
				}
			}
			dagcore.SetTaskConfig(builder, taskName, taskOpts.runIf, taskOpts.stepOpts)
		}
		if info := dagcore.RegistrationError(builder); info != nil {
			return nil, dagErrorFromInfo(info)
		}
		return nil, errDagNotImplemented
	}, WithChildSubType(OperationSubTypeDag))
	if err == nil {
		return nil, nil
	}
	// RunInChildContext builds a ChildContextError from the same failure
	// record on the first run and on replay. A recorded DAG error stays
	// matchable as its concrete type; any other failure keeps the child
	// context error. A checkpoint failure or a suspension reaches here
	// unchanged.
	var childErr *ChildContextError
	if errors.As(err, &childErr) && childErr.Err != nil && isDagError(childErr.Err) {
		return nil, childErr.Err
	}
	return nil, err
}

// init installs the internal entry hook. internal/dagcore cannot import
// durable, so the hook passes the context and options as any values.
func init() {
	dagcore.DagEntry = runDAG
}

// runDAG adapts the internal dagcore hook to the unexported entry point.
func runDAG(ctx any, name string, register func(*DagBuilder) error, opts []any) (any, error) {
	options := make([]DagOption, len(opts))
	for i, raw := range opts {
		if raw == nil {
			continue
		}
		option, ok := raw.(DagOption)
		if !ok {
			return nil, fmt.Errorf("durable: Dag %q: invalid option type %T", name, raw)
		}
		options[i] = option
	}
	context, _ := ctx.(Context)
	return dag(context, name, register, options...)
}

// callDagRegister runs register and turns a late-registration panic into
// the DAG's failure. The blocking child-context path does not recover user
// panics, so without this recovery a late dag.Step or handle call would
// escape the DAG body, fail the handler with a plain panic error, and leave
// the DAG container with no terminal checkpoint. Other panics keep their
// existing behavior.
func callDagRegister(builder *DagBuilder, register func(*DagBuilder) error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			closed, ok := r.(*DagRegistrationClosedError)
			if !ok {
				panic(r)
			}
			err = closed
		}
	}()
	return register(builder)
}

// dagStartStep adapts the internal step starter to the explicit-ID path.
func dagStartStep(ctx any, taskID, name string, fn func(stepCtx any) (any, error), native any) (any, error) {
	context, ok := ctx.(Context)
	if !ok {
		return nil, fmt.Errorf("durable: DAG step %q: Context was not created by the SDK", name)
	}
	var opts []StepOption
	if native != nil {
		opts, ok = native.([]StepOption)
		if !ok {
			return nil, fmt.Errorf("durable: DAG step %q has invalid native options", name)
		}
	}
	return stepWithExplicitID[any](context, taskID, name, func(stepContext StepContext) (any, error) {
		return fn(stepContext)
	}, opts...)
}

// Get returns the result of a successful data dependency. A failed
// dependency returns an error that wraps its native error. A skipped
// dependency returns an error that matches [ErrTaskSkipped].
//
// EXPERIMENTAL: this function is experimental and may be changed or removed
// in a future release.
func Get[T any](deps Deps, h TaskHandle[T]) (T, error) {
	var zero T
	name := dagcore.TaskName(h)
	outcome, ok := dagcore.LookupDep(deps, h)
	if !ok {
		return zero, fmt.Errorf("durable: task %q has no result", name)
	}
	switch outcome.Status {
	case dagcore.DepStatusSucceeded:
		if outcome.Value == nil {
			return zero, nil
		}
		value, ok := outcome.Value.(T)
		if !ok {
			return zero, fmt.Errorf("durable: task %q result has type %T", name, outcome.Value)
		}
		return value, nil
	case dagcore.DepStatusFailed:
		if outcome.Err != nil {
			return zero, fmt.Errorf("durable: task %q failed: %w", name, outcome.Err)
		}
		return zero, fmt.Errorf("durable: task %q failed", name)
	case dagcore.DepStatusSkipped:
		if outcome.SkipReason != "" {
			return zero, fmt.Errorf("durable: task %q was skipped: %s: %w", name, outcome.SkipReason, ErrTaskSkipped)
		}
		return zero, fmt.Errorf("durable: task %q was skipped: %w", name, ErrTaskSkipped)
	default:
		return zero, fmt.Errorf("durable: task %q has no terminal result", name)
	}
}
