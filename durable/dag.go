package durable

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/aws/aws-durable-execution-sdk-go/internal/dagcore"
)

// DagBuilder is the context a DAG registration function receives. The DAG
// entry point creates it, and the typed task methods in the internal dag
// package add tasks to it.
//
// Do not keep the DAG context or a task handle for registration after
// register returns. A task method or After called after that panics with
// *DagRegistrationClosedError.
//
// Do not catch errors from DAG task methods inside register. A caught
// registration error leaves the DAG in a state the SDK does not check.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type DagBuilder = dagcore.Builder

// TaskHandle identifies one registered task and carries its result type.
//
// After adds ordering-only dependencies. It returns the handle, so calls
// can chain. A call after registration closes panics with
// *DagRegistrationClosedError.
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
// Do not keep the DAG context or a task handle for registration after
// register returns. A task method or After called after that panics with
// *DagRegistrationClosedError.
//
// An error that register returns reaches the caller as a *ChildContextError,
// as it does for a RunInChildContext callback. The DAG registration errors
// keep their own types. DAG error type names are reserved, so a handler
// error type must not use them. A register error whose type is named like a
// DAG error, such as DagCycleError, reaches the caller as that DAG error.
//
// A task name allows only A-Z, a-z, 0-9, and _. A name built from an ID such
// as a UUID or an ARN must be mapped to those characters. The mapping must
// not map two different IDs to the same name. A duplicate name fails
// registration with DagDuplicateTaskError.
//
// Do not catch errors from DAG task methods inside register. A caught
// registration error leaves the DAG in a state the SDK does not check.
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

	// A task call through a stored reference after register returns throws
	// DagRegistrationClosedError at the call. The SDK records nothing on the
	// execution, so a caller that recovers the panic decides what happens.
	lateError := func() error {
		return &DagRegistrationClosedError{Name: name}
	}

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
			dagErrorFromInfo,
		)
		if register == nil {
			return nil, fmt.Errorf("durable: Dag %q: register must not be nil", name)
		}
		if registerErr := callDagRegister(builder, register); registerErr != nil {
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
	// record on the first run and on replay. A record that names a DAG
	// error type is rebuilt as that concrete type here; any other failure
	// keeps the child context error. A checkpoint failure or a suspension
	// reaches here unchanged.
	var childErr *ChildContextError
	if errors.As(err, &childErr) {
		if dagErr := dagErrorFromRecord(childErr); dagErr != nil {
			return nil, dagErr
		}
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
	// internal/dag.Dag passes only DagOption values, so a nil entry stays a
	// nil option and dag skips it.
	options := make([]DagOption, len(opts))
	for i, raw := range opts {
		options[i], _ = raw.(DagOption)
	}
	context, _ := ctx.(Context)
	return dag(context, name, register, options...)
}

// callDagRegister runs register and turns a DAG registration error panic
// into the DAG's failure. The blocking child-context path does not recover
// user panics, so without this recovery a task call would escape the DAG
// body, fail the handler with a plain panic error, and leave the DAG
// container with no terminal checkpoint. Other panics keep their existing
// behavior. A caller that recovers a registration error inside register
// decides what happens next; the SDK does not check that state.
//
// Registration closes on every exit from register, including a panic that
// is not a DAG error. Deferred calls run in reverse order, so the close
// runs after the recover call and also while that call re-panics. So a
// builder kept from a register that panicked rejects later task calls.
func callDagRegister(builder *DagBuilder, register func(*DagBuilder) error) (err error) {
	defer dagcore.CloseAndValidate(builder)
	defer func() {
		if r := recover(); r != nil {
			registrationErr, ok := r.(error)
			if !ok || !isDagError(registrationErr) {
				panic(r)
			}
			err = registrationErr
		}
	}()
	return register(builder)
}

// dagStartStep adapts the internal step starter to the explicit-ID path.
// The step runs with result type any, because internal/dag cannot pass its
// type parameter to the unexported generic step. newResult returns a
// pointer to a zero value of the task's result type. The step decodes its
// result into that pointer, so the stored value has the task's own type on
// the first run and on replay.
func dagStartStep(ctx any, taskID, name string, fn func(stepCtx any) (any, error), native any, newResult func() any) (any, error) {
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
	opts = append(append([]StepOption(nil), opts...), withStepResultType(newResult))
	return stepWithExplicitID[any](context, taskID, name, func(stepContext StepContext) (any, error) {
		return fn(stepContext)
	}, opts...)
}

// withStepResultType wraps the step's resolved serdes so a decode into an
// *any target decodes into newResult() instead. It must be the last
// option, so it wraps the serdes that the other options selected.
func withStepResultType(newResult func() any) StepOption {
	return stepOptionFunc(func(o *stepOptions) {
		o.serdes = typedResultSerdes{Serdes: o.serdes, newResult: newResult}
	})
}

// typedResultSerdes decodes an *any target through a pointer to the task's
// result type. The step runs with result type any, so every decode target
// is *any. Every other call goes to the wrapped serdes unchanged.
type typedResultSerdes struct {
	Serdes
	newResult func() any
}

func (s typedResultSerdes) Unmarshal(ctx context.Context, meta SerdesContext, data []byte, v any) error {
	target, _ := v.(*any)
	typed := s.newResult()
	if err := s.Serdes.Unmarshal(ctx, meta, data, typed); err != nil {
		return err
	}
	*target = reflect.ValueOf(typed).Elem().Interface()
	return nil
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
