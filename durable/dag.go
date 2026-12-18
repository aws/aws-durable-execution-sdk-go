package durable

import (
	"errors"
	"fmt"
	"strings"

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

// TriggerRuleAllSuccess is an alias for [AllSuccess].
//
// EXPERIMENTAL: this constant is experimental and may be changed or removed
// in a future release.
const TriggerRuleAllSuccess = AllSuccess

// TriggerRuleAllDone is an alias for [AllDone].
//
// EXPERIMENTAL: this constant is experimental and may be changed or removed
// in a future release.
const TriggerRuleAllDone = AllDone

// TriggerRuleAllFailed is an alias for [AllFailed].
//
// EXPERIMENTAL: this constant is experimental and may be changed or removed
// in a future release.
const TriggerRuleAllFailed = AllFailed

// TriggerRuleAnyFailed is an alias for [AnyFailed].
//
// EXPERIMENTAL: this constant is experimental and may be changed or removed
// in a future release.
const TriggerRuleAnyFailed = AnyFailed

// TriggerRuleAnySuccess is an alias for [AnySuccess].
//
// EXPERIMENTAL: this constant is experimental and may be changed or removed
// in a future release.
const TriggerRuleAnySuccess = AnySuccess

// TriggerRuleNoneFailed is an alias for [NoneFailed].
//
// EXPERIMENTAL: this constant is experimental and may be changed or removed
// in a future release.
const TriggerRuleNoneFailed = NoneFailed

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

// errDagNotImplemented is the single T2 placeholder failure. It is internal
// and disappears when the scheduler lands.
var errDagNotImplemented = errors.New("durable: DAG scheduling is not implemented")

// Dag runs a DAG registration as a child context with SubType Dag. In this
// release registration is validated and then the DAG fails with an internal
// not-implemented error. No task operation runs.
//
// EXPERIMENTAL: this function is experimental and may be changed or removed
// in a future release.
func Dag(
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

	var bodyErr error
	_, err := runInChildContext(ec, name, counterIDSource(), func(child Context) (any, error) {
		childEC, ok := child.(*execContext)
		if !ok {
			bodyErr = fmt.Errorf("durable: Dag %q: child context was not created by the SDK", name)
			return nil, bodyErr
		}
		builder := dagcore.NewBuilder(
			child,
			name,
			childEC.ids.prefix,
			dagStartStep,
			func() error { return &DagRegistrationClosedError{Name: name} },
		)
		if register == nil {
			bodyErr = fmt.Errorf("durable: Dag %q: register must not be nil", name)
			return nil, bodyErr
		}
		if err := register(builder); err != nil {
			bodyErr = err
			return nil, err
		}
		for _, taskName := range dagcore.TaskNames(builder) {
			raw := dagcore.TaskRawOptions(builder, taskName)
			var taskOpts taskOptions
			if raw != nil {
				taskOptionValues, ok := raw.([]Option)
				if !ok {
					bodyErr = fmt.Errorf("durable: Dag %q task %q has invalid options", name, taskName)
					return nil, bodyErr
				}
				for _, opt := range taskOptionValues {
					if opt != nil {
						opt.applyTask(&taskOpts)
					}
				}
			}
			dagcore.SetTaskConfig(builder, taskName, taskOpts.runIf, taskOpts.stepOpts)
		}
		dagcore.CloseAndValidate(builder)
		if info := dagcore.RegistrationError(builder); info != nil {
			bodyErr = dagErrorFromInfo(info)
			return nil, bodyErr
		}
		bodyErr = errDagNotImplemented
		return nil, bodyErr
	}, withInternalChildSubType(OperationSubTypeDag))

	// The live run has the exact error value the registration produced.
	// Returning it here also preserves sentinel identity for ErrWrongContext.
	if bodyErr != nil {
		if bodyErr == errDagNotImplemented {
			return nil, errDagNotImplemented
		}
		return nil, bodyErr
	}
	if err == nil {
		return nil, nil
	}

	// Replay runs no registration body. The DAG container's checkpoint
	// carries the original error, and the child-context error rebuilds it.
	var childErr *ChildContextError
	if errors.As(err, &childErr) {
		if childErr.Message == errDagNotImplemented.Error() {
			return nil, errDagNotImplemented
		}
		if childErr.Err != nil && isDagError(childErr.Err) {
			return nil, childErr.Err
		}
		if strings.HasPrefix(childErr.Message, ErrWrongContext.Error()) {
			return nil, &recordedContextUsageError{message: childErr.Message}
		}
	}
	return nil, err
}

// dagStartStep adapts the internal step starter to the T1 explicit-ID path.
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
		return zero, &TaskSkippedError{TaskName: name, Reason: SkipReason(outcome.SkipReason)}
	default:
		return zero, fmt.Errorf("durable: task %q has no terminal result", name)
	}
}

// recordedContextUsageError preserves the checkpointed message of a context
// usage failure while keeping ErrWrongContext matchable on replay.
type recordedContextUsageError struct {
	message string
}

func (e *recordedContextUsageError) Error() string { return e.message }
func (e *recordedContextUsageError) Unwrap() error { return ErrWrongContext }
