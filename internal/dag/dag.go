package dag

import (
	"fmt"

	"github.com/aws/aws-durable-execution-sdk-go/durable"
	"github.com/aws/aws-durable-execution-sdk-go/internal/dagcore"
)

// Option configures a DAG task. Native operation options, such as
// durable.WithRetry, are valid Option values.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type Option = durable.Option

// AnyHandle is the non-generic view of a task handle.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type AnyHandle = durable.AnyHandle

// Deps holds the resolved data dependencies of a task callback.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type Deps = durable.Deps

// TaskHandle identifies one registered task.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type TaskHandle[T any] = durable.TaskHandle[T]

// TriggerRule decides when the scheduler starts a task.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type TriggerRule = durable.TriggerRule

const (
	// AllSuccess starts a task after every upstream task succeeded.
	//
	// EXPERIMENTAL: this constant is experimental and may be changed or
	// removed in a future release.
	AllSuccess = durable.AllSuccess

	// AllDone starts a task after every upstream task reached a terminal
	// state.
	//
	// EXPERIMENTAL: this constant is experimental and may be changed or
	// removed in a future release.
	AllDone = durable.AllDone

	// AllFailed starts a task after every upstream task failed.
	//
	// EXPERIMENTAL: this constant is experimental and may be changed or
	// removed in a future release.
	AllFailed = durable.AllFailed

	// AnyFailed starts a task after at least one upstream task failed.
	//
	// EXPERIMENTAL: this constant is experimental and may be changed or
	// removed in a future release.
	AnyFailed = durable.AnyFailed

	// AnySuccess starts a task after at least one upstream task succeeded.
	//
	// EXPERIMENTAL: this constant is experimental and may be changed or
	// removed in a future release.
	AnySuccess = durable.AnySuccess

	// NoneFailed starts a task after every upstream task completed without
	// failure.
	//
	// EXPERIMENTAL: this constant is experimental and may be changed or
	// removed in a future release.
	NoneFailed = durable.NoneFailed
)

// Dag runs a DAG registration as a child context. It is the entry point
// while the public durable.Dag export is withheld.
//
// EXPERIMENTAL: this function is experimental and may be changed or removed
// in a future release.
func Dag(
	ctx durable.Context,
	name string,
	register func(*durable.DagBuilder) error,
	opts ...durable.DagOption,
) (*durable.DagResult, error) {
	rawOpts := make([]any, len(opts))
	for i, opt := range opts {
		rawOpts[i] = opt
	}
	result, err := dagcore.DagEntry(ctx, name, register, rawOpts)
	if err != nil {
		return nil, err
	}
	dagResult, _ := result.(*durable.DagResult)
	return dagResult, nil
}

// Step registers a step task named name. deps supplies the task's data
// dependencies. fn receives the resolved dependencies first, including
// when there are none.
//
// Step returns a typed handle. A call after registration closed panics with
// a *durable.DagRegistrationClosedError.
//
// EXPERIMENTAL: this function is experimental and may be changed or removed
// in a future release.
func Step[T any](
	d *durable.DagBuilder,
	name string,
	deps []durable.AnyHandle,
	fn func(durable.Deps, durable.StepContext) (T, error),
	opts ...durable.Option,
) durable.TaskHandle[T] {
	rawOptions := append([]durable.Option(nil), opts...)
	state := dagcore.RegisterTask(d, dagcore.TaskSpec{
		Name:       name,
		Deps:       deps,
		RawOptions: rawOptions,
		Start: func(ctx any, taskID string, resolved dagcore.Deps, native any) (any, error) {
			return dagcore.StartStep(d, ctx, taskID, name, func(stepCtx any) (any, error) {
				stepContext, ok := stepCtx.(durable.StepContext)
				if !ok {
					return nil, fmt.Errorf("durable: DAG step %q received an invalid step context", name)
				}
				return fn(resolved, stepContext)
			}, native)
		},
	})
	return dagcore.NewHandle[T](state)
}
