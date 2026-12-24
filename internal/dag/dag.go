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

// TaskHandle identifies one registered task. A call to After after
// registration closes panics with a *durable.DagRegistrationClosedError.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type TaskHandle[T any] = durable.TaskHandle[T]

// Dag runs a DAG registration as a child context. It is the entry point
// while the public durable.Dag export is withheld.
//
// Do not keep the DAG context or a task handle for registration after
// register returns. A task method or After called after that panics with a
// *durable.DagRegistrationClosedError.
//
// An error that register returns reaches the caller as a
// *durable.ChildContextError, as it does for a durable.RunInChildContext
// callback. The DAG registration errors keep their own types. DAG error type
// names are reserved, so a handler error type must not use them. A register
// error whose type is named like a DAG error, such as DagCycleError, reaches
// the caller as that DAG error.
//
// A task name allows only A-Z, a-z, 0-9, and _. A name built from an ID such
// as a UUID or an ARN must be mapped to those characters. The mapping must
// not map two different IDs to the same name. A duplicate name fails
// registration with a *durable.DagDuplicateTaskError.
//
// Do not catch errors from DAG task methods inside register. A caught
// registration error leaves the DAG in a state the SDK does not check.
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
// a *durable.DagRegistrationClosedError. An invalid name, a duplicate name,
// or a foreign dependency panics at the call with the corresponding
// registration error.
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
			}, native, func() any { return new(T) })
		},
	})
	return dagcore.NewHandle[T](state)
}
