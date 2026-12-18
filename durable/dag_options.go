package durable

import "fmt"

// Option configures a DAG task. Native operation options implement it, so
// a caller can pass a step option such as [WithRetry] to a DAG step task.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type Option interface {
	applyTask(*taskOptions)
	applyStep(*stepOptions)
}

type taskOptions struct {
	runIf    func(Deps) bool
	stepOpts []StepOption
}

type taskOptionFunc struct {
	name  string
	apply func(*taskOptions)
}

func (f taskOptionFunc) applyTask(o *taskOptions) { f.apply(o) }

func (f taskOptionFunc) applyStep(o *stepOptions) {
	o.invalid = fmt.Errorf("durable: %s is only valid for DAG task registration", f.name)
}

// WithRunIf sets a synchronous predicate that the scheduler evaluates after
// the trigger rule and before the task starts. The predicate receives the
// resolved data dependencies. A false result skips the task.
//
// EXPERIMENTAL: this function is experimental and may be changed or removed
// in a future release.
func WithRunIf(predicate func(Deps) bool) Option {
	return taskOptionFunc{
		name: "WithRunIf",
		apply: func(o *taskOptions) {
			o.runIf = predicate
		},
	}
}
