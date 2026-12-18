package durable

// Option configures a DAG task. Native operation options implement it, so
// a caller can pass a step option such as [WithRetry] to a DAG step task.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type Option interface {
	applyTask(*taskOptions)
}

type taskOptions struct {
	runIf    func(Deps) bool
	stepOpts []StepOption
}

type taskOptionFunc struct {
	apply func(*taskOptions)
}

func (f taskOptionFunc) applyTask(o *taskOptions) { f.apply(o) }

// WithRunIf sets a synchronous predicate that the scheduler evaluates after
// the trigger rule and before the task starts. The predicate receives the
// resolved data dependencies. A false result skips the task.
//
// EXPERIMENTAL: this function is experimental and may be changed or removed
// in a future release.
func WithRunIf(predicate func(Deps) bool) Option {
	return taskOptionFunc{
		apply: func(o *taskOptions) {
			o.runIf = predicate
		},
	}
}
