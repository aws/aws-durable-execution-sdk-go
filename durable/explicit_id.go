package durable

import "time"

// operationIDSource claims the positional ID of one durable operation.
//
// The zero value is the normal counter source. An explicit source carries an
// ID supplied by the internal DAG path. An explicit claim refreshes replay
// mode from that ID and leaves the context's counter untouched, so the IDs of
// later normal operations do not depend on it.
type operationIDSource struct {
	explicit bool
	id       string
}

// counterIDSource returns the source of normal, counter-based operation IDs.
func counterIDSource() operationIDSource { return operationIDSource{} }

// explicitIDSource returns a source that runs one operation under id.
func explicitIDSource(id string) operationIDSource {
	return operationIDSource{explicit: true, id: id}
}

func (s operationIDSource) claim(ec *execContext, name, subType string) (string, error) {
	if s.explicit {
		return s.id, ec.claimExplicitOperation(name, subType, s.id)
	}
	return ec.claimOperation(name, subType)
}

// The functions below are the internal explicit-ID API. They run the existing
// operation handlers under a caller-supplied ID. Nothing here is exported;
// the DAG layer is the only caller.

func stepWithExplicitID[O any](ctx Context, id, name string, fn func(StepContext) (O, error), opts ...StepOption) (O, error) {
	return step(ctx, name, explicitIDSource(id), fn, opts...)
}

func waitWithExplicitID(ctx Context, id, name string, d time.Duration) error {
	return wait(ctx, name, explicitIDSource(id), d)
}

func invokeWithExplicitID[O, I any](ctx Context, id, name, functionID string, input I, opts ...InvokeOption) (O, error) {
	return invoke[O, I](ctx, name, functionID, input, explicitIDSource(id), opts...)
}

func waitForConditionWithExplicitID[S any](ctx Context, id, name string, check func(StepContext, S) (S, error), cfg ConditionConfig[S]) (S, error) {
	return waitForCondition(ctx, name, explicitIDSource(id), check, cfg)
}

func runInChildContextWithExplicitID[O any](ctx Context, id, name string, fn func(Context) (O, error), opts ...ChildOption) (O, error) {
	return runInChildContext(ctx, name, explicitIDSource(id), fn, opts...)
}

func mapWithExplicitID[I, O any](ctx Context, id, name string, items []I, fn func(ctx Context, item I, index int) (O, error), opts ...BatchOption) (BatchResult[O], error) {
	return mapBatch(ctx, name, explicitIDSource(id), items, fn, opts...)
}

func parallelWithExplicitID[O any](ctx Context, id, name string, branches []Branch[O], opts ...BatchOption) (BatchResult[O], error) {
	return parallel(ctx, name, explicitIDSource(id), branches, opts...)
}

// callbackWithExplicitID runs a native WaitForCallback operation under the
// caller-supplied ID. The WaitForCallback child context takes id directly, as
// map, parallel and child context do. The callback and submitter step keep
// their native shape and IDs below it, and the native operation supplies the
// SerDes, error and replay behavior.
func callbackWithExplicitID[O any](ctx Context, id, name string, submitter func(ctx StepContext, callbackID string) error, opts ...WaitForCallbackOption) (O, error) {
	return waitForCallback[O](ctx, name, explicitIDSource(id), submitter, opts...)
}
