package durable

import (
	"fmt"
	"time"
)

// operationIDSource claims the positional ID of one durable operation.
//
// The zero value is the normal counter source. An explicit source carries an
// ID supplied by the T1 internal DAG path. An explicit claim refreshes replay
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

// The functions below are the T1 internal explicit-ID API. They run the
// existing operation handlers under a caller-supplied ID. Nothing here is
// exported; the DAG layer is the only caller.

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

// callbackWithExplicitID runs a callback task. The outer container takes id
// and records SubType Callback. Its body is the native WaitForCallback
// operation, so the inner context, callback, and submitter step keep the
// native shape of section 7.3 of the DAG spec.
func callbackWithExplicitID[O any](ctx Context, id, name string, submitter func(ctx StepContext, callbackID string) error, opts ...WaitForCallbackOption) (O, error) {
	var zero O
	ec, ok := ctx.(*execContext)
	if !ok {
		return zero, fmt.Errorf("durable: WaitForCallback %q: Context was not created by the SDK", name)
	}

	if err := ec.claimExplicitOperation(name, OperationSubTypeCallback, id); err != nil {
		return zero, err
	}

	options := childOptions{
		serdes: ec.serdesDefaults().serdes,
		errorMapper: func(childErr *ChildContextError) error {
			return callbackOuterFailure(ec, id, name, childErr)
		},
	}
	out, err := runClaimedChild(ec, id, name, OperationSubTypeCallback, nil, options,
		func(childCtx Context) (O, error) {
			return WaitForCallback[O](childCtx, name, submitter, opts...)
		})
	ec.observeOutcome(id, err)
	return out, err
}

// callbackOuterFailure rebuilds the error of an explicit-ID callback
// container. The native WaitForCallback context is the container's first
// child, so its own record and its callback and submitter operations rebuild
// the callback error with its callback ID and subtype, exactly as a
// standalone WaitForCallback does on replay. childErr covers failures that
// happened before the inner context recorded anything.
func callbackOuterFailure(ec *execContext, outerID, name string, childErr *ChildContextError) error {
	innerID := flatItemID(outerID, 0)
	if op := ec.state.get(innerID); op != nil {
		return wfcbFailedError(ec, op, innerID, name)
	}
	rec := errorRecord{
		errType:    childErr.ErrorType,
		message:    childErr.Message,
		data:       childErr.ErrorData,
		stackTrace: childErr.StackTrace,
	}
	switch childErr.ErrorType {
	case "CallbackTimeoutError", legacyCallbackTimeoutType, legacyCallbackHeartbeatType:
		return newCallbackTimeoutError(name, "", rec)
	case "CallbackExternalError", "CallbackError":
		return newCallbackExternalError(name, "", rec)
	case "CallbackSubmitterError":
		return newCallbackSubmitterError(name, "", rec)
	}
	return childErr
}
