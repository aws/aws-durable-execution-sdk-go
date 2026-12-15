package durable

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"
)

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

// callbackWithExplicitID runs a callback task. The outer container takes id
// and records SubType Callback. Its body is the native WaitForCallback
// operation, so the inner context, callback, and submitter step keep their
// native shape.
//
// The outer container carries the bytes the external system submitted, as a
// native WaitForCallback context does. The inner WaitForCallback is forced to
// RawSerdes, and the caller's callback result serdes runs once on the outer
// container's raw payload. So a handler-default serdes that cannot encode the
// result type does not fail an explicit-ID callback that a native
// WaitForCallback completes.
func callbackWithExplicitID[O any](ctx Context, id, name string, submitter func(ctx StepContext, callbackID string) error, opts ...WaitForCallbackOption) (O, error) {
	var zero O
	ec, ok := ctx.(*execContext)
	if !ok {
		return zero, fmt.Errorf("durable: WaitForCallback %q: Context was not created by the SDK", name)
	}

	if err := ec.claimExplicitOperation(name, OperationSubTypeCallback, id); err != nil {
		return zero, err
	}

	callbackOpts := callbackOptions{}
	for _, o := range opts {
		o.applyWaitForCallback(&callbackOpts)
	}
	resultSerdes := callbackDeserializerForOptions(ec, callbackOpts)

	// The inner WaitForCallback keeps the submitted bytes raw. The
	// per-operation serdes is appended last so it overrides the caller's
	// WithCallbackSerdes and the handler-level WithCallbackDeserializer.
	// The result serdes runs once, at the outer container below.
	innerOpts := make([]WaitForCallbackOption, 0, len(opts)+1)
	innerOpts = append(innerOpts, opts...)
	innerOpts = append(innerOpts, WithCallbackSerdes(RawSerdes))

	var innerErr error
	options := childOptions{
		serdes: explicitCallbackResultSerdes[O]{result: resultSerdes},
		errorMapper: func(childErr *ChildContextError) error {
			// The body ran in this invocation, so its error is the exact
			// error the native WaitForCallback returned. Replay does not run
			// the body, so innerErr is nil there and the checkpointed
			// records rebuild the error.
			if innerErr != nil {
				return innerErr
			}
			return callbackOuterFailure[O](ec, resultSerdes, id, name, childErr)
		},
	}
	out, err := runClaimedChild(ec, id, name, OperationSubTypeCallback, nil, options,
		func(childCtx Context) (explicitCallbackResult[O], error) {
			raw, err := WaitForCallback[json.RawMessage](childCtx, name, submitter, innerOpts...)
			if err != nil {
				innerErr = err
			}
			return explicitCallbackResult[O]{raw: raw}, err
		})
	ec.observeOutcome(id, err)
	return out.value, err
}

// explicitCallbackResult is the body result of an explicit-ID callback's
// outer container. raw is the payload the external system submitted, which
// the container records. value is raw decoded with the callback result
// serdes.
type explicitCallbackResult[O any] struct {
	raw   json.RawMessage
	value O
}

// explicitCallbackResultSerdes keeps an explicit-ID callback's outer
// container on the native WaitForCallback layering: the container stores the
// submitted bytes unchanged, and the callback result serdes runs once when
// those bytes are read back, on the live run and on replay.
//
// Marshal ignores the decoded value and returns the submitted bytes. Unmarshal
// applies the result serdes to them. An empty submission returns the zero
// value without calling the serdes, as WaitForCallback does.
type explicitCallbackResultSerdes[O any] struct {
	result Serdes
}

func (s explicitCallbackResultSerdes[O]) Marshal(_ context.Context, _ SerdesContext, v any) ([]byte, error) {
	r, ok := v.(explicitCallbackResult[O])
	if !ok {
		return nil, fmt.Errorf("durable: explicit callback result serdes: Marshal got %T, want the callback's raw result", v)
	}
	return []byte(r.raw), nil
}

func (s explicitCallbackResultSerdes[O]) Unmarshal(ctx context.Context, meta SerdesContext, data []byte, v any) error {
	r, ok := v.(*explicitCallbackResult[O])
	if !ok {
		return fmt.Errorf("durable: explicit callback result serdes: Unmarshal got %T, want the callback's raw result", v)
	}
	r.raw = json.RawMessage(bytes.Clone(data))
	if len(data) == 0 {
		var zero O
		r.value = zero
		return nil
	}
	return s.result.Unmarshal(ctx, meta, data, &r.value)
}

// callbackOuterFailure rebuilds the error of an explicit-ID callback
// container. The native WaitForCallback context is the container's first
// child, so its checkpointed state decides how to rebuild the error.
//
// A FAILED inner context records a callback timeout, an external failure, or
// a submitter failure. wfcbFailedError rebuilds those from the inner callback
// and submitter records. A SUCCEEDED inner context means the callback itself
// succeeded and only the result deserializer failed. The submitted bytes are
// checkpointed on the inner context, so decoding them with the same serdes
// returns the same error the native WaitForCallback returns on its live run
// and on replay. childErr covers failures that happened before the inner
// context recorded anything.
func callbackOuterFailure[O any](ec *execContext, resultSerdes Serdes, outerID, name string, childErr *ChildContextError) error {
	innerID := flatItemID(outerID, 0)
	if op := ec.state.get(innerID); op != nil {
		switch op.status {
		case statusFailed:
			return wfcbFailedError(ec, op, innerID, name)
		case statusSucceeded:
			return callbackResultFailure[O](ec, resultSerdes, outerID, name, op, childErr)
		}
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

// callbackResultFailure rebuilds the result deserialization error of a
// WaitForCallback context that checkpointed SUCCEEDED. The native operation
// decodes the same bytes with the same serdes on its replay path, so the
// error matches. A decode that unexpectedly succeeds leaves childErr as the
// only record of the failure.
func callbackResultFailure[O any](ec *execContext, resultSerdes Serdes, id, name string, op *operation, childErr *ChildContextError) error {
	if op.childCtx == nil {
		return childErr
	}
	_, err := decodeWaitForCallbackResult[O](ec, resultSerdes, id, name, []byte(op.childCtx.result))
	if err != nil {
		return err
	}
	return childErr
}
