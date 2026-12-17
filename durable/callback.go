package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// Callback is a pending callback operation. It carries the identifier that
// an external system uses to submit a result, and it settles when the
// submission arrives or the timeout elapses.
//
// The only way to wait on a Callback is [Callback.Result]. Like [Future],
// a Callback exposes no channel, because a select over settle signals is
// not replay-safe.
type Callback[O any] struct {
	id     string
	future *Future[O]
}

// ID returns the callback identifier to hand to the external system.
func (c *Callback[O]) ID() string {
	return c.id
}

// Result blocks until the external system submits a result or the timeout
// elapses, then returns the outcome. Failures are returned as a
// [*CallbackExternalError] or a [*CallbackTimeoutError]; both match
// [*CallbackError].
//
// The callback starts being watched at the first call. When a checkpoint
// response or a status poll reports the callback finished while other work
// of the handler is still running, Result returns its outcome in the same
// invocation. The first poll is sent one second after Result blocks. When
// nothing else can make progress, the invocation ends, and Result returns
// the suspension signal, which must be returned unchanged.
//
// ctx is the context of the code that reads the outcome, as for
// [Future.Result]: when the previous invocation did not have the outcome,
// ctx stops replaying.
func (c *Callback[O]) Result(ctx Context) (O, error) {
	return c.future.Result(ctx)
}

// CreateCallback creates a callback that an external system completes with
// the SendDurableExecutionCallbackSuccess or
// SendDurableExecutionCallbackFailure APIs. The returned callback exposes
// the identifier to hand off and the settled result.
//
// The submitted payload is deserialized into O with, in order of
// precedence, the per-operation [WithCallbackSerdes], the handler-level
// [WithCallbackDeserializer], or [RawSerdes]. RawSerdes returns the
// submitted bytes unchanged, matching the other Durable Execution SDKs: a
// payload of "approved" with its quotes returns the string "approved" with
// its quotes, and a payload of 42 returns the string 42. So the default
// supports an O of string, []byte, or [encoding/json.RawMessage]. Any other
// O fails with a [*SerdesError]. To decode the payload as JSON, pass
// WithCallbackSerdes(JSONSerdes). The handler-level [Serdes] set with
// [WithSerdes] does not apply to callback payloads.
//
// CreateCallback accepts only [CallbackOption] values. Options that
// configure the submitter step of [WaitForCallback], such as
// [WithSubmitterRetry], have no effect here and do not compile.
func CreateCallback[O any](ctx Context, name string, opts ...CallbackOption) (*Callback[O], error) {
	ec, ok := ctx.(*execContext)
	if !ok {
		return nil, fmt.Errorf("durable: CreateCallback %q: Context was not created by the SDK", name)
	}

	options := callbackOptions{}
	for _, o := range opts {
		o.applyCallback(&options)
	}
	subType, err := resolveOperationSubType("CreateCallback", name, "WithCallbackSubType", options.subType, OperationSubTypeCallback)
	if err != nil {
		return nil, err
	}
	options.subType = subType

	id, err := ec.claimOperation(name, options.subType)
	if err != nil {
		return nil, err
	}
	cb, err := createClaimedCallback[O](ec, id, name, options)
	if cb != nil {
		cb.future.bind(ec.state, id)
	}
	return cb, err
}

// createClaimedCallback is [CreateCallback] for a callback whose operation
// ID id is already claimed on ec.
func createClaimedCallback[O any](ec *execContext, id, name string, options callbackOptions) (*Callback[O], error) {
	op := ec.state.get(id)
	if err := validateReplayConsistency(op, string(OperationTypeCallback), options.subType, name); err != nil {
		return nil, err
	}
	if ec.unfinishedInSucceededContext(op) {
		// The callback was still unresolved when the enclosing context's
		// result was recorded. Do not checkpoint and do not commit the
		// invocation to PENDING: return a callback whose future settles
		// only if the invocation suspends.
		callbackID := ""
		if op != nil && op.callback != nil {
			callbackID = op.callback.callbackID
		}
		return &Callback[O]{id: callbackID, future: newUnfinishedReplayFuture[O](ec.suspend)}, nil
	}
	if op != nil {
		serdes := callbackDeserializerForOptions(ec, options)
		// A callback settles outside the SDK: an external system resolves
		// it between invocations. dispatchReplayedEnd dispatches the end
		// of a settled callback only in the first invocation that
		// observes the outcome. An in-flight callback is re-entered: its
		// start was dispatched by the invocation that created it, so the
		// start is replayed.
		info := ec.operationHookInfo(id, name, string(OperationTypeCallback), options.subType, true)
		info.StartTimestamp = op.startTimestamp
		switch op.status {
		case statusSucceeded:
			// The callback settled when the checkpoint recorded it, so
			// its end is dispatched before the result is deserialized: a
			// failing result Serdes does not suppress it.
			if op.callback != nil {
				info.Result = op.callback.result
			}
			info.EndTimestamp = op.endTimestamp
			dispatchReplayedEnd(ec, id, info, PluginOperationSucceeded)
			cb := resolveCallbackSuccess[O](ec, op, id, name, serdes, ec.serdesCtx(id))
			return cb, nil

		case statusFailed, statusTimedOut:
			cb, cbErr := resolveCallbackFailure[O](op, name)
			info.Error = cbErr
			info.EndTimestamp = op.endTimestamp
			dispatchReplayedEnd(ec, id, info, toPluginOperationStatus(op.status))
			return cb, nil

		case statusStarted, statusPending:
			// Callback is in flight; its future starts watching it
			// when Result is first called. The start is replayed; the
			// end belongs to the invocation that observes the settled
			// callback.
			dispatchOperationStart(ec, info, toPluginOperationStatus(op.status))
			callbackID := ""
			if op.callback != nil {
				callbackID = op.callback.callbackID
			}
			fut := newPendingCallbackFuture(ec, id, func(settled *operation) (O, error) {
				return observeCallbackOutcome[O](ec, settled, id, name, serdes, info)
			})
			return &Callback[O]{id: callbackID, future: fut}, nil

		default:
			return nil, fmt.Errorf("durable: callback %q: unexpected checkpointed status %s", name, op.status)
		}
	}

	// First invocation: checkpoint START.
	update := callbackUpdate(ec, id, name, options.subType, OperationActionStart)
	cbOpts, cbErr := buildCallbackOptions(options)
	if cbErr != nil {
		return nil, fmt.Errorf("durable: CreateCallback %q: %w", name, cbErr)
	}
	update.CallbackOptions = cbOpts
	if err := ec.checkpointer.checkpoint(ec, []OperationUpdate{update}); err != nil {
		if errors.Is(err, errCheckpointTerminated) {
			return nil, errSuspendExecution
		}
		return nil, err
	}

	// After checkpointing START, the backend assigns a CallbackId and
	// returns it in the checkpoint response (merged into state). Read it
	// so the submitter step (in WaitForCallback) can use it.
	callbackID := ""
	created := ec.state.get(id)
	if created != nil && created.callback != nil {
		callbackID = created.callback.callbackID
	}

	// The callback is recorded. Its start timestamp comes from the
	// checkpoint response when the response carried the record, else from
	// the clock. The end is dispatched by the invocation that observes
	// the callback settled.
	info := ec.operationHookInfo(id, name, string(OperationTypeCallback), options.subType, false)
	info.StartTimestamp = checkpointedStartTime(created)
	dispatchOperationStart(ec, info, PluginOperationStarted)

	// Return a callback whose future starts watching it at the first
	// Result call. This lets WaitForCallback run the submitter step
	// between CreateCallback and cb.Result(ctx) in the same invocation.
	serdes := callbackDeserializerForOptions(ec, options)
	fut := newPendingCallbackFuture(ec, id, func(settled *operation) (O, error) {
		return observeCallbackOutcome[O](ec, settled, id, name, serdes, info)
	})

	return &Callback[O]{id: callbackID, future: fut}, nil
}

// WaitForCallback creates a callback, runs submitter to deliver the
// callback identifier to an external system, and blocks until the system
// submits a result or the timeout elapses. Failures are returned as a
// [*CallbackExternalError], a [*CallbackTimeoutError], or, when the
// submitter step fails, a [*CallbackSubmitterError]; all match
// [*CallbackError].
//
// Internally WaitForCallback wraps a child context containing a callback
// and a submitter step, matching the WaitForCallback wire shape used by
// all SDK implementations.
//
// The inner callback and the child context both store the submitted bytes
// unchanged. The callback result serializer runs once, at the
// WaitForCallback operation, on the first run and on replay alike. It is,
// in order of precedence, the per-operation [WithCallbackSerdes], the
// handler-level [WithCallbackDeserializer], or [RawSerdes], which returns
// the submitted bytes unchanged, matching the other Durable Execution SDKs.
// To decode the payload as JSON, pass WithCallbackSerdes(JSONSerdes). A
// serializer that fails to deserialize fails WaitForCallback with a
// [*SerdesError] whose Operation is name.
//
// WaitForCallback accepts every [CallbackOption]. The timeout and heartbeat
// timeout apply to the callback it creates, and the serializer applies at
// the WaitForCallback operation. It also accepts [WaitForCallbackOption]
// values such as [WithSubmitterRetry] that configure the submitter step.
func WaitForCallback[O any](ctx Context, name string, submitter func(ctx StepContext, callbackID string) error, opts ...WaitForCallbackOption) (O, error) {
	return waitForCallback[O](ctx, name, counterIDSource(), submitter, opts...)
}

// waitForCallback is [WaitForCallback] with the ID source selected by the
// caller. The public API uses the context's counter. The internal explicit-ID
// API passes the ID supplied by the DAG layer, so the WaitForCallback child
// context takes that ID directly and the inner callback and submitter step
// keep their native IDs below it.
func waitForCallback[O any](ctx Context, name string, ids operationIDSource, submitter func(ctx StepContext, callbackID string) error, opts ...WaitForCallbackOption) (O, error) {
	var zero O
	ec, ok := ctx.(*execContext)
	if !ok {
		return zero, fmt.Errorf("durable: WaitForCallback %q: Context was not created by the SDK", name)
	}

	options := callbackOptions{}
	for _, o := range opts {
		o.applyWaitForCallback(&options)
	}
	subType, err := resolveOperationSubType("WaitForCallback", name, "WithCallbackSubType", options.subType, OperationSubTypeCallback)
	if err != nil {
		return zero, err
	}
	options.subType = subType

	// WaitForCallback is a child context (SubType WaitForCallback) that:
	// 1. Creates an inner callback (no name)
	// 2. Runs the submitter as a step passing the callbackID
	// 3. Returns the callback result
	//
	// We use the RunInChildContext machinery but with our own subtype.
	id, err := ids.claim(ec, name, OperationSubTypeWaitForCallback)
	if err != nil {
		return zero, err
	}
	out, err := runClaimedWaitForCallback[O](ec, id, name, submitter, options)
	ec.observeOutcome(id, err)
	return out, err
}

// runClaimedWaitForCallback is [WaitForCallback] for an operation whose ID
// id is already claimed on ec.
func runClaimedWaitForCallback[O any](ec *execContext, id, name string, submitter func(ctx StepContext, callbackID string) error, options callbackOptions) (O, error) {
	var zero O
	// The child context records the submitted bytes unchanged. The result
	// serdes converts them into O on the first run and on replay alike, so
	// both runs return the same value.
	serdes := callbackDeserializerForOptions(ec, options)

	op := ec.state.get(id)
	if err := validateReplayConsistency(op, string(OperationTypeContext), OperationSubTypeWaitForCallback, name); err != nil {
		return zero, err
	}
	if ec.unfinishedInSucceededContext(op) {
		return zero, ec.parkUnfinishedReplay(op, id, string(OperationTypeContext), OperationSubTypeWaitForCallback, name)
	}

	// Terminal states: the whole WaitForCallback context is settled.
	if op != nil {
		switch op.status {
		case statusSucceeded:
			if op.childCtx == nil {
				return zero, fmt.Errorf("durable: WaitForCallback %q: checkpointed SUCCEEDED has no context details", name)
			}
			// The end, when this invocation dispatches one, is
			// dispatched before the result is deserialized: a failing
			// result Serdes does not suppress it.
			dispatchReplayedContextEnd(ec, id, name, OperationSubTypeWaitForCallback, op, nil)
			return decodeWaitForCallbackResult[O](ec, serdes, id, name, []byte(op.childCtx.result))

		case statusFailed:
			failure := wfcbFailedError(ec, op, id, name)
			dispatchReplayedContextEnd(ec, id, name, OperationSubTypeWaitForCallback, op, failure)
			return zero, failure

		case statusStarted, statusPending, statusReady:
			// Context is in flight; fall through to execute/replay.
		default:
			return zero, fmt.Errorf("durable: WaitForCallback %q: unexpected status %s", name, op.status)
		}
	}

	// Checkpoint ContextStarted (SubType WaitForCallback) if first time.
	if op == nil {
		// The START is queued without waiting (see checkpointNoWait).
		update := wfcbContextUpdate(ec, id, name, OperationActionStart)
		if err := ec.checkpointer.checkpointNoWait(ec, update); err != nil {
			if errors.Is(err, errCheckpointTerminated) {
				return zero, errSuspendExecution
			}
			return zero, err
		}
	}

	// Run the inner child: callback + submitter step. The context's start
	// is dispatched before the inner operations dispatch theirs; the inner
	// callback and step report this context's wire ID as their ParentID.
	mode := childReplayMode(ec, id, op)
	child := ec.child(id, name, ec.owner, mode)
	opInfo := dispatchContextStart(ec, id, name, OperationSubTypeWaitForCallback, op)

	restore := child.enterBody()
	submitted, fnErr := runWaitForCallbackBody(child, submitter, options)
	restore()

	// From here to the checkpoint of the context's completion the
	// operation is an executing span: its outcome belongs to this
	// invocation, so a handler blocked on a pending operation waits for
	// it to be recorded before it suspends. See awaitDrain.
	ec.suspend.enterExecuting()
	defer ec.suspend.exitExecuting()

	if fnErr != nil {
		if errors.Is(fnErr, errSuspendExecution) {
			return zero, fnErr
		}
		fnErr = wfcbMapError(name, fnErr)
		// Checkpoint ContextFailed. The record names the callback failure
		// mode as its ErrorType and carries the cause's message, matching
		// the shape the other SDKs write.
		update := wfcbContextUpdate(ec, id, name, OperationActionFail)
		update.Error = errorObject(fnErr)
		if cbErr, ok := fnErr.(interface{ operationError() *OperationError }); ok {
			update.Error.ErrorMessage = aws.String(cbErr.operationError().Message)
		}
		if cerr := ec.checkpointer.checkpoint(ec, []OperationUpdate{update}); cerr != nil {
			if errors.Is(cerr, errCheckpointTerminated) {
				return zero, errSuspendExecution
			}
			return zero, cerr
		}
		dispatchContextEnd(ec, opInfo, "", fnErr)
		return zero, fnErr
	}

	// Checkpoint ContextSucceeded with the submitted bytes. Decode them
	// before recording the success, so a transient failure ends the
	// invocation with no outcome recorded. A permanent failure fails the
	// same way on replay, so the success is recorded and the error is
	// returned after it.
	serialized := []byte(submitted)
	out, decodeErr := decodeWaitForCallbackResult[O](ec, serdes, id, name, serialized)
	if isSerdesInvocationEnd(decodeErr) {
		return zero, decodeErr
	}
	update := wfcbContextUpdate(ec, id, name, OperationActionSucceed)
	update.Payload = aws.String(string(serialized))
	if err := ec.checkpointer.checkpoint(ec, []OperationUpdate{update}); err != nil {
		if errors.Is(err, errCheckpointTerminated) {
			return zero, errSuspendExecution
		}
		return zero, err
	}
	dispatchContextEnd(ec, opInfo, string(serialized), nil)

	if decodeErr != nil {
		return zero, decodeErr
	}
	return out, nil
}

// decodeWaitForCallbackResult converts the submitted bytes of a
// WaitForCallback into its result. An empty submission returns the zero
// value of O without calling serdes, as [CreateCallback] does.
func decodeWaitForCallbackResult[O any](ec *execContext, serdes Serdes, id, name string, submitted []byte) (O, error) {
	if len(submitted) == 0 {
		var zero O
		return zero, nil
	}
	return decodeLiveResult[O](ec, serdes, id, name, submitted)
}

// runWaitForCallbackBody is the inner function of WaitForCallback: create
// callback + run submitter step + return the submitted bytes.
func runWaitForCallbackBody(child *execContext, submitter func(StepContext, string) error, options callbackOptions) (json.RawMessage, error) {
	// Step 1: create the inner callback (unnamed, per wire spec). The
	// caller's timeout, heartbeat timeout, and subtype apply to it. It uses
	// [RawSerdes], so it returns the submitted bytes unchanged; the result
	// serdes runs once, at the WaitForCallback layer. The submitter retry
	// strategy is consumed by the step below.
	cb, err := CreateCallback[json.RawMessage](child, "",
		WithCallbackTimeout(options.timeout),
		WithCallbackHeartbeatTimeout(options.heartbeatTimeout),
		WithCallbackSerdes(RawSerdes),
		WithCallbackSubType(options.subType),
	)
	if err != nil {
		return nil, err
	}

	// Step 2: run the submitter as a step (uses default retry unless
	// overridden by options.retryStrategy).
	callbackID := cb.ID()
	var stepOpts []StepOption
	if options.retryStrategy != nil {
		stepOpts = append(stepOpts, WithRetry(options.retryStrategy))
	}
	if options.onPause != nil {
		stepOpts = append(stepOpts, WithOnPause(options.onPause))
	}
	_, stepErr := Step[Void](child, "", func(sc StepContext) (Void, error) {
		return Void{}, submitter(sc, callbackID)
	}, stepOpts...)
	if stepErr != nil {
		return nil, stepErr
	}

	// Step 3: await the callback result.
	return cb.Result(child)
}

// wfcbMapError maps the error that escaped the WaitForCallback body to the
// error WaitForCallback returns. A callback failure passes through with the
// WaitForCallback's name. A failed submitter step becomes a
// [CallbackSubmitterError] carrying the step's final error. Any other
// error is returned unchanged.
//
// This mapping is not expressed as a [WithChildErrorMapper] mapper. A
// mapper receives a [*ChildContextError], which carries only the failure
// record: the wire ErrorType, Message, ErrorData, and StackTrace. The
// mapping here needs more than the record. On the first invocation it keeps
// the live callback error's CallbackID and Heartbeat fields, which the
// record does not carry. On replay, [wfcbFailedError] rebuilds the same
// error from the inner callback and submitter step operations, so a
// callback timeout is distinguished from an external failure by the
// callback operation's status rather than by the context record, and the
// CallbackID is restored. WaitForCallback also checkpoints under its own
// subtype through [wfcbContextUpdate] rather than through
// [RunInChildContext], so there is no child option to attach a mapper to,
// and its context record names the mapped failure mode, the wire shape the
// other SDKs write, where [RunInChildContext] records the mapper's input.
func wfcbMapError(name string, err error) error {
	switch e := err.(type) {
	case *CallbackTimeoutError:
		e.Name = name
		return e
	case *CallbackExternalError:
		e.Name = name
		return e
	case *CallbackSubmitterError:
		e.Name = name
		return e
	case *CallbackError:
		e.Name = name
		return e
	case *StepError:
		return newCallbackSubmitterError(name, "", errorRecord{
			errType: e.ErrorType, message: e.Message, data: e.ErrorData, stackTrace: e.StackTrace,
		})
	}
	return err
}

// wfcbFailedError reconstructs the error for a WaitForCallback context with
// a FAILED checkpointed status. The inner callback and submitter step are
// checkpointed operations of their own, so their records rebuild the same
// error the first invocation returned: a callback timeout or external
// failure from the callback operation, or a submitter failure from the
// step operation. When neither child record is present, the context's own
// record names the failure mode, in the current or an older wire form.
func wfcbFailedError(ec *execContext, op *operation, id, name string) error {
	if cbOp := ec.state.get(id + "-1"); cbOp != nil && cbOp.callback != nil {
		switch cbOp.status {
		case statusTimedOut:
			return newCallbackTimeoutError(name, cbOp.callback.callbackID, cbOp.callback.record())
		case statusFailed:
			return newCallbackExternalError(name, cbOp.callback.callbackID, cbOp.callback.record())
		}
	}
	if stepOp := ec.state.get(id + "-2"); stepOp != nil && stepOp.status == statusFailed && stepOp.step != nil {
		callbackID := ""
		if cbOp := ec.state.get(id + "-1"); cbOp != nil && cbOp.callback != nil {
			callbackID = cbOp.callback.callbackID
		}
		return newCallbackSubmitterError(name, callbackID, stepOp.step.record())
	}
	rec := errorRecord{errType: "Error", message: "wait-for-callback failed"}
	if op.childCtx != nil {
		rec = op.childCtx.record()
	}
	switch {
	case isCallbackTimeoutType(rec.errType):
		return newCallbackTimeoutError(name, "", rec)
	case rec.errType == "CallbackExternalError", rec.errType == "CallbackError":
		return newCallbackExternalError(name, "", rec)
	case rec.errType == "CallbackSubmitterError":
		return newCallbackSubmitterError(name, "", rec)
	}
	return newChildContextError(name, rec)
}

// observeCallbackOutcome returns the outcome of a callback that a
// checkpoint response or a poll reported finished in this invocation, and
// dispatches its live end. op is the callback's terminal record and info
// the hook info of its start. The outcome is the one a replay of the same
// record returns.
func observeCallbackOutcome[O any](ec *execContext, op *operation, id, name string, serdes Serdes, info OperationHookInfo) (O, error) {
	var zero O
	info.IsReplay = false
	info.EndTimestamp = checkpointedEndTime(op)
	switch op.status {
	case statusSucceeded:
		if op.callback != nil {
			info.Result = op.callback.result
		}
		dispatchOperationEnd(ec, info, PluginOperationSucceeded)
		cb := resolveCallbackSuccess[O](ec, op, id, name, serdes, ec.serdesCtx(id))
		return cb.future.value, cb.future.err
	case statusFailed, statusTimedOut:
		_, cbErr := resolveCallbackFailure[O](op, name)
		info.Error = cbErr
		dispatchOperationEnd(ec, info, toPluginOperationStatus(op.status))
		return zero, cbErr
	default:
		return zero, fmt.Errorf("durable: callback %q: unexpected checkpointed status %s", name, op.status)
	}
}

// resolveCallbackSuccess creates a pre-settled callback for a SUCCEEDED
// checkpointed status.
func resolveCallbackSuccess[O any](ec *execContext, op *operation, id, name string, serdes Serdes, sctx SerdesContext) *Callback[O] {
	if op.callback == nil {
		fut := newFailedFuture[O](fmt.Errorf("durable: callback %q: SUCCEEDED but no callback details", name))
		return &Callback[O]{id: "", future: fut}
	}
	// Empty result payload means the external system sent success with no
	// payload — return the zero value of the type.
	if op.callback.result == "" {
		var zero O
		return &Callback[O]{id: op.callback.callbackID, future: newSettledFuture(zero, nil)}
	}
	var out O
	if err := serdes.Unmarshal(ec.Context, sctx, []byte(op.callback.result), &out); err != nil {
		fut := newFailedFuture[O](ec.serdesFailure(name, serdesDirectionUnmarshal, err))
		return &Callback[O]{id: op.callback.callbackID, future: fut}
	}
	return &Callback[O]{id: op.callback.callbackID, future: newSettledFuture(out, nil)}
}

// resolveCallbackFailure creates a pre-settled callback for a FAILED or
// TIMED_OUT checkpointed status and returns the error it settles with: a
// [*CallbackExternalError] when the external system reported the failure,
// a [*CallbackTimeoutError] when the callback timed out.
func resolveCallbackFailure[O any](op *operation, name string) (*Callback[O], error) {
	callbackID, cbErr := callbackFailureError(op, name)
	return &Callback[O]{id: callbackID, future: newFailedFuture[O](cbErr)}, cbErr
}

// callbackFailureError returns the callback ID and the error of the
// callback whose record op is FAILED or TIMED_OUT: a
// [*CallbackTimeoutError] for TIMED_OUT, a [*CallbackExternalError]
// otherwise. It does not depend on the callback's result type, so the
// plugin dispatch of an end the handler does not reach builds the same
// error as [resolveCallbackFailure].
func callbackFailureError(op *operation, name string) (callbackID string, err error) {
	rec := errorRecord{}
	if op.callback != nil {
		callbackID = op.callback.callbackID
		rec = op.callback.record()
	}
	if op.status == statusTimedOut {
		return callbackID, newCallbackTimeoutError(name, callbackID, rec)
	}
	return callbackID, newCallbackExternalError(name, callbackID, rec)
}

// callbackUpdate assembles the shared fields of a callback operation
// update. subType is the callback's resolved subtype.
func callbackUpdate(ec *execContext, id, name, subType string, action OperationAction) OperationUpdate {
	update := OperationUpdate{
		Id:      aws.String(hashID(id)),
		Type:    OperationTypeCallback,
		SubType: aws.String(subType),
		Action:  action,
	}
	if name != "" {
		update.Name = aws.String(name)
	}
	if parent := ec.parentOperationID(); parent != "" {
		update.ParentId = aws.String(hashID(parent))
	}
	return update
}

// wfcbContextUpdate assembles a WaitForCallback context operation update.
func wfcbContextUpdate(ec *execContext, id, name string, action OperationAction) OperationUpdate {
	update := OperationUpdate{
		Id:      aws.String(hashID(id)),
		Type:    OperationTypeContext,
		SubType: aws.String(OperationSubTypeWaitForCallback),
		Action:  action,
	}
	if name != "" {
		update.Name = aws.String(name)
	}
	if parent := ec.parentOperationID(); parent != "" {
		update.ParentId = aws.String(hashID(parent))
	}
	return update
}

// buildCallbackOptions produces the wire CallbackOptions from the SDK
// options. Returns a non-nil error if a timeout duration is negative or
// exceeds the int32 seconds limit. Returns (nil, nil) when neither timeout
// is set.
func buildCallbackOptions(opts callbackOptions) (*CallbackOptions, error) {
	timeout := int32(0)
	heartbeat := int32(0)
	if opts.timeout > 0 {
		sec, err := durationToSeconds(opts.timeout)
		if err != nil {
			return nil, fmt.Errorf("timeout: %w", err)
		}
		timeout = sec
	} else if opts.timeout < 0 {
		_, err := durationToSeconds(opts.timeout)
		return nil, fmt.Errorf("timeout: %w", err)
	}
	if opts.heartbeatTimeout > 0 {
		sec, err := durationToSeconds(opts.heartbeatTimeout)
		if err != nil {
			return nil, fmt.Errorf("heartbeat timeout: %w", err)
		}
		heartbeat = sec
	} else if opts.heartbeatTimeout < 0 {
		_, err := durationToSeconds(opts.heartbeatTimeout)
		return nil, fmt.Errorf("heartbeat timeout: %w", err)
	}
	if timeout == 0 && heartbeat == 0 {
		return nil, nil
	}
	return &CallbackOptions{
		TimeoutSeconds:          timeout,
		HeartbeatTimeoutSeconds: heartbeat,
	}, nil
}

// CallbackOption configures the callback created by [CreateCallback] or
// [WaitForCallback]. Every CallbackOption is also a [WaitForCallbackOption],
// so the same value can be passed to either function.
//
// Options that configure only the submitter step of WaitForCallback, such as
// [WithSubmitterRetry], are not CallbackOptions. Passing one to
// CreateCallback is a compile error rather than a silently ignored option.
type CallbackOption interface {
	WaitForCallbackOption
	applyCallback(*callbackOptions)
}

// WaitForCallbackOption configures a [WaitForCallback] operation. It
// accepts every [CallbackOption] plus options that only apply to the
// submitter step, such as [WithSubmitterRetry].
type WaitForCallbackOption interface {
	applyWaitForCallback(*callbackOptions)
}

// WithCallbackTimeout bounds how long the callback waits for an external
// submission. On expiry the callback fails with a [*CallbackTimeoutError]
// matching [ErrCallbackTimedOut].
func WithCallbackTimeout(d time.Duration) CallbackOption {
	return callbackOptionFunc(func(o *callbackOptions) { o.timeout = d })
}

// WithCallbackHeartbeatTimeout bounds the interval between heartbeats from
// the external system. If no heartbeat arrives within the interval, the
// callback fails with a [*CallbackTimeoutError] whose Heartbeat field is
// true, matching [ErrCallbackTimedOut].
func WithCallbackHeartbeatTimeout(d time.Duration) CallbackOption {
	return callbackOptionFunc(func(o *callbackOptions) { o.heartbeatTimeout = d })
}

// WithSubmitterRetry configures a retry strategy for the submitter step in
// [WaitForCallback]. The submitter function re-executes on failure
// according to this strategy. Without it, the submitter step uses the
// [WithDefaultRetryStrategy] value of the handler, or [ExponentialBackoff]
// when the handler sets none.
//
// WithSubmitterRetry is a [WaitForCallbackOption] only. [CreateCallback]
// has no submitter step, so passing this option to it is a compile error.
func WithSubmitterRetry(s RetryStrategy) WaitForCallbackOption {
	return waitForCallbackOptionFunc(func(o *callbackOptions) { o.retryStrategy = s })
}

// WithSubmitterOnPause sets a hook that runs after the submitter step of
// [WaitForCallback] paused the durable execution. The submitter step
// pauses when the retry decision of its [WithSubmitterRetry] strategy sets
// [RetryDecision.Pause]. The hook behaves as the [WithOnPause] hook of a
// step. The submitter step has no name, so [StepPauseInfo].StepName is
// "", and StepID is the ID of the submitter step.
//
// EXPERIMENTAL: this function is experimental and may be changed or
// removed in future releases.
func WithSubmitterOnPause(fn func(ctx context.Context, info StepPauseInfo) error) WaitForCallbackOption {
	return waitForCallbackOptionFunc(func(o *callbackOptions) { o.onPause = fn })
}

// WithCallbackSerdes overrides the serializer for the callback result. The
// deserialize path converts the submitted payload into the typed result. In
// [WaitForCallback] it applies at the WaitForCallback operation to the
// submitted bytes; the callback the operation creates stores and returns
// those bytes unchanged.
func WithCallbackSerdes(s Serdes) CallbackOption {
	return callbackOptionFunc(func(o *callbackOptions) { o.serdes = s })
}

// WithCallbackSubType sets the operation subtype recorded for the
// callback a [CreateCallback] creates, or the callback a [WaitForCallback]
// creates inside its context. Without it the callback records
// [OperationSubTypeCallback]. The WaitForCallback context itself keeps
// [OperationSubTypeWaitForCallback]. The subtype is written to the
// checkpoint and reported in [OperationHookInfo].SubType, so a plugin or a
// reader of the execution history can tell one kind of callback from
// another without parsing its name:
//
//	durable.CreateCallback[string](ctx, "approval",
//		durable.WithCallbackSubType("ManagerApproval"))
//
// subType must be 1 to 32 characters from the set A-Z, a-z, 0-9, hyphen,
// and underscore; an empty subType selects the default. The subtypes the
// SDK records for its own operations, the OperationSubType constants
// other than [OperationSubTypeCallback], are reserved. A value outside
// these rules is a configuration error the operation returns before it
// claims an operation ID.
//
// The subtype is part of the operation's identity on replay. Every
// invocation of the execution must supply the same subtype for the same
// operation; an invocation that finds a different subtype in the
// checkpoint returns a [*NonDeterministicExecutionError]. A subtype must
// therefore not depend on the input, on time, or on any other value that
// can differ between invocations, and changing it in a deployment breaks
// the executions that are in flight.
func WithCallbackSubType(subType string) CallbackOption {
	return callbackOptionFunc(func(o *callbackOptions) { o.subType = subType })
}

type callbackOptions struct {
	timeout          time.Duration
	heartbeatTimeout time.Duration
	retryStrategy    RetryStrategy
	serdes           Serdes

	// onPause is the [WithSubmitterOnPause] hook, or nil.
	onPause func(context.Context, StepPauseInfo) error

	// subType is the [WithCallbackSubType] value while the options are
	// applied, and the resolved subtype once CreateCallback or
	// WaitForCallback has resolved it.
	subType string
}

// callbackOptionFunc is an option that applies to both CreateCallback and
// WaitForCallback. It implements CallbackOption, and through that
// WaitForCallbackOption.
type callbackOptionFunc func(*callbackOptions)

func (f callbackOptionFunc) applyCallback(o *callbackOptions)        { f(o) }
func (f callbackOptionFunc) applyWaitForCallback(o *callbackOptions) { f(o) }

// waitForCallbackOptionFunc is an option that applies only to
// WaitForCallback. It implements WaitForCallbackOption and deliberately not
// CallbackOption.
type waitForCallbackOptionFunc func(*callbackOptions)

func (f waitForCallbackOptionFunc) applyWaitForCallback(o *callbackOptions) { f(o) }

// callbackDeserializerForOptions returns the effective Serdes for
// deserializing a callback result, respecting the precedence:
// per-op WithCallbackSerdes > handler-level WithCallbackDeserializer >
// RawSerdes.
func callbackDeserializerForOptions(ec *execContext, opts callbackOptions) Serdes {
	if opts.serdes != nil {
		return opts.serdes
	}
	d := ec.serdesDefaults()
	if d.callbackDeserializer != nil {
		return deserializerSerdes{d: d.callbackDeserializer}
	}
	return RawSerdes
}

// deserializerSerdes adapts a [Deserializer] to the [Serdes] interface.
// Marshal delegates to the execution context's standard serdes since the
// handler-level callback deserializer only affects the unmarshal path.
type deserializerSerdes struct {
	d Deserializer
}

func (s deserializerSerdes) Marshal(ctx context.Context, meta SerdesContext, v any) ([]byte, error) {
	return JSONSerdes.Marshal(ctx, meta, v)
}

func (s deserializerSerdes) Unmarshal(_ context.Context, _ SerdesContext, data []byte, v any) error {
	return s.d.Unmarshal(data, v)
}
