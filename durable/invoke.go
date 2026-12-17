package durable

import (
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// InvokeOption configures a single invoke operation.
type InvokeOption interface {
	applyInvoke(*invokeOptions)
}

// WithInvokePayloadSerdes overrides the serializer for the invoke's input
// payload.
func WithInvokePayloadSerdes(s Serdes) InvokeOption {
	return invokeOptionFunc(func(o *invokeOptions) { o.payloadSerdes = s })
}

// WithInvokeResultSerdes overrides the serializer for the invoke's result.
func WithInvokeResultSerdes(s Serdes) InvokeOption {
	return invokeOptionFunc(func(o *invokeOptions) { o.resultSerdes = s })
}

// WithTenantID sets the tenant identifier for a tenant-isolated invocation.
func WithTenantID(tenantID string) InvokeOption {
	return invokeOptionFunc(func(o *invokeOptions) { o.tenantID = tenantID })
}

type invokeOptions struct {
	payloadSerdes Serdes
	resultSerdes  Serdes
	tenantID      string
}

type invokeOptionFunc func(*invokeOptions)

func (f invokeOptionFunc) applyInvoke(o *invokeOptions) { f(o) }

// Invoke durably invokes another Lambda function and returns its result.
// The invoked function runs as its own durable execution. When it finishes
// while other work of the calling handler is still running, Invoke returns
// in the same invocation; the SDK polls its status from one second after
// Invoke blocks. When nothing else can make progress, the calling
// invocation ends and the execution resumes when the invoked function
// completes. The output type parameter is specified by the caller and the
// input type is inferred:
//
//	receipt, err := durable.Invoke[Receipt](ctx, "charge", paymentFnArn, order)
//
// functionID is a function name or ARN. Durable target functions require a
// version or alias qualifier. name identifies the operation for tracking
// and debugging; pass "" for an unnamed invoke.
//
// If the invoked function fails, Invoke returns an [*InvokeError].
func Invoke[O, I any](ctx Context, name, functionID string, input I, opts ...InvokeOption) (O, error) {
	return invoke[O, I](ctx, name, functionID, input, counterIDSource(), opts...)
}

// invoke is [Invoke] with the operation ID source ids. The internal
// explicit-ID path uses it to run the existing invoke handler under a
// caller-supplied ID.
func invoke[O, I any](ctx Context, name, functionID string, input I, ids operationIDSource, opts ...InvokeOption) (O, error) {
	var zero O
	ec, ok := ctx.(*execContext)
	if !ok {
		return zero, fmt.Errorf("durable: Invoke %q: Context was not created by the SDK", name)
	}

	defaultSerdes := ec.serdesDefaults().serdes
	options := invokeOptions{payloadSerdes: defaultSerdes, resultSerdes: defaultSerdes}
	for _, o := range opts {
		o.applyInvoke(&options)
	}

	id, err := ids.claim(ec, name, OperationSubTypeChainedInvoke)
	if err != nil {
		return zero, err
	}

	out, err := runInvoke[O, I](ec, id, name, functionID, input, options, nil)
	ec.observeOutcome(id, err)
	return out, err
}

// InvokeAsync is [Invoke], except that the result is delivered through the
// returned future.
//
// The operation's identity is claimed before InvokeAsync returns, so
// consecutive InvokeAsync calls from one goroutine are
// replay-deterministic. The future settles when the invoked function
// finishes, in the invocation that observes it. On invocation suspension,
// the returned future is settled with errSuspendExecution so goroutines
// blocked on [Future.Result] unwind.
//
// InvokeAsync queues the invoke's start operation before it returns, so a
// future the handler never awaits is still recorded and the function is
// invoked, and the SDK sends the start before the invocation responds. The
// invocation does not wait for a future that nothing awaits: it answers
// with the handler's outcome. The JavaScript SDK behaves the same way.
func InvokeAsync[O, I any](ctx Context, name, functionID string, input I, opts ...InvokeOption) *Future[O] {
	ec, ok := ctx.(*execContext)
	if !ok {
		return newFailedFuture[O](fmt.Errorf("durable: InvokeAsync %q: Context was not created by the SDK", name))
	}

	defaultSerdes := ec.serdesDefaults().serdes
	options := invokeOptions{payloadSerdes: defaultSerdes, resultSerdes: defaultSerdes}
	for _, o := range opts {
		o.applyInvoke(&options)
	}

	id, err := ec.claimOperation(name, OperationSubTypeChainedInvoke)
	if err != nil {
		return newFailedFuture[O](err)
	}
	op := ec.state.get(id)
	if ec.unfinishedInSucceededContext(op) {
		return newUnfinishedReplayFuture[O](ec.suspend)
	}

	// The START of an invoke with no record is queued on the calling
	// goroutine, so it is queued before the handler can return.
	var start *queuedStart
	if op == nil {
		update, err := invokeStartUpdate(ec, id, name, functionID, input, options)
		if err != nil {
			return newFailedFuture[O](err)
		}
		start, err = ec.checkpointer.queueStart(ec, update, true)
		if err != nil {
			return newFailedFuture[O](errSuspendExecution)
		}
	}

	fut := newFuture[O]().bind(ec.state, id)
	gate := &awaitGate{}
	fut.gate = gate
	registerFuture(ec.suspend, fut)

	// Snapshot the serializer and logging defaults on the owning goroutine:
	// the owner may call ConfigureSerdes or ConfigureLogging before the
	// goroutine below runs.
	defaults := ec.inheritedDefaults()
	tok := ec.suspend.registerBranchToken()
	go func() {
		defer tok.release()
		branch := ec.branchWith(currentGoroutineOwner(), defaults)
		branch.adoptBranchToken(tok)
		branch.gate = gate
		result, runErr := runInvoke[O, I](branch, id, name, functionID, input, options, start)
		fut.settle(result, runErr)
	}()

	return fut
}

// runInvoke performs the invoke logic for a previously-claimed operation ID.
// It is shared by both the blocking [Invoke] and the async [InvokeAsync].
//
// After its START checkpoint, or when it is replayed while the invoked
// execution is unsettled, the invoke parks the goroutine until a checkpoint
// response or a poll reports it terminal, then returns the outcome a
// replay of that record returns. That includes a START response that
// already reports the invoke failed.
//
// Operation lifecycle hooks: an invoke dispatches at most one start and at
// most one end per invocation. A live invoke dispatches a start after its
// START checkpoint. An invoke replayed while the invoked execution is
// unsettled dispatches a replayed start. Either then dispatches a live end
// in the invocation that observes the terminal record, or no end when the
// invocation suspends first. An invoke replayed with a terminal status
// dispatches no start: its start was dispatched by the invocation that
// recorded it. It dispatches its end, with the checkpointed timestamps and
// outcome, only when this invocation is the first to observe the outcome;
// see dispatchReplayedEnd.
//
// start, when non-nil, is the START that InvokeAsync queued for an invoke
// with no record. The invoke then sends no START of its own: it waits for
// the call that carries the queued one and continues as after its own
// START.
func runInvoke[O, I any](ec *execContext, id, name, functionID string, input I, options invokeOptions, start *queuedStart) (O, error) {
	var zero O

	if start != nil {
		return startedInvoke[O](ec, id, name, functionID, options, start.await(ec))
	}

	op := ec.state.get(id)
	if err := validateReplayConsistency(op, string(OperationTypeChainedInvoke), OperationSubTypeChainedInvoke, name); err != nil {
		return zero, err
	}
	if ec.unfinishedInSucceededContext(op) {
		return zero, ec.parkUnfinishedReplay(op, id, string(OperationTypeChainedInvoke), OperationSubTypeChainedInvoke, name)
	}
	if op != nil {
		info := ec.operationHookInfo(id, name, string(OperationTypeChainedInvoke), OperationSubTypeChainedInvoke, true)
		info.StartTimestamp = op.startTimestamp
		switch op.status {
		case statusSucceeded, statusFailed, statusTimedOut, statusStopped, statusCancelled:
			return invokeOutcome[O](ec, op, id, name, functionID, options, info, func(info OperationHookInfo, status PluginOperationStatus) {
				dispatchReplayedEnd(ec, id, info, status)
			})

		case statusStarted, statusPending, statusReady:
			// The invoked execution has not settled: the start is
			// replayed and the end belongs to the invocation that
			// observes the outcome. Keep waiting.
			dispatchOperationStart(ec, info, toPluginOperationStatus(op.status))
			return awaitInvoke[O](ec, id, name, functionID, options, info)
		}
	}

	update, err := invokeStartUpdate(ec, id, name, functionID, input, options)
	if err != nil {
		return zero, err
	}
	return startedInvoke[O](ec, id, name, functionID, options, ec.checkpointer.checkpoint(ec, []OperationUpdate{update}))
}

// invokeStartUpdate marshals input and returns the START update of the
// invoke id. A marshal failure returns the error serdesFailure reports.
func invokeStartUpdate[I any](ec *execContext, id, name, functionID string, input I, options invokeOptions) (OperationUpdate, error) {
	payload, err := options.payloadSerdes.Marshal(ec.Context, ec.serdesCtx(id), input)
	if err != nil {
		return OperationUpdate{}, ec.serdesFailure(name, serdesDirectionMarshal, err)
	}

	update := OperationUpdate{
		Id:      aws.String(hashID(id)),
		Type:    OperationTypeChainedInvoke,
		SubType: aws.String(OperationSubTypeChainedInvoke),
		Action:  OperationActionStart,
		Payload: aws.String(string(payload)),
		ChainedInvokeOptions: &ChainedInvokeOptions{
			FunctionName: aws.String(functionID),
		},
	}
	if options.tenantID != "" {
		update.ChainedInvokeOptions.TenantId = aws.String(options.tenantID)
	}
	if name != "" {
		update.Name = aws.String(name)
	}
	if parent := ec.parentOperationID(); parent != "" {
		update.ParentId = aws.String(hashID(parent))
	}
	return update, nil
}

// startedInvoke continues a live invoke after its START checkpoint
// returned startErr: it dispatches the invoke's start and parks until the
// invoked function finishes.
func startedInvoke[O any](ec *execContext, id, name, functionID string, options invokeOptions, startErr error) (O, error) {
	if startErr != nil {
		var zero O
		if errors.Is(startErr, errCheckpointTerminated) {
			return zero, errSuspendExecution
		}
		return zero, startErr
	}

	// The invoke is recorded. Its start timestamp comes from the checkpoint
	// response when the response carried the record, else from the clock.
	info := ec.operationHookInfo(id, name, string(OperationTypeChainedInvoke), OperationSubTypeChainedInvoke, false)
	info.StartTimestamp = checkpointedStartTime(ec.state.get(id))
	dispatchOperationStart(ec, info, PluginOperationStarted)

	// The invoked function runs as its own durable execution: wait until a
	// checkpoint response or a poll reports it settled.
	return awaitInvoke[O](ec, id, name, functionID, options, info)
}

// awaitInvoke parks the goroutine until the invoke id is reported
// terminal, then returns its outcome with a live end. info is the hook info
// of the invoke's start.
func awaitInvoke[O any](ec *execContext, id, name, functionID string, options invokeOptions, info OperationHookInfo) (O, error) {
	op, err := ec.awaitOperation(id, terminalRecord, noEndTime)
	if err != nil {
		var zero O
		return zero, err
	}
	info.IsReplay = false
	info.EndTimestamp = checkpointedEndTime(op)
	return invokeOutcome[O](ec, op, id, name, functionID, options, info, func(info OperationHookInfo, status PluginOperationStatus) {
		dispatchOperationEnd(ec, info, status)
	})
}

// invokeOutcome returns the outcome of the invoke whose record op is
// terminal and passes info, completed with the outcome, to dispatchEnd.
// dispatchEnd is dispatchOperationEnd for an outcome this invocation
// observed live, and dispatchReplayedEnd for a replayed record. The end is
// dispatched before the result is deserialized, so a failing result Serdes
// does not suppress it.
func invokeOutcome[O any](ec *execContext, op *operation, id, name, functionID string, options invokeOptions, info OperationHookInfo, dispatchEnd func(OperationHookInfo, PluginOperationStatus)) (O, error) {
	var zero O
	if info.EndTimestamp.IsZero() {
		info.EndTimestamp = op.endTimestamp
	}
	if op.status != statusSucceeded {
		invErr := invokeErrorFromCheckpoint(name, functionID, op)
		info.Error = invErr.Err
		dispatchEnd(info, toPluginOperationStatus(op.status))
		return zero, invErr
	}
	if op.invoke == nil {
		return zero, fmt.Errorf("durable: invoke %q: checkpointed %s operation has no invoke details", name, op.status)
	}
	info.Result = op.invoke.result
	dispatchEnd(info, PluginOperationSucceeded)
	var out O
	if err := options.resultSerdes.Unmarshal(ec.Context, ec.serdesCtx(id), []byte(op.invoke.result), &out); err != nil {
		return zero, ec.serdesFailure(name, serdesDirectionUnmarshal, err)
	}
	return out, nil
}

// invokeErrorFromCheckpoint reconstructs the failure of a settled invoke
// operation.
func invokeErrorFromCheckpoint(name, functionID string, op *operation) *InvokeError {
	rec := errorRecord{errType: "Error", message: "invoked function failed"}
	if op.invoke != nil {
		rec = op.invoke.record()
	}
	// The sentinel for an externally assigned terminal status sits under
	// the stand-in, so errors.Is matches it while the stand-in still
	// reports the recorded type and message.
	var sentinel error
	var status OperationStatus
	switch op.status {
	case statusTimedOut:
		sentinel = ErrInvokeTimedOut
		status = OperationStatusTimedOut
	case statusStopped:
		sentinel = ErrExecutionStopped
		status = OperationStatusStopped
	case statusCancelled:
		sentinel = ErrExecutionCancelled
		status = OperationStatusCancelled
	case statusFailed:
		status = OperationStatusFailed
	}
	return &InvokeError{
		Name: name, FunctionID: functionID, Status: status,
		ErrorType: rec.errType, Message: rec.message, ErrorData: rec.data, StackTrace: rec.stackTrace,
		Err: rec.cause("", sentinel),
	}
}
