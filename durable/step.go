package durable

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// StepSemantics selects a step's execution guarantee across retries.
type StepSemantics int

// Step execution guarantees.
const (
	// AtLeastOnce re-executes a step whose previous invocation was
	// interrupted before recording an outcome. The step body may run more
	// than once per retry attempt. This is the default.
	AtLeastOnce StepSemantics = iota

	// AtMostOnce never re-executes an interrupted attempt. Interruption
	// is treated as a failed attempt and consumes one retry from the
	// step's retry strategy.
	AtMostOnce

	// AtLeastOnceAsync is [AtLeastOnce], except that the step
	// does not wait for its SUCCEED checkpoint before it returns its
	// result. So the step has lower latency. RETRY and FAIL checkpoints
	// are still awaited.
	//
	// The SUCCEED is queued, and checkpoints are sent in queue order. The
	// invocation sends every queued checkpoint before it reports a result
	// or an error, and a failed checkpoint call ends the invocation. So
	// when the SUCCEED is not recorded, the step runs again on replay, as
	// under [AtLeastOnce].
	//
	// The code after the step can run before the result is saved. If the
	// invocation ends before the save, that code and the step run again on
	// replay, and the step can return a different value. So do not use
	// this mode for a step whose result becomes an idempotency key, client
	// token, or other identifier for a later step.
	//
	// EXPERIMENTAL: this value is experimental and may be changed or
	// removed in future releases.
	AtLeastOnceAsync
)

// Deprecated step semantics names. They keep their values.
const (
	// Deprecated: Use [AtLeastOnce] instead.
	AtLeastOncePerRetry = AtLeastOnce

	// Deprecated: Use [AtMostOnce] instead.
	AtMostOncePerRetry = AtMostOnce
)

// StepOption configures a single step operation. It is an alias for
// [Option], the DAG task option type.
type StepOption = Option

// WithRetry sets the step's retry strategy. The default is the
// [WithDefaultRetryStrategy] value of the handler, or
// [ExponentialBackoff] when the handler sets none.
func WithRetry(s RetryStrategy) StepOption {
	return stepOptionFunc(func(o *stepOptions) { o.retry = s })
}

// WithStepSerdes overrides the serializer for this step's result.
func WithStepSerdes(s Serdes) StepOption {
	return stepOptionFunc(func(o *stepOptions) { o.serdes = s })
}

// WithSemantics sets the step's execution guarantee. The default is the
// [WithDefaultStepSemantics] value of the handler, or [AtLeastOnce] when
// the handler sets none.
func WithSemantics(s StepSemantics) StepOption {
	return stepOptionFunc(func(o *stepOptions) { o.semantics = s })
}

// WithStepSubType sets the operation subtype recorded for a [Step] or
// [StepAsync] operation. Without it the operation records
// [OperationSubTypeStep]. The subtype is written to the checkpoint and
// reported in [OperationHookInfo].SubType, so a plugin or a reader of the
// execution history can tell one kind of step from another without
// parsing its name:
//
//	durable.Step(ctx, "charge", charge, durable.WithStepSubType("Payment"))
//
// subType must be 1 to 32 characters from the set A-Z, a-z, 0-9, hyphen,
// and underscore; an empty subType selects the default. The subtypes the
// SDK records for its own operations, the OperationSubType constants
// other than [OperationSubTypeStep], are reserved. This includes
// [OperationSubTypeWaitForCondition], the subtype of the step a
// [WaitForCondition] records. A value outside these rules is a
// configuration error the operation returns before it claims an
// operation ID.
//
// The subtype is part of the operation's identity on replay. Every
// invocation of the execution must supply the same subtype for the same
// operation; an invocation that finds a different subtype in the
// checkpoint returns a [*NonDeterministicExecutionError]. A subtype must
// therefore not depend on the input, on time, or on any other value that
// can differ between invocations, and changing it in a deployment breaks
// the executions that are in flight.
func WithStepSubType(subType string) StepOption {
	return stepOptionFunc(func(o *stepOptions) { o.subType = subType })
}

// WithOnPause sets a hook that runs after the step paused the durable
// execution. A step pauses when its retry decision sets
// [RetryDecision.Pause].
//
// EXPERIMENTAL: this function is experimental and may be changed or
// removed in future releases.
//
// The hook receives the execution ARN, the step, and the failed attempt.
// So the hook can, for example, send the execution ARN to an Amazon SQS
// queue, and a consumer of that queue later calls the Lambda
// ResumeDurableExecution API:
//
//	durable.Step(ctx, "charge", charge,
//		durable.WithRetry(durable.MustNewRetryStrategy(durable.RetryConfig{MaxAttempts: 5, PauseEvery: 2})),
//		durable.WithOnPause(func(ctx context.Context, info durable.StepPauseInfo) error {
//			_, err := sqsClient.SendMessage(ctx, &sqs.SendMessageInput{
//				QueueUrl:    aws.String(queueURL),
//				MessageBody: aws.String(info.ExecutionArn),
//			})
//			return err
//		}))
//
// The hook runs only after the PauseDurableExecution call succeeded. It
// does not run when the decision does not pause, when the pause call
// fails, when the [ExecutionClient] does not implement [ExecutionPauser],
// or when the decision does not retry. The step and the invocation wait
// for the hook. Then the invocation ends with PENDING.
//
// When the hook returns an error or panics, the SDK logs a warning and the
// execution stays paused. The error does not fail the step or the
// execution.
//
// The hook is not checkpointed, and it does not run on replay. It runs at
// most once per pause. When the invocation fails or times out while the
// hook runs, the work of the hook can be lost. So for a signal that must
// not be lost, also consume the EventBridge "Durable Execution Status
// Change" event with status PAUSED. The time of the hook counts toward the
// function timeout. The ctx the hook receives ends with the invocation.
// The execution role needs permission for every call the hook makes, for
// example sqs:SendMessage.
func WithOnPause(fn func(ctx context.Context, info StepPauseInfo) error) StepOption {
	return stepOptionFunc(func(o *stepOptions) { o.onPause = fn })
}

type stepOptions struct {
	retry     RetryStrategy
	serdes    Serdes
	semantics StepSemantics

	// invalid is set when an option that belongs only to DAG task
	// registration, such as WithRunIf, is passed to a native operation.
	invalid error

	// subType is the [WithStepSubType] value while the options are
	// applied, and the resolved subtype once resolveStepOptions returns.
	subType string

	// onPause is the [WithOnPause] hook, or nil.
	onPause func(context.Context, StepPauseInfo) error
}

// resolveStepOptions applies opts over the defaults and resolves the
// step's subtype. An invalid subtype is a configuration error.
func resolveStepOptions(ec *execContext, op, name string, opts []StepOption) (stepOptions, error) {
	retry := ec.defaultRetryStrategy
	if retry == nil {
		retry = ExponentialBackoff()
	}
	options := stepOptions{retry: retry, serdes: ec.serdesDefaults().serdes, semantics: ec.defaultStepSemantics}
	for _, o := range opts {
		o.applyStep(&options)
	}
	if options.invalid != nil {
		return stepOptions{}, options.invalid
	}
	subType, err := resolveOperationSubType(op, name, "WithStepSubType", options.subType, OperationSubTypeStep)
	if err != nil {
		return stepOptions{}, err
	}
	options.subType = subType
	return options, nil
}

type stepOptionFunc func(*stepOptions)

func (f stepOptionFunc) applyStep(o *stepOptions) { f(o) }

func (f stepOptionFunc) applyTask(o *taskOptions) {
	o.stepOpts = append(o.stepOpts, f)
}

// Step executes fn as a durable step: its result is checkpointed, and on
// replay the stored result is returned without re-executing fn. name
// identifies the step for tracking and debugging; pass "" for an unnamed
// step.
//
// A step is a single atomic unit of work and must not create durable
// operations. To group durable operations, use [RunInChildContext] or [Go].
//
// If fn fails and its retry strategy schedules another attempt, the next
// attempt runs when the retry delay elapses. When that happens while other
// work of the handler is still running, it runs in the same invocation.
// When nothing else can make progress, the invocation ends and the
// execution resumes in a new invocation when the delay elapses, so a
// retrying step does not hold the invocation open. If fn fails after
// exhausting its retry strategy, Step returns a [*StepError].
func Step[O any](ctx Context, name string, fn func(StepContext) (O, error), opts ...StepOption) (O, error) {
	return step(ctx, name, counterIDSource(), fn, opts...)
}

// step is [Step] with the operation ID source ids. The internal explicit-ID
// path uses it to run the existing step handler under a caller-supplied ID.
func step[O any](ctx Context, name string, ids operationIDSource, fn func(StepContext) (O, error), opts ...StepOption) (O, error) {
	var zero O
	ec, ok := ctx.(*execContext)
	if !ok {
		return zero, fmt.Errorf("durable: Step %q: Context was not created by the SDK", name)
	}

	options, err := resolveStepOptions(ec, "Step", name, opts)
	if err != nil {
		return zero, err
	}

	id, err := ids.claim(ec, name, options.subType)
	if err != nil {
		return zero, err
	}
	out, err := runStep(ec, id, name, fn, options, nil)
	ec.observeOutcome(id, err)
	return out, err
}

// StepAsync is [Step], except that fn runs concurrently and the result is
// delivered through the returned future. The operation's identity is
// claimed before StepAsync returns, so consecutive StepAsync calls from one
// goroutine are replay-deterministic.
//
// A retry whose next attempt becomes due while other work runs runs in the
// same invocation, as for [Step]. On invocation suspension, the returned
// future is settled with errSuspendExecution so goroutines blocked on
// [Future.Result] unwind.
//
// StepAsync queues the step's start operation before it returns, so a
// future the handler never awaits is still recorded, and the SDK sends the
// start before the invocation responds. The invocation does not wait for a
// future that nothing awaits: it answers with the handler's outcome, so
// the step body may not run to completion. The JavaScript SDK behaves the
// same way.
func StepAsync[O any](ctx Context, name string, fn func(StepContext) (O, error), opts ...StepOption) *Future[O] {
	ec, ok := ctx.(*execContext)
	if !ok {
		return newFailedFuture[O](fmt.Errorf("durable: StepAsync %q: Context was not created by the SDK", name))
	}

	options, err := resolveStepOptions(ec, "StepAsync", name, opts)
	if err != nil {
		return newFailedFuture[O](err)
	}

	id, err := ec.claimOperation(name, options.subType)
	if err != nil {
		return newFailedFuture[O](err)
	}
	op := ec.state.get(id)
	if ec.unfinishedInSucceededContext(op) {
		return newUnfinishedReplayFuture[O](ec.suspend)
	}

	// The START of a step with no record is queued on the calling
	// goroutine, so it is queued before the handler can return. Under
	// AtMostOnce the body waits for the call that carries it.
	var start *queuedStart
	if op == nil {
		update := stepUpdate(ec, id, name, options.subType, OperationActionStart)
		start, err = ec.checkpointer.queueStart(ec, update, options.semantics == AtMostOnce)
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
		result, runErr := runStep(branch, id, name, fn, options, start)
		fut.settle(result, runErr)
	}()

	return fut
}

// errRetryScheduled matches the error settleStepFailure returns after it
// checkpointed a RETRY. runStep then waits for the next attempt to become
// due. It never leaves runStep.
var errRetryScheduled = errors.New("durable: step retry scheduled")

// retryScheduledError reports a checkpointed RETRY and when its next
// attempt is due by the local clock.
type retryScheduledError struct {
	due time.Time
}

func (e *retryScheduledError) Error() string { return errRetryScheduled.Error() }

func (e *retryScheduledError) Is(target error) bool { return target == errRetryScheduled }

// retryDue returns when the retry reported by err is due, or zero.
func retryDue(err error) time.Time {
	var r *retryScheduledError
	if errors.As(err, &r) {
		return r.due
	}
	return time.Time{}
}

// runStep drives one step operation from its checkpointed status: return a
// terminal outcome from replay, wait for a scheduled retry, or execute an
// attempt. After a RETRY checkpoint, or when the step is replayed with a
// retry pending, the goroutine parks until a checkpoint response or a poll
// reports the step READY, and the next attempt then runs in the same
// invocation. The first poll is sent when the next attempt is due. The
// invocation suspends instead when nothing else can make progress first.
//
// Operation lifecycle hooks: the start is dispatched once per
// invocation, before the first attempt the invocation runs. It reports
// IsReplay true when the step already has a checkpoint. A step whose
// previous attempt was interrupted under AtMostOnce replays its
// start instead, with IsReplay true and the checkpointed start time. The end is
// dispatched with the step's outcome; a step that is still waiting for an
// attempt when the invocation suspends dispatches no end. A step replayed
// from a terminal checkpoint dispatches no start. It dispatches its end,
// with the checkpointed timestamps, attempt count, and outcome, only when
// the outcome is new to this invocation; see dispatchReplayedEnd.
//
// start, when non-nil, is the START that StepAsync queued for a step with
// no record. The first attempt then sends no START of its own; a later
// attempt after a RETRY sends its START as usual.
func runStep[O any](ec *execContext, id, name string, fn func(StepContext) (O, error), options stepOptions, start *queuedStart) (O, error) {
	var zero O
	op := ec.state.get(id)
	if start != nil {
		// The step had no record when its START was queued. A record the
		// START response has merged since then is this attempt's own.
		op = nil
	}

	if err := validateReplayConsistency(op, string(OperationTypeStep), options.subType, name); err != nil {
		return zero, err
	}
	if ec.unfinishedInSucceededContext(op) {
		return zero, ec.parkUnfinishedReplay(op, id, string(OperationTypeStep), options.subType, name)
	}

	// lastAttempt is the attempt this invocation ran last, 0 before the
	// first. A READY record that omits the attempt count still advances.
	lastAttempt := 0
	var liveInfo OperationHookInfo
	started := false
	for {
		attempt := lastAttempt + 1
		if op != nil && op.step != nil {
			attempt = max(attempt, op.step.attempt+1)
		}

		if op != nil {
			switch op.status {
			case statusSucceeded:
				if op.step == nil {
					return zero, fmt.Errorf("durable: step %q: checkpointed %s operation has no step details", name, op.status)
				}
				// The end, when this invocation dispatches one, is
				// dispatched before the result is deserialized. So a
				// failing Serdes does not suppress it.
				info := stepReplayedInfo(ec, id, name, options.subType, op)
				info.Result = op.step.result
				dispatchReplayedEnd(ec, id, info, PluginOperationSucceeded)
				var out O
				if err := options.serdes.Unmarshal(ec.Context, ec.serdesCtx(id), []byte(op.step.result), &out); err != nil {
					return zero, ec.serdesFailure(name, serdesDirectionUnmarshal, err)
				}
				return out, nil

			case statusFailed:
				if op.step == nil {
					return zero, fmt.Errorf("durable: step %q: checkpointed %s operation has no step details", name, op.status)
				}
				// The end reports the *StepError the caller receives, as
				// the live end of a failed step does.
				stepErr := newStepError(name, op.step.attempt, op.step.record())
				info := stepReplayedInfo(ec, id, name, options.subType, op)
				info.Error = stepErr
				dispatchReplayedEnd(ec, id, info, PluginOperationFailed)
				return zero, stepErr

			case statusPending:
				// A retry is scheduled and its timer has not fired.
				// Wait until the next attempt is due. Operation hooks
				// are not fired for a still-pending operation.
				next, err := ec.awaitOperation(id, attemptDueRecord, nextAttemptTime(time.Time{}))
				if err != nil {
					return zero, err
				}
				op = next
				continue

			case statusStarted:
				if options.semantics == AtMostOnce && lastAttempt == 0 {
					// The previous attempt was interrupted before
					// recording an outcome and must not re-execute. The
					// step is re-entered before it settled, so its start
					// is replayed; the end belongs to this invocation when
					// it records the terminal failure.
					started = true
					liveInfo = ec.operationHookInfo(id, name, string(OperationTypeStep), options.subType, true)
					liveInfo.Attempt = attempt
					liveInfo.StartTimestamp = op.startTimestamp
					dispatchOperationStart(ec, liveInfo, PluginOperationStarted)
					liveInfo.IsReplay = false
					// The body did not fail in this invocation, so the
					// decision's Pause is ignored.
					result, err := settleStepFailure[O](ec, id, name, options, &StepInterruptedError{Name: name}, nil, attempt, false)
					if !errors.Is(err, errRetryScheduled) {
						if err != nil && !errors.Is(err, errSuspendExecution) {
							setCheckpointedEndTimes(&liveInfo, ec.state.get(id))
							liveInfo.Error = err
							dispatchOperationEnd(ec, liveInfo, PluginOperationFailed)
						}
						return result, err
					}
					lastAttempt = attempt
					next, aerr := ec.awaitOperation(id, attemptDueRecord, nextAttemptTime(retryDue(err)))
					if aerr != nil {
						return zero, aerr
					}
					op = next
					continue
				}

			case statusReady, statusCancelled, statusTimedOut, statusStopped:
				// READY executes below. The remaining statuses are not
				// produced for step operations; execute and let the
				// backend reject the update if the state is invalid.
			}
		}

		// OnOperationStart, once per invocation, before the first attempt
		// this invocation runs. op is nil for a step with no checkpoint,
		// and the start is live. Else a previous invocation checkpointed
		// the step and recorded no outcome, and the start is replayed.
		//
		// A replayed start reports the start time that the checkpoint
		// holds, or the current time when the checkpoint holds none. A
		// live start has no checkpoint yet and reports the current time.
		if !started {
			started = true
			liveInfo = ec.operationHookInfo(id, name, string(OperationTypeStep), options.subType, op != nil)
			liveInfo.Attempt = attempt
			liveInfo.StartTimestamp = checkpointedStartTime(op)
			dispatchOperationStart(ec, liveInfo, PluginOperationStarted)
		}
		liveInfo.Attempt = attempt

		// The attempt counts as executing from its START checkpoint through
		// the checkpoint of its outcome, so an invocation whose handler blocks
		// meanwhile waits for the outcome to be recorded before it suspends.
		var succeed queuedSucceed
		result, err := func() (O, error) {
			ec.suspend.enterExecuting()
			defer ec.suspend.exitExecuting()
			return executeStepAttempt(ec, id, name, fn, options, op, attempt, start, &succeed)
		}()
		start = nil
		lastAttempt = attempt

		if errors.Is(err, errRetryScheduled) {
			next, aerr := ec.awaitOperation(id, attemptDueRecord, nextAttemptTime(retryDue(err)))
			if aerr != nil {
				return zero, aerr
			}
			op = next
			continue
		}

		// OnOperationEnd for live execution. The outcome was recorded by
		// this invocation, so the end is live even when the step was
		// re-entered from STARTED, READY, or PENDING. See
		// setCheckpointedEndTimes for the times the end reports.
		liveInfo.IsReplay = false
		// The attempt waited for its terminal checkpoint, and the response
		// merged the step record into the state. So the record holds the
		// checkpointed times and result, which the end reports as the
		// replayed end does.
		//
		// The attempt did not wait when it queued a SUCCEED under
		// AtLeastOnceAsync. The record then holds the times and the result
		// or not, depending on timing. So that end reads no record. It
		// reports the current time, and the payload the SUCCEED carries.
		//
		// The response to an awaited SUCCEED can omit the record. The
		// state then holds no SUCCEEDED record, and the end reports the
		// payload too.
		var rec *operation
		endResult := succeed.payload
		if !succeed.unawaited {
			rec = ec.state.get(id)
			if rec != nil && rec.status == statusSucceeded {
				endResult = rec.operationResult()
			}
		}
		if err == nil {
			setCheckpointedEndTimes(&liveInfo, rec)
			liveInfo.Result = endResult
			dispatchOperationEnd(ec, liveInfo, PluginOperationSucceeded)
		} else if !errors.Is(err, errSuspendExecution) {
			setCheckpointedEndTimes(&liveInfo, rec)
			liveInfo.Error = err
			dispatchOperationEnd(ec, liveInfo, PluginOperationFailed)
		}
		// If errSuspendExecution: the invocation ended under the step, no
		// OnOperationEnd.
		return result, err
	}
}

// stepReplayedInfo returns the end info of the replayed step id, whose
// checkpoint op is terminal: the checkpointed timestamps and the attempt
// count recorded with the outcome.
func stepReplayedInfo(ec *execContext, id, name, subType string, op *operation) OperationHookInfo {
	info := ec.operationHookInfo(id, name, string(OperationTypeStep), subType, true)
	info.Attempt = op.step.attempt
	info.StartTimestamp = op.startTimestamp
	info.EndTimestamp = op.endTimestamp
	return info
}

// queuedSucceed describes the SUCCEED that a step attempt queued. The
// zero value means the attempt queued none.
type queuedSucceed struct {
	// payload is the serialized result that the SUCCEED carries.
	payload string
	// unawaited is true when the attempt queued the SUCCEED without
	// waiting for it, as it does under AtLeastOnceAsync.
	unawaited bool
}

// executeStepAttempt runs one attempt of the step body and checkpoints its
// outcome. start, when non-nil, is the attempt's START, already queued by
// StepAsync. succeed receives what the attempt queued as its SUCCEED.
func executeStepAttempt[O any](ec *execContext, id, name string, fn func(StepContext) (O, error), options stepOptions, op *operation, attempt int, start *queuedStart, succeed *queuedSucceed) (O, error) {
	var zero O

	if start != nil {
		if err := start.await(ec); err != nil {
			if errors.Is(err, errCheckpointTerminated) {
				return zero, errSuspendExecution
			}
			return zero, err
		}
	} else if op == nil || op.status != statusStarted {
		// Under AtLeastOnce the body runs again on the next
		// invocation when the START was not recorded, so the START is
		// queued without waiting. Under AtMostOnce the body must
		// not run before the START is recorded, so the START is awaited.
		update := stepUpdate(ec, id, name, options.subType, OperationActionStart)
		var err error
		if options.semantics == AtMostOnce {
			err = ec.checkpointer.checkpoint(ec, []OperationUpdate{update})
		} else {
			err = ec.checkpointer.checkpointNoWait(ec, update)
		}
		if err != nil {
			if errors.Is(err, errCheckpointTerminated) {
				return zero, errSuspendExecution
			}
			return zero, err
		}
	}

	attemptInfo := AttemptHookInfo{
		OperationHookInfo: OperationHookInfo{
			ExecutionArn:    ec.executionArn,
			ID:              hashID(id),
			Name:            name,
			Type:            string(OperationTypeStep),
			SubType:         options.subType,
			Status:          PluginOperationStarted,
			Attempt:         attempt,
			IsReplay:        ec.IsReplaying(),
			ParentID:        ec.parentWireID(),
			StartTimestamp:  time.Now(),
			ChildrenOmitted: ec.childrenOmittedAt(ec.hookDepth),
		},
		Attempt: attempt,
	}

	// OnOperationAttemptStart
	dispatchNotification(ec.operationHooks(), func(p *Plugin) {
		if p.OnOperationAttemptStart != nil {
			p.OnOperationAttemptStart(ec, attemptInfo)
		}
	})

	// WrapOperationAttemptFn wraps the step body execution.
	var result O
	var stepErr error
	// stepTrace is the stack trace captured when the step body failed. It
	// is recorded with the failure; nil when the body succeeded or capture
	// is disabled.
	var stepTrace []string

	wrappedResult, wrappedErr := wrapChain(ec.operationHooks(), ec,
		func(p *Plugin) wrapHook {
			if p.WrapOperationAttemptFn == nil {
				return nil
			}
			return func(ctx context.Context, innerFn wrapBody) (any, error) {
				return p.WrapOperationAttemptFn(ctx, attemptInfo, innerFn)
			}
		},
		func(ctx context.Context) (any, error) {
			r, trace, e := runStepFunc(ctx, ec, id, name, fn, attempt)
			stepTrace = trace
			return r, e
		},
	)
	// The attempt ends when the body and the wrap hooks around it return.
	// Every attempt-end info carries this time, so a failed and a
	// succeeded attempt measure the same span. The success hook fires
	// after the checkpoint, but the checkpoint is not part of the attempt.
	// The time comes from the SDK's clock, as the attempt's StartTimestamp
	// does.
	attemptEnd := attemptInfo.OperationHookInfo
	attemptEnd.EndTimestamp = time.Now()
	if wrappedErr != nil {
		stepErr = wrappedErr
	} else if wrappedResult != nil {
		result, _ = wrappedResult.(O)
	}

	if stepErr != nil {
		// OnOperationAttemptEnd with FAILED outcome.
		dispatchNotification(ec.operationHooks(), func(p *Plugin) {
			if p.OnOperationAttemptEnd != nil {
				p.OnOperationAttemptEnd(ec, AttemptEndHookInfo{
					OperationHookInfo: attemptEnd,
					Attempt:           attempt,
					Outcome:           PluginAttemptFailed,
					Error:             stepErr,
				})
			}
		})
		return settleStepFailure[O](ec, id, name, options, stepErr, stepTrace, attempt, true)
	}

	serialized, err := options.serdes.Marshal(ec.Context, ec.serdesCtx(id), result)
	if err != nil {
		failure := ec.serdesFailure(name, serdesDirectionMarshal, err)
		dispatchNotification(ec.operationHooks(), func(p *Plugin) {
			if p.OnOperationAttemptEnd != nil {
				p.OnOperationAttemptEnd(ec, AttemptEndHookInfo{
					OperationHookInfo: attemptEnd,
					Attempt:           attempt,
					Outcome:           PluginAttemptFailed,
					Error:             failure,
				})
			}
		})
		if isSerdesInvocationEnd(failure) {
			// A transient serdes failure records nothing: the
			// invocation ends and the attempt runs again in the next.
			return zero, failure
		}
		// The result cannot be stored, and storing it again cannot
		// succeed, so the retry strategy is not consulted.
		return failStep[O](ec, id, name, options.subType, failure, nil, attempt)
	}

	// Decode the value as replay will see it: from the serialized
	// payload, so first execution and replay observe an identical result.
	// The decode runs before the success is recorded, so a transient
	// failure ends the invocation with no outcome and the next invocation
	// runs the attempt again.
	out, decodeErr := decodeLiveResult[O](ec, options.serdes, id, name, serialized)
	if isSerdesInvocationEnd(decodeErr) {
		dispatchNotification(ec.operationHooks(), func(p *Plugin) {
			if p.OnOperationAttemptEnd != nil {
				p.OnOperationAttemptEnd(ec, AttemptEndHookInfo{
					OperationHookInfo: attemptEnd,
					Attempt:           attempt,
					Outcome:           PluginAttemptFailed,
					Error:             decodeErr,
				})
			}
		})
		return zero, decodeErr
	}

	succeed.payload = string(serialized)
	update := stepUpdate(ec, id, name, options.subType, OperationActionSucceed)
	update.Payload = aws.String(succeed.payload)
	// Under AtLeastOnceAsync the SUCCEED is queued without waiting. The
	// flusher sends calls in queue order, and the invocation sends every
	// queued request before it reports an outcome, so a later recorded
	// checkpoint implies this one is recorded too.
	var cerr error
	if options.semantics == AtLeastOnceAsync {
		succeed.unawaited = true
		cerr = ec.checkpointer.checkpointNoWait(ec, update)
	} else {
		cerr = ec.checkpointer.checkpoint(ec, []OperationUpdate{update})
	}
	if cerr != nil {
		if errors.Is(cerr, errCheckpointTerminated) {
			return zero, errSuspendExecution
		}
		return zero, cerr
	}

	// OnOperationAttemptEnd with SUCCEEDED outcome.
	dispatchNotification(ec.operationHooks(), func(p *Plugin) {
		if p.OnOperationAttemptEnd != nil {
			p.OnOperationAttemptEnd(ec, AttemptEndHookInfo{
				OperationHookInfo: attemptEnd,
				Attempt:           attempt,
				Outcome:           PluginAttemptSucceeded,
			})
		}
	})

	if decodeErr != nil {
		return zero, decodeErr
	}
	return out, nil
}

// failStep checkpoints a terminal FAIL of the step recording cause, and
// returns the [*StepError] the caller receives. It does not consult the
// retry strategy. settleStepFailure calls it when the strategy stops. A
// failure no retry can resolve, such as a result the serdes cannot
// marshal, calls it directly, so the step body runs once. trace is the
// stack trace captured where the failure arose; nil when there is none.
func failStep[O any](ec *execContext, id, name, subType string, cause error, trace []string, attempt int) (O, error) {
	var zero O
	rec := recordOf(cause).withTrace(trace)
	update := stepUpdate(ec, id, name, subType, OperationActionFail)
	update.Error = errorObjectFromRecord(rec)
	if err := ec.checkpointer.checkpoint(ec, []OperationUpdate{update}); err != nil {
		if errors.Is(err, errCheckpointTerminated) {
			return zero, errSuspendExecution
		}
		return zero, err
	}
	return zero, newStepError(name, attempt, rec)
}

// settleStepFailure consults the retry strategy for a failed attempt and
// checkpoints the outcome: RETRY with a delay, then returns an error
// matching errRetryScheduled, or FAIL when retries are exhausted. trace is the stack trace
// captured where the step body failed; it is recorded with the failure.
//
// mayPause reports whether the step body failed in this invocation. Only
// then does a decision with Pause set pause the execution: after the RETRY
// checkpoint returns, settleStepFailure asks the client to pause and, when
// the request succeeds, runs the [WithOnPause] hook and ends the invocation
// with PENDING. See pauseAfterRetry.
func settleStepFailure[O any](ec *execContext, id, name string, options stepOptions, cause error, trace []string, attempt int, mayPause bool) (O, error) {
	var zero O

	decision := options.retry(RetryAttempt{Err: cause, Attempt: attempt})
	if !decision.Retry {
		return failStep[O](ec, id, name, options.subType, cause, trace, attempt)
	}
	rec := recordOf(cause).withTrace(trace)

	update := stepUpdate(ec, id, name, options.subType, OperationActionRetry)
	update.Error = errorObjectFromRecord(rec)
	// A strategy that retries without choosing a delay gets the documented
	// default rather than a zero delay, whose scheduling is unspecified.
	delay := decision.Delay
	if delay == 0 {
		delay = DefaultRetryDelay
	}
	delaySec, delayErr := durationToSeconds(delay)
	if delayErr != nil {
		return zero, fmt.Errorf("durable: step %q: retry delay: %w", name, delayErr)
	}
	update.StepOptions = &StepOptions{
		NextAttemptDelaySeconds: aws.Int32(delaySec),
	}
	if err := ec.checkpointer.checkpoint(ec, []OperationUpdate{update}); err != nil {
		if errors.Is(err, errCheckpointTerminated) {
			return zero, errSuspendExecution
		}
		return zero, err
	}

	// The RETRY is recorded, so the pause cannot take the place of this
	// step's last saved checkpoint.
	if mayPause && decision.Pause && pauseAfterRetry(ec, id, name, attempt, cause, options.onPause) {
		return zero, errSuspendExecution
	}

	// The service owns the retry timer and reports the step READY once
	// the delay elapses; the caller waits for that.
	return zero, &retryScheduledError{due: time.Now().Add(time.Duration(delaySec) * time.Second)}
}

// runStepFunc executes the step body with panic recovery: a panicking step
// is a failed attempt, subject to the retry strategy like any other error.
// ctx is the parent of the body's [StepContext]: ec's context, or the one
// the wrap hooks supplied. trace is the stack trace of the failure as
// [runUserFunc] captures it, nil when the body succeeds or when capture is
// disabled.
func runStepFunc[O any](ctx context.Context, ec *execContext, id, name string, fn func(StepContext) (O, error), attempt int) (O, []string, error) {
	return runUserFunc(ec, fn, "durable: step panicked", func() (O, error) {
		defer ec.enterStepBody(id)()
		return fn(&stepContext{Context: ctx, logger: ec.operationLogger(id, name, attempt), attempt: attempt})
	})
}

// stepUpdate assembles the shared fields of a step operation update.
// subType is the step's resolved subtype. IDs are hashed to their wire
// form.
func stepUpdate(ec *execContext, id, name, subType string, action OperationAction) OperationUpdate {
	update := OperationUpdate{
		Id:      aws.String(hashID(id)),
		Type:    OperationTypeStep,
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

// stepContext is the concrete [StepContext] passed to step bodies.
type stepContext struct {
	context.Context
	logger  *slog.Logger
	attempt int
}

// Compile-time assertion that stepContext implements StepContext. It fails
// to build if stepContext loses a method the interface requires. It does not
// detect removal of sealed from the interface alone, because a concrete type
// may carry methods its interface omits. TestStepContextSealedVarSatisfied
// checks the interface side by reflection.
var _ StepContext = (*stepContext)(nil)

func (c *stepContext) Logger() *slog.Logger { return c.logger }

// Attempt returns the 1-based attempt number of the current execution of
// the user function: a step body, a condition check, or a callback
// submitter.
func (c *stepContext) Attempt() int { return c.attempt }

// sealed marks stepContext as the SDK's StepContext implementation.
func (c *stepContext) sealed() {}

// errorObject converts a Go error into the wire error shape recorded with
// FAIL and RETRY updates. The ErrorType follows [wireErrorType], the same
// rule the FAILED invocation response uses. ErrorData carries the payload
// attached with [WithErrorData], when the chain holds one.
func errorObject(err error) *ErrorObject {
	return errorObjectFromRecord(recordOf(err))
}

// errorObjectFromRecord converts a failure record into the wire error
// shape. Empty fields are omitted.
func errorObjectFromRecord(rec errorRecord) *ErrorObject {
	obj := &ErrorObject{
		ErrorType:    aws.String(rec.errType),
		ErrorMessage: aws.String(rec.message),
	}
	if rec.data != "" {
		obj.ErrorData = aws.String(rec.data)
	}
	if len(rec.stackTrace) > 0 {
		obj.StackTrace = rec.stackTrace
	}
	return obj
}

// newStepError builds the [StepError] for a failed step from the failure
// record, on both the first invocation and on replay.
func newStepError(name string, attempts int, rec errorRecord) *StepError {
	return &StepError{
		Name: name, Attempts: attempts,
		ErrorType: rec.errType, Message: rec.message, ErrorData: rec.data, StackTrace: rec.stackTrace,
		Err: rec.cause("", nil),
	}
}

// replayedError is the stand-in for a recorded failure. It carries the
// wire ErrorType and message of the error that escaped an operation, and
// nothing else, so a typed operation error wrapping it looks the same on
// the first invocation as on replay. Its Error() is "<ErrorType>: <message>".
type replayedError struct {
	errType  string
	message  string
	sentinel error // optional sentinel for errors.Is matching
}

var _ error = (*replayedError)(nil)

func (e *replayedError) Error() string {
	if e.errType == "" {
		return e.message
	}
	return e.errType + ": " + e.message
}

func (e *replayedError) Unwrap() error { return e.sentinel }
