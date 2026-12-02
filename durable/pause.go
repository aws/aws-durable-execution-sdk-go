// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package durable

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"sync"

	smithy "github.com/aws/smithy-go"
)

// pauseReasonMaxLength is the longest Reason the PauseDurableExecution API
// accepts, in characters.
const pauseReasonMaxLength = 1024

// pauseConflictErrorCode is the error code the PauseDurableExecution API
// returns when the execution has closed or is already paused.
const pauseConflictErrorCode = "ResourceConflictException"

// StepPauseInfo describes the step attempt after which the SDK paused the
// durable execution. The SDK passes it to the hook set with [WithOnPause]
// or [WithSubmitterOnPause]. A minor release may add fields; construct it
// with keyed fields.
//
// EXPERIMENTAL: this type is experimental and may be changed or
// removed in future releases.
type StepPauseInfo struct {
	// ExecutionArn identifies the paused durable execution. Pass it to the
	// Lambda ResumeDurableExecution API to resume the execution.
	ExecutionArn string

	// StepName is the name of the step, or "" for an unnamed step.
	StepName string

	// StepID is the step's wire ID: the operation ID in the execution
	// history and the ID that [OperationHookInfo] reports.
	StepID string

	// Attempt is the 1-based number of the failed attempt.
	Attempt int

	// Err is the error that failed the attempt.
	Err error
}

// pauseAfterRetry pauses the durable execution after the RETRY of attempt
// of the step id was recorded. It reports whether the pause request
// succeeded. Then the checkpointer is halted with errSuspendExecution, so
// the invocation ends with PENDING whatever the handler does next, as
// after a checkpoint response without a token.
//
// After a successful request it runs onPause, when set, with cause as the
// error of the attempt, and returns once onPause returns. The invocation
// waits for onPause before it responds; see pauseHooks.
//
// It reports false, and requests nothing, when the step's batch branch was
// abandoned, or when the client does not implement [ExecutionPauser]. It
// reports false after a failed request too, which it logs as a warning.
// The step then waits for its retry as usual, and onPause does not run.
func pauseAfterRetry(ec *execContext, id, name string, attempt int, cause error, onPause func(context.Context, StepPauseInfo) error) bool {
	// A branch abandoned by its batch records nothing that belongs to the
	// batch result, so it must not pause the execution.
	if ec.abandon.abandoned() {
		return false
	}
	pauser, ok := ec.checkpointer.client.(ExecutionPauser)
	if !ok {
		return false
	}
	// The hook is counted before the pause request. So the invocation,
	// which may end as soon as the checkpointer halts, sees it running.
	if onPause != nil {
		ec.checkpointer.pauseHooks.start()
		defer ec.checkpointer.pauseHooks.done()
	}
	wireID := hashID(id)
	_, err := pauser.PauseExecution(ec, PauseExecutionInput{
		ExecutionArn: ec.executionArn,
		ClientToken:  pauseClientToken(ec.executionArn, wireID, attempt),
		Reason:       pauseReason(name, wireID, attempt),
	})
	if err != nil {
		ec.operationLogger(id, name, attempt).WarnContext(ec, pauseFailureMessage(name, wireID, attempt, err))
		return false
	}
	ec.checkpointer.halt(errSuspendExecution)
	if onPause != nil {
		runPauseHook(ec, id, name, attempt, onPause, StepPauseInfo{
			ExecutionArn: ec.executionArn,
			StepName:     name,
			StepID:       wireID,
			Attempt:      attempt,
			Err:          cause,
		})
	}
	return true
}

// runPauseHook calls onPause with info. An error or a panic of onPause is
// logged as a warning and does not change the outcome: the execution
// stays paused.
//
// The hook's context has the values of the step's context, and the
// deadline and cancellation of the invocation's context. So a hook of a
// step the handler does not await keeps its context after the handler
// returns, while the invocation waits for it.
func runPauseHook(ec *execContext, id, name string, attempt int, onPause func(context.Context, StepPauseInfo) error, info StepPauseInfo) {
	err := func() (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("durable: OnPause hook panicked: %v", r)
			}
		}()
		ctx := context.Context(ec.Context)
		if lifetime := ec.checkpointer.invocationCtx; lifetime != nil {
			ctx = newNoWaitContext(ctx, lifetime)
		}
		return onPause(ctx, info)
	}()
	if err != nil {
		ec.operationLogger(id, name, attempt).WarnContext(ec, fmt.Sprintf(
			"The OnPause hook of step %q failed after the pause that followed attempt %d. The execution stays paused. Error: %v",
			stepLabel(name, info.StepID), attempt, err))
	}
}

// pauseHooks counts the OnPause hooks that run in one invocation. The
// invocation waits until none runs before it responds, so a hook finishes
// before Lambda freezes or ends the invocation.
type pauseHooks struct {
	mu      sync.Mutex
	running int
	// idle is closed when running drops to zero. A new channel is made
	// each time running rises from zero.
	idle chan struct{}
}

// start counts one more running hook.
func (p *pauseHooks) start() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.running == 0 {
		p.idle = make(chan struct{})
	}
	p.running++
}

// done counts one fewer running hook.
func (p *pauseHooks) done() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.running--
	if p.running == 0 {
		close(p.idle)
	}
}

// wait blocks until no hook runs, or until ctx is done.
func (p *pauseHooks) wait(ctx context.Context) {
	p.mu.Lock()
	if p.running == 0 {
		p.mu.Unlock()
		return
	}
	idle := p.idle
	p.mu.Unlock()
	select {
	case <-idle:
	case <-ctx.Done():
	}
}

// pauseClientToken returns the ClientToken of the pause request after
// attempt of the step with wire ID wireID: the SHA-256 of
// "pause:<execution ARN>:<wire ID>:<attempt>" as 64 lowercase hex
// characters. It is the same when the attempt runs again and differs
// across executions and attempts.
func pauseClientToken(executionArn, wireID string, attempt int) string {
	sum := sha256.Sum256([]byte("pause:" + executionArn + ":" + wireID + ":" + strconv.Itoa(attempt)))
	return hex.EncodeToString(sum[:])
}

// pauseReason returns the Reason of the pause request: `Step "<name>"
// failed attempt <n>`, with the wire ID when the step has no name, cut to
// pauseReasonMaxLength characters.
func pauseReason(name, wireID string, attempt int) string {
	reason := fmt.Sprintf("Step %q failed attempt %d", stepLabel(name, wireID), attempt)
	if runes := []rune(reason); len(runes) > pauseReasonMaxLength {
		reason = string(runes[:pauseReasonMaxLength])
	}
	return reason
}

// stepLabel names a step in pause messages: its name, or its wire ID when
// it has no name.
func stepLabel(name, wireID string) string {
	if name != "" {
		return name
	}
	return wireID
}

// pauseFailureMessage returns the warning logged when the pause request
// failed. It names the error code and the error message. A ResourceConflictException means the
// execution has closed or is already paused; for every other error a
// missing permission is one possible cause.
func pauseFailureMessage(name, wireID string, attempt int, err error) string {
	code := pauseErrorName(err)
	hint := "A missing lambda:PauseDurableExecution permission on the execution role is one possible cause."
	if code == pauseConflictErrorCode {
		hint = "The execution has closed (for example, stopped) or is already paused."
	}
	return fmt.Sprintf("Could not pause the execution after attempt %d of step %q. Retrying as usual. Error: %s: %v. %s",
		attempt, stepLabel(name, wireID), code, err, hint)
}

// pauseErrorName returns the error code of a service error, or the Go type
// of any other error.
func pauseErrorName(err error) string {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode() != "" {
		return apiErr.ErrorCode()
	}
	return fmt.Sprintf("%T", err)
}
