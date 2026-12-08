package durable

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// opEvent is one recorded operation lifecycle hook call.
type opEvent struct {
	hook string // "start" or "end"
	info OperationHookInfo
}

// opRecorder is a plugin that records every OnOperationStart and
// OnOperationEnd call in dispatch order.
type opRecorder struct {
	mu     sync.Mutex
	events []opEvent
}

func (r *opRecorder) plugin() Plugin {
	return Plugin{
		OnOperationStart: func(_ context.Context, info OperationHookInfo) {
			r.mu.Lock()
			r.events = append(r.events, opEvent{hook: "start", info: info})
			r.mu.Unlock()
		},
		OnOperationEnd: func(_ context.Context, info OperationHookInfo) {
			r.mu.Lock()
			r.events = append(r.events, opEvent{hook: "end", info: info})
			r.mu.Unlock()
		},
	}
}

// take returns the recorded events and clears the recorder.
func (r *opRecorder) take() []opEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	evs := r.events
	r.events = nil
	return evs
}

// forName returns the events for the operation with the given name.
func eventsForName(evs []opEvent, name string) []opEvent {
	var out []opEvent
	for _, ev := range evs {
		if ev.info.Name == name {
			out = append(out, ev)
		}
	}
	return out
}

// summarize renders events as "hook:name:status:replay" strings for
// sequence assertions.
func summarize(evs []opEvent) []string {
	out := make([]string, 0, len(evs))
	for _, ev := range evs {
		out = append(out, fmt.Sprintf("%s:%s:%s:%v", ev.hook, ev.info.Name, ev.info.Status, ev.info.IsReplay))
	}
	return out
}

func assertSequence(t *testing.T, got []opEvent, want ...string) {
	t.Helper()
	g := summarize(got)
	if len(g) != len(want) {
		t.Fatalf("event sequence = %v, want %v", g, want)
	}
	for i := range want {
		if g[i] != want[i] {
			t.Fatalf("event sequence = %v, want %v", g, want)
		}
	}
}

var (
	lifecycleStart = time.Date(2026, 8, 1, 10, 0, 0, 0, time.UTC)
	lifecycleEnd   = time.Date(2026, 8, 1, 10, 0, 5, 0, time.UTC)
)

func lifecycleExecOp() wireOperation {
	return wireOperation{Id: "exec", Status: "STARTED", Type: "EXECUTION", ExecutionDetails: &wireExecutionDetails{InputPayload: `"hello"`}}
}

// assertIdentity checks the identity fields the helper fills for every
// hook of one operation.
func assertIdentity(t *testing.T, ev opEvent, id, name, opType, subType, parentID string) {
	t.Helper()
	if ev.info.ID != id {
		t.Errorf("%s ID = %q, want %q", ev.hook, ev.info.ID, id)
	}
	if ev.info.Name != name {
		t.Errorf("%s Name = %q, want %q", ev.hook, ev.info.Name, name)
	}
	if ev.info.Type != opType {
		t.Errorf("%s Type = %q, want %q", ev.hook, ev.info.Type, opType)
	}
	if ev.info.SubType != subType {
		t.Errorf("%s SubType = %q, want %q", ev.hook, ev.info.SubType, subType)
	}
	if ev.info.ParentID != parentID {
		t.Errorf("%s ParentID = %q, want %q", ev.hook, ev.info.ParentID, parentID)
	}
	if ev.info.ExecutionArn == "" {
		t.Errorf("%s ExecutionArn is empty", ev.hook)
	}
}

// runSuspendResumeUpdated drives handler through a first invocation with
// an empty state, asserts it suspends, then a second invocation with
// resumeOps in the state, asserts it finishes with wantFinal, and returns
// the events of each invocation. The second invocation payload lists
// updatedIDs (wire IDs) as the operations updated since the first
// invocation.
func runSuspendResumeUpdated(t *testing.T, handler func(context.Context, []byte) ([]byte, error), rec *opRecorder, resumeOps []wireOperation, updatedIDs []string, wantFinal string) (first, second []opEvent) {
	t.Helper()
	resp, err := handler(makePluginContext(), makePluginPayload(t, "arn:test:lifecycle", "tok1", nil))
	if err != nil {
		t.Fatal(err)
	}
	assertPluginResponseStatus(t, resp, invocationPending)
	first = rec.take()

	resp, err = handler(makePluginContext(), makePluginPayloadWithUpdated(t, "arn:test:lifecycle", "tok2", append([]wireOperation{lifecycleExecOp()}, resumeOps...), updatedIDs))
	if err != nil {
		t.Fatal(err)
	}
	assertPluginResponseStatus(t, resp, wantFinal)
	second = rec.take()
	return first, second
}

// runReplayAgain drives handler through one more invocation with ops in the
// state and no operation listed as updated, as a later invocation that
// replays already-observed outcomes sees it. It asserts the invocation
// finishes with wantFinal and returns its events.
func runReplayAgain(t *testing.T, handler func(context.Context, []byte) ([]byte, error), rec *opRecorder, ops []wireOperation, wantFinal string) []opEvent {
	t.Helper()
	resp, err := handler(makePluginContext(), makePluginPayload(t, "arn:test:lifecycle", "tok3", append([]wireOperation{lifecycleExecOp()}, ops...)))
	if err != nil {
		t.Fatal(err)
	}
	assertPluginResponseStatus(t, resp, wantFinal)
	return rec.take()
}

// waitLifecycleHandlers returns the blocking and async wait handlers under
// test, each followed by a step so the second invocation also emits live
// events after the replayed wait.
func waitLifecycleHandlers(rec *opRecorder) map[string]func(context.Context, []byte) ([]byte, error) {
	after := func(ctx Context) (string, error) {
		return Step(ctx, "after", func(StepContext) (string, error) { return "ok", nil })
	}
	return map[string]func(context.Context, []byte) ([]byte, error){
		"Wait": Wrap(func(ctx Context, _ string) (string, error) {
			if err := Wait(ctx, "pause", 5*time.Second); err != nil {
				return "", err
			}
			return after(ctx)
		}, withTestPlugins(rec.plugin()), withLambdaAPI(&fakePluginClient{})),
		"WaitAsync": Wrap(func(ctx Context, _ string) (string, error) {
			fut := WaitAsync(ctx, "pause", 5*time.Second)
			if _, err := fut.Result(ctx); err != nil {
				return "", err
			}
			return after(ctx)
		}, withTestPlugins(rec.plugin()), withLambdaAPI(&fakePluginClient{})),
	}
}

// TestOperationLifecycleWaitSuspendResume asserts the event sequence for a
// wait across a suspend-and-resume cycle, for Wait and WaitAsync.
//
// Invocation 1 runs the wait live: one STARTED start, no end, then the
// invocation suspends. Invocation 2 lists the wait as updated and replays it
// as SUCCEEDED: no start and one end with IsReplay false carrying the
// checkpointed timestamps, then the following step runs live. Invocation 3
// lists no update, so the wait dispatches no hook.
func TestOperationLifecycleWaitSuspendResume(t *testing.T) {
	for variant := range waitLifecycleHandlers(&opRecorder{}) {
		t.Run(variant, func(t *testing.T) {
			rec := &opRecorder{}
			handler := waitLifecycleHandlers(rec)[variant]
			resumeOps := []wireOperation{{
				Id: hashID("1"), Status: "SUCCEEDED", Type: "WAIT", SubType: "Wait", Name: "pause",
				StartTimestamp: flexTimestamp{Time: lifecycleStart, Valid: true},
				EndTimestamp:   flexTimestamp{Time: lifecycleEnd, Valid: true},
			}}
			first, second := runSuspendResumeUpdated(t, handler, rec, resumeOps, []string{hashID("1")}, invocationSucceeded)

			assertSequence(t, first, "start:pause:STARTED:false")
			live := first[0]
			assertIdentity(t, live, hashID("1"), "pause", string(OperationTypeWait), OperationSubTypeWait, "")
			if live.info.StartTimestamp.IsZero() {
				t.Error("live start: StartTimestamp is zero")
			}
			if !live.info.EndTimestamp.IsZero() {
				t.Error("live start: EndTimestamp must be zero")
			}

			assertSequence(t, second,
				"end:pause:SUCCEEDED:false",
				"start:after:STARTED:false",
				"end:after:SUCCEEDED:false",
			)
			replayedEnd := second[0]
			assertIdentity(t, replayedEnd, hashID("1"), "pause", string(OperationTypeWait), OperationSubTypeWait, "")
			if !replayedEnd.info.StartTimestamp.Equal(lifecycleStart) {
				t.Errorf("replayed end: StartTimestamp = %v, want %v", replayedEnd.info.StartTimestamp, lifecycleStart)
			}
			if !replayedEnd.info.EndTimestamp.Equal(lifecycleEnd) {
				t.Errorf("replayed end: EndTimestamp = %v, want %v", replayedEnd.info.EndTimestamp, lifecycleEnd)
			}

			third := runReplayAgain(t, handler, rec, resumeOps, invocationSucceeded)
			assertSequence(t, third,
				"start:after:STARTED:false",
				"end:after:SUCCEEDED:false",
			)
		})
	}
}

// TestOperationLifecycleWaitReplayedPendingSuspends asserts that a wait
// replayed while still STARTED dispatches one replayed start and no end,
// for Wait and WaitAsync.
func TestOperationLifecycleWaitReplayedPendingSuspends(t *testing.T) {
	for variant := range waitLifecycleHandlers(&opRecorder{}) {
		t.Run(variant, func(t *testing.T) {
			rec := &opRecorder{}
			handler := waitLifecycleHandlers(rec)[variant]
			ops := []wireOperation{lifecycleExecOp(), {
				Id: hashID("1"), Status: "STARTED", Type: "WAIT", SubType: "Wait", Name: "pause",
				StartTimestamp: flexTimestamp{Time: lifecycleStart, Valid: true},
			}}
			resp, err := handler(makePluginContext(), makePluginPayload(t, "arn:test:lifecycle", "tok1", ops))
			if err != nil {
				t.Fatal(err)
			}
			assertPluginResponseStatus(t, resp, invocationPending)
			evs := rec.take()
			assertSequence(t, evs, "start:pause:STARTED:true")
			if !evs[0].info.StartTimestamp.Equal(lifecycleStart) {
				t.Errorf("StartTimestamp = %v, want %v", evs[0].info.StartTimestamp, lifecycleStart)
			}
		})
	}
}

// invokeLifecycleHandlers returns the blocking and async invoke handlers
// under test.
func invokeLifecycleHandlers(rec *opRecorder) map[string]func(context.Context, []byte) ([]byte, error) {
	return map[string]func(context.Context, []byte) ([]byte, error){
		"Invoke": Wrap(func(ctx Context, _ string) (string, error) {
			return Invoke[string](ctx, "call", "target-fn", "in")
		}, withTestPlugins(rec.plugin()), withLambdaAPI(&fakePluginClient{})),
		"InvokeAsync": Wrap(func(ctx Context, _ string) (string, error) {
			return InvokeAsync[string](ctx, "call", "target-fn", "in").Result(ctx)
		}, withTestPlugins(rec.plugin()), withLambdaAPI(&fakePluginClient{})),
	}
}

// TestOperationLifecycleInvokeSuspendResume asserts the event sequence for
// an invoke across a suspend-and-resume cycle, for Invoke and InvokeAsync.
//
// Invocation 1 starts the invoke live: one STARTED start, no end, then the
// invocation suspends. Invocation 2 lists the invoke as updated and replays
// the settled invoke: no start and one end with IsReplay false, the
// checkpointed timestamps, and the outcome. Invocation 3 lists no update,
// so the invoke dispatches no hook. A succeeded, a failed, and a timed-out
// outcome are covered.
func TestOperationLifecycleInvokeSuspendResume(t *testing.T) {
	outcomes := []struct {
		name       string
		op         wireOperation
		wantStatus PluginOperationStatus
		wantFinal  string
	}{
		{
			name: "succeeded",
			op: wireOperation{
				Status:               "SUCCEEDED",
				ChainedInvokeDetails: &wireChainedInvokeDetails{Result: `"out"`},
			},
			wantStatus: PluginOperationSucceeded,
			wantFinal:  invocationSucceeded,
		},
		{
			name: "failed",
			op: wireOperation{
				Status: "FAILED",
				ChainedInvokeDetails: &wireChainedInvokeDetails{
					Error: &wireFullError{ErrorType: "Error", ErrorMessage: "target blew up"},
				},
			},
			wantStatus: PluginOperationFailed,
			wantFinal:  invocationFailed,
		},
		{
			name: "timed out",
			op: wireOperation{
				Status: "TIMED_OUT",
				ChainedInvokeDetails: &wireChainedInvokeDetails{
					Error: &wireFullError{ErrorType: "Error", ErrorMessage: "too slow"},
				},
			},
			wantStatus: PluginOperationTimedOut,
			wantFinal:  invocationFailed,
		},
	}
	for variant := range invokeLifecycleHandlers(&opRecorder{}) {
		for _, tc := range outcomes {
			t.Run(variant+"/"+tc.name, func(t *testing.T) {
				rec := &opRecorder{}
				handler := invokeLifecycleHandlers(rec)[variant]
				op := tc.op
				op.Id = hashID("1")
				op.Type = "CHAINED_INVOKE"
				op.SubType = "ChainedInvoke"
				op.Name = "call"
				op.StartTimestamp = flexTimestamp{Time: lifecycleStart, Valid: true}
				op.EndTimestamp = flexTimestamp{Time: lifecycleEnd, Valid: true}
				first, second := runSuspendResumeUpdated(t, handler, rec, []wireOperation{op}, []string{hashID("1")}, tc.wantFinal)

				assertSequence(t, first, "start:call:STARTED:false")
				live := first[0]
				assertIdentity(t, live, hashID("1"), "call", string(OperationTypeChainedInvoke), OperationSubTypeChainedInvoke, "")
				if live.info.StartTimestamp.IsZero() {
					t.Error("live start: StartTimestamp is zero")
				}

				want := string(tc.wantStatus)
				assertSequence(t, second, "end:call:"+want+":false")
				ev := second[0]
				assertIdentity(t, ev, hashID("1"), "call", string(OperationTypeChainedInvoke), OperationSubTypeChainedInvoke, "")
				if !ev.info.StartTimestamp.Equal(lifecycleStart) {
					t.Errorf("replayed end StartTimestamp = %v, want %v", ev.info.StartTimestamp, lifecycleStart)
				}
				if !ev.info.EndTimestamp.Equal(lifecycleEnd) {
					t.Errorf("replayed end EndTimestamp = %v, want %v", ev.info.EndTimestamp, lifecycleEnd)
				}
				if tc.wantStatus == PluginOperationSucceeded {
					if ev.info.Result != `"out"` {
						t.Errorf("replayed end Result = %q, want %q", ev.info.Result, `"out"`)
					}
					if ev.info.Error != nil {
						t.Errorf("replayed end Error = %v, want nil", ev.info.Error)
					}
				} else {
					if ev.info.Error == nil {
						t.Error("replayed end Error is nil, want the recorded failure")
					}
					if ev.info.Result != "" {
						t.Errorf("replayed end Result = %q, want empty", ev.info.Result)
					}
				}

				assertSequence(t, runReplayAgain(t, handler, rec, []wireOperation{op}, tc.wantFinal))
			})
		}
	}
}

// TestOperationLifecycleInvokeReplayedSucceededSerdesFailure asserts that a
// SUCCEEDED invoke whose result cannot be deserialized still dispatches its
// end, for Invoke and InvokeAsync, in the invocation that lists the invoke
// as updated. The invoke reached its
// terminal state when the checkpoint recorded it; the result Serdes failure
// belongs to the caller, so it surfaces as a SerdesError and does not
// suppress the lifecycle end event.
func TestOperationLifecycleInvokeReplayedSucceededSerdesFailure(t *testing.T) {
	cause := errors.New("unmarshal exploded")
	handlers := func(rec *opRecorder, got *error) map[string]func(context.Context, []byte) ([]byte, error) {
		serdes := WithInvokeResultSerdes(failingSerdes{failUnmarshal: true, cause: cause})
		return map[string]func(context.Context, []byte) ([]byte, error){
			"Invoke": Wrap(func(ctx Context, _ string) (string, error) {
				_, err := Invoke[string](ctx, "call", "target-fn", "in", serdes)
				*got = err
				return "", nil
			}, withTestPlugins(rec.plugin()), withLambdaAPI(&fakePluginClient{})),
			"InvokeAsync": Wrap(func(ctx Context, _ string) (string, error) {
				_, err := InvokeAsync[string](ctx, "call", "target-fn", "in", serdes).Result(ctx)
				*got = err
				return "", nil
			}, withTestPlugins(rec.plugin()), withLambdaAPI(&fakePluginClient{})),
		}
	}
	for variant := range handlers(&opRecorder{}, new(error)) {
		t.Run(variant, func(t *testing.T) {
			rec := &opRecorder{}
			var got error
			handler := handlers(rec, &got)[variant]
			ops := []wireOperation{lifecycleExecOp(), {
				Id: hashID("1"), Status: "SUCCEEDED", Type: "CHAINED_INVOKE", SubType: "ChainedInvoke", Name: "call",
				StartTimestamp:       flexTimestamp{Time: lifecycleStart, Valid: true},
				EndTimestamp:         flexTimestamp{Time: lifecycleEnd, Valid: true},
				ChainedInvokeDetails: &wireChainedInvokeDetails{Result: `"out"`},
			}}
			resp, err := handler(makePluginContext(), makePluginPayloadWithUpdated(t, "arn:test:lifecycle", "tok1", ops, []string{hashID("1")}))
			if err != nil {
				t.Fatal(err)
			}
			assertPluginResponseStatus(t, resp, invocationSucceeded)
			assertSerdesError(t, got, "call", "unmarshal", cause)

			evs := rec.take()
			assertSequence(t, evs, "end:call:SUCCEEDED:false")
			ev := evs[0]
			assertIdentity(t, ev, hashID("1"), "call", string(OperationTypeChainedInvoke), OperationSubTypeChainedInvoke, "")
			if !ev.info.StartTimestamp.Equal(lifecycleStart) {
				t.Errorf("replayed end StartTimestamp = %v, want %v", ev.info.StartTimestamp, lifecycleStart)
			}
			if !ev.info.EndTimestamp.Equal(lifecycleEnd) {
				t.Errorf("replayed end EndTimestamp = %v, want %v", ev.info.EndTimestamp, lifecycleEnd)
			}
			if ev.info.Result != `"out"` {
				t.Errorf("replayed end Result = %q, want %q", ev.info.Result, `"out"`)
			}
			if ev.info.Error != nil {
				t.Errorf("replayed end Error = %v, want nil", ev.info.Error)
			}
		})
	}
}

// TestOperationLifecycleInvokeReplayedUnsettledSuspends asserts that an
// invoke replayed while the invoked execution is unsettled dispatches one
// replayed start with the checkpointed status and no end.
func TestOperationLifecycleInvokeReplayedUnsettledSuspends(t *testing.T) {
	for variant := range invokeLifecycleHandlers(&opRecorder{}) {
		for _, status := range []string{"STARTED", "PENDING"} {
			t.Run(variant+"/"+status, func(t *testing.T) {
				rec := &opRecorder{}
				handler := invokeLifecycleHandlers(rec)[variant]
				ops := []wireOperation{lifecycleExecOp(), {
					Id: hashID("1"), Status: status, Type: "CHAINED_INVOKE", SubType: "ChainedInvoke", Name: "call",
					StartTimestamp: flexTimestamp{Time: lifecycleStart, Valid: true},
				}}
				resp, err := handler(makePluginContext(), makePluginPayload(t, "arn:test:lifecycle", "tok1", ops))
				if err != nil {
					t.Fatal(err)
				}
				assertPluginResponseStatus(t, resp, invocationPending)
				assertSequence(t, rec.take(), "start:call:"+status+":true")
			})
		}
	}
}

// TestOperationLifecycleParentIDInsideChildContext asserts that a wait and
// an invoke claimed inside a child context report the child context's wire
// ID as ParentID on both the live hooks and the end of the wait the second
// invocation lists as updated.
func TestOperationLifecycleParentIDInsideChildContext(t *testing.T) {
	rec := &opRecorder{}
	handler := Wrap(func(ctx Context, _ string) (string, error) {
		return RunInChildContext(ctx, "child", func(c Context) (string, error) {
			if err := Wait(c, "pause", 5*time.Second); err != nil {
				return "", err
			}
			return Invoke[string](c, "call", "target-fn", "in")
		})
	}, withTestPlugins(rec.plugin()), withLambdaAPI(&fakePluginClient{}))

	// The child context claims "1"; its operations claim "1-1", "1-2".
	wantParent := hashID("1")

	resp, err := handler(makePluginContext(), makePluginPayload(t, "arn:test:lifecycle", "tok1", nil))
	if err != nil {
		t.Fatal(err)
	}
	assertPluginResponseStatus(t, resp, invocationPending)
	first := eventsForName(rec.take(), "pause")
	assertSequence(t, first, "start:pause:STARTED:false")
	assertIdentity(t, first[0], hashID("1-1"), "pause", string(OperationTypeWait), OperationSubTypeWait, wantParent)

	ops := []wireOperation{
		lifecycleExecOp(),
		{Id: hashID("1"), Status: "STARTED", Type: "CONTEXT", SubType: "RunInChildContext", Name: "child"},
		{Id: hashID("1-1"), ParentId: hashID("1"), Status: "SUCCEEDED", Type: "WAIT", SubType: "Wait", Name: "pause"},
	}
	resp, err = handler(makePluginContext(), makePluginPayloadWithUpdated(t, "arn:test:lifecycle", "tok2", ops, []string{hashID("1-1")}))
	if err != nil {
		t.Fatal(err)
	}
	assertPluginResponseStatus(t, resp, invocationPending)
	second := rec.take()
	pause := eventsForName(second, "pause")
	assertSequence(t, pause, "end:pause:SUCCEEDED:false")
	assertIdentity(t, pause[0], hashID("1-1"), "pause", string(OperationTypeWait), OperationSubTypeWait, wantParent)
	call := eventsForName(second, "call")
	assertSequence(t, call, "start:call:STARTED:false")
	assertIdentity(t, call[0], hashID("1-2"), "call", string(OperationTypeChainedInvoke), OperationSubTypeChainedInvoke, wantParent)
}

// stepResultEchoClient is a fake ExecutionClient. Like the service, it
// returns the record of a succeeded step, with its result, in the response
// to the checkpoint request that recorded the success.
type stepResultEchoClient struct{}

func (stepResultEchoClient) GetExecutionState(context.Context, GetExecutionStateInput) (GetExecutionStateOutput, error) {
	return GetExecutionStateOutput{}, nil
}

func (stepResultEchoClient) Checkpoint(_ context.Context, in CheckpointInput) (CheckpointOutput, error) {
	out := CheckpointOutput{CheckpointToken: in.CheckpointToken}
	for _, u := range in.Updates {
		if u.Type != OperationTypeStep || u.Action != OperationActionSucceed {
			continue
		}
		out.NewExecutionState = append(out.NewExecutionState, Operation{
			Id: u.Id, Type: u.Type, SubType: u.SubType, Name: u.Name, ParentId: u.ParentId,
			Status:      OperationStatusSucceeded,
			StepDetails: &StepDetails{Attempt: 1, Result: u.Payload},
		})
	}
	return out, nil
}

// TestOperationLifecycleStepEventsPinned pins the events runStep emits so
// the shared helper does not change them: a live step emits a STARTED
// start and a SUCCEEDED or FAILED end with IsReplay false, and the end of
// a succeeded step carries the result. A replayed terminal step emits no
// start. It emits no end when the invocation does not list it as updated,
// and one end with IsReplay false and the checkpointed fields when the
// invocation lists it as updated.
func TestOperationLifecycleStepEventsPinned(t *testing.T) {
	stepErr := errors.New("boom")
	rec := &opRecorder{}
	handler := Wrap(func(ctx Context, _ string) (string, error) {
		if _, err := Step(ctx, "ok", func(StepContext) (string, error) { return "v", nil }); err != nil {
			return "", err
		}
		_, err := Step(ctx, "bad", func(StepContext) (string, error) { return "", stepErr }, WithRetry(NoRetry()))
		return "", err
	}, withTestPlugins(rec.plugin()), withLambdaAPI(stepResultEchoClient{}))

	// Live.
	resp, err := handler(makePluginContext(), makePluginPayload(t, "arn:test:lifecycle", "tok1", nil))
	if err != nil {
		t.Fatal(err)
	}
	assertPluginResponseStatus(t, resp, invocationFailed)
	live := rec.take()
	assertSequence(t, live,
		"start:ok:STARTED:false",
		"end:ok:SUCCEEDED:false",
		"start:bad:STARTED:false",
		"end:bad:FAILED:false",
	)
	for _, ev := range live {
		assertIdentity(t, ev, ev.info.ID, ev.info.Name, string(OperationTypeStep), OperationSubTypeStep, "")
		if ev.info.Attempt != 1 {
			t.Errorf("live %s %s Attempt = %d, want 1", ev.hook, ev.info.Name, ev.info.Attempt)
		}
		if ev.info.StartTimestamp.IsZero() {
			t.Errorf("live %s %s StartTimestamp is zero", ev.hook, ev.info.Name)
		}
		if ev.hook == "end" && ev.info.EndTimestamp.IsZero() {
			t.Errorf("live end %s EndTimestamp is zero", ev.info.Name)
		}
		if ev.hook == "start" && !ev.info.EndTimestamp.IsZero() {
			t.Errorf("live start %s EndTimestamp must be zero", ev.info.Name)
		}
	}
	if live[3].info.Error == nil {
		t.Error("live failed end: Error is nil")
	}
	if live[1].info.Error != nil {
		t.Errorf("live succeeded end: Error = %v, want nil", live[1].info.Error)
	}
	if got := live[1].info.Result; got != `"v"` {
		t.Errorf("live succeeded end: Result = %q, want %q", got, `"v"`)
	}
	if got := live[3].info.Result; got != "" {
		t.Errorf("live failed end: Result = %q, want empty", got)
	}

	// Replay of both terminal steps.
	ops := []wireOperation{
		lifecycleExecOp(),
		{
			Id: hashID("1"), Status: "SUCCEEDED", Type: "STEP", SubType: "Step", Name: "ok",
			StepDetails:    &wireStepDetails{Attempt: 1, Result: `"v"`},
			StartTimestamp: flexTimestamp{Time: lifecycleStart, Valid: true},
			EndTimestamp:   flexTimestamp{Time: lifecycleEnd, Valid: true},
		},
		{
			Id: hashID("2"), Status: "FAILED", Type: "STEP", SubType: "Step", Name: "bad",
			StepDetails:    &wireStepDetails{Attempt: 2, Error: &wireStepError{ErrorType: "Error", ErrorMessage: "boom"}},
			StartTimestamp: flexTimestamp{Time: lifecycleStart, Valid: true},
			EndTimestamp:   flexTimestamp{Time: lifecycleEnd, Valid: true},
		},
	}
	// The payload lists neither step as updated. So an earlier invocation
	// observed both outcomes, and the replay dispatches no operation hook.
	resp, err = handler(makePluginContext(), makePluginPayload(t, "arn:test:lifecycle", "tok2", ops))
	if err != nil {
		t.Fatal(err)
	}
	assertPluginResponseStatus(t, resp, invocationFailed)
	assertSequence(t, rec.take())

	// The payload lists both steps as updated, as the retry of a failed
	// invocation can. So both outcomes are new to this invocation. Each
	// step dispatches no start and one end, with IsReplay false and the
	// checkpointed attempt count, timestamps, result, and error.
	resp, err = handler(makePluginContext(), makePluginPayloadWithUpdated(t, "arn:test:lifecycle", "tok3", ops, []string{hashID("1"), hashID("2")}))
	if err != nil {
		t.Fatal(err)
	}
	assertPluginResponseStatus(t, resp, invocationFailed)
	listed := rec.take()
	assertSequence(t, listed,
		"end:ok:SUCCEEDED:false",
		"end:bad:FAILED:false",
	)
	for i, ev := range listed {
		assertIdentity(t, ev, hashID(fmt.Sprint(i+1)), ev.info.Name, string(OperationTypeStep), OperationSubTypeStep, "")
		if ev.info.Attempt != i+1 {
			t.Errorf("listed end %s Attempt = %d, want %d", ev.info.Name, ev.info.Attempt, i+1)
		}
		if !ev.info.StartTimestamp.Equal(lifecycleStart) || !ev.info.EndTimestamp.Equal(lifecycleEnd) {
			t.Errorf("listed end %s timestamps = %v %v, want the checkpointed ones", ev.info.Name, ev.info.StartTimestamp, ev.info.EndTimestamp)
		}
	}
	if got := listed[0].info.Result; got != `"v"` {
		t.Errorf("listed succeeded end: Result = %q, want %q", got, `"v"`)
	}
	if listed[0].info.Error != nil {
		t.Errorf("listed succeeded end: Error = %v, want nil", listed[0].info.Error)
	}
	var replayedErr *StepError
	if !errors.As(listed[1].info.Error, &replayedErr) || replayedErr.Message != "boom" || replayedErr.Attempts != 2 {
		t.Errorf("listed failed end: Error = %v, want *StepError with message boom and 2 attempts", listed[1].info.Error)
	}
}

// TestOperationLifecycleAtMostOnePerInvocation asserts that a handler
// running a wait, an invoke, and a step in one invocation dispatches at
// most one start and at most one end per operation, live and on replay.
// The replay lists the wait and the invoke as updated. So each dispatches
// one end with IsReplay false. The step settled in the first invocation and
// the replay does not list it as updated, so it dispatches no hook on
// replay.
func TestOperationLifecycleAtMostOnePerInvocation(t *testing.T) {
	rec := &opRecorder{}
	handler := Wrap(func(ctx Context, _ string) (string, error) {
		w := WaitAsync(ctx, "w", 5*time.Second)
		i := InvokeAsync[string](ctx, "i", "target-fn", "in")
		s := StepAsync(ctx, "s", func(StepContext) (string, error) { return "v", nil })
		if _, err := s.Result(ctx); err != nil {
			return "", err
		}
		if _, err := w.Result(ctx); err != nil {
			return "", err
		}
		return i.Result(ctx)
	}, withTestPlugins(rec.plugin()), withLambdaAPI(&fakePluginClient{}))

	count := func(evs []opEvent) map[string]int {
		m := map[string]int{}
		for _, ev := range evs {
			m[ev.hook+":"+ev.info.Name]++
		}
		return m
	}
	assertAtMostOne := func(t *testing.T, evs []opEvent) {
		t.Helper()
		for k, n := range count(evs) {
			if n > 1 {
				t.Errorf("%s dispatched %d times, want at most 1; events %v", k, n, summarize(evs))
			}
		}
	}

	resp, err := handler(makePluginContext(), makePluginPayload(t, "arn:test:lifecycle", "tok1", nil))
	if err != nil {
		t.Fatal(err)
	}
	assertPluginResponseStatus(t, resp, invocationPending)
	first := rec.take()
	assertAtMostOne(t, first)
	c := count(first)
	if c["start:w"] != 1 || c["start:i"] != 1 || c["start:s"] != 1 || c["end:s"] != 1 {
		t.Errorf("live counts = %v", c)
	}
	if c["end:w"] != 0 || c["end:i"] != 0 {
		t.Errorf("suspended operations must not end: %v", c)
	}

	ops := []wireOperation{
		lifecycleExecOp(),
		{Id: hashID("1"), Status: "SUCCEEDED", Type: "WAIT", SubType: "Wait", Name: "w"},
		{Id: hashID("2"), Status: "SUCCEEDED", Type: "CHAINED_INVOKE", SubType: "ChainedInvoke", Name: "i", ChainedInvokeDetails: &wireChainedInvokeDetails{Result: `"out"`}},
		{Id: hashID("3"), Status: "SUCCEEDED", Type: "STEP", SubType: "Step", Name: "s", StepDetails: &wireStepDetails{Attempt: 1, Result: `"v"`}},
	}
	resp, err = handler(makePluginContext(), makePluginPayloadWithUpdated(t, "arn:test:lifecycle", "tok2", ops, []string{hashID("1"), hashID("2")}))
	if err != nil {
		t.Fatal(err)
	}
	assertPluginResponseStatus(t, resp, invocationSucceeded)
	second := rec.take()
	assertAtMostOne(t, second)
	c = count(second)
	for _, k := range []string{"end:w", "end:i"} {
		if c[k] != 1 {
			t.Errorf("replay: %s dispatched %d times, want 1", k, c[k])
		}
	}
	for _, k := range []string{"start:w", "start:i", "start:s", "end:s"} {
		if c[k] != 0 {
			t.Errorf("replay: %s dispatched %d times, want 0", k, c[k])
		}
	}
	for _, ev := range second {
		if ev.info.IsReplay {
			t.Errorf("replay: %s %s IsReplay = true, want false for the first observed end", ev.hook, ev.info.Name)
		}
	}
}

// TestDispatchOperationHelpersRecoverPanics asserts that the shared
// dispatch helpers recover a panicking hook, skip nil hooks, and are no-ops
// on a context with no plugins.
func TestDispatchOperationHelpersRecoverPanics(t *testing.T) {
	var starts, ends atomic.Int32
	plugins := []Plugin{
		{
			OnOperationStart: func(context.Context, OperationHookInfo) { panic("start") },
			OnOperationEnd:   func(context.Context, OperationHookInfo) { panic("end") },
		},
		{
			OnOperationStart: func(context.Context, OperationHookInfo) { starts.Add(1) },
			OnOperationEnd:   func(context.Context, OperationHookInfo) { ends.Add(1) },
		},
		{}, // no hooks
	}
	ec := &execContext{Context: context.Background(), executionArn: "arn", state: newExecutionState(nil), pluginDispatcher: newPluginDispatcher(plugins)}
	info := ec.operationHookInfo("1", "n", string(OperationTypeWait), OperationSubTypeWait, false)
	dispatchOperationStart(ec, info, PluginOperationStarted)
	dispatchOperationEnd(ec, info, PluginOperationSucceeded)
	if starts.Load() != 1 || ends.Load() != 1 {
		t.Fatalf("starts=%d ends=%d, want 1 and 1", starts.Load(), ends.Load())
	}

	none := &execContext{Context: context.Background(), state: newExecutionState(nil)}
	dispatchOperationStart(none, none.operationHookInfo("1", "n", "WAIT", "Wait", false), PluginOperationStarted)
	dispatchOperationEnd(none, none.operationHookInfo("1", "n", "WAIT", "Wait", false), PluginOperationSucceeded)
}

// TestDispatchOperationHelpersSetStatus asserts the helpers set Status from
// their argument and leave the other fields as the caller supplied them.
func TestDispatchOperationHelpersSetStatus(t *testing.T) {
	var got []OperationHookInfo
	var mu sync.Mutex
	p := Plugin{
		OnOperationStart: func(_ context.Context, info OperationHookInfo) {
			mu.Lock()
			got = append(got, info)
			mu.Unlock()
		},
		OnOperationEnd: func(_ context.Context, info OperationHookInfo) {
			mu.Lock()
			got = append(got, info)
			mu.Unlock()
		},
	}
	ec := &execContext{Context: context.Background(), executionArn: "arn:x", checkpointParent: "7", state: newExecutionState(nil), pluginDispatcher: newPluginDispatcher([]Plugin{p})}
	info := ec.operationHookInfo("7-1", "n", string(OperationTypeChainedInvoke), OperationSubTypeChainedInvoke, true)
	info.StartTimestamp = lifecycleStart
	dispatchOperationStart(ec, info, PluginOperationPending)
	info.EndTimestamp = lifecycleEnd
	info.Result = "r"
	dispatchOperationEnd(ec, info, PluginOperationSucceeded)

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 {
		t.Fatalf("got %d hooks, want 2", len(got))
	}
	s, e := got[0], got[1]
	if s.Status != PluginOperationPending || e.Status != PluginOperationSucceeded {
		t.Errorf("statuses = %q, %q", s.Status, e.Status)
	}
	for _, i := range got {
		if i.ExecutionArn != "arn:x" || i.ID != hashID("7-1") || i.Name != "n" || i.Type != string(OperationTypeChainedInvoke) || i.SubType != OperationSubTypeChainedInvoke || !i.IsReplay || i.ParentID != hashID("7") {
			t.Errorf("identity fields not preserved: %+v", i)
		}
		if !i.StartTimestamp.Equal(lifecycleStart) {
			t.Errorf("StartTimestamp = %v", i.StartTimestamp)
		}
	}
	if !s.EndTimestamp.IsZero() || s.Result != "" {
		t.Errorf("start carried end fields: %+v", s)
	}
	if !e.EndTimestamp.Equal(lifecycleEnd) || e.Result != "r" {
		t.Errorf("end fields = %v %q", e.EndTimestamp, e.Result)
	}
}

// TestDispatchOperationHelpersConcurrent asserts the helpers are safe to
// call from many goroutines at once, as concurrent branches do.
func TestDispatchOperationHelpersConcurrent(t *testing.T) {
	var n atomic.Int32
	p := Plugin{
		OnOperationStart: func(context.Context, OperationHookInfo) { n.Add(1) },
		OnOperationEnd:   func(context.Context, OperationHookInfo) { n.Add(1) },
	}
	ec := &execContext{Context: context.Background(), state: newExecutionState(nil), pluginDispatcher: newPluginDispatcher([]Plugin{p, p})}
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			info := ec.operationHookInfo(fmt.Sprint(i), "", "WAIT", "Wait", false)
			dispatchOperationStart(ec, info, PluginOperationStarted)
			dispatchOperationEnd(ec, info, PluginOperationSucceeded)
		}(i)
	}
	wg.Wait()
	if n.Load() != 200 {
		t.Fatalf("hooks called %d times, want 200", n.Load())
	}
}

// TestOperationLifecycleStepInterruptedAtMostOnce asserts the hooks of an
// AtMostOnce step whose previous attempt was interrupted. The
// invocation re-enters the step before it settled, so it replays the start
// with the checkpointed start time. With no retry it records the terminal
// failure, so it dispatches the live end with the failure.
func TestOperationLifecycleStepInterruptedAtMostOnce(t *testing.T) {
	rec := &opRecorder{}
	executed := false
	handler := Wrap(func(ctx Context, _ string) (string, error) {
		return Step(ctx, "once", func(StepContext) (string, error) {
			executed = true
			return "", nil
		}, WithSemantics(AtMostOnce), WithRetry(NoRetry()))
	}, withTestPlugins(rec.plugin()), withLambdaAPI(&fakePluginClient{}))

	ops := []wireOperation{
		lifecycleExecOp(),
		{
			Id: hashID("1"), Status: "STARTED", Type: "STEP", SubType: "Step", Name: "once",
			StepDetails:    &wireStepDetails{Attempt: 0},
			StartTimestamp: flexTimestamp{Time: lifecycleStart, Valid: true},
		},
	}
	resp, err := handler(makePluginContext(), makePluginPayload(t, "arn:test:lifecycle", "tok1", ops))
	if err != nil {
		t.Fatal(err)
	}
	if executed {
		t.Fatal("step body re-executed under at-most-once semantics")
	}
	assertPluginResponseStatus(t, resp, invocationFailed)
	evs := rec.take()
	assertSequence(t, evs,
		"start:once:STARTED:true",
		"end:once:FAILED:false",
	)
	for _, ev := range evs {
		assertIdentity(t, ev, hashID("1"), "once", string(OperationTypeStep), OperationSubTypeStep, "")
		if !ev.info.StartTimestamp.Equal(lifecycleStart) {
			t.Errorf("%s StartTimestamp = %v, want %v", ev.hook, ev.info.StartTimestamp, lifecycleStart)
		}
		if ev.info.Attempt != 1 {
			t.Errorf("%s Attempt = %d, want 1", ev.hook, ev.info.Attempt)
		}
	}
	if !evs[0].info.EndTimestamp.IsZero() {
		t.Error("start EndTimestamp must be zero")
	}
	if evs[1].info.EndTimestamp.IsZero() {
		t.Error("end EndTimestamp is zero")
	}
	var stepErr *StepError
	if !errors.As(evs[1].info.Error, &stepErr) || stepErr.ErrorType != "StepInterruptedError" {
		t.Errorf("end Error = %v, want *StepError with ErrorType StepInterruptedError", evs[1].info.Error)
	}
}

// TestOperationLifecycleStepReenteredInLiveContext asserts the start of a
// step that has a checkpoint and is reached by a context that already runs
// live. The state lists the wait before the step as updated, so the context
// leaves replay when it receives the wait's outcome. The step's checkpoint
// is READY after one failed attempt. The step is re-entered, so its start
// reports IsReplay true, and the end of the attempt this invocation runs
// reports IsReplay false. The start and the end both report the start time
// of the step's checkpoint.
func TestOperationLifecycleStepReenteredInLiveContext(t *testing.T) {
	rec := &opRecorder{}
	var contextReplaying bool
	handler := Wrap(func(ctx Context, _ string) (string, error) {
		if err := Wait(ctx, "pause", time.Second); err != nil {
			return "", err
		}
		contextReplaying = ctx.IsReplaying()
		return Step(ctx, "retried", func(StepContext) (string, error) {
			return "done", nil
		})
	}, withTestPlugins(rec.plugin()), withLambdaAPI(&fakePluginClient{}))

	ops := []wireOperation{
		lifecycleExecOp(),
		{
			Id: hashID("1"), Status: "SUCCEEDED", Type: "WAIT", SubType: "Wait", Name: "pause",
			StartTimestamp: flexTimestamp{Time: lifecycleStart, Valid: true},
			EndTimestamp:   flexTimestamp{Time: lifecycleEnd, Valid: true},
		},
		{
			Id: hashID("2"), Status: "READY", Type: "STEP", SubType: "Step", Name: "retried",
			StepDetails:    &wireStepDetails{Attempt: 1},
			StartTimestamp: flexTimestamp{Time: lifecycleStart, Valid: true},
		},
	}
	resp, err := handler(makePluginContext(), makePluginPayloadWithUpdated(t, "arn:test:lifecycle", "tok1", ops, []string{hashID("1")}))
	if err != nil {
		t.Fatal(err)
	}
	assertPluginResponseStatus(t, resp, invocationSucceeded)
	if contextReplaying {
		t.Fatal("the context still replays after the updated wait, so the test does not cover a live context")
	}

	evs := eventsForName(rec.take(), "retried")
	assertSequence(t, evs,
		"start:retried:STARTED:true",
		"end:retried:SUCCEEDED:false",
	)
	for _, ev := range evs {
		if ev.info.Attempt != 2 {
			t.Errorf("%s Attempt = %d, want 2", ev.hook, ev.info.Attempt)
		}
		if !ev.info.StartTimestamp.Equal(lifecycleStart) {
			t.Errorf("%s StartTimestamp = %v, want the checkpointed %v", ev.hook, ev.info.StartTimestamp, lifecycleStart)
		}
	}
}

// stepEndTimeClient is a fake ExecutionClient. Its response to the SUCCEED
// or FAIL of an operation of type STEP, which a WaitForCondition also is,
// carries the operation's terminal record with lifecycleEnd as its end
// time. The record holds lifecycleStart as its start time
// unless omitStart is set. The response carries no record when omitRecord
// is set.
type stepEndTimeClient struct{ omitStart, omitRecord bool }

func (stepEndTimeClient) GetExecutionState(context.Context, GetExecutionStateInput) (GetExecutionStateOutput, error) {
	return GetExecutionStateOutput{}, nil
}

func (c stepEndTimeClient) Checkpoint(_ context.Context, in CheckpointInput) (CheckpointOutput, error) {
	out := CheckpointOutput{CheckpointToken: in.CheckpointToken}
	for _, u := range in.Updates {
		if u.Type != OperationTypeStep {
			continue
		}
		var status OperationStatus
		switch u.Action {
		case OperationActionSucceed:
			status = OperationStatusSucceeded
		case OperationActionFail:
			status = OperationStatusFailed
		default:
			continue
		}
		rec := Operation{
			Id: u.Id, Type: u.Type, SubType: u.SubType, Name: u.Name, ParentId: u.ParentId,
			Status:       status,
			EndTimestamp: aws.Time(lifecycleEnd),
			StepDetails:  &StepDetails{Attempt: 1, Result: u.Payload, Error: u.Error},
		}
		if !c.omitStart {
			rec.StartTimestamp = aws.Time(lifecycleStart)
		}
		if !c.omitRecord {
			out.NewExecutionState = append(out.NewExecutionState, rec)
		}
	}
	return out, nil
}

// TestOperationLifecycleStepEndTimes asserts the StartTimestamp and
// EndTimestamp on the end of a step whose outcome this invocation records.
// The checkpoint response carries the step's terminal record.
//
// When the invocation waited for the terminal checkpoint and the record
// holds both times, the end reports both. The cases are a step that
// succeeds, a step that fails with no retry, and an AtMostOnce step whose
// previous attempt was interrupted.
//
// The failed end of an AtLeastOnceAsync step reports both too, because
// the invocation waits for the FAIL.
//
// Otherwise the end reports the SDK's clock as EndTimestamp and the
// StartTimestamp of the start. The cases are a record with no start time,
// an AtLeastOnceAsync step that succeeds, and a response with no record.
// The invocation does not wait for the SUCCEED of an AtLeastOnceAsync
// step. With no record in the response, the state still holds the READY
// record of the re-entered step, which is not terminal.
//
// A succeeded end reports the serialized result in every case, also when
// the response carries no record.
func TestOperationLifecycleStepEndTimes(t *testing.T) {
	interrupted := wireOperation{
		Id: hashID("1"), Status: "STARTED", Type: "STEP", SubType: "Step", Name: "work",
		StepDetails:    &wireStepDetails{Attempt: 0},
		StartTimestamp: flexTimestamp{Time: lifecycleStart, Valid: true},
	}
	ready := wireOperation{
		Id: hashID("1"), Status: "READY", Type: "STEP", SubType: "Step", Name: "work",
		StepDetails:    &wireStepDetails{Attempt: 1},
		StartTimestamp: flexTimestamp{Time: lifecycleStart, Valid: true},
		EndTimestamp:   flexTimestamp{Time: lifecycleEnd, Valid: true},
	}
	succeed := func(StepContext) (string, error) { return "done", nil }
	tests := []struct {
		name       string
		body       func(StepContext) (string, error)
		opts       []StepOption
		ops        []wireOperation
		client     stepEndTimeClient
		want       []string
		status     string
		checkpoint bool // the end reports the record's times
	}{
		{
			name:       "succeeded",
			body:       succeed,
			ops:        []wireOperation{lifecycleExecOp()},
			want:       []string{"start:work:STARTED:false", "end:work:SUCCEEDED:false"},
			status:     invocationSucceeded,
			checkpoint: true,
		},
		{
			name:       "failed",
			body:       func(StepContext) (string, error) { return "", errors.New("boom") },
			opts:       []StepOption{WithRetry(NoRetry())},
			ops:        []wireOperation{lifecycleExecOp()},
			want:       []string{"start:work:STARTED:false", "end:work:FAILED:false"},
			status:     invocationFailed,
			checkpoint: true,
		},
		{
			name:       "interrupted under AtMostOnce",
			body:       succeed,
			opts:       []StepOption{WithSemantics(AtMostOnce), WithRetry(NoRetry())},
			ops:        []wireOperation{lifecycleExecOp(), interrupted},
			want:       []string{"start:work:STARTED:true", "end:work:FAILED:false"},
			status:     invocationFailed,
			checkpoint: true,
		},
		{
			name:   "record with no start time",
			body:   succeed,
			ops:    []wireOperation{lifecycleExecOp()},
			client: stepEndTimeClient{omitStart: true},
			want:   []string{"start:work:STARTED:false", "end:work:SUCCEEDED:false"},
			status: invocationSucceeded,
		},
		{
			name:   "failed, response with no record",
			body:   func(StepContext) (string, error) { return "", errors.New("boom") },
			opts:   []StepOption{WithRetry(NoRetry())},
			ops:    []wireOperation{lifecycleExecOp(), ready},
			client: stepEndTimeClient{omitRecord: true},
			want:   []string{"start:work:STARTED:true", "end:work:FAILED:false"},
			status: invocationFailed,
		},
		{
			name:   "succeeded, response with no record",
			body:   succeed,
			ops:    []wireOperation{lifecycleExecOp()},
			client: stepEndTimeClient{omitRecord: true},
			want:   []string{"start:work:STARTED:false", "end:work:SUCCEEDED:false"},
			status: invocationSucceeded,
		},
		{
			name:   "succeeded under AtLeastOnceAsync",
			body:   succeed,
			opts:   []StepOption{WithSemantics(AtLeastOnceAsync)},
			ops:    []wireOperation{lifecycleExecOp()},
			want:   []string{"start:work:STARTED:false", "end:work:SUCCEEDED:false"},
			status: invocationSucceeded,
		},
		{
			name:       "failed under AtLeastOnceAsync",
			body:       func(StepContext) (string, error) { return "", errors.New("boom") },
			opts:       []StepOption{WithSemantics(AtLeastOnceAsync), WithRetry(NoRetry())},
			ops:        []wireOperation{lifecycleExecOp()},
			want:       []string{"start:work:STARTED:false", "end:work:FAILED:false"},
			status:     invocationFailed,
			checkpoint: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := &opRecorder{}
			handler := Wrap(func(ctx Context, _ string) (string, error) {
				return Step(ctx, "work", tt.body, tt.opts...)
			}, withTestPlugins(rec.plugin()), withLambdaAPI(tt.client))

			before := time.Now()
			resp, err := handler(makePluginContext(), makePluginPayload(t, "arn:test:lifecycle", "tok1", tt.ops))
			after := time.Now()
			if err != nil {
				t.Fatal(err)
			}
			assertPluginResponseStatus(t, resp, tt.status)

			evs := rec.take()
			assertSequence(t, evs, tt.want...)
			start, end := evs[0].info, evs[1].info
			if tt.status == invocationSucceeded && end.Result != `"done"` {
				t.Errorf("end Result = %q, want %q", end.Result, `"done"`)
			}
			if tt.checkpoint {
				if !end.StartTimestamp.Equal(lifecycleStart) {
					t.Errorf("end StartTimestamp = %v, want the checkpointed %v", end.StartTimestamp, lifecycleStart)
				}
				if !end.EndTimestamp.Equal(lifecycleEnd) {
					t.Errorf("end EndTimestamp = %v, want the checkpointed %v", end.EndTimestamp, lifecycleEnd)
				}
				return
			}
			if !end.StartTimestamp.Equal(start.StartTimestamp) {
				t.Errorf("end StartTimestamp = %v, want the start's %v", end.StartTimestamp, start.StartTimestamp)
			}
			if end.EndTimestamp.Before(before) || end.EndTimestamp.After(after) {
				t.Errorf("end EndTimestamp = %v, want the SDK's clock, from %v to %v", end.EndTimestamp, before, after)
			}
		})
	}
}

// TestOperationLifecycleWaitForConditionEndTimes asserts the StartTimestamp
// and EndTimestamp on the end of a WaitForCondition whose outcome this
// invocation records. The checkpoint response carries the operation's
// terminal record.
//
// When the record holds both times, the end reports both. The cases are a
// condition that is met and a wait strategy that fails the operation.
//
// When the record holds no start time, the end reports the SDK's clock as
// EndTimestamp and the StartTimestamp of the start.
func TestOperationLifecycleWaitForConditionEndTimes(t *testing.T) {
	tests := []struct {
		name       string
		decision   WaitDecision
		client     stepEndTimeClient
		want       []string
		status     string
		checkpoint bool // the end reports the record's times
	}{
		{
			name:       "met",
			want:       []string{"start:poll:STARTED:false", "end:poll:SUCCEEDED:false"},
			status:     invocationSucceeded,
			checkpoint: true,
		},
		{
			name:       "failed by the wait strategy",
			decision:   WaitDecision{Err: errors.New("gave up")},
			want:       []string{"start:poll:STARTED:false", "end:poll:FAILED:false"},
			status:     invocationFailed,
			checkpoint: true,
		},
		{
			name:   "record with no start time",
			client: stepEndTimeClient{omitStart: true},
			want:   []string{"start:poll:STARTED:false", "end:poll:SUCCEEDED:false"},
			status: invocationSucceeded,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := &opRecorder{}
			handler := Wrap(func(ctx Context, _ string) (int, error) {
				return WaitForCondition(ctx, "poll",
					func(_ StepContext, n int) (int, error) { return n + 1, nil },
					ConditionConfig[int]{WaitStrategy: func(int, int) WaitDecision { return tt.decision }})
			}, withTestPlugins(rec.plugin()), withLambdaAPI(tt.client))

			before := time.Now()
			resp, err := handler(makePluginContext(), makePluginPayload(t, "arn:test:lifecycle", "tok1", []wireOperation{lifecycleExecOp()}))
			after := time.Now()
			if err != nil {
				t.Fatal(err)
			}
			assertPluginResponseStatus(t, resp, tt.status)

			evs := rec.take()
			assertSequence(t, evs, tt.want...)
			start, end := evs[0].info, evs[1].info
			if tt.checkpoint {
				if !end.StartTimestamp.Equal(lifecycleStart) {
					t.Errorf("end StartTimestamp = %v, want the checkpointed %v", end.StartTimestamp, lifecycleStart)
				}
				if !end.EndTimestamp.Equal(lifecycleEnd) {
					t.Errorf("end EndTimestamp = %v, want the checkpointed %v", end.EndTimestamp, lifecycleEnd)
				}
				return
			}
			if !end.StartTimestamp.Equal(start.StartTimestamp) {
				t.Errorf("end StartTimestamp = %v, want the start's %v", end.StartTimestamp, start.StartTimestamp)
			}
			if end.EndTimestamp.Before(before) || end.EndTimestamp.After(after) {
				t.Errorf("end EndTimestamp = %v, want the SDK's clock, from %v to %v", end.EndTimestamp, before, after)
			}
		})
	}
}
