package durable

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

const (
	explicitStepID     = "dag-1-DAG_NODE_T_step"
	explicitWaitID     = "dag-1-DAG_NODE_T_wait"
	explicitInvokeID   = "dag-1-DAG_NODE_T_invoke"
	explicitWFCID      = "dag-1-DAG_NODE_T_wfc"
	explicitChildID    = "dag-1-DAG_NODE_T_child"
	explicitMapID      = "dag-1-DAG_NODE_T_map"
	explicitParallelID = "dag-1-DAG_NODE_T_parallel"
	explicitCallback   = "dag-1-DAG_NODE_T_callback"
)

// explicitUpdate returns the update for positionalID and action, failing the
// test when it is absent.
func explicitUpdate(t *testing.T, updates []OperationUpdate, positionalID string, action OperationAction) OperationUpdate {
	t.Helper()
	for _, u := range updates {
		if aws.ToString(u.Id) == hashID(positionalID) && u.Action == action {
			return u
		}
	}
	t.Fatalf("no %s update for %q (hashed %q) in %d updates", action, positionalID, hashID(positionalID), len(updates))
	return OperationUpdate{}
}

func TestExplicitIDStepRunsAndReplays(t *testing.T) {
	runs := 0
	handler := func(ctx Context, _ any) (string, error) {
		return stepWithExplicitID(ctx, explicitStepID, "step", func(StepContext) (string, error) {
			runs++
			return "step-result", nil
		})
	}

	live := &fakeLambda{}
	resp := invokeBatch(t, live, batchPayload(`null`), handler)
	assertSucceeded(t, resp)
	if resp.Result != `"step-result"` {
		t.Fatalf("live result = %s", resp.Result)
	}
	if runs != 1 {
		t.Fatalf("step body ran %d times on the first run, want 1", runs)
	}
	u := explicitUpdate(t, updateBatch(t, live), explicitStepID, OperationActionSucceed)
	if u.Type != OperationTypeStep || aws.ToString(u.SubType) != OperationSubTypeStep || aws.ToString(u.Name) != "step" {
		t.Errorf("step update = type %s subtype %q name %q", u.Type, aws.ToString(u.SubType), aws.ToString(u.Name))
	}
	if aws.ToString(u.ParentId) != "" {
		t.Errorf("root step ParentId = %q, want empty", aws.ToString(u.ParentId))
	}

	replay := &fakeLambda{}
	resp = invokeBatch(t, replay, batchPayload(`null`, replayOpsFromUpdates(updateBatch(t, live))...), handler)
	assertSucceeded(t, resp)
	if resp.Result != `"step-result"` {
		t.Fatalf("replay result = %s", resp.Result)
	}
	if runs != 1 {
		t.Errorf("step body ran on replay; total runs = %d, want 1", runs)
	}
	for _, u := range updateBatch(t, replay) {
		if u.Type == OperationTypeStep {
			t.Errorf("replay wrote a STEP update: %s %s", aws.ToString(u.Name), u.Action)
		}
	}
}

func TestExplicitIDStepFailureReplaysWithoutRunningBody(t *testing.T) {
	runs := 0
	handler := func(ctx Context, _ any) (string, error) {
		return stepWithExplicitID(ctx, explicitStepID, "step", func(StepContext) (string, error) {
			runs++
			return "", fmt.Errorf("boom")
		}, WithRetry(NoRetry()))
	}

	live := &fakeLambda{}
	resp := invokeBatch(t, live, batchPayload(`null`), handler)
	assertFailed(t, resp)
	if runs != 1 {
		t.Fatalf("step body ran %d times on the first run, want 1", runs)
	}

	// replayOpsFromUpdates does not carry step errors, so build the FAILED
	// record from the failing update.
	fail := explicitUpdate(t, updateBatch(t, live), explicitStepID, OperationActionFail)
	ops := []wireOperation{{
		Id:      hashID(explicitStepID),
		Status:  "FAILED",
		Type:    string(OperationTypeStep),
		SubType: OperationSubTypeStep,
		Name:    "step",
		StepDetails: &wireStepDetails{Attempt: 1, Error: &wireError{
			ErrorType:    aws.ToString(fail.Error.ErrorType),
			ErrorMessage: aws.ToString(fail.Error.ErrorMessage),
		}},
	}}
	replay := &fakeLambda{}
	resp = invokeBatch(t, replay, batchPayload(`null`, ops...), handler)
	assertFailed(t, resp)
	if runs != 1 {
		t.Errorf("failed step body ran on replay; total runs = %d, want 1", runs)
	}
	if resp.Error == nil || !strings.Contains(resp.Error.ErrorMessage, "boom") {
		t.Errorf("replay error = %+v, want the checkpointed failure", resp.Error)
	}
}

func TestExplicitIDWaitReplays(t *testing.T) {
	handler := func(ctx Context, _ any) (string, error) {
		if err := waitWithExplicitID(ctx, explicitWaitID, "wait", time.Second); err != nil {
			return "", err
		}
		return "waited", nil
	}

	ops := []wireOperation{{
		Id:      hashID(explicitWaitID),
		Status:  "SUCCEEDED",
		Type:    string(OperationTypeWait),
		SubType: OperationSubTypeWait,
		Name:    "wait",
	}}
	replay := &fakeLambda{}
	resp := invokeBatch(t, replay, batchPayload(`null`, ops...), handler)
	assertSucceeded(t, resp)
	if resp.Result != `"waited"` {
		t.Fatalf("replay result = %s", resp.Result)
	}
	for _, u := range updateBatch(t, replay) {
		if u.Type == OperationTypeWait {
			t.Errorf("replay wrote a WAIT update: %s", u.Action)
		}
	}
}

func TestExplicitIDInvokeReplays(t *testing.T) {
	handler := func(ctx Context, _ any) (string, error) {
		return invokeWithExplicitID[string](ctx, explicitInvokeID, "invoke", "function-arn", "input")
	}

	ops := []wireOperation{{
		Id:      hashID(explicitInvokeID),
		Status:  "SUCCEEDED",
		Type:    string(OperationTypeChainedInvoke),
		SubType: OperationSubTypeChainedInvoke,
		Name:    "invoke",
		ChainedInvokeDetails: &wireChainedInvokeDetails{
			Result: `"invoked"`,
		},
	}}
	replay := &fakeLambda{}
	resp := invokeBatch(t, replay, batchPayload(`null`, ops...), handler)
	assertSucceeded(t, resp)
	if resp.Result != `"invoked"` {
		t.Fatalf("replay result = %s", resp.Result)
	}
	for _, u := range updateBatch(t, replay) {
		if u.Type == OperationTypeChainedInvoke {
			t.Errorf("replay wrote a CHAINED_INVOKE update: %s", u.Action)
		}
	}
}

func TestExplicitIDWaitForConditionRunsAndReplays(t *testing.T) {
	checks := 0
	handler := func(ctx Context, _ any) (int, error) {
		return waitForConditionWithExplicitID(ctx, explicitWFCID, "condition", func(_ StepContext, state int) (int, error) {
			checks++
			return state + 1, nil
		}, ConditionConfig[int]{
			InitialState: 0,
			WaitStrategy: func(state int, _ int) WaitDecision {
				return WaitDecision{Continue: false}
			},
		})
	}

	live := &fakeLambda{}
	resp := invokeBatch(t, live, batchPayload(`null`), handler)
	assertSucceeded(t, resp)
	if resp.Result != `1` {
		t.Fatalf("live result = %s", resp.Result)
	}
	u := explicitUpdate(t, updateBatch(t, live), explicitWFCID, OperationActionSucceed)
	if u.Type != OperationTypeStep || aws.ToString(u.SubType) != OperationSubTypeWaitForCondition {
		t.Errorf("condition update = type %s subtype %q", u.Type, aws.ToString(u.SubType))
	}

	replay := &fakeLambda{}
	resp = invokeBatch(t, replay, batchPayload(`null`, replayOpsFromUpdates(updateBatch(t, live))...), handler)
	assertSucceeded(t, resp)
	if resp.Result != `1` {
		t.Fatalf("replay result = %s", resp.Result)
	}
	if checks != 1 {
		t.Errorf("condition check ran on replay; total checks = %d, want 1", checks)
	}
}

func TestExplicitIDChildContextRunsAndReplays(t *testing.T) {
	innerRuns := 0
	handler := func(ctx Context, _ any) (string, error) {
		return runInChildContextWithExplicitID(ctx, explicitChildID, "child", func(child Context) (string, error) {
			return Step(child, "inner", func(StepContext) (string, error) {
				innerRuns++
				return "inner-result", nil
			})
		})
	}

	live := &fakeLambda{}
	resp := invokeBatch(t, live, batchPayload(`null`), handler)
	assertSucceeded(t, resp)
	if resp.Result != `"inner-result"` {
		t.Fatalf("live result = %s", resp.Result)
	}
	updates := updateBatch(t, live)
	parent := explicitUpdate(t, updates, explicitChildID, OperationActionSucceed)
	if parent.Type != OperationTypeContext || aws.ToString(parent.SubType) != OperationSubTypeRunInChildContext {
		t.Errorf("child update = type %s subtype %q", parent.Type, aws.ToString(parent.SubType))
	}
	inner := explicitUpdate(t, updates, explicitChildID+"-1", OperationActionSucceed)
	if got, want := aws.ToString(inner.ParentId), hashID(explicitChildID); got != want {
		t.Errorf("inner step ParentId = %q, want %q", got, want)
	}

	replay := &fakeLambda{}
	resp = invokeBatch(t, replay, batchPayload(`null`, replayOpsFromUpdates(updates)...), handler)
	assertSucceeded(t, resp)
	if resp.Result != `"inner-result"` {
		t.Fatalf("replay result = %s", resp.Result)
	}
	if innerRuns != 1 {
		t.Errorf("inner step ran on replay; total runs = %d, want 1", innerRuns)
	}
}

func TestExplicitIDMapContainerAndItems(t *testing.T) {
	itemRuns := 0
	handler := func(ctx Context, _ any) ([]int, error) {
		res, err := mapWithExplicitID(ctx, explicitMapID, "map", []int{1, 2}, func(child Context, item int, _ int) (int, error) {
			return Step(child, "item", func(StepContext) (int, error) {
				itemRuns++
				return item * 10, nil
			})
		}, WithMaxConcurrency(1))
		if err != nil {
			return nil, err
		}
		return res.Results(), nil
	}

	live := &fakeLambda{}
	resp := invokeBatch(t, live, batchPayload(`null`), handler)
	assertSucceeded(t, resp)
	updates := updateBatch(t, live)

	container := explicitUpdate(t, updates, explicitMapID, OperationActionSucceed)
	if container.Type != OperationTypeContext || aws.ToString(container.SubType) != OperationSubTypeMap {
		t.Errorf("map container update = type %s subtype %q", container.Type, aws.ToString(container.SubType))
	}
	for i, wantID := range []string{explicitMapID + "-1", explicitMapID + "-2"} {
		item := explicitUpdate(t, updates, wantID, OperationActionSucceed)
		if item.Type != OperationTypeContext || aws.ToString(item.SubType) != OperationSubTypeMapIteration {
			t.Errorf("item %d update = type %s subtype %q", i, item.Type, aws.ToString(item.SubType))
		}
		if got, want := aws.ToString(item.ParentId), hashID(explicitMapID); got != want {
			t.Errorf("item %d ParentId = %q, want %q", i, got, want)
		}
		step := explicitUpdate(t, updates, wantID+"-1", OperationActionSucceed)
		if got, want := aws.ToString(step.ParentId), hashID(wantID); got != want {
			t.Errorf("item %d step ParentId = %q, want %q", i, got, want)
		}
	}

	replay := &fakeLambda{}
	resp = invokeBatch(t, replay, batchPayload(`null`, replayOpsFromUpdates(updates)...), handler)
	assertSucceeded(t, resp)
	if resp.Result != `[10,20]` {
		t.Fatalf("replay result = %s", resp.Result)
	}
	if itemRuns != 2 {
		t.Errorf("map items ran on replay; total runs = %d, want 2", itemRuns)
	}
}

func TestExplicitIDParallelContainerAndBranches(t *testing.T) {
	branchRuns := 0
	branches := []Branch[string]{
		{Name: "left", Func: func(child Context) (string, error) {
			return Step(child, "step", func(StepContext) (string, error) { branchRuns++; return "L", nil })
		}},
		{Name: "right", Func: func(child Context) (string, error) {
			return Step(child, "step", func(StepContext) (string, error) { branchRuns++; return "R", nil })
		}},
	}
	handler := func(ctx Context, _ any) ([]string, error) {
		res, err := parallelWithExplicitID(ctx, explicitParallelID, "parallel", branches, WithMaxConcurrency(1))
		if err != nil {
			return nil, err
		}
		return res.Results(), nil
	}

	live := &fakeLambda{}
	resp := invokeBatch(t, live, batchPayload(`null`), handler)
	assertSucceeded(t, resp)
	updates := updateBatch(t, live)

	container := explicitUpdate(t, updates, explicitParallelID, OperationActionSucceed)
	if container.Type != OperationTypeContext || aws.ToString(container.SubType) != OperationSubTypeParallel {
		t.Errorf("parallel container update = type %s subtype %q", container.Type, aws.ToString(container.SubType))
	}
	for i, wantID := range []string{explicitParallelID + "-1", explicitParallelID + "-2"} {
		branch := explicitUpdate(t, updates, wantID, OperationActionSucceed)
		if branch.Type != OperationTypeContext || aws.ToString(branch.SubType) != OperationSubTypeParallelBranch {
			t.Errorf("branch %d update = type %s subtype %q", i, branch.Type, aws.ToString(branch.SubType))
		}
		if got, want := aws.ToString(branch.ParentId), hashID(explicitParallelID); got != want {
			t.Errorf("branch %d ParentId = %q, want %q", i, got, want)
		}
	}

	replay := &fakeLambda{}
	resp = invokeBatch(t, replay, batchPayload(`null`, replayOpsFromUpdates(updates)...), handler)
	assertSucceeded(t, resp)
	if resp.Result != `["L","R"]` {
		t.Fatalf("replay result = %s", resp.Result)
	}
	if branchRuns != 2 {
		t.Errorf("branches ran on replay; total runs = %d, want 2", branchRuns)
	}
}

func TestExplicitIDCallbackTwoLevelShapeAndReplay(t *testing.T) {
	submitterRuns := 0
	handler := func(ctx Context, _ any) (string, error) {
		return callbackWithExplicitID[string](ctx, explicitCallback, "approval", func(_ StepContext, callbackID string) error {
			submitterRuns++
			_ = callbackID
			return nil
		})
	}

	live := &fakeLambda{}
	resp := invokeBatch(t, live, batchPayload(`null`), handler)
	if resp.Status != "PENDING" {
		t.Fatalf("first invocation status = %s, want PENDING (error: %+v)", resp.Status, resp.Error)
	}
	updates := updateBatch(t, live)

	outer := explicitUpdate(t, updates, explicitCallback, OperationActionStart)
	if outer.Type != OperationTypeContext || aws.ToString(outer.SubType) != OperationSubTypeCallback || aws.ToString(outer.Name) != "approval" {
		t.Errorf("outer update = type %s subtype %q name %q", outer.Type, aws.ToString(outer.SubType), aws.ToString(outer.Name))
	}
	inner := explicitUpdate(t, updates, explicitCallback+"-1", OperationActionStart)
	if inner.Type != OperationTypeContext || aws.ToString(inner.SubType) != OperationSubTypeWaitForCallback || aws.ToString(inner.Name) != "approval" {
		t.Errorf("inner update = type %s subtype %q name %q", inner.Type, aws.ToString(inner.SubType), aws.ToString(inner.Name))
	}
	if got, want := aws.ToString(inner.ParentId), hashID(explicitCallback); got != want {
		t.Errorf("inner ParentId = %q, want %q", got, want)
	}
	callback := explicitUpdate(t, updates, explicitCallback+"-1-1", OperationActionStart)
	if callback.Type != OperationTypeCallback || aws.ToString(callback.SubType) != OperationSubTypeCallback {
		t.Errorf("callback update = type %s subtype %q", callback.Type, aws.ToString(callback.SubType))
	}
	if got, want := aws.ToString(callback.ParentId), hashID(explicitCallback+"-1"); got != want {
		t.Errorf("callback ParentId = %q, want %q", got, want)
	}
	submitter := explicitUpdate(t, updates, explicitCallback+"-1-2", OperationActionSucceed)
	if submitter.Type != OperationTypeStep || aws.ToString(submitter.SubType) != OperationSubTypeStep {
		t.Errorf("submitter update = type %s subtype %q", submitter.Type, aws.ToString(submitter.SubType))
	}
	if got, want := aws.ToString(submitter.ParentId), hashID(explicitCallback+"-1"); got != want {
		t.Errorf("submitter ParentId = %q, want %q", got, want)
	}

	// Complete the callback between invocations. The outer and inner contexts
	// stay STARTED, so replay must re-enter them and observe the callback.
	ops := replayOpsFromUpdates(updates)
	found := false
	for i := range ops {
		if ops[i].Id == hashID(explicitCallback+"-1-1") {
			ops[i].Status = "SUCCEEDED"
			ops[i].CallbackDetails = &wireCallbackDetails{CallbackId: "cb-1", Result: `approved`}
			found = true
		}
	}
	if !found {
		t.Fatalf("callback operation %q not found in replayed operations", hashID(explicitCallback+"-1-1"))
	}
	replay := &fakeLambda{}
	resp = invokeBatch(t, replay, batchPayload(`null`, ops...), handler)
	assertSucceeded(t, resp)
	if resp.Result != `"approved"` {
		t.Fatalf("replay result = %s", resp.Result)
	}
	if submitterRuns != 1 {
		t.Errorf("submitter ran on replay; total runs = %d, want 1", submitterRuns)
	}
}

// explicitCallbackPayload is a callback result type the handler-default
// serdes in TestExplicitIDCallbackSerdesLayerMatchesNative rejects.
type explicitCallbackPayload struct {
	Value string `json:"value"`
}

// voidOnlySerdes is a handler-default serdes that accepts only the submitter
// step's Void result. A path that stores a callback result with the handler
// default fails with it.
type voidOnlySerdes struct{}

func (voidOnlySerdes) Marshal(_ context.Context, _ SerdesContext, v any) ([]byte, error) {
	if _, ok := v.(Void); ok {
		return []byte(`{}`), nil
	}
	return nil, fmt.Errorf("handler default serdes rejects %T", v)
}

func (voidOnlySerdes) Unmarshal(_ context.Context, _ SerdesContext, _ []byte, v any) error {
	if _, ok := v.(*Void); ok {
		return nil
	}
	return fmt.Errorf("handler default serdes rejects %T", v)
}

// markJSONSerdes appends suffix to Value on every Unmarshal, so the number of
// suffixes in a result shows how many times the callback result serdes ran.
type markJSONSerdes struct{ suffix string }

func (markJSONSerdes) Marshal(_ context.Context, _ SerdesContext, v any) ([]byte, error) {
	return json.Marshal(v)
}

func (s markJSONSerdes) Unmarshal(_ context.Context, _ SerdesContext, data []byte, v any) error {
	if err := json.Unmarshal(data, v); err != nil {
		return err
	}
	if p, ok := v.(*explicitCallbackPayload); ok {
		p.Value += s.suffix
	}
	return nil
}

type callbackLayerRun struct {
	live, replay       batchResp
	liveErr, replayErr error
	liveUpdates        []OperationUpdate
}

// runExplicitCallbackSerdesCase runs call through a first invocation that
// suspends on the callback, a second invocation that observes the submitted
// payload, and a third invocation that replays the settled callback. The
// handler default is voidOnlySerdes and the callback result serdes is
// markJSONSerdes. callbackOpID is the positional ID of the callback
// operation: "1-1" for a native WaitForCallback and
// explicitCallback+"-1-1" for the explicit path.
func runExplicitCallbackSerdesCase(t *testing.T, call func(Context, func(StepContext, string) error, ...WaitForCallbackOption) (explicitCallbackPayload, error), callbackOpID, raw string) callbackLayerRun {
	t.Helper()
	var got explicitCallbackPayload
	var gotErr error
	handler := func(ctx Context, _ any) (explicitCallbackPayload, error) {
		got, gotErr = call(ctx, func(StepContext, string) error { return nil }, WithCallbackSerdes(markJSONSerdes{suffix: "-CB"}))
		return got, gotErr
	}
	invoke := func(fake *fakeLambda, payload []byte) batchResp {
		t.Helper()
		got = explicitCallbackPayload{}
		gotErr = nil
		h := Wrap(handler, withLambdaAPI(fake), WithSerdes(voidOnlySerdes{}))
		rawResp, err := h(context.Background(), payload)
		if err != nil {
			t.Fatalf("Invoke() error: %v", err)
		}
		var resp invocationResponse
		if err := json.Unmarshal(rawResp, &resp); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		result := ""
		if resp.Result != nil {
			result = *resp.Result
		}
		return batchResp{Status: resp.Status, Result: result, Error: resp.Error}
	}

	first := &fakeLambda{}
	if resp := invoke(first, batchPayload(`null`)); resp.Status != "PENDING" {
		t.Fatalf("first invocation status = %s, want PENDING (error: %+v)", resp.Status, resp.Error)
	}
	ops := replayOpsFromUpdates(updateBatch(t, first))
	found := false
	for i := range ops {
		if ops[i].Id == hashID(callbackOpID) {
			ops[i].Status = "SUCCEEDED"
			ops[i].CallbackDetails = &wireCallbackDetails{CallbackId: "cb-1", Result: raw}
			found = true
		}
	}
	if !found {
		t.Fatalf("callback operation %q not found in replayed operations", hashID(callbackOpID))
	}

	liveFake := &fakeLambda{}
	live := invoke(liveFake, batchPayload(`null`, ops...))
	liveErr := gotErr
	liveUpdates := updateBatch(t, liveFake)

	replayOps := mergeExplicitReplayOps(ops, liveUpdates)
	replay := invoke(&fakeLambda{}, batchPayload(`null`, replayOps...))
	return callbackLayerRun{live: live, replay: replay, liveErr: liveErr, replayErr: gotErr, liveUpdates: liveUpdates}
}

func explicitContextResult(t *testing.T, updates []OperationUpdate, positionalID string) string {
	t.Helper()
	return aws.ToString(explicitUpdate(t, updates, positionalID, OperationActionSucceed).Payload)
}

// TestExplicitIDCallbackSerdesLayerMatchesNative pins that the explicit-ID
// callback applies the callback result serdes once at its outer container,
// exactly as native WaitForCallback applies it at its own context. The
// handler-default serdes accepts only the submitter step's Void result, so
// the old path, which marshalled the decoded result with the handler
// default, fails. Both the live run and replay must return the native value,
// and every context record must carry the submitted bytes.
func TestExplicitIDCallbackSerdesLayerMatchesNative(t *testing.T) {
	raw := `{"value":"approved"}`
	native := runExplicitCallbackSerdesCase(t,
		func(ctx Context, submitter func(StepContext, string) error, opts ...WaitForCallbackOption) (explicitCallbackPayload, error) {
			return WaitForCallback[explicitCallbackPayload](ctx, "approval", submitter, opts...)
		}, "1-1", raw)
	explicit := runExplicitCallbackSerdesCase(t,
		func(ctx Context, submitter func(StepContext, string) error, opts ...WaitForCallbackOption) (explicitCallbackPayload, error) {
			return callbackWithExplicitID[explicitCallbackPayload](ctx, explicitCallback, "approval", submitter, opts...)
		}, explicitCallback+"-1-1", raw)

	for _, tc := range []struct {
		name string
		run  callbackLayerRun
	}{
		{"native", native},
		{"explicit", explicit},
	} {
		if tc.run.live.Status != "SUCCEEDED" {
			t.Errorf("%s live status = %s, want SUCCEEDED (error: %+v, handler error: %v)", tc.name, tc.run.live.Status, tc.run.live.Error, tc.run.liveErr)
		}
		if tc.run.replay.Status != "SUCCEEDED" {
			t.Errorf("%s replay status = %s, want SUCCEEDED (error: %+v, handler error: %v)", tc.name, tc.run.replay.Status, tc.run.replay.Error, tc.run.replayErr)
		}
		if tc.run.liveErr != nil || tc.run.replayErr != nil {
			t.Errorf("%s errors = live %v, replay %v; want nil", tc.name, tc.run.liveErr, tc.run.replayErr)
		}
	}

	// One suffix proves the callback result serdes ran once per invocation.
	want := `{"value":"approved-CB"}`
	if native.live.Result != want || native.replay.Result != want {
		t.Errorf("native results = live %s, replay %s; want %s", native.live.Result, native.replay.Result, want)
	}
	if explicit.live.Result != native.live.Result {
		t.Errorf("explicit live result = %s, native = %s", explicit.live.Result, native.live.Result)
	}
	if explicit.replay.Result != native.replay.Result {
		t.Errorf("explicit replay result = %s, native = %s", explicit.replay.Result, native.replay.Result)
	}

	// The outer container, the inner WaitForCallback context, and the
	// native WaitForCallback context all record the submitted bytes.
	if got := explicitContextResult(t, explicit.liveUpdates, explicitCallback); got != raw {
		t.Errorf("explicit outer context result = %q, want %q", got, raw)
	}
	if got := explicitContextResult(t, explicit.liveUpdates, explicitCallback+"-1"); got != raw {
		t.Errorf("explicit inner context result = %q, want %q", got, raw)
	}
	if got := explicitContextResult(t, native.liveUpdates, "1"); got != raw {
		t.Errorf("native WaitForCallback context result = %q, want %q", got, raw)
	}
}

func TestExplicitIDOperationsLeaveCounterUntouched(t *testing.T) {
	cases := []struct {
		name      string
		completes bool
		run       func(ctx Context) error
	}{
		{"step", true, func(ctx Context) error {
			_, err := stepWithExplicitID(ctx, explicitStepID, "step", func(StepContext) (int, error) { return 1, nil })
			return err
		}},
		{"wait", false, func(ctx Context) error {
			return waitWithExplicitID(ctx, explicitWaitID, "wait", time.Second)
		}},
		{"invoke", false, func(ctx Context) error {
			_, err := invokeWithExplicitID[string](ctx, explicitInvokeID, "invoke", "function-arn", "input")
			return err
		}},
		{"waitForCondition", true, func(ctx Context) error {
			_, err := waitForConditionWithExplicitID(ctx, explicitWFCID, "condition", func(_ StepContext, state int) (int, error) {
				return state, nil
			}, ConditionConfig[int]{WaitStrategy: func(int, int) WaitDecision { return WaitDecision{Continue: false} }})
			return err
		}},
		{"child", true, func(ctx Context) error {
			_, err := runInChildContextWithExplicitID(ctx, explicitChildID, "child", func(Context) (int, error) { return 1, nil })
			return err
		}},
		{"map", true, func(ctx Context) error {
			_, err := mapWithExplicitID(ctx, explicitMapID, "map", []int{1}, func(child Context, item int, _ int) (int, error) {
				return item, nil
			}, WithMaxConcurrency(1))
			return err
		}},
		{"parallel", true, func(ctx Context) error {
			_, err := parallelWithExplicitID(ctx, explicitParallelID, "parallel", []Branch[int]{{Name: "b", Func: func(Context) (int, error) {
				return 1, nil
			}}}, WithMaxConcurrency(1))
			return err
		}},
		{"callback", false, func(ctx Context) error {
			_, err := callbackWithExplicitID[string](ctx, explicitCallback, "callback", func(StepContext, string) error { return nil })
			return err
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeLambda{}
			var counter int
			handler := func(ctx Context, _ any) (string, error) {
				ec, ok := ctx.(*execContext)
				if !ok {
					t.Fatalf("context is %T", ctx)
				}
				err := tc.run(ctx)
				counter = ec.ids.counter
				if err != nil {
					return "", err
				}
				_, err = Step(ctx, "after", func(StepContext) (string, error) { return "after", nil })
				return "done", err
			}
			resp := invokeBatch(t, fake, batchPayload(`null`), handler)
			wantStatus := "SUCCEEDED"
			if !tc.completes {
				wantStatus = "PENDING"
			}
			if resp.Status != wantStatus {
				t.Fatalf("status = %s, want %s (error: %+v)", resp.Status, wantStatus, resp.Error)
			}
			if counter != 0 {
				t.Errorf("counter after explicit %s = %d, want 0", tc.name, counter)
			}
			if !tc.completes {
				return
			}
			updates := updateBatch(t, fake)
			for _, u := range updates {
				if aws.ToString(u.Name) == "after" {
					if got, want := aws.ToString(u.Id), hashID("1"); got != want {
						t.Errorf("normal step after explicit %s has ID %q, want %q", tc.name, got, want)
					}
					return
				}
			}
			t.Fatalf("no normal step update after explicit %s", tc.name)
		})
	}
}

func TestExplicitIDOrderIndependentReplay(t *testing.T) {
	type outcome struct {
		First  string `json:"first"`
		Second string `json:"second"`
	}
	bodyRuns := 0
	runInOrder := func(ctx Context, order []string) (outcome, error) {
		var out outcome
		for i, name := range order {
			id := "dag-1-DAG_NODE_T_" + name
			value, err := stepWithExplicitID(ctx, id, name, func(StepContext) (string, error) {
				bodyRuns++
				return name, nil
			})
			if err != nil {
				return outcome{}, err
			}
			if i == 0 {
				out.First = value
			} else {
				out.Second = value
			}
		}
		return out, nil
	}

	live := &fakeLambda{}
	liveHandler := func(ctx Context, _ any) (outcome, error) {
		return runInOrder(ctx, []string{"a", "b"})
	}
	resp := invokeBatch(t, live, batchPayload(`null`), liveHandler)
	assertSucceeded(t, resp)
	if resp.Result != `{"first":"a","second":"b"}` {
		t.Fatalf("live result = %s", resp.Result)
	}
	if bodyRuns != 2 {
		t.Fatalf("bodies ran %d times on the first run, want 2", bodyRuns)
	}

	// Replay observes the operations in the opposite order. The explicit IDs
	// bind each checkpoint to its own operation, so both results are the same
	// and neither body runs.
	replay := &fakeLambda{}
	replayHandler := func(ctx Context, _ any) (outcome, error) {
		return runInOrder(ctx, []string{"b", "a"})
	}
	resp = invokeBatch(t, replay, batchPayload(`null`, replayOpsFromUpdates(updateBatch(t, live))...), replayHandler)
	assertSucceeded(t, resp)
	if resp.Result != `{"first":"b","second":"a"}` {
		t.Fatalf("replay result = %s", resp.Result)
	}
	if bodyRuns != 2 {
		t.Errorf("bodies ran on replay; total runs = %d, want 2", bodyRuns)
	}
}

func TestExplicitIDReplayConsistencyStillApplies(t *testing.T) {
	handler := func(ctx Context, _ any) (string, error) {
		return stepWithExplicitID(ctx, explicitStepID, "renamed", func(StepContext) (string, error) {
			return "x", nil
		})
	}
	ops := []wireOperation{{
		Id:          hashID(explicitStepID),
		Status:      "SUCCEEDED",
		Type:        string(OperationTypeStep),
		SubType:     OperationSubTypeStep,
		Name:        "step",
		StepDetails: &wireStepDetails{Attempt: 1, Result: `"x"`},
	}}
	resp := invokeBatch(t, &fakeLambda{}, batchPayload(`null`, ops...), handler)
	assertFailed(t, resp)
	if resp.Error == nil || resp.Error.ErrorType != "NonDeterministicExecutionError" {
		t.Errorf("error = %+v, want NonDeterministicExecutionError", resp.Error)
	}
}

// invokeWithHandlerOptions is invokeBatch with extra HandlerOptions.
func invokeWithHandlerOptions[I, O any](t *testing.T, fake *fakeLambda, payload []byte, handler Handler[I, O], opts ...HandlerOption) batchResp {
	t.Helper()
	opts = append(opts, withLambdaAPI(fake))
	h := Wrap(handler, opts...)
	got, err := h(context.Background(), payload)
	if err != nil {
		t.Fatalf("Invoke() error: %v", err)
	}
	var resp invocationResponse
	if err := json.Unmarshal(got, &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	result := ""
	if resp.Result != nil {
		result = *resp.Result
	}
	return batchResp{Status: resp.Status, Result: result, Error: resp.Error}
}

// explicitWireError converts a checkpoint error to its wire form.
func explicitWireError(e *ErrorObject) *wireError {
	if e == nil {
		return nil
	}
	return &wireError{
		ErrorType:    aws.ToString(e.ErrorType),
		ErrorMessage: aws.ToString(e.ErrorMessage),
		ErrorData:    aws.ToString(e.ErrorData),
		StackTrace:   e.StackTrace,
	}
}

// mergeExplicitReplayOps applies checkpoint updates to a replay operation
// list. It keeps the details the service would retain for operations that
// were already checkpointed, and adds the details of updates. The result is
// the state a following invocation receives.
func mergeExplicitReplayOps(ops []wireOperation, updates []OperationUpdate) []wireOperation {
	byID := make(map[string]*wireOperation, len(ops))
	order := make([]string, 0, len(ops))
	for i := range ops {
		op := ops[i]
		if _, seen := byID[op.Id]; !seen {
			order = append(order, op.Id)
		}
		byID[op.Id] = &op
	}
	for _, u := range updates {
		id := aws.ToString(u.Id)
		op, seen := byID[id]
		if !seen {
			op = &wireOperation{Id: id}
			byID[id] = op
			order = append(order, id)
		}
		if op.ParentId == "" {
			op.ParentId = aws.ToString(u.ParentId)
		}
		if op.Type == "" {
			op.Type = string(u.Type)
		}
		if op.SubType == "" {
			op.SubType = aws.ToString(u.SubType)
		}
		if op.Name == "" {
			op.Name = aws.ToString(u.Name)
		}
		switch u.Action {
		case OperationActionStart:
			op.Status = "STARTED"
		case OperationActionSucceed:
			op.Status = "SUCCEEDED"
		case OperationActionFail:
			op.Status = "FAILED"
		case OperationActionRetry, OperationActionCancel:
		}
		switch u.Type {
		case OperationTypeStep:
			if op.StepDetails == nil {
				op.StepDetails = &wireStepDetails{}
			}
			if u.Action == OperationActionSucceed {
				op.StepDetails.Result = aws.ToString(u.Payload)
			}
			if u.Error != nil {
				op.StepDetails.Error = explicitWireError(u.Error)
			}
		case OperationTypeContext:
			if op.ContextDetails == nil {
				op.ContextDetails = &wireContextDetails{}
			}
			if u.Action == OperationActionSucceed {
				op.ContextDetails.Result = aws.ToString(u.Payload)
				op.ContextDetails.ReplayChildren = u.ContextOptions != nil && aws.ToBool(u.ContextOptions.ReplayChildren)
			}
			if u.Error != nil {
				op.ContextDetails.Error = explicitWireError(u.Error)
			}
		case OperationTypeCallback:
			if op.CallbackDetails == nil {
				op.CallbackDetails = &wireCallbackDetails{}
			}
			if u.Error != nil {
				op.CallbackDetails.Error = explicitWireError(u.Error)
			}
		case OperationTypeChainedInvoke:
			if op.ChainedInvokeDetails == nil {
				op.ChainedInvokeDetails = &wireChainedInvokeDetails{}
			}
			if u.Action == OperationActionSucceed {
				op.ChainedInvokeDetails.Result = aws.ToString(u.Payload)
			}
			if u.Error != nil {
				op.ChainedInvokeDetails.Error = explicitWireError(u.Error)
			}
		}
	}
	out := make([]wireOperation, 0, len(order))
	for _, id := range order {
		out = append(out, *byID[id])
	}
	return out
}

// setExplicitReplayOp replaces the operation with the given positional ID.
func setExplicitReplayOp(t *testing.T, ops []wireOperation, positionalID string, mutate func(*wireOperation)) {
	t.Helper()
	id := hashID(positionalID)
	for i := range ops {
		if ops[i].Id == id {
			mutate(&ops[i])
			return
		}
	}
	t.Fatalf("replay operation %q (hashed %q) not found", positionalID, id)
}

type callbackFailureScenario struct {
	name      string
	opts      []WaitForCallbackOption
	submitter func(StepContext, string) error
	settle    func(ops []wireOperation, callbackID string)
}

// runCallbackFailure runs a callback that fails and returns the error the
// handler observes on the live run and on replay. settle completes the
// callback between the first and second invocations. A nil settle fails the
// submitter in the first invocation.
func runCallbackFailure(t *testing.T, call func(Context, func(StepContext, string) error, ...WaitForCallbackOption) (string, error), callbackID string, scenario callbackFailureScenario) (liveErr, replayErr error) {
	t.Helper()
	invoke := func(fake *fakeLambda, payload []byte) (batchResp, error) {
		var got error
		resp := invokeBatch(t, fake, payload, func(ctx Context, _ any) (string, error) {
			_, err := call(ctx, scenario.submitter, scenario.opts...)
			got = err
			if err != nil {
				return "caught", nil
			}
			return "no-error", nil
		})
		return resp, got
	}

	first := &fakeLambda{}
	resp, err := invoke(first, batchPayload(`null`))
	if scenario.settle == nil {
		if resp.Status != "SUCCEEDED" {
			t.Fatalf("first invocation status = %s, want SUCCEEDED (error: %+v)", resp.Status, resp.Error)
		}
		liveErr = err
		ops := mergeExplicitReplayOps(replayOpsFromUpdates(updateBatch(t, first)), updateBatch(t, first))
		replayResp, replayErr := invoke(&fakeLambda{}, batchPayload(`null`, ops...))
		if replayResp.Status != "SUCCEEDED" {
			t.Fatalf("replay invocation status = %s, want SUCCEEDED (error: %+v)", replayResp.Status, replayResp.Error)
		}
		return liveErr, replayErr
	}

	if resp.Status != "PENDING" {
		t.Fatalf("first invocation status = %s, want PENDING (error: %+v)", resp.Status, resp.Error)
	}
	ops := replayOpsFromUpdates(updateBatch(t, first))
	scenario.settle(ops, callbackID)
	second := &fakeLambda{}
	resp, err = invoke(second, batchPayload(`null`, ops...))
	if resp.Status != "SUCCEEDED" {
		t.Fatalf("second invocation status = %s, want SUCCEEDED (error: %+v)", resp.Status, resp.Error)
	}
	liveErr = err
	ops = mergeExplicitReplayOps(ops, updateBatch(t, second))
	replayResp, replayErr := invoke(&fakeLambda{}, batchPayload(`null`, ops...))
	if replayResp.Status != "SUCCEEDED" {
		t.Fatalf("replay invocation status = %s, want SUCCEEDED (error: %+v)", replayResp.Status, replayResp.Error)
	}
	return liveErr, replayErr
}

func TestExplicitIDCallbackFailureTypesMatchNative(t *testing.T) {
	noop := func(StepContext, string) error { return nil }
	cases := []callbackFailureScenario{
		{
			name:      "external failure",
			submitter: noop,
			settle: func(ops []wireOperation, callbackID string) {
				setExplicitReplayOp(t, ops, callbackID, func(op *wireOperation) {
					op.Status = "FAILED"
					op.CallbackDetails = &wireCallbackDetails{
						CallbackId: "cb-1",
						Error:      &wireError{ErrorType: "ExternalFailure", ErrorMessage: "external failure"},
					}
				})
			},
		},
		{
			name:      "timeout",
			submitter: noop,
			settle: func(ops []wireOperation, callbackID string) {
				setExplicitReplayOp(t, ops, callbackID, func(op *wireOperation) {
					op.Status = "TIMED_OUT"
					op.CallbackDetails = &wireCallbackDetails{
						CallbackId: "cb-1",
						Error:      &wireError{ErrorType: "CallbackTimeoutError", ErrorMessage: "callback timed out"},
					}
				})
			},
		},
		{
			name:      "submitter failure",
			opts:      []WaitForCallbackOption{WithSubmitterRetry(NoRetry())},
			submitter: func(StepContext, string) error { return errors.New("submitter failed") },
		},
		{
			name:      "result deserialization failure",
			opts:      []WaitForCallbackOption{WithCallbackSerdes(JSONSerdes)},
			submitter: noop,
			settle: func(ops []wireOperation, callbackID string) {
				setExplicitReplayOp(t, ops, callbackID, func(op *wireOperation) {
					op.Status = "SUCCEEDED"
					op.CallbackDetails = &wireCallbackDetails{CallbackId: "cb-1", Result: "not-json"}
				})
			},
		},
	}

	wantTypes := map[string]string{
		"external failure":               "*durable.CallbackExternalError",
		"timeout":                        "*durable.CallbackTimeoutError",
		"submitter failure":              "*durable.CallbackSubmitterError",
		"result deserialization failure": "*durable.SerdesError",
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			nativeLive, nativeReplay := runCallbackFailure(t,
				func(ctx Context, submitter func(StepContext, string) error, opts ...WaitForCallbackOption) (string, error) {
					return WaitForCallback[string](ctx, "approval", submitter, opts...)
				}, "1-1", tc)
			explicitLive, explicitReplay := runCallbackFailure(t,
				func(ctx Context, submitter func(StepContext, string) error, opts ...WaitForCallbackOption) (string, error) {
					return callbackWithExplicitID[string](ctx, explicitCallback, "approval", submitter, opts...)
				}, explicitCallback+"-1-1", tc)

			for _, result := range []struct {
				name         string
				live, replay error
			}{
				{"native", nativeLive, nativeReplay},
				{"explicit", explicitLive, explicitReplay},
			} {
				if result.live == nil || result.replay == nil {
					t.Fatalf("%s errors = live %v, replay %v; want both non-nil", result.name, result.live, result.replay)
				}
				if got, want := fmt.Sprintf("%T", result.live), wantTypes[tc.name]; got != want {
					t.Errorf("%s live error type = %s, want %s (%v)", result.name, got, want, result.live)
				}
				if got, want := fmt.Sprintf("%T", result.replay), wantTypes[tc.name]; got != want {
					t.Errorf("%s replay error type = %s, want %s (%v)", result.name, got, want, result.replay)
				}
			}
			if fmt.Sprintf("%T", explicitLive) != fmt.Sprintf("%T", nativeLive) {
				t.Errorf("live error types differ: explicit %T, native %T", explicitLive, nativeLive)
			}
			if fmt.Sprintf("%T", explicitReplay) != fmt.Sprintf("%T", nativeReplay) {
				t.Errorf("replay error types differ: explicit %T, native %T", explicitReplay, nativeReplay)
			}
			// The explicit path must not wrap a live failure differently from
			// native WaitForCallback, on the first run or on replay.
			if explicitLive.Error() != nativeLive.Error() {
				t.Errorf("live error text differs:\n explicit: %v\n native:   %v", explicitLive, nativeLive)
			}
			if explicitReplay.Error() != nativeReplay.Error() {
				t.Errorf("replay error text differs:\n explicit: %v\n native:   %v", explicitReplay, nativeReplay)
			}
		})
	}
}

func TestExplicitIDOnlyContextReplaysBeforeFirstOperation(t *testing.T) {
	var logs bytes.Buffer
	var replaying []bool
	handler := func(ctx Context, _ any) (string, error) {
		if err := ConfigureLogging(ctx, LogConfig{Handler: slog.NewTextHandler(&logs, nil)}); err != nil {
			return "", err
		}
		replaying = append(replaying, ctx.IsReplaying())
		ctx.Logger().Info("handler entry")
		if err := waitWithExplicitID(ctx, explicitWaitID, "pause", time.Second); err != nil {
			return "", err
		}
		replaying = append(replaying, ctx.IsReplaying())
		ctx.Logger().Info("after wait")
		return "done", nil
	}

	first := &fakeLambda{}
	resp := invokeBatch(t, first, batchPayload(`null`), handler)
	if resp.Status != "PENDING" {
		t.Fatalf("first invocation status = %s, want PENDING (error: %+v)", resp.Status, resp.Error)
	}
	ops := replayOpsFromUpdates(updateBatch(t, first))
	setExplicitReplayOp(t, ops, explicitWaitID, func(op *wireOperation) { op.Status = "SUCCEEDED" })
	payload := withUpdatedOperationIDs(t, batchPayload(`null`, ops...), hashID(explicitWaitID))
	resp = invokeBatch(t, &fakeLambda{}, payload, handler)
	assertSucceeded(t, resp)

	if len(replaying) != 3 {
		t.Fatalf("IsReplaying calls = %v, want 3 entries", replaying)
	}
	if replaying[0] || !replaying[1] || replaying[2] {
		t.Errorf("IsReplaying = %v, want [false true false]", replaying)
	}
	if got := strings.Count(logs.String(), "handler entry"); got != 1 {
		t.Errorf("handler entry log count = %d, want 1 (replay log was not suppressed)\n%s", got, logs.String())
	}
	if got := strings.Count(logs.String(), "after wait"); got != 1 {
		t.Errorf("after wait log count = %d, want 1\n%s", got, logs.String())
	}
}

// TestExplicitIDClaimLeavesCounterReplayStateAlone places a checkpointed
// explicit operation between a checkpointed normal operation and a normal
// operation that is new on replay. The explicit claim must not inspect the
// next counter ID: doing so would end replay before the explicit operation
// runs, because the following normal operation has no checkpoint.
func TestExplicitIDClaimLeavesCounterReplayStateAlone(t *testing.T) {
	var logs bytes.Buffer
	var replaying []bool
	handler := func(ctx Context, _ any) (string, error) {
		if err := ConfigureLogging(ctx, LogConfig{Handler: slog.NewTextHandler(&logs, nil)}); err != nil {
			return "", err
		}
		if _, err := Step(ctx, "before", func(StepContext) (string, error) { return "b", nil }); err != nil {
			return "", err
		}
		if _, err := stepWithExplicitID(ctx, explicitStepID, "explicit", func(StepContext) (string, error) { return "x", nil }); err != nil {
			return "", err
		}
		replaying = append(replaying, ctx.IsReplaying())
		ctx.Logger().Info("after explicit")
		if err := waitWithExplicitID(ctx, explicitWaitID, "pause", time.Second); err != nil {
			return "", err
		}
		if _, err := Step(ctx, "after", func(StepContext) (string, error) { return "a", nil }); err != nil {
			return "", err
		}
		return "done", nil
	}

	first := &fakeLambda{}
	resp := invokeBatch(t, first, batchPayload(`null`), handler)
	if resp.Status != "PENDING" {
		t.Fatalf("first invocation status = %s, want PENDING (error: %+v)", resp.Status, resp.Error)
	}
	ops := replayOpsFromUpdates(updateBatch(t, first))
	setExplicitReplayOp(t, ops, explicitWaitID, func(op *wireOperation) { op.Status = "SUCCEEDED" })
	payload := withUpdatedOperationIDs(t, batchPayload(`null`, ops...), hashID(explicitWaitID))
	second := &fakeLambda{}
	resp = invokeBatch(t, second, payload, handler)
	assertSucceeded(t, resp)

	if len(replaying) != 2 {
		t.Fatalf("IsReplaying calls = %v, want 2 entries", replaying)
	}
	if replaying[0] || !replaying[1] {
		t.Errorf("IsReplaying after the explicit step = %v, want [false true]", replaying)
	}
	if got := strings.Count(logs.String(), "after explicit"); got != 1 {
		t.Errorf("after explicit log count = %d, want 1 (replay log was not suppressed)\n%s", got, logs.String())
	}
	after := explicitUpdate(t, updateBatch(t, second), "2", OperationActionSucceed)
	if after.Type != OperationTypeStep {
		t.Errorf("after step update type = %s, want STEP", after.Type)
	}
}

type explicitLifecycleEvent struct {
	hook   string
	id     string
	replay bool
}

type explicitLifecycleRecorder struct {
	mu     sync.Mutex
	events []explicitLifecycleEvent
}

func (r *explicitLifecycleRecorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = nil
}

func (r *explicitLifecycleRecorder) plugin() Plugin {
	return Plugin{
		OnOperationStart: func(_ context.Context, info OperationHookInfo) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.events = append(r.events, explicitLifecycleEvent{hook: "start", id: info.ID, replay: info.IsReplay})
		},
		OnOperationEnd: func(_ context.Context, info OperationHookInfo) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.events = append(r.events, explicitLifecycleEvent{hook: "end", id: info.ID, replay: info.IsReplay})
		},
	}
}

func (r *explicitLifecycleRecorder) find(hook, id string) (explicitLifecycleEvent, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range r.events {
		if e.hook == hook && e.id == id {
			return e, true
		}
	}
	return explicitLifecycleEvent{}, false
}

// TestExplicitIDOnlyChildReplayLifecycle drives a context whose operations
// are all explicit-ID operations. The child context suspends on its first
// invocation. On the resume, the child is re-entered with IsReplay true, and
// the wait that completed while suspended reports its end with IsReplay
// false.
func TestExplicitIDOnlyChildReplayLifecycle(t *testing.T) {
	recorder := &explicitLifecycleRecorder{}
	var replaying []bool
	handler := func(ctx Context, _ any) (string, error) {
		replaying = append(replaying, ctx.IsReplaying())
		return runInChildContextWithExplicitID(ctx, explicitChildID, "child", func(child Context) (string, error) {
			if err := waitWithExplicitID(child, explicitWaitID, "pause", time.Second); err != nil {
				return "", err
			}
			return "done", nil
		})
	}

	first := &fakeLambda{}
	resp := invokeWithHandlerOptions(t, first, batchPayload(`null`), handler, withTestPlugins(recorder.plugin()))
	if resp.Status != "PENDING" {
		t.Fatalf("first invocation status = %s, want PENDING (error: %+v)", resp.Status, resp.Error)
	}
	ops := replayOpsFromUpdates(updateBatch(t, first))
	setExplicitReplayOp(t, ops, explicitWaitID, func(op *wireOperation) { op.Status = "SUCCEEDED" })
	payload := withUpdatedOperationIDs(t, batchPayload(`null`, ops...), hashID(explicitWaitID))
	recorder.reset()
	resp = invokeWithHandlerOptions(t, &fakeLambda{}, payload, handler, withTestPlugins(recorder.plugin()))
	assertSucceeded(t, resp)

	if len(replaying) != 2 || replaying[0] || !replaying[1] {
		t.Errorf("IsReplaying at handler entry = %v, want [false true]", replaying)
	}
	childStart, ok := recorder.find("start", hashID(explicitChildID))
	if !ok {
		t.Fatalf("no child start event in %+v", recorder.events)
	}
	if !childStart.replay {
		t.Errorf("re-entered child start IsReplay = false, want true")
	}
	childEnd, ok := recorder.find("end", hashID(explicitChildID))
	if !ok {
		t.Fatalf("no child end event in %+v", recorder.events)
	}
	if childEnd.replay {
		t.Errorf("completed child end IsReplay = true, want false")
	}
	waitEnd, ok := recorder.find("end", hashID(explicitWaitID))
	if !ok {
		t.Fatalf("no wait end event in %+v", recorder.events)
	}
	if waitEnd.replay {
		t.Errorf("resumed wait end IsReplay = true, want false")
	}
}

// TestExplicitIDReplayConsistencyChecks covers the name, type, and subtype
// checks for every operation that accepts an explicit ID.
func TestExplicitIDReplayConsistencyChecks(t *testing.T) {
	cases := []struct {
		name    string
		id      string
		typ     OperationType
		subType string
		run     func(ctx Context, name string) error
	}{
		{
			name: "step", id: explicitStepID, typ: OperationTypeStep, subType: OperationSubTypeStep,
			run: func(ctx Context, name string) error {
				_, err := stepWithExplicitID(ctx, explicitStepID, name, func(StepContext) (string, error) { return "x", nil })
				return err
			},
		},
		{
			name: "wait", id: explicitWaitID, typ: OperationTypeWait, subType: OperationSubTypeWait,
			run: func(ctx Context, name string) error {
				return waitWithExplicitID(ctx, explicitWaitID, name, time.Second)
			},
		},
		{
			name: "invoke", id: explicitInvokeID, typ: OperationTypeChainedInvoke, subType: OperationSubTypeChainedInvoke,
			run: func(ctx Context, name string) error {
				_, err := invokeWithExplicitID[string](ctx, explicitInvokeID, name, "function-arn", "input")
				return err
			},
		},
		{
			name: "waitForCondition", id: explicitWFCID, typ: OperationTypeStep, subType: OperationSubTypeWaitForCondition,
			run: func(ctx Context, name string) error {
				_, err := waitForConditionWithExplicitID(ctx, explicitWFCID, name,
					func(_ StepContext, state int) (int, error) { return state, nil },
					ConditionConfig[int]{WaitStrategy: func(int, int) WaitDecision { return WaitDecision{Continue: false} }})
				return err
			},
		},
		{
			name: "child context", id: explicitChildID, typ: OperationTypeContext, subType: OperationSubTypeRunInChildContext,
			run: func(ctx Context, name string) error {
				_, err := runInChildContextWithExplicitID(ctx, explicitChildID, name, func(Context) (string, error) { return "x", nil })
				return err
			},
		},
		{
			name: "map", id: explicitMapID, typ: OperationTypeContext, subType: OperationSubTypeMap,
			run: func(ctx Context, name string) error {
				_, err := mapWithExplicitID(ctx, explicitMapID, name, []int{1},
					func(Context, int, int) (int, error) { return 1, nil }, WithMaxConcurrency(1))
				return err
			},
		},
		{
			name: "parallel", id: explicitParallelID, typ: OperationTypeContext, subType: OperationSubTypeParallel,
			run: func(ctx Context, name string) error {
				_, err := parallelWithExplicitID(ctx, explicitParallelID, name,
					[]Branch[int]{{Name: "b", Func: func(Context) (int, error) { return 1, nil }}}, WithMaxConcurrency(1))
				return err
			},
		},
		{
			name: "callback", id: explicitCallback, typ: OperationTypeContext, subType: OperationSubTypeCallback,
			run: func(ctx Context, name string) error {
				_, err := callbackWithExplicitID[string](ctx, explicitCallback, name, func(StepContext, string) error { return nil })
				return err
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name+"/name", func(t *testing.T) {
			ops := []wireOperation{{
				Id: hashID(tc.id), Status: "SUCCEEDED", Type: string(tc.typ), SubType: tc.subType, Name: "recorded",
			}}
			assertExplicitReplayMismatch(t, tc.run, ops)
		})
		t.Run(tc.name+"/type", func(t *testing.T) {
			otherType := OperationTypeWait
			if tc.typ == OperationTypeWait {
				otherType = OperationTypeStep
			}
			ops := []wireOperation{{
				Id: hashID(tc.id), Status: "SUCCEEDED", Type: string(otherType), SubType: tc.subType, Name: "expected",
			}}
			assertExplicitReplayMismatch(t, tc.run, ops)
		})
		t.Run(tc.name+"/subtype", func(t *testing.T) {
			ops := []wireOperation{{
				Id: hashID(tc.id), Status: "SUCCEEDED", Type: string(tc.typ), SubType: "OtherSubType", Name: "expected",
			}}
			assertExplicitReplayMismatch(t, tc.run, ops)
		})
	}
}

func assertExplicitReplayMismatch(t *testing.T, run func(Context, string) error, ops []wireOperation) {
	t.Helper()
	resp := invokeBatch(t, &fakeLambda{}, batchPayload(`null`, ops...), func(ctx Context, _ any) (string, error) {
		return "unreachable", run(ctx, "expected")
	})
	assertFailed(t, resp)
	if resp.Error == nil || resp.Error.ErrorType != "NonDeterministicExecutionError" {
		t.Errorf("error = %+v, want NonDeterministicExecutionError", resp.Error)
	}
}
