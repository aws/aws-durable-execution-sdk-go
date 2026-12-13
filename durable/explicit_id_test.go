package durable

import (
	"fmt"
	"strings"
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
