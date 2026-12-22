//go:build !durablenocheck

package durable

import (
	"errors"
	"strings"
	"testing"
)

func TestDagOuterContextOperationFailsWithErrWrongContext(t *testing.T) {
	run := func(fake *fakeLambda, payload []byte, onReplay bool) (error, error) {
		t.Helper()
		var contextErr error
		var dagErr error
		handler := func(ctx Context, _ any) (string, error) {
			_, err := dag(ctx, "d", func(d *DagBuilder) error {
				if onReplay {
					t.Fatal("register ran while replaying a failed DAG")
				}
				_, contextErr = Step(ctx, "outer", func(StepContext) (string, error) {
					return "unexpected", nil
				})
				return contextErr
			})
			dagErr = err
			return "", err
		}
		resp := invokeBatch(t, fake, payload, handler)
		assertFailed(t, resp)
		return contextErr, dagErr
	}

	live := &fakeLambda{}
	contextErr, liveErr := run(live, batchPayload(`null`), false)
	if !errors.Is(contextErr, ErrWrongContext) {
		t.Fatalf("operation error = %v, want ErrWrongContext", contextErr)
	}
	var liveChild *ChildContextError
	if !errors.As(liveErr, &liveChild) {
		t.Fatalf("live error = %T (%v), want *ChildContextError", liveErr, liveErr)
	}
	if !strings.Contains(liveErr.Error(), ErrWrongContext.Error()) {
		t.Fatalf("live error = %q, want the context usage message", liveErr)
	}
	assertNoTaskOperationEvents(t, live)

	replay := &fakeLambda{}
	_, replayErr := run(replay, batchPayload(`null`, mergeExplicitReplayOps(nil, updateBatch(t, live))...), true)
	var replayChild *ChildContextError
	if !errors.As(replayErr, &replayChild) {
		t.Fatalf("replay error = %T (%v), want *ChildContextError", replayErr, replayErr)
	}
	if replayErr.Error() != liveErr.Error() {
		t.Fatalf("replay error = %q, live error = %q", replayErr, liveErr)
	}
}
