// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package durable

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

// pauseHookRecorder is an OnPause hook that records its calls in the
// events of a retryFake, so a test sees the hook's place among the
// checkpoint and pause calls.
type pauseHookRecorder struct {
	fake  *retryFake
	mu    sync.Mutex
	calls []StepPauseInfo
}

func (r *pauseHookRecorder) hook(_ context.Context, info StepPauseInfo) error {
	r.mu.Lock()
	r.calls = append(r.calls, info)
	r.mu.Unlock()
	r.fake.mu.Lock()
	r.fake.events = append(r.fake.events, "hook")
	r.fake.mu.Unlock()
	return nil
}

func (r *pauseHookRecorder) recorded() []StepPauseInfo {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]StepPauseInfo(nil), r.calls...)
}

// failingStepWith is failingStep with extra step options.
func failingStepWith(strategy RetryStrategy, opts ...StepOption) Handler[string, string] {
	return func(ctx Context, _ string) (string, error) {
		return Step(ctx, "s", func(sc StepContext) (string, error) {
			if sc.Attempt() == 1 {
				return "", errors.New("transient")
			}
			return "ok", nil
		}, append([]StepOption{WithRetry(strategy)}, opts...)...)
	}
}

func TestStepOnPauseRunsAfterPause(t *testing.T) {
	fake := &pausingFake{retryFake: &retryFake{readyAfterRetry: true}}
	rec := &pauseHookRecorder{fake: fake.retryFake}
	resp, _ := runPauseHandler(t, fake, stepPayload(`""`), failingStepWith(pauseOnFirst, WithOnPause(rec.hook)))
	if want := `{"Status":"PENDING"}`; resp != want {
		t.Errorf("response = %s, want %s", resp, want)
	}
	events, _ := fake.recorded()
	if got, want := strings.Join(events, ","), "checkpoint:START,checkpoint:RETRY,pause,hook"; got != want {
		t.Errorf("events = %s, want %s", got, want)
	}
	calls := rec.recorded()
	if len(calls) != 1 {
		t.Fatalf("hook calls = %d, want 1", len(calls))
	}
	info := calls[0]
	if info.ExecutionArn != "arn:test" || info.StepName != "s" || info.StepID != hashID("1") || info.Attempt != 1 {
		t.Errorf("info = %+v, want arn:test, s, %s, attempt 1", info, hashID("1"))
	}
	if info.Err == nil || info.Err.Error() != "transient" {
		t.Errorf("info.Err = %v, want transient", info.Err)
	}
}

func TestStepOnPauseUnnamedStep(t *testing.T) {
	fake := &pausingFake{retryFake: &retryFake{}}
	rec := &pauseHookRecorder{fake: fake.retryFake}
	runPauseHandler(t, fake, stepPayload(`""`), func(ctx Context, _ string) (string, error) {
		return Step(ctx, "", func(StepContext) (string, error) {
			return "", errors.New("transient")
		}, WithRetry(pauseOnFirst), WithOnPause(rec.hook))
	})
	calls := rec.recorded()
	if len(calls) != 1 || calls[0].StepName != "" || calls[0].StepID != hashID("1") {
		t.Errorf("hook calls = %+v, want one with no name and ID %s", calls, hashID("1"))
	}
}

func TestStepOnPauseNotRunWithoutPause(t *testing.T) {
	tests := []struct {
		name     string
		client   func() (ExecutionClient, *retryFake)
		strategy RetryStrategy
		wantResp string
	}{
		{
			name: "pause call fails",
			client: func() (ExecutionClient, *retryFake) {
				f := &pausingFake{retryFake: &retryFake{readyAfterRetry: true}, pauseErr: errors.New("boom")}
				return f, f.retryFake
			},
			strategy: pauseOnFirst,
			wantResp: `"Status":"SUCCEEDED"`,
		},
		{
			name: "client without ExecutionPauser",
			client: func() (ExecutionClient, *retryFake) {
				f := &retryFake{readyAfterRetry: true}
				return f, f
			},
			strategy: pauseOnFirst,
			wantResp: `"Status":"SUCCEEDED"`,
		},
		{
			name: "decision does not retry",
			client: func() (ExecutionClient, *retryFake) {
				f := &pausingFake{retryFake: &retryFake{}}
				return f, f.retryFake
			},
			strategy: func(RetryAttempt) RetryDecision { return RetryDecision{Retry: false, Pause: true} },
			wantResp: `"Status":"FAILED"`,
		},
		{
			name: "decision does not pause",
			client: func() (ExecutionClient, *retryFake) {
				f := &pausingFake{retryFake: &retryFake{readyAfterRetry: true}}
				return f, f.retryFake
			},
			strategy: func(RetryAttempt) RetryDecision { return RetryDecision{Retry: true, Delay: time.Second} },
			wantResp: `"Status":"SUCCEEDED"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, base := tt.client()
			rec := &pauseHookRecorder{fake: base}
			resp, _ := runPauseHandler(t, client, stepPayload(`""`), failingStepWith(tt.strategy, WithOnPause(rec.hook)))
			if !strings.Contains(resp, tt.wantResp) {
				t.Errorf("response = %s, want %s", resp, tt.wantResp)
			}
			if n := len(rec.recorded()); n != 0 {
				t.Errorf("hook calls = %d, want 0", n)
			}
		})
	}
}

func TestStepOnPauseErrorLogsWarningAndStaysPaused(t *testing.T) {
	for name, hook := range map[string]func(context.Context, StepPauseInfo) error{
		"error": func(context.Context, StepPauseInfo) error { return errors.New("queue down") },
		"panic": func(context.Context, StepPauseInfo) error { panic("queue down") },
	} {
		t.Run(name, func(t *testing.T) {
			fake := &pausingFake{retryFake: &retryFake{readyAfterRetry: true}}
			resp, logs := runPauseHandler(t, fake, stepPayload(`""`), failingStepWith(pauseOnFirst, WithOnPause(hook)))
			if want := `{"Status":"PENDING"}`; resp != want {
				t.Errorf("response = %s, want %s", resp, want)
			}
			if !strings.Contains(logs, "level=WARN") ||
				!strings.Contains(logs, `The OnPause hook of step \"s\" failed after the pause that followed attempt 1. The execution stays paused.`) ||
				!strings.Contains(logs, "queue down") {
				t.Errorf("logs = %s, want a WARN record for the hook error", logs)
			}
			_, updates := fake.recorded()
			if got := actions(updates); len(got) != 2 {
				t.Errorf("actions = %v, want START and RETRY only", got)
			}
		})
	}
}

func TestStepOnPauseNotRunOnReplay(t *testing.T) {
	// The step paused after attempt 1 in an earlier invocation.
	t.Run("still paused", func(t *testing.T) {
		// The RETRY is not due yet: the step body does not run, and the
		// invocation ends PENDING without a new pause.
		fake := &pausingFake{retryFake: &retryFake{}}
		rec := &pauseHookRecorder{fake: fake.retryFake}
		resp, _ := runPauseHandler(t, fake, stepPayload(`""`, checkpointedStep("1", "PENDING", &wireStepDetails{
			Attempt: 1, NextAttemptTimestamp: &flexTimestamp{Time: time.Now().Add(time.Hour), Valid: true},
		})), func(ctx Context, _ string) (string, error) {
			return Step(ctx, "s", func(StepContext) (string, error) {
				t.Error("step body ran while its retry was not due")
				return "", errors.New("transient")
			}, WithRetry(pauseOnFirst), WithOnPause(rec.hook))
		})
		if want := `{"Status":"PENDING"}`; resp != want {
			t.Errorf("response = %s, want %s", resp, want)
		}
		if n := len(rec.recorded()); n != 0 {
			t.Errorf("hook calls = %d, want 0", n)
		}
		if n := len(fake.pauseCalls()); n != 0 {
			t.Errorf("pause calls = %d, want 0", n)
		}
	})
	t.Run("resumed", func(t *testing.T) {
		// After the resume, the service reports the step READY, and
		// attempt 2 succeeds.
		fake := &pausingFake{retryFake: &retryFake{}}
		rec := &pauseHookRecorder{fake: fake.retryFake}
		resp, _ := runPauseHandler(t, fake, stepPayload(`""`, checkpointedStep("1", "READY", &wireStepDetails{Attempt: 1})),
			failingStepWith(pauseOnFirst, WithOnPause(rec.hook)))
		if !strings.Contains(resp, `"Status":"SUCCEEDED"`) {
			t.Errorf("response = %s, want SUCCEEDED", resp)
		}
		if n := len(rec.recorded()); n != 0 {
			t.Errorf("hook calls = %d, want 0", n)
		}
	})
}

// An attempt that an earlier invocation interrupted under AtMostOnce does
// not pause, so its hook does not run.
func TestStepOnPauseNotRunForInterruptedAttempt(t *testing.T) {
	fake := &pausingFake{retryFake: &retryFake{}}
	rec := &pauseHookRecorder{fake: fake.retryFake}
	runPauseHandler(t, fake, stepPayload(`""`, checkpointedStep("1", "STARTED", nil)),
		func(ctx Context, _ string) (string, error) {
			return Step(ctx, "s", func(StepContext) (string, error) {
				return "", nil
			}, WithSemantics(AtMostOnce), WithRetry(pauseOnFirst), WithOnPause(rec.hook))
		})
	if n := len(rec.recorded()); n != 0 {
		t.Errorf("hook calls = %d, want 0", n)
	}
}

type pauseHookCtxKey struct{}

// The handler returns while the OnPause hook of a StepAsync it never
// awaits is still running. The invocation responds only after the hook
// returns, and the hook's context stays live until then, also when a
// plugin supplies the context of the handler or of the child context that
// starts the step.
func TestInvocationWaitsForOnPauseOfUnawaitedStep(t *testing.T) {
	wrap := Plugin{
		WrapInvocation: func(ctx context.Context, _ InvocationHookInfo, fn func(context.Context) (any, error)) (any, error) {
			return fn(context.WithValue(ctx, pauseHookCtxKey{}, "v"))
		},
	}
	wrapChild := Plugin{
		WrapChildContextFn: func(ctx context.Context, _ OperationHookInfo, fn func(context.Context) (any, error)) (any, error) {
			return fn(context.WithValue(ctx, pauseHookCtxKey{}, "v"))
		},
	}
	tests := map[string]struct {
		opts  []HandlerOption
		child bool
	}{
		"no plugin":                 {},
		"WrapInvocation plugin":     {opts: []HandlerOption{withTestPlugins(wrap)}},
		"WrapChildContextFn plugin": {opts: []HandlerOption{withTestPlugins(wrapChild)}, child: true},
	}
	for name, tt := range tests {
		opts := tt.opts
		t.Run(name, func(t *testing.T) {
			fake := &pausingFake{retryFake: &retryFake{}}
			var mu sync.Mutex
			done := false
			var ctxErr error
			var value any
			started := make(chan struct{})
			start := func(ctx Context) {
				StepAsync(ctx, "s", func(StepContext) (string, error) {
					return "", errors.New("transient")
				}, WithRetry(pauseOnFirst), WithOnPause(func(hctx context.Context, _ StepPauseInfo) error {
					close(started)
					time.Sleep(100 * time.Millisecond)
					mu.Lock()
					done, ctxErr, value = true, hctx.Err(), hctx.Value(pauseHookCtxKey{})
					mu.Unlock()
					return nil
				}))
				<-started
			}
			handler := func(ctx Context, _ string) (string, error) {
				if tt.child {
					// The child body returns while the hook runs, so the
					// child's context ends before the invocation does.
					_, err := RunInChildContext(ctx, "child", func(c Context) (string, error) {
						start(c)
						return "child", nil
					})
					return "early", err
				}
				start(ctx)
				return "early", nil
			}
			h := Wrap(handler, append([]HandlerOption{WithExecutionClient(fake)}, opts...)...)
			got, err := h(context.Background(), stepPayload(`""`))
			if err != nil {
				t.Fatalf("Invoke() error: %v", err)
			}
			mu.Lock()
			defer mu.Unlock()
			if !done {
				t.Error("the invocation responded before the OnPause hook returned")
			}
			if ctxErr != nil {
				t.Errorf("hook ctx.Err() = %v, want nil", ctxErr)
			}
			if opts != nil && value != "v" {
				t.Errorf("hook ctx value = %v, want the value the plugin added", value)
			}
			if want := `{"Status":"PENDING"}`; string(got) != want {
				t.Errorf("response = %s, want %s", got, want)
			}
		})
	}
}

// The OnPause hook of a StepAsync the handler never awaits finishes before
// WrapInvocation returns, as the hook of an awaited Step does.
func TestOnPauseOfUnawaitedStepFinishesInsideWrapInvocation(t *testing.T) {
	fake := &pausingFake{retryFake: &retryFake{}}
	var mu sync.Mutex
	var order []string
	record := func(e string) {
		mu.Lock()
		order = append(order, e)
		mu.Unlock()
	}
	wrap := Plugin{
		WrapInvocation: func(ctx context.Context, _ InvocationHookInfo, fn func(context.Context) (any, error)) (any, error) {
			out, err := fn(ctx)
			record("wrap-returned")
			return out, err
		},
	}
	started := make(chan struct{})
	h := Wrap(func(ctx Context, _ string) (string, error) {
		StepAsync(ctx, "s", func(StepContext) (string, error) {
			return "", errors.New("transient")
		}, WithRetry(pauseOnFirst), WithOnPause(func(context.Context, StepPauseInfo) error {
			close(started)
			time.Sleep(100 * time.Millisecond)
			record("hook-done")
			return nil
		}))
		<-started
		return "early", nil
	}, WithExecutionClient(fake), withTestPlugins(wrap))
	if _, err := h(context.Background(), stepPayload(`""`)); err != nil {
		t.Fatalf("Invoke() error: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if got, want := strings.Join(order, ","), "hook-done,wrap-returned"; got != want {
		t.Errorf("order = %s, want %s", got, want)
	}
}

// slowPausingFake is a pausingFake whose pause call closes calling and
// then takes a while.
type slowPausingFake struct {
	*pausingFake
	calling chan struct{}
}

func (f *slowPausingFake) PauseExecution(ctx context.Context, in PauseExecutionInput) (PauseExecutionOutput, error) {
	close(f.calling)
	time.Sleep(50 * time.Millisecond)
	return f.pausingFake.PauseExecution(ctx, in)
}

// The handler returns a result while an unawaited step with an OnPause
// hook is still in its pause call. The pause succeeds, so the invocation
// ends PENDING, not with the handler's result.
func TestOnPauseInFlightPauseEndsPending(t *testing.T) {
	fake := &slowPausingFake{pausingFake: &pausingFake{retryFake: &retryFake{}}, calling: make(chan struct{})}
	rec := &pauseHookRecorder{fake: fake.retryFake}
	resp, _ := runPauseHandler(t, fake, stepPayload(`""`), func(ctx Context, _ string) (string, error) {
		StepAsync(ctx, "s", func(StepContext) (string, error) {
			return "", errors.New("transient")
		}, WithRetry(pauseOnFirst), WithOnPause(rec.hook))
		<-fake.calling
		return "early", nil
	})
	if want := `{"Status":"PENDING"}`; resp != want {
		t.Errorf("response = %s, want %s", resp, want)
	}
	if n := len(rec.recorded()); n != 1 {
		t.Errorf("hook calls = %d, want 1", n)
	}
}
