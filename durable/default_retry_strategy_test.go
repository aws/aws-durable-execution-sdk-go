package durable

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

// defaultRetryStepActions returns the actions of the STEP updates the fake received,
// in order, skipping START.
func defaultRetryStepActions(t *testing.T, fake *fakeLambda) []OperationAction {
	t.Helper()
	var actions []OperationAction
	for _, u := range updateBatch(t, fake) {
		if u.Type == OperationTypeStep && u.Action != OperationActionStart {
			actions = append(actions, u.Action)
		}
	}
	return actions
}

func defaultRetryFailingStep(ctx Context, opts ...StepOption) (string, error) {
	return Step(ctx, "s", func(StepContext) (string, error) {
		return "", errors.New("boom")
	}, opts...)
}

// alwaysRetryStrategy retries every failure after one second.
func alwaysRetryStrategy() RetryStrategy {
	return func(RetryAttempt) RetryDecision { return RetryDecision{Retry: true, Delay: time.Second} }
}

// run runs handler with opts against a fresh fake and returns the fake.
func runDefaultRetry(t *testing.T, payload []byte, handler Handler[string, string], opts ...HandlerOption) (*fakeLambda, string) {
	t.Helper()
	fake := &fakeLambda{}
	resp := invokeStepWith(t, fake, payload, handler, opts...)
	return fake, resp
}

func invokeStepWith(t *testing.T, fake *fakeLambda, payload []byte, handler Handler[string, string], opts ...HandlerOption) string {
	t.Helper()
	h := Wrap(handler, append([]HandlerOption{withLambdaAPI(fake)}, opts...)...)
	got, err := h(t.Context(), payload)
	if err != nil {
		t.Fatalf("Invoke() error: %v", err)
	}
	return string(got)
}

func wantDefaultRetryActions(t *testing.T, fake *fakeLambda, want ...OperationAction) {
	t.Helper()
	if got := defaultRetryStepActions(t, fake); !slices.Equal(got, want) {
		t.Errorf("step actions = %v, want %v", got, want)
	}
}

func TestWithDefaultRetryStrategyOptionStored(t *testing.T) {
	opts := handlerOptions{}
	WithDefaultRetryStrategy(NoRetry()).applyHandler(&opts)
	if opts.defaultRetryStrategy == nil {
		t.Fatal("defaultRetryStrategy not set")
	}
	if d := opts.defaultRetryStrategy(RetryAttempt{Err: errors.New("x"), Attempt: 1}); d.Retry {
		t.Errorf("stored strategy = %+v, want NoRetry", d)
	}
}

func TestDefaultRetryStrategyReachesRootContext(t *testing.T) {
	fake, resp := runDefaultRetry(t, stepPayload(`""`), func(ctx Context, _ string) (string, error) {
		return defaultRetryFailingStep(ctx)
	}, WithDefaultRetryStrategy(NoRetry()))
	if !strings.Contains(resp, `"Status":"FAILED"`) {
		t.Errorf("response = %s, want FAILED", resp)
	}
	wantDefaultRetryActions(t, fake, OperationActionFail)
}

// Without the option the step keeps the ExponentialBackoff default.
func TestNoDefaultRetryStrategyKeepsExponentialBackoff(t *testing.T) {
	fake, resp := runDefaultRetry(t, stepPayload(`""`), func(ctx Context, _ string) (string, error) {
		return defaultRetryFailingStep(ctx)
	})
	if !strings.Contains(resp, `"Status":"PENDING"`) {
		t.Errorf("response = %s, want PENDING", resp)
	}
	wantDefaultRetryActions(t, fake, OperationActionRetry)
}

// A nil strategy selects the built-in default.
func TestNilDefaultRetryStrategyKeepsExponentialBackoff(t *testing.T) {
	fake, _ := runDefaultRetry(t, stepPayload(`""`), func(ctx Context, _ string) (string, error) {
		return defaultRetryFailingStep(ctx)
	}, WithDefaultRetryStrategy(nil))
	wantDefaultRetryActions(t, fake, OperationActionRetry)
}

func TestStepRetryWinsOverDefaultRetryStrategy(t *testing.T) {
	fake, resp := runDefaultRetry(t, stepPayload(`""`), func(ctx Context, _ string) (string, error) {
		return defaultRetryFailingStep(ctx, WithRetry(alwaysRetryStrategy()))
	}, WithDefaultRetryStrategy(NoRetry()))
	if !strings.Contains(resp, `"Status":"PENDING"`) {
		t.Errorf("response = %s, want PENDING", resp)
	}
	wantDefaultRetryActions(t, fake, OperationActionRetry)
}

// The step's own NoRetry wins over a retrying default.
func TestStepNoRetryWinsOverRetryingDefault(t *testing.T) {
	fake, _ := runDefaultRetry(t, stepPayload(`""`), func(ctx Context, _ string) (string, error) {
		return defaultRetryFailingStep(ctx, WithRetry(NoRetry()))
	}, WithDefaultRetryStrategy(alwaysRetryStrategy()))
	wantDefaultRetryActions(t, fake, OperationActionFail)
}

func TestDefaultRetryStrategyReachesChildContext(t *testing.T) {
	fake, _ := runDefaultRetry(t, stepPayload(`""`), func(ctx Context, _ string) (string, error) {
		return RunInChildContext(ctx, "child", func(c Context) (string, error) {
			return defaultRetryFailingStep(c)
		})
	}, WithDefaultRetryStrategy(NoRetry()))
	wantDefaultRetryActions(t, fake, OperationActionFail)
}

func TestDefaultRetryStrategyReachesNestedChildContext(t *testing.T) {
	fake, _ := runDefaultRetry(t, stepPayload(`""`), func(ctx Context, _ string) (string, error) {
		return RunInChildContext(ctx, "outer", func(c Context) (string, error) {
			return RunInChildContext(c, "inner", func(cc Context) (string, error) {
				return defaultRetryFailingStep(cc)
			})
		})
	}, WithDefaultRetryStrategy(NoRetry()))
	wantDefaultRetryActions(t, fake, OperationActionFail)
}

func TestDefaultRetryStrategyReachesStepAsync(t *testing.T) {
	fake, _ := runDefaultRetry(t, stepPayload(`""`), func(ctx Context, _ string) (string, error) {
		f := StepAsync(ctx, "s", func(StepContext) (string, error) {
			return "", errors.New("boom")
		})
		return f.Result(ctx)
	}, WithDefaultRetryStrategy(NoRetry()))
	wantDefaultRetryActions(t, fake, OperationActionFail)
}

func TestDefaultRetryStrategyReachesMapItems(t *testing.T) {
	fake, _ := runDefaultRetry(t, batchPayload(`""`), func(ctx Context, _ string) (string, error) {
		_, err := Map(ctx, "m", []int{1}, func(c Context, _ int, _ int) (string, error) {
			return defaultRetryFailingStep(c)
		}, WithMaxConcurrency(1))
		return "", batchOnly(err)
	}, WithDefaultRetryStrategy(NoRetry()))
	wantDefaultRetryActions(t, fake, OperationActionFail)
}

func TestDefaultRetryStrategyReachesParallelBranches(t *testing.T) {
	fake, _ := runDefaultRetry(t, batchPayload(`""`), func(ctx Context, _ string) (string, error) {
		_, err := Parallel(ctx, "p", []Branch[string]{{Func: func(c Context) (string, error) {
			return defaultRetryFailingStep(c)
		}}})
		return "", batchOnly(err)
	}, WithDefaultRetryStrategy(NoRetry()))
	wantDefaultRetryActions(t, fake, OperationActionFail)
}

func TestStepRetryWinsInMapItems(t *testing.T) {
	fake, _ := runDefaultRetry(t, batchPayload(`""`), func(ctx Context, _ string) (string, error) {
		_, err := Map(ctx, "m", []int{1}, func(c Context, _ int, _ int) (string, error) {
			return defaultRetryFailingStep(c, WithRetry(alwaysRetryStrategy()))
		}, WithMaxConcurrency(1))
		return "", batchOnly(err)
	}, WithDefaultRetryStrategy(NoRetry()))
	wantDefaultRetryActions(t, fake, OperationActionRetry)
}

func defaultRetrySubmitterFails(ctx Context, opts ...WaitForCallbackOption) (string, error) {
	return WaitForCallback[string](ctx, "cb", func(StepContext, string) error {
		return errors.New("submitter failure")
	}, opts...)
}

func TestDefaultRetryStrategyReachesCallbackSubmitter(t *testing.T) {
	fake := &fakeLambda{statePages: [][]Operation{{}}}
	resp := invokeStepWith(t, fake, callbackPayload(`""`), func(ctx Context, _ string) (string, error) {
		return defaultRetrySubmitterFails(ctx)
	}, WithDefaultRetryStrategy(NoRetry()))
	if !strings.Contains(resp, `"Status":"FAILED"`) {
		t.Errorf("response = %s, want FAILED", resp)
	}
	wantDefaultRetryActions(t, fake, OperationActionFail)
}

func TestSubmitterRetryWinsOverDefaultRetryStrategy(t *testing.T) {
	fake := &fakeLambda{statePages: [][]Operation{{}}}
	resp := invokeStepWith(t, fake, callbackPayload(`""`), func(ctx Context, _ string) (string, error) {
		return defaultRetrySubmitterFails(ctx, WithSubmitterRetry(alwaysRetryStrategy()))
	}, WithDefaultRetryStrategy(NoRetry()))
	if !strings.Contains(resp, `"Status":"PENDING"`) {
		t.Errorf("response = %s, want PENDING", resp)
	}
	wantDefaultRetryActions(t, fake, OperationActionRetry)
}

// Without the option the submitter keeps the ExponentialBackoff default.
func TestCallbackSubmitterKeepsExponentialBackoffWithoutDefault(t *testing.T) {
	fake := &fakeLambda{statePages: [][]Operation{{}}}
	invokeStepWith(t, fake, callbackPayload(`""`), func(ctx Context, _ string) (string, error) {
		return defaultRetrySubmitterFails(ctx)
	})
	wantDefaultRetryActions(t, fake, OperationActionRetry)
}

// A step interrupted under AtMostOnce consults the default strategy.
func TestDefaultRetryStrategyAppliesToInterruptedAtMostOnce(t *testing.T) {
	interrupted := func(ctx Context, opts ...StepOption) (string, error) {
		opts = append([]StepOption{WithSemantics(AtMostOnce)}, opts...)
		return Step(ctx, "s", func(StepContext) (string, error) {
			t.Error("interrupted AtMostOnce step re-executed")
			return "", nil
		}, opts...)
	}
	payload := stepPayload(`""`, checkpointedStep("1", "STARTED", nil))
	tests := []struct {
		name    string
		step    []StepOption
		handler []HandlerOption
		want    OperationAction
	}{
		{"default no retry fails", nil, []HandlerOption{WithDefaultRetryStrategy(NoRetry())}, OperationActionFail},
		{"default retrying retries", nil, []HandlerOption{WithDefaultRetryStrategy(alwaysRetryStrategy())}, OperationActionRetry},
		{"no default keeps exponential backoff", nil, nil, OperationActionRetry},
		{"step retry wins over default", []StepOption{WithRetry(alwaysRetryStrategy())}, []HandlerOption{WithDefaultRetryStrategy(NoRetry())}, OperationActionRetry},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, _ := runDefaultRetry(t, payload, func(ctx Context, _ string) (string, error) {
				return interrupted(ctx, tt.step...)
			}, tt.handler...)
			wantDefaultRetryActions(t, fake, tt.want)
		})
	}
}

// The default strategy sees the step's error and attempt number.
func TestDefaultRetryStrategyReceivesAttempt(t *testing.T) {
	var got []RetryAttempt
	strategy := func(a RetryAttempt) RetryDecision {
		got = append(got, a)
		return RetryDecision{}
	}
	runDefaultRetry(t, stepPayload(`""`), func(ctx Context, _ string) (string, error) {
		return defaultRetryFailingStep(ctx)
	}, WithDefaultRetryStrategy(strategy))
	if len(got) != 1 || got[0].Attempt != 1 || got[0].Err == nil || !strings.Contains(got[0].Err.Error(), "boom") {
		t.Errorf("strategy calls = %+v, want one call for attempt 1 with the step error", got)
	}
}
