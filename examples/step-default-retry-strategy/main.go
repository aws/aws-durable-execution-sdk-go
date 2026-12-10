// Command step-default-retry-strategy disables retries by default with
// [durable.WithDefaultRetryStrategy] and lets one step opt back into
// retrying with [durable.WithRetry].
package main

import (
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-durable-execution-sdk-go/durable"
)

// options are the handler options of the example. The test runs the
// handler with the same options.
var options = []durable.HandlerOption{
	durable.WithDefaultRetryStrategy(durable.NoRetry()),
}

type result struct {
	DefaultFailure  string `json:"defaultFailure"`
	DefaultAttempts int    `json:"defaultAttempts"`
	Attempts        int    `json:"attempts"`
}

func handler(ctx durable.Context, _ any) (result, error) {
	// Uses the execution default, NoRetry. The first failure is final.
	defaultFailure := "not-run"
	defaultAttempts := 0
	if _, err := durable.Step(ctx, "no-retry-by-default", func(sc durable.StepContext) (string, error) {
		return "", fmt.Errorf("failed attempt %d", sc.Attempt())
	}); err != nil {
		defaultFailure = "failed-without-retry"
		var stepErr *durable.StepError
		if errors.As(err, &stepErr) {
			defaultAttempts = stepErr.Attempts
		}
	}

	// The step sets its own strategy, which wins over the default.
	attempts, err := durable.Step(ctx, "retry-override", func(sc durable.StepContext) (int, error) {
		if sc.Attempt() == 1 {
			return 0, errors.New("try again")
		}
		return sc.Attempt(), nil
	}, durable.WithRetry(durable.MustNewRetryStrategy(durable.RetryConfig{
		MaxAttempts:  2,
		InitialDelay: time.Second,
		BackoffRate:  1,
		Jitter:       durable.JitterNone,
	})))
	if err != nil {
		return result{}, err
	}

	return result{DefaultFailure: defaultFailure, DefaultAttempts: defaultAttempts, Attempts: attempts}, nil
}

func main() { durable.Start(handler, options...) }
