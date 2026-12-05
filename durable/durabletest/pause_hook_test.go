// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package durabletest_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/aws/aws-durable-execution-sdk-go/durable"
	"github.com/aws/aws-durable-execution-sdk-go/durable/durabletest"
)

// TestLocalRunnerRunsOnPause checks that the local runner runs the OnPause
// hook once per pause, and not on the replay after the resume.
func TestLocalRunnerRunsOnPause(t *testing.T) {
	var infos []durable.StepPauseInfo
	handler := func(ctx durable.Context, _ string) (string, error) {
		return durable.Step(ctx, "flaky", func(sc durable.StepContext) (string, error) {
			if sc.Attempt() < 3 {
				return "", fmt.Errorf("attempt %d failed", sc.Attempt())
			}
			return "done", nil
		}, durable.WithRetry(durable.MustNewRetryStrategy(durable.RetryConfig{
			MaxAttempts: 5, InitialDelay: time.Second, Jitter: durable.JitterNone, PauseEvery: 2,
		})), durable.WithOnPause(func(_ context.Context, info durable.StepPauseInfo) error {
			infos = append(infos, info)
			return nil
		}))
	}
	runner := durabletest.NewLocalRunner(handler)

	result, err := runner.RunUntilComplete("in")
	if err != nil {
		t.Fatalf("RunUntilComplete() error = %v", err)
	}
	if result.Status != durabletest.Pending {
		t.Fatalf("status = %s, want PENDING", result.Status)
	}
	if len(infos) != 1 {
		t.Fatalf("hook calls = %d, want 1", len(infos))
	}
	info := infos[0]
	if info.ExecutionArn == "" || info.StepName != "flaky" || info.StepID == "" || info.Attempt != 2 {
		t.Errorf("info = %+v, want an ARN, flaky, an ID, attempt 2", info)
	}
	if info.Err == nil || info.Err.Error() != "attempt 2 failed" {
		t.Errorf("info.Err = %v, want attempt 2 failed", info.Err)
	}

	if err := runner.ResumeExecution(); err != nil {
		t.Fatalf("ResumeExecution() error = %v", err)
	}
	result, err = runner.RunUntilComplete("in")
	if err != nil {
		t.Fatalf("RunUntilComplete() error = %v", err)
	}
	if result.Status != durabletest.Succeeded {
		t.Fatalf("status = %s, want SUCCEEDED", result.Status)
	}
	if len(infos) != 1 {
		t.Errorf("hook calls after resume = %d, want 1", len(infos))
	}
}

// TestWaitForCallbackSubmitterOnPause checks that the WithSubmitterOnPause
// hook runs after the submitter step pauses the execution.
func TestWaitForCallbackSubmitterOnPause(t *testing.T) {
	var infos []durable.StepPauseInfo
	handler := func(ctx durable.Context, _ string) (string, error) {
		return durable.WaitForCallback[string](ctx, "approval", func(sc durable.StepContext, _ string) error {
			if sc.Attempt() == 1 {
				return errors.New("submit failed")
			}
			return nil
		}, durable.WithSubmitterRetry(func(durable.RetryAttempt) durable.RetryDecision {
			return durable.RetryDecision{Retry: true, Delay: time.Second, Pause: true}
		}), durable.WithSubmitterOnPause(func(_ context.Context, info durable.StepPauseInfo) error {
			infos = append(infos, info)
			return nil
		}))
	}
	runner := durabletest.NewLocalRunner(handler)
	result, err := runner.RunUntilComplete("in")
	if err != nil {
		t.Fatalf("RunUntilComplete() error = %v", err)
	}
	if result.Status != durabletest.Pending {
		t.Fatalf("status = %s, want PENDING", result.Status)
	}
	if len(infos) != 1 {
		t.Fatalf("hook calls = %d, want 1", len(infos))
	}
	if infos[0].Attempt != 1 || infos[0].Err == nil || infos[0].Err.Error() != "submit failed" {
		t.Errorf("info = %+v, want attempt 1 and the submitter error", infos[0])
	}
	// The submitter step has no name. Its ID is the one in the history.
	if infos[0].StepName != "" {
		t.Errorf("StepName = %q, want empty", infos[0].StepName)
	}
	var submitterID string
	for _, op := range result.Operations {
		if op.Type == "STEP" {
			submitterID = op.ID
		}
	}
	if submitterID == "" || infos[0].StepID != submitterID {
		t.Errorf("StepID = %q, want the submitter step ID %q", infos[0].StepID, submitterID)
	}
}
