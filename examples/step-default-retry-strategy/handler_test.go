// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/aws/aws-durable-execution-sdk-go/durable/durabletest"
	"github.com/aws/aws-durable-execution-sdk-go/examples/internal/extest"
)

func TestHandler(t *testing.T) {
	runner := extest.New(t, handler, options...)
	result := runner.RunUntilComplete(t, nil)

	if result.Status != durabletest.Succeeded {
		t.Fatalf("expected Succeeded, got %s", result.Status)
	}
	output, err := durabletest.ResultAs[map[string]any](result)
	if err != nil {
		t.Fatalf("deserialize result: %v", err)
	}
	if output["defaultFailure"] != "failed-without-retry" ||
		output["defaultAttempts"] != float64(1) ||
		output["attempts"] != float64(2) {
		t.Errorf("result = %v, want defaultFailure failed-without-retry, defaultAttempts 1, and attempts 2", output)
	}

	if op := result.Operation("no-retry-by-default"); op == nil || op.Type != "STEP" || op.Status != "FAILED" {
		t.Errorf("no-retry-by-default = %+v, want STEP FAILED", op)
	}
	if op := result.Operation("retry-override"); op == nil || op.Type != "STEP" || op.Status != "SUCCEEDED" {
		t.Errorf("retry-override = %+v, want STEP SUCCEEDED", op)
	}

	extest.AssertSignature(t, result, extest.Ordered)
}
