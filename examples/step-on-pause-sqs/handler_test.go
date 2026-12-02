// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/aws/aws-durable-execution-sdk-go/durable/durabletest"
	"github.com/aws/aws-durable-execution-sdk-go/examples/internal/extest"
)

// fakeQueue records the messages sent to it.
type fakeQueue struct {
	mu   sync.Mutex
	sent []*sqs.SendMessageInput
}

func (q *fakeQueue) SendMessage(_ context.Context, in *sqs.SendMessageInput, _ ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.sent = append(q.sent, in)
	return &sqs.SendMessageOutput{}, nil
}

// TestHandler runs the step until the strategy pauses the execution after
// attempt 2. It checks that the hook sent the execution ARN to the queue,
// resumes the execution as a queue consumer would, and checks that
// attempt 3 succeeds.
//
// The test is local only. The example function role has no
// lambda:PauseDurableExecution permission, and the cloud runner cannot
// resume an execution.
func TestHandler(t *testing.T) {
	queue := &fakeQueue{}
	runner := durabletest.NewLocalRunner(newHandler(queue, "https://sqs.example/paused"))

	paused, err := runner.RunUntilComplete(nil)
	if err != nil {
		t.Fatal(err)
	}
	if paused.Status != durabletest.Pending {
		t.Fatalf("after pause: status = %s, want PENDING", paused.Status)
	}
	if isPaused, _ := runner.Paused(); !isPaused {
		t.Fatal("after pause: Paused() = false, want true")
	}
	if len(queue.sent) != 1 {
		t.Fatalf("messages sent = %d, want 1", len(queue.sent))
	}
	if got := aws.ToString(queue.sent[0].QueueUrl); got != "https://sqs.example/paused" {
		t.Errorf("queue URL = %q", got)
	}
	var msg pausedMessage
	if err := json.Unmarshal([]byte(aws.ToString(queue.sent[0].MessageBody)), &msg); err != nil {
		t.Fatalf("message body: %v", err)
	}
	want := pausedMessage{
		ExecutionArn: msg.ExecutionArn,
		StepName:     "charge-card",
		Attempt:      2,
		Error:        "payment service unavailable on attempt 2",
	}
	if msg.ExecutionArn == "" || msg != want {
		t.Errorf("message = %+v, want %+v with an execution ARN", msg, want)
	}

	if err := runner.ResumeExecution(); err != nil {
		t.Fatalf("resume: %v", err)
	}
	done, err := runner.RunUntilComplete(nil)
	if err != nil {
		t.Fatal(err)
	}
	if done.Status != durabletest.Succeeded {
		t.Fatalf("after resume: status = %s, want SUCCEEDED", done.Status)
	}
	got, err := durabletest.ResultAs[string](done)
	if err != nil {
		t.Fatalf("deserialize: %v", err)
	}
	if want := "charged on attempt 3"; got != want {
		t.Fatalf("result = %q, want %q", got, want)
	}
	if len(queue.sent) != 1 {
		t.Errorf("messages sent after resume = %d, want 1", len(queue.sent))
	}

	extest.AssertSignature(t, done, extest.Ordered)
}
