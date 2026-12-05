// Command step-on-pause-sqs demonstrates the OnPause hook of a step. The
// step fails its first two attempts. The retry strategy sets PauseEvery to
// 2, so the SDK pauses the execution after attempt 2. The OnPause hook
// then sends the execution ARN to an Amazon SQS queue of paused
// executions, read from the PAUSED_QUEUE_URL environment variable.
//
// A consumer of the queue resumes each execution once the cause of the
// failure is fixed. It calls the Lambda ResumeDurableExecution API with
// the ARN from the message:
//
//	_, err := lambdaClient.ResumeDurableExecution(ctx, &lambda.ResumeDurableExecutionInput{
//		DurableExecutionArn: aws.String(msg.ExecutionArn),
//	})
//
// Attempt 3 then succeeds.
//
// The OnPause hook and pausing are experimental. The execution role needs
// lambda:PauseDurableExecution on its own durable executions and
// sqs:SendMessage on the queue. The hook runs at most once per pause, so
// a consumer that must see every pause also reads the EventBridge
// "Durable Execution Status Change" event with status PAUSED. The example
// runs only on the local runner.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/aws/aws-durable-execution-sdk-go/durable"
)

// messageSender is the part of the SQS client the hook uses. The test
// passes a fake.
type messageSender interface {
	SendMessage(ctx context.Context, in *sqs.SendMessageInput, optFns ...func(*sqs.Options)) (*sqs.SendMessageOutput, error)
}

// pausedMessage is the body of the message the hook sends.
type pausedMessage struct {
	ExecutionArn string `json:"executionArn"`
	StepName     string `json:"stepName"`
	Attempt      int    `json:"attempt"`
	Error        string `json:"error"`
}

// newHandler returns the handler. Its step sends a message to queueURL
// through sender when it pauses the execution.
func newHandler(sender messageSender, queueURL string) durable.Handler[any, string] {
	return func(ctx durable.Context, _ any) (string, error) {
		return durable.Step(ctx, "charge-card",
			func(sc durable.StepContext) (string, error) {
				if sc.Attempt() < 3 {
					return "", fmt.Errorf("payment service unavailable on attempt %d", sc.Attempt())
				}
				return fmt.Sprintf("charged on attempt %d", sc.Attempt()), nil
			},
			durable.WithRetry(durable.MustNewRetryStrategy(durable.RetryConfig{
				MaxAttempts:  5,
				InitialDelay: time.Second,
				BackoffRate:  1,
				Jitter:       durable.JitterNone,
				PauseEvery:   2,
			})),
			durable.WithOnPause(func(ctx context.Context, info durable.StepPauseInfo) error {
				body, err := json.Marshal(pausedMessage{
					ExecutionArn: info.ExecutionArn,
					StepName:     info.StepName,
					Attempt:      info.Attempt,
					Error:        info.Err.Error(),
				})
				if err != nil {
					return err
				}
				_, err = sender.SendMessage(ctx, &sqs.SendMessageInput{
					QueueUrl:    aws.String(queueURL),
					MessageBody: aws.String(string(body)),
				})
				return err
			}),
		)
	}
}

func main() {
	cfg, err := config.LoadDefaultConfig(context.Background())
	if err != nil {
		log.Fatal(err)
	}
	durable.Start(newHandler(sqs.NewFromConfig(cfg), os.Getenv("PAUSED_QUEUE_URL")))
}
