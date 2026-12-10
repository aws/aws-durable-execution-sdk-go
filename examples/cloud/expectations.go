// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// Package cloud contains the cloud smoke test for the deployed examples.
// The test itself lives in cloud_test.go behind the `cloud` build tag.
// This file declares what each example is expected to produce; it has no
// build tag so that expectations_test.go can check the table against the
// example list in every ordinary test run.
package cloud

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// expectation declares how the smoke test verifies one example once its
// execution has reached a terminal state. Every example in build.sh that is
// neither a companion nor local only has exactly one entry in expectations; the unit test in
// expectations_test.go fails when an example is missing or an entry is
// malformed, so a new example cannot pass by default.
type expectation struct {
	// failed is true when the execution is documented to end FAILED. The
	// error type is then asserted with errorType.
	failed bool

	// result is the expected handler result as JSON. Both sides are
	// decoded before comparison, so key order and whitespace do not
	// matter. A succeeding example sets exactly one of result and check.
	result string

	// errorType is the expected error type name of a failing example.
	errorType string

	// check verifies a result that is legitimately nondeterministic:
	// timestamps, measured durations, or counts that depend on
	// scheduling. It receives the raw result JSON. nondeterministic states
	// which part of the result varies and why; an entry with a check but
	// no reason is rejected by validate.
	check            func(t testing.TB, result string)
	nondeterministic string

	// logLines, when set, is how many records the deployed function
	// writes with each message over the whole execution, counting only
	// records without the replay attribute. The cloud test reads the
	// execution's records from the function's log group.
	logLines map[string]int
}

// outcome is what the smoke test observed for one example.
type outcome struct {
	failed    bool
	result    string
	errorType string
}

// validate reports the first way the entry is malformed, or nil.
func (e expectation) validate() error {
	if e.failed {
		if e.errorType == "" {
			return fmt.Errorf("failing example must declare errorType")
		}
		if e.result != "" || e.check != nil {
			return fmt.Errorf("failing example must not declare a result or check")
		}
		return nil
	}
	if e.errorType != "" {
		return fmt.Errorf("succeeding example must not declare errorType")
	}
	if (e.result == "") == (e.check == nil) {
		return fmt.Errorf("succeeding example must declare exactly one of result and check")
	}
	if e.check != nil && e.nondeterministic == "" {
		return fmt.Errorf("check requires a nondeterministic reason")
	}
	if e.result != "" && !json.Valid([]byte(e.result)) {
		return fmt.Errorf("result is not valid JSON")
	}
	return nil
}

// assert compares the observed outcome with the expectation.
func (e expectation) assert(t testing.TB, got outcome) {
	t.Helper()
	if got.failed != e.failed {
		want, have := "SUCCEEDED", "FAILED"
		if e.failed {
			want, have = have, want
		}
		t.Fatalf("expected terminal status %s, got %s (error type %q, result %s)", want, have, got.errorType, got.result)
	}
	if e.failed {
		if got.errorType != e.errorType {
			t.Fatalf("expected error type %q, got %q", e.errorType, got.errorType)
		}
		return
	}
	if e.check != nil {
		e.check(t, got.result)
		return
	}
	assertJSONEqual(t, e.result, got.result)
}

// assertJSONEqual fails the test unless want and got decode to the same
// value.
func assertJSONEqual(t testing.TB, want, got string) {
	t.Helper()
	var wantV, gotV any
	if err := json.Unmarshal([]byte(want), &wantV); err != nil {
		t.Fatalf("expected result is not valid JSON: %v", err)
	}
	if err := json.Unmarshal([]byte(got), &gotV); err != nil {
		t.Fatalf("result is not valid JSON: %v\n%s", err, got)
	}
	if !reflect.DeepEqual(wantV, gotV) {
		t.Fatalf("result mismatch\nwant: %s\ngot:  %s", want, got)
	}
}

// resultObject decodes a JSON object result. It fails the test when the
// result is not an object.
func resultObject(t testing.TB, result string) map[string]any {
	t.Helper()
	var obj map[string]any
	if err := json.Unmarshal([]byte(result), &obj); err != nil {
		t.Fatalf("result is not a JSON object: %v\n%s", err, result)
	}
	return obj
}

// assertFields fails the test unless every key in want is present in obj
// with an equal value. Values are compared as decoded JSON, so numbers in
// want must be float64.
func assertFields(t testing.TB, obj map[string]any, want map[string]any) {
	t.Helper()
	for k, w := range want {
		g, ok := obj[k]
		if !ok {
			t.Fatalf("result lacks field %q: %v", k, obj)
		}
		if !reflect.DeepEqual(w, g) {
			t.Fatalf("field %q: want %v, got %v", k, w, g)
		}
	}
}

// assertResultsAmong checks that obj["results"] holds n distinct strings
// taken from allowed, in the order they appear in allowed, and returns
// them. It is used for a batch that completes early, where which items
// complete first depends on timing.
func assertResultsAmong(t testing.TB, obj map[string]any, n int, allowed ...string) []string {
	t.Helper()
	raw, ok := obj["results"].([]any)
	if !ok || len(raw) != n {
		t.Fatalf("results = %v, want %d of %v", obj["results"], n, allowed)
	}
	results := make([]string, 0, n)
	last := -1
	for _, r := range raw {
		s, _ := r.(string)
		i := slices.Index(allowed, s)
		if i <= last {
			t.Fatalf("results = %v, want %d distinct entries of %v in that order", raw, n, allowed)
		}
		last = i
		results = append(results, s)
	}
	return results
}

// assertPositiveDuration checks that obj[key] is a positive number. It is
// used for measured elapsed times, which vary from run to run.
func assertPositiveDuration(t testing.TB, obj map[string]any, key string) {
	t.Helper()
	v, ok := obj[key].(float64)
	if !ok || v <= 0 {
		t.Fatalf("expected positive %s, got %v", key, obj[key])
	}
}

// companions are deployed functions that only serve as invoke targets or
// callback submitters for other examples; they are never invoked directly
// and have no expectation.
var companions = map[string]bool{
	"retry-invoke-target":  true,
	"invoke-simple-target": true,
	"invoke-tenant-target": true,
	"callback-sender":      true,
}

// localOnly are deployed examples whose behaviour exists only in a local
// test: the test drives the execution with local runner controls that the
// service has no counterpart for. The smoke test never invokes them, and
// they have no expectation.
var localOnly = map[string]bool{
	"pause-resume": true,
}

// loadExamples parses the EXAMPLES list out of build.sh so the smoke test
// and the expectation table stay in sync with what gets built and
// deployed.
func loadExamples(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	var examples []string
	inList := false
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if !inList {
			if strings.HasPrefix(line, `EXAMPLES="`) {
				inList = true
			}
			continue
		}
		if strings.HasPrefix(line, `"`) {
			break
		}
		if name := strings.TrimSpace(line); name != "" {
			examples = append(examples, name)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if len(examples) == 0 {
		return nil, fmt.Errorf("no examples found in %s", path)
	}
	return examples, nil
}

// expectations is the single table of expected outcomes, keyed by example
// name. It is the source of truth for the "Expected Terminal State" column
// in examples/README.md.
var expectations = map[string]expectation{
	"attempt-fallback": {result: `{"supplier":"supplier-c","attempt":3,"status":"backordered"}`},
	"block-example":    {result: `{"nestedStep":"nested step result","nestedBlock":"nested block result"}`},
	"chained-invoke":   {result: `{"orderId":"ORD-12345","stages":[{"orderId":"ORD-12345","stage":"validate","status":"completed"},{"orderId":"ORD-12345","stage":"process","status":"completed"},{"orderId":"ORD-12345","stage":"confirm","status":"completed"}],"complete":true}`},

	"child-context-basic":                 {result: `"child step completed"`},
	"child-context-checkpoint-size-limit": {result: `{"success":true,"totalIterations":5}`},
	"child-context-error-data-propagation": {
		result: `{"found":true,"errorData":"{\"reason\":\"operator-cancelled\"}","errorType":"ChildContextError"}`,
	},
	"child-context-error-mapper": {result: `{"status":"declined","declineCode":"insufficient_funds"}`},
	"child-context-error-propagation": {
		result: `{"found":true,"errMsg":"durable: child context \"outer-child\" failed: ChildContextError: durable: child context \"inner-child\" failed: StepError: durable: step \"throw-error\" failed after 1 attempts: Error: intentional nested failure","depth":2,"isOpErr":true,"isChild":true}`,
	},
	"child-context-failing-step":         {result: `{"success":true}`},
	"child-context-large-data":           {result: `{"success":true,"summary":{"totalDataSize":281600,"stepsExecuted":5,"childContextUsed":true},"dataIntegrityHash":281600}`},
	"child-context-nested-blocks":        {result: `{"grandchildValue":"deep-value","childValue":"child-wraps(deep-value)","parentValue":"parent-wraps(child-wraps(deep-value))"}`},
	"child-context-serdes":               {result: `"HELLO"`},
	"child-context-serdes-large-payload": {result: `{"payloadLength":307200,"payloadHash":"c10a028e3fa345bba74b4603acfef02aacd68568aa8396fa95287df1a27c5bdc"}`},
	"child-context-serdes-virtual":       {result: `"HELLO FROM VIRTUAL"`},
	"child-context-subtype":              {result: `{"order":"order confirmed","audit":"audit recorded"}`},
	"child-context-summary":              {result: `{"rowCount":4000,"firstId":0,"lastId":3999}`},
	"child-context-virtual":              {result: `"virtual child step completed"`},
	"child-ops-invalid-depth":            {failed: true, errorType: "ChildContextError"},
	"child-ops-preservation":             {result: `{"branchFailed":true}`},

	"comprehensive-operations":      {result: `{"stepResult":"Step 1 completed successfully","waitCompleted":true,"mapResults":[2,4,6,8,10],"parallelResults":["apple","banana","orange"],"totalOperations":4}`},
	"concurrent-callback-submitter": {result: `{"results":["callback-1-done","callback-2-done"],"allCompleted":true}`},
	"concurrent-callback-wait": {
		nondeterministic: "elapsedMs is the measured wall-clock time between two concurrent waits",
		check: func(t testing.TB, result string) {
			assertPositiveDuration(t, resultObject(t, result), "elapsedMs")
		},
	},
	"concurrent-operations": {result: `["task 1 result","task 2 result"]`},
	"concurrent-wait":       {result: `"Completed waits"`},

	"context-validation-child":          {failed: true, errorType: "ChildContextError"},
	"context-validation-step":           {failed: true, errorType: "ChildContextError"},
	"context-validation-wait-condition": {failed: true, errorType: "ChildContextError"},

	"create-callback-concurrent":     {result: `{"results":["result-1","result-2","result-3"],"allCompleted":true}`},
	"create-callback-error-instance": {result: `{"timeoutError":{"isCallbackError":true,"isTimedOut":true,"errorMessage":"durable: callback \"timeout-test\" timed out: Callback.Timeout: Callback timed out"},"failureError":{"isCallbackError":true,"errorMessage":"durable: callback \"failure-test\" failed externally: CallbackError: test failure"}}`},
	"create-callback-failures":       {result: `{"success":false,"error":"durable: callback \"failing-operation\" failed: CallbackError: external system failed"}`},
	"create-callback-heartbeat":      {result: `{"longTaskResult":"long-task-done"}`},
	"create-callback-mixed-ops":      {result: `{"stepResult":{"userId":123,"name":"John Doe"},"callbackResult":"processed","completed":true}`},
	"create-callback-serdes":         {result: `{"receivedData":{"id":99,"message":"CUSTOM SERIALIZED DATA","timestamp":"2026-07-01T12:00:00Z"}}`},
	"create-callback-simple":         {result: `{"value":"hello from external"}`},
	"create-callback-timeout":        {result: `{"timedOut":true,"error":"durable: callback \"timeout-callback\" failed: Callback.Timeout: Callback timed out"}`},

	"custom-entry-point": {result: `{"message":"confirmed order ORD-12345"}`},

	"error-determinism":       {result: `{"isDeterministic":true,"errorPropsBeforeReplay":{"isStepError":true,"causeName":"Error"},"errorPropsAfterReplay":{"isStepError":true,"causeName":"Error"}}`},
	"error-handling-taxonomy": {result: `{"stepErrorInfo":{"matched":true,"typeName":"StepError","operationName":"failing-step","attempts":1,"isOpError":true,"opErrorName":"failing-step","errorType":"Error"},"invokeErrorInfo":{"matched":true,"typeName":"InvokeError","operationName":"failing-invoke","isOpError":true,"opErrorName":"failing-invoke","errorType":"Error"},"callbackErrorInfo":{"matched":true,"typeName":"CallbackExternalError","operationName":"failing-callback","isOpError":true,"opErrorName":"failing-callback","errorType":"CallbackError"}}`},
	"error-stack-traces":      {result: `{"message":"charge 4111-xxxx: card declined","stackFrames":0}`},

	"execution-client-custom": {result: `{"orderId":"ORD-12345","paidBy":"invoice"}`},

	"execution-start-time": {
		nondeterministic: "startedAt is the execution's start time and deadline is 24 hours later, so both depend on when the execution ran",
		check: func(t testing.TB, result string) {
			obj := resultObject(t, result)
			assertFields(t, obj, map[string]any{"matchesFirstInvocation": true})
			startedAt, err := time.Parse(time.RFC3339Nano, fmt.Sprint(obj["startedAt"]))
			if err != nil || startedAt.IsZero() {
				t.Fatalf("expected a start time, got %v (%v)", obj["startedAt"], err)
			}
			deadline, err := time.Parse(time.RFC3339Nano, fmt.Sprint(obj["deadline"]))
			if err != nil || deadline.Sub(startedAt) != 24*time.Hour {
				t.Fatalf("expected the deadline 24 hours after %s, got %v (%v)", startedAt, obj["deadline"], err)
			}
		},
	},

	"force-checkpoint-callback":   {result: `"{\"Items\":[{\"Index\":0,\"Name\":\"long-running\",\"Status\":\"SUCCEEDED\",\"Result\":\"long-complete\",\"Err\":null},{\"Index\":1,\"Name\":\"callbacks\",\"Status\":\"SUCCEEDED\",\"Result\":\"callbacks-complete\",\"Err\":null}],\"Reason\":\"ALL_COMPLETED\"}"`},
	"force-checkpoint-invoke":     {result: `"{\"Items\":[{\"Index\":0,\"Name\":\"long-running\",\"Status\":\"SUCCEEDED\",\"Result\":\"long-complete\",\"Err\":null},{\"Index\":1,\"Name\":\"invokes\",\"Status\":\"SUCCEEDED\",\"Result\":\"invokes-complete\",\"Err\":null}],\"Reason\":\"ALL_COMPLETED\"}"`},
	"force-checkpoint-step-retry": {result: `"{\"Items\":[{\"Index\":0,\"Name\":\"long-running\",\"Status\":\"SUCCEEDED\",\"Result\":\"long-complete\",\"Err\":null},{\"Index\":1,\"Name\":\"retrying\",\"Status\":\"SUCCEEDED\",\"Result\":\"retry-complete\",\"Err\":null}],\"Reason\":\"ALL_COMPLETED\"}"`},
	"force-checkpoint-wait":       {result: `"{\"Items\":[{\"Index\":0,\"Name\":\"long-running\",\"Status\":\"SUCCEEDED\",\"Result\":\"long-complete\",\"Err\":null},{\"Index\":1,\"Name\":\"waits\",\"Status\":\"SUCCEEDED\",\"Result\":\"waits-complete\",\"Err\":null}],\"Reason\":\"ALL_COMPLETED\"}"`},

	"future-all":         {result: `["result 1","result 2","result 3"]`},
	"future-all-settled": {result: `{"outcomes":["fulfilled: success","rejected: durable: step \"failure\" failed after 0 attempts: Error: failure","fulfilled: another success"]}`},
	"future-all-wait":    {result: `"all waits completed"`},
	"future-any": {
		nondeterministic: "value is whichever of the two concurrent succeeding steps settles first",
		check: func(t testing.TB, result string) {
			obj := resultObject(t, result)
			assertFields(t, obj, map[string]any{"status": "succeeded"})
			if v := obj["value"]; v != "first success" && v != "second success" {
				t.Fatalf("expected value from a succeeding step, got %v", v)
			}
		},
	},
	"future-combinators-mixed": {result: `{"allResults":["Result from step 1","Result from step 2","Result from step 3"],"raceResult":"Fast result","settledCount":2,"anyResult":"First success!"}`},
	"future-join":              {result: `{"receipt":{"chargeId":"ch_123","amount":42.5},"reserved":3,"notified":true,"completed":true}`},
	"future-race":              {result: `"fast result"`},
	"future-race-wait": {
		nondeterministic: "elapsedMs is the measured wall-clock time until the first wait settles",
		check: func(t testing.TB, result string) {
			assertPositiveDuration(t, resultObject(t, result), "elapsedMs")
		},
	},
	"future-replay":          {result: `{"successStep":"Success"}`},
	"future-select":          {result: `{"winner":"fallback","quote":106.59,"note":"fallback quote with 2% surcharge"}`},
	"future-unhandled-error": {result: `{"successStep":"Success","scenariosTested":["basic-all-catch","immediate-combinator-usage","combinator-after-wait-replay","combinator-after-extended-wait"]}`},

	"handler-error":          {failed: true, errorType: "Error"},
	"hello-world":            {result: `"Hello World!"`},
	"interrupted-no-retry":   {result: `{"status":"failed","errorName":"StepError","message":"durable: step \"long-running-step\" failed after 1 attempts: StepInterruptedError: durable: step \"long-running-step\" interrupted before completing an attempt","causeName":"StepInterruptedError"}`},
	"invoke-async":           {result: `{"orderId":"ORD-12345","stages":[{"orderId":"ORD-12345","stage":"reserve-stock","status":"completed"},{"orderId":"ORD-12345","stage":"authorize-payment","status":"completed"},{"orderId":"ORD-12345","stage":"notify-customer","status":"completed"}]}`},
	"invoke-error-sentinels": {result: `{"outcome":"completed","result":{"orderId":"ORD-12345","stage":"quote","status":"completed"}}`},
	"invoke-serdes":          {result: `{"orderId":"ORD-12345","stage":"validate","status":"COMPLETED","input":{"orderId":"ORD-12345","stage":"validate","message":"encoded by requestSerdes"}}`},
	"invoke-simple":          {result: `{"status":"completed","input":{}}`},
	"invoke-tenant-id":       {result: `"wait finished"`},
	"large-payload":          {result: `{"success":true,"totalSize":307200,"chunkCount":6}`},

	"logger-after-callback": {result: `{"message":"done","callbackId":"self-resolved","result":"callback-resolved"}`},
	"logger-after-wait":     {result: `"done"`},
	"logger-exactly-once": {
		result: `"done"`,
		// The invocation that writes "crash-line" exits the process, and
		// the retried invocation writes the line again.
		logLines: map[string]int{
			"start": 1, "after-wait": 1, "between-callback": 1, "between-wait-async": 1,
			"after-wait-async": 1, "after-callback": 1, "after-wait-for-cb": 1, "after-all": 1,
			"branch-after-parent": 1, "branch-after-own": 1, "after-branch": 1, "after-map": 1,
			"after-parallel": 1, "crash-line": 2, "after-crash": 1,
		},
	},
	"logger-log-levels":   {result: `"done"`},
	"logger-replay-mode":  {result: `"done"`},
	"logger-slog-handler": {result: `"done"`},

	"map-basic": {result: `[2,4,6,8,10]`},
	"map-completion-config-issue": {
		nondeterministic: "startedCount and successfulItems depend on which of the three concurrent items settle before MinSuccessful is reached",
		check: func(t testing.TB, result string) {
			assertFields(t, resultObject(t, result), map[string]any{
				"totalItems": float64(4), "successfulCount": float64(2), "failedCount": float64(0),
				"hasFailures": false, "batchStatus": "SUCCEEDED", "completionReason": "MIN_SUCCESSFUL_REACHED",
			})
		},
	},
	"map-completion-policy": {result: `{"committed":true,"reason":"CUSTOM_COMPLETION_SUCCEEDED","acknowledged":["replica-0","replica-1","replica-2"],"failed":[],"notAttempted":2}`},
	"map-custom-summary-generator-replay": {
		nondeterministic: "startedCount depends on whether the slow item has started when MinSuccessful is reached",
		check: func(t testing.TB, result string) {
			assertFields(t, resultObject(t, result), map[string]any{
				"totalCount": float64(3), "successCount": float64(2), "completionReason": "MIN_SUCCESSFUL_REACHED",
				"itemIndexes": []any{float64(0), float64(1), float64(2)},
			})
		},
	},
	"map-empty":              {result: `{"results":[],"errors":[],"successCount":0,"failureCount":0,"totalCount":0,"status":"SUCCEEDED","completionReason":"ALL_COMPLETED"}`},
	"map-error-preservation": {result: `{"success":["Processed item 1","Processed item 3"],"errors":[{"message":"durable: child context \"map-item-1\" failed: StepError: durable: step \"process-item-1\" failed after 1 attempts: Error: custom error for item 2","isStepError":true}],"totalErrors":1,"totalSuccess":2}`},
	"map-error-type-preservation": {
		result: `{"preserved":true,"beforeReplay":{"isChildCtxErr":true,"childCtxName":"map-item-1","isStepErr":true,"stepName":"","stepAttempts":0,"leafTypeName":"PaymentError","leafMessage":"payment declined: INSUFFICIENT_FUNDS","isOperationError":true},"afterReplay":{"isChildCtxErr":true,"childCtxName":"map-item-1","isStepErr":true,"stepName":"","stepAttempts":0,"leafTypeName":"PaymentError","leafMessage":"payment declined: INSUFFICIENT_FUNDS","isOperationError":true},"successCount":2,"failureCount":1}`,
	},
	"map-failure-threshold": {
		nondeterministic: "successCount depends on how many non-failing items settle before the third failure stops the batch",
		check: func(t testing.TB, result string) {
			assertFields(t, resultObject(t, result), map[string]any{
				"completionReason": "FAILURE_TOLERANCE_EXCEEDED", "failureCount": float64(3), "totalCount": float64(5),
			})
		},
	},
	"map-failure-threshold-percentage": {failed: true, errorType: "BatchError"},
	"map-flat-summarized-replay":       {result: `{"liveResultCount":8,"replayedResultCount":8,"replayedItems":[0,1,2,3,4,5,6,7]}`},
	"map-high-concurrency-invoke": {
		result: `{"results":["{\"status\":\"completed\",\"input\":{\"message\":\"payload-0\"}}","{\"status\":\"completed\",\"input\":{\"message\":\"payload-1\"}}","{\"status\":\"completed\",\"input\":{\"message\":\"payload-2\"}}","{\"status\":\"completed\",\"input\":{\"message\":\"payload-3\"}}","{\"status\":\"completed\",\"input\":{\"message\":\"payload-4\"}}","{\"status\":\"completed\",\"input\":{\"message\":\"payload-5\"}}","{\"status\":\"completed\",\"input\":{\"message\":\"payload-6\"}}","{\"status\":\"completed\",\"input\":{\"message\":\"payload-7\"}}","{\"status\":\"completed\",\"input\":{\"message\":\"payload-8\"}}","{\"status\":\"completed\",\"input\":{\"message\":\"payload-9\"}}","{\"status\":\"completed\",\"input\":{\"message\":\"payload-10\"}}","{\"status\":\"completed\",\"input\":{\"message\":\"payload-11\"}}","{\"status\":\"completed\",\"input\":{\"message\":\"payload-12\"}}","{\"status\":\"completed\",\"input\":{\"message\":\"payload-13\"}}","{\"status\":\"completed\",\"input\":{\"message\":\"payload-14\"}}"]}`,
	},
	"map-large-scale": {result: `{"success":true,"message":"Successfully processed 50 items with substantial data using map","summary":{"itemsProcessed":50,"totalDataSizeMB":4,"totalDataSizeBytes":5120000,"maxConcurrency":10,"averageItemSize":102400,"allItemsProcessed":true}}`},
	"map-min-successful": {
		nondeterministic: "which two items complete first depends on when the checkpoint calls that record the items return",
		check: func(t testing.TB, result string) {
			obj := resultObject(t, result)
			assertFields(t, obj, map[string]any{
				"successCount": float64(2), "totalCount": float64(5), "completionReason": "MIN_SUCCESSFUL_REACHED",
			})
			assertResultsAmong(t, obj, 2, "Item 1 processed", "Item 2 processed", "Item 3 processed", "Item 4 processed", "Item 5 processed")
		},
	},
	"map-serdes":                       {result: `{"orderId":"ORD-12345","lines":[{"sku":"WIDGET-A","quantity":2,"totalCents":5998},{"sku":"GADGET-B","quantity":1,"totalCents":4999}],"rejected":[],"totalCents":10997}`},
	"map-tolerated-failure-count":      {result: `{"successCount":3,"failureCount":2,"totalCount":5,"completionReason":"ALL_COMPLETED","hasFailure":true}`},
	"map-tolerated-failure-percentage": {result: `{"successCount":6,"failureCount":3,"totalCount":9,"completionReason":"FAILURE_TOLERANCE_EXCEEDED","hasFailure":true,"results":["Item 0 processed","Item 1 processed","Item 3 processed","Item 4 processed","Item 6 processed","Item 7 processed"]}`},
	"map-virtual-context":              {result: `{"processedItems":[2,4,6,8,10],"totalCount":5,"successCount":5}`},

	"multiple-waits":      {result: `{"completedWaits":2,"finalStep":"done"}`},
	"named-step":          {result: `"processed: default"`},
	"no-replay-execution": {result: `{"completed":true}`},
	"non-durable":         {result: `{"statusCode":200,"body":"{\"message\":\"Hello from Lambda!\"}"}`},
	"order-fulfillment":   {result: `{"orderId":"ORD-12345","status":"FULFILLED","total":109.97,"paymentId":"pay-ORD-12345-10997","trackingNumber":"TRK-ORD-12345-001","labelUrl":"https://labels.example.com/ORD-12345"}`},

	"parallel-basic":                        {result: `["task 1 completed","task 2 completed","task 3 completed after wait"]`},
	"parallel-custom-summary-generator":     {result: `{"totalCount":3,"successCount":3,"resultLengths":[120000,120000,120000]}`},
	"parallel-empty":                        {result: `{"results":[],"errors":[],"successCount":0,"failureCount":0,"totalCount":0,"status":"SUCCEEDED","completionReason":"ALL_COMPLETED"}`},
	"parallel-error-preservation":           {result: `{"success":["task completed successfully"],"errors":[{"message":"durable: child context \"failing-task\" failed: StepError: durable: step \"failing-task\" failed after 1 attempts: Error: custom error message","isStepError":true}],"totalErrors":1}`},
	"parallel-failure-threshold-count":      {failed: true, errorType: "BatchError"},
	"parallel-failure-threshold-percentage": {failed: true, errorType: "BatchError"},
	"parallel-heterogeneous": {
		nondeterministic: "invokeError ends with the service's message for the companion function the stack does not provide",
		check: func(t testing.TB, result string) {
			obj := resultObject(t, result)
			assertFields(t, obj, map[string]any{
				"compute":          map[string]any{"expression": "7*6", "value": float64(42)},
				"waitedSeconds":    float64(1),
				"completionReason": "ALL_COMPLETED",
			})
			if _, ok := obj["invoked"]; ok {
				t.Errorf("invoked = %v, want absent: the invoke branch fails in the cloud", obj["invoked"])
			}
			msg, _ := obj["invokeError"].(string)
			if want := `durable: child context "invoke" failed: InvokeError: invoke failed: durable: invoke "child-function" of "target-handler" failed: `; !strings.HasPrefix(msg, want) {
				t.Errorf("invokeError = %q, want the invoke branch failure (prefix %q)", msg, want)
			}
		},
	},
	"parallel-invoke": {result: `{"successCount":3}`},
	"parallel-min-successful": {
		nondeterministic: "which two branches complete first depends on when the checkpoint calls that record the branches return",
		check: func(t testing.TB, result string) {
			obj := resultObject(t, result)
			assertFields(t, obj, map[string]any{
				"successCount": float64(2), "totalCount": float64(4), "completionReason": "MIN_SUCCESSFUL_REACHED",
			})
			assertResultsAmong(t, obj, 2, "Branch 1 result", "Branch 2 result", "Branch 3 result", "Branch 4 result")
		},
	},
	"parallel-min-successful-callback":  {result: `{"successCount":3,"totalCount":5,"completionReason":"MIN_SUCCESSFUL_REACHED"}`},
	"parallel-min-successful-threshold": {result: `{"successCount":2,"startedCount":3,"totalCount":5,"completionReason":"MIN_SUCCESSFUL_REACHED","succeeded":["fast","quick"],"abandoned":["slow","slower","straggler"]}`},
	"parallel-invalid-max-concurrency":  {failed: true, errorType: "Error"},
	"parallel-should-complete": {
		nondeterministic: "which branches complete first, and so which arm of the rule completes the batch, depends on when the checkpoint calls that record the branches return",
		check: func(t testing.TB, result string) {
			obj := resultObject(t, result)
			assertFields(t, obj, map[string]any{
				"totalCount": float64(3), "completionReason": "CUSTOM_COMPLETION_SUCCEEDED",
			})
			n, _ := obj["successCount"].(float64)
			results := assertResultsAmong(t, obj, int(n), "Branch A done", "Branch B done", "Branch C done")
			// The rule completes the batch when branch A succeeds, or when
			// branches B and C both succeed.
			if !slices.Contains(results, "Branch A done") && !slices.Equal(results, []string{"Branch B done", "Branch C done"}) {
				t.Fatalf("results = %v, want branch A, or branches B and C", results)
			}
		},
	},
	"parallel-tolerated-failure": {result: `{"successCount":3,"failureCount":2,"totalCount":5,"completionReason":"ALL_COMPLETED","hasFailure":true}`},
	"parallel-tolerated-failure-percentage": {
		nondeterministic: "which succeeding branches finish before the second failure exceeds the tolerance depends on when the checkpoint calls that record the branches return",
		check: func(t testing.TB, result string) {
			obj := resultObject(t, result)
			assertFields(t, obj, map[string]any{
				"failureCount": float64(2), "totalCount": float64(4), "completionReason": "FAILURE_TOLERANCE_EXCEEDED", "hasFailure": true,
			})
			n, ok := obj["successCount"].(float64)
			if !ok || (n != 0 && n != 1 && n != 2) {
				t.Fatalf("successCount = %v, want 0, 1, or 2", obj["successCount"])
			}
			var raw []any
			if obj["successResults"] != nil {
				raw, ok = obj["successResults"].([]any)
				if !ok {
					t.Fatalf("successResults = %v, want a list", obj["successResults"])
				}
			}
			if len(raw) != int(n) {
				t.Fatalf("successResults = %v, want %v entries", raw, n)
			}
			allowed := []string{"result-1", "result-3"}
			last := -1
			for _, r := range raw {
				s, _ := r.(string)
				i := slices.Index(allowed, s)
				if i <= last {
					t.Fatalf("successResults = %v, want distinct entries of %v in that order", raw, allowed)
				}
				last = i
			}
		},
	},
	"parallel-virtual-context": {result: `{"results":["fetched","processed","validated"],"totalCount":3,"successCount":3}`},
	"parallel-wait":            {result: `"Completed waits"`},
	"plugin-child-depth":       {result: `{"reported":[{"name":"load-order","childrenOmitted":true},{"name":"fulfil","childrenOmitted":true},{"name":"notify","childrenOmitted":true}]}`},
	"plugin-lifecycle":         {result: `{"message":"plugin lifecycle complete","hooks":[{"hook":"OnInvocationStart"},{"hook":"OnOperationStart","operationName":"compute"},{"hook":"OnOperationAttemptStart","operationName":"compute","attempt":1},{"hook":"OnOperationAttemptEnd","operationName":"compute","attempt":1},{"hook":"OnOperationEnd","operationName":"compute"}]}`},

	"retry-callback":     {failed: true, errorType: "CallbackTimeoutError"},
	"retry-group":        {result: `{"status":"confirmed","priceCents":4250,"attempts":4}`},
	"retry-group-inline": {result: `{"priceCents":4250,"attempts":3}`},
	"retry-exhaustion":   {failed: true, errorType: "StepError"},
	"retry-linear":       {result: `{"message":"request confirmed on attempt 4","attempts":4}`},
	"retry-invoke":       {result: `{"response":{"message":"success on attempt 3","attempt":3},"attempts":3}`},

	"serde-basic":                   {result: `{"user":{"firstName":"","lastName":"","email":""},"greeting":"Hello, I'm  . My email is "}`},
	"serde-callback-deserializer":   {result: `{"first":"HELLO FIRST","second":"HELLO SECOND"}`},
	"serde-circular-references":     {result: `{"defaultSerdes":{"failed":true,"isStepError":true,"isSerdesError":true,"operation":"build-graph-default","reportsCycle":true},"customSerdes":{"rootId":"order-1","itemIds":["line-1","line-2"],"parentsPointToRoot":true}}`},
	"serde-custom-config":           {result: `{"summary":"Order ORD-12345: $0.00 (processed)","id":"ORD-12345","amount":0,"status":"processed"}`},
	"serde-filesystem":              {result: `{"id":"RPT-001","status":"generated","bodyLength":140000}`},
	"serde-filesystem-overflow":     {result: `{"smallOrderId":"ORD-42","largeLength":307200}`},
	"serde-preview-field-selection": {result: `{"id":"cust-9","email":"decoy@example.com","customerEmail":"person@example.com","auditLength":2000}`},
	"serde-preview-truncation":      {result: `{"id":"acct-123","tier":"gold","notesLength":500}`},
	"serde-retryable-error":         {result: `{"orderId":"ORD-12345","status":"charged after reserved ORD-12345"}`},
	"serde-struct-with-times":       {result: `{"defaultSerdes":{"title":"Durable Functions 101","createdAt":"2020-01-01T00:00:00Z","publishedAt":"2020-01-02T00:00:00Z","isPublished":true,"ageHours":48,"archivedAtIsNil":true,"equalsOriginal":true},"epochSerdes":{"title":"Durable Functions 101","createdAt":"2020-01-01T00:00:00Z","publishedAt":"2020-01-02T00:00:00Z","isPublished":true,"ageHours":48,"archivedAtIsNil":true,"equalsOriginal":true}}`},

	"simple-execution": {
		nondeterministic: "timestamp is the wall-clock time of the invocation",
		check: func(t testing.TB, result string) {
			obj := resultObject(t, result)
			assertFields(t, obj, map[string]any{"message": "Handler completed successfully"})
			if received, _ := obj["received"].(string); !strings.Contains(received, `"orderId": "ORD-12345"`) {
				t.Fatalf("expected received to echo the event, got %q", received)
			}
			assertPositiveDuration(t, obj, "timestamp")
		},
	},
	"simple-step":                 {result: `"step completed"`},
	"step-default-retry-strategy": {result: `{"defaultFailure":"failed-without-retry","defaultAttempts":1,"attempts":2}`},
	"step-default-semantics":      {result: `"order-3 confirmed"`},
	"step-error-determinism":      {result: `{"deterministic":true,"before":{"hasError":true,"isStepErr":true,"attempts":1},"after":{"hasError":true,"isStepErr":true,"attempts":1}}`},
	"step-with-retry":             {result: `"step succeeded"`},
	"steps-with-retry":            {result: `{"id":"rec-001","name":""}`},
	"telemetry-exporter":          {result: `{"message":"processed order ORD-12345","orderId":"ORD-12345"}`},
	"undefined-results":           {result: `"result"`},

	"wait-basic":                             {result: `"Function Completed"`},
	"wait-callback-anonymous":                {result: `{"value":"anonymous-result","completed":true}`},
	"wait-callback-basic":                    {result: `{"value":"hello from callback"}`},
	"wait-callback-child-context":            {result: `{"parentResult":{"parentData":"parent-value"},"childContextResult":{"childResult":{"childData":42},"childProcessed":true}}`},
	"wait-callback-error-instance-failure":   {result: `{"isCallbackError":true,"errorMessage":"durable: callback \"failure-test\" failed externally: CallbackExternalError: external failure"}`},
	"wait-callback-error-instance-submitter": {result: `{"isCallbackError":true,"isSubmitterError":true,"errorType":"Error","errorMessage":"submitter failed"}`},
	"wait-callback-error-instance-timeout":   {result: `{"isCallbackError":true,"isTimeoutError":true,"containsTimedOut":true,"heartbeat":false,"errorMessage":"durable: callback \"timeout-test\" timed out: CallbackTimeoutError: Callback timed out"}`},
	"wait-callback-failures":                 {result: `{"success":false,"error":"durable: callback \"failure-callback\" failed: CallbackError: external system failed","errorType":"CallbackError","mode":"external"}`},
	"wait-callback-heartbeat":                {result: `{"value":"heartbeat-success","completed":true}`},
	"wait-callback-mixed-ops":                {result: `{"stepResult":{"userId":123,"name":"John Doe"},"callbackResult":"callback-data","finalStep":{"status":"completed","timestamp":1234567890},"workflowCompleted":true}`},
	"wait-callback-multiple-invocations":     {result: `{"firstCallback":{"step":1},"secondCallback":{"step":2},"stepResult":{"processed":true,"step":1},"invocationCount":"multiple"}`},
	"wait-callback-nested":                   {result: `{"outerCallback":"outer-value","nestedResults":{"innerCallback":"inner-value","deepNested":{"innerCallback":"deep-value","deepLevel":"inner-child"},"level":"outer-child"}}`},
	"wait-callback-quick-completion":         {result: `{"value":"instant","success":true}`},
	"wait-callback-serdes":                   {result: `{"receivedData":{"id":42,"message":"serialized callback data","timestamp":"2026-01-01T00:00:00Z","metadata":{"version":"1.0","processed":true}},"isProcessed":true}`},
	"wait-callback-submitter-failure":        {result: `{"success":false,"error":"durable: callback \"failing-submitter-callback\" failed: Error: submitter failed: service unavailable"}`},
	"wait-callback-submitter-retry":          {result: `{"value":"retry-success","success":true}`},
	"wait-callback-timeout":                  {result: `{"timedOut":true,"error":"durable: callback \"timeout-callback\" failed: Callback.Timeout: Callback timed out"}`},
	"wait-configurable":                      {result: `"wait finished"`},
	"wait-for-condition":                     {result: `3`},
	"wait-for-condition-backoff":             {result: `{"checks":4,"ready":true}`},
	"wait-named":                             {result: `"wait finished"`},
	"wait-unawaited":                         {result: `"result"`},
}
