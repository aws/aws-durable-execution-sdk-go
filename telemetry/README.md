# Durable Execution Telemetry Exporter

Observability plugin for the AWS Durable Execution SDK for Go. Emits execution
snapshot records to configurable destinations as durable workflows run, complete,
or fail. Records capture execution metadata, timing, operation details, and
content fields (inputs, outputs, errors) for diagnostics and monitoring.

> This module follows semantic versioning from `telemetry/v1.0.0`. The
> `telemetry` package API and the record schema are stable. An
> incompatible change to either needs a new major version. See Versioning
> in the [root README](../README.md#versioning).

## Installation

```console
go get github.com/aws/aws-durable-execution-sdk-go/telemetry
```

## Quick Start

```go
package main

import (
    "github.com/aws/aws-durable-execution-sdk-go/durable"
    "github.com/aws/aws-durable-execution-sdk-go/telemetry"
)

func handler(ctx durable.Context, event any) (any, error) {
    // ... your durable workflow ...
    return nil, nil
}

func main() {
    // TelemetryPlugin is a durable.PluginFactory: the handler calls its
    // CreatePlugin once per invocation.
    durable.Start(handler, durable.WithPlugins(telemetry.New(telemetry.Config{})))
}
```

With a zero-value `Config`, the plugin emits a single JSON record to stdout when
the execution completes (succeeded or failed). Lambda captures stdout to the
function's CloudWatch log group automatically, so this requires zero additional
IAM permissions.

## Invocation lifetime and concurrency

`TelemetryPlugin` is a factory shared by the execution environment. Each
`CreatePlugin` call creates a separate record, result cache, sampling decision,
mutex, and export queue slot. Hooks and log enrichment for one invocation
use only that invocation's state. Concurrent hooks within an invocation remain
synchronized.

The factory initializes execution metadata, input, and sampling before returning
the hooks. A resumed invocation retains the execution ARN and original execution
start timestamp. Its request ID identifies the new invocation. Sampling uses the
execution ARN, so the decision stays the same across resumes.

The plugin builds the operations array from the checkpointed operations that
the SDK reports. It uses no per-operation hook. At invocation end it reads
`InvocationEndHookInfo.Operations`, which holds every operation checkpointed
when the invocation ended. With `EmitOnChange` it also reads the operations
reported at invocation start and by each `OnOperationChange` call. Each read
replaces the whole array.

The array includes unchanged nested operations in completed child contexts
whose bodies do not run again. The root execution operation is excluded. A
child context under `durable.WithChildVirtual` has no checkpoint, so it is
absent. `OperationDetail` and the SDK's `durable.WithPluginChildOperationsDepth`
still limit the operations reported.

Every field of an operation comes from its checkpoint:

- The timestamps and `DurationMs` are the checkpointed start and end.
- `Attempt` is the checkpointed attempt count. A step in its first attempt has
  no count yet, so the JSON omits `attempt`.
- `Error` holds the checkpointed error type and message. When the checkpoint
  holds an error with no type, for example a message alone, the type is
  `Error`. A failed operation with no checkpointed error has no `Error`.

Content transforms remain shared. `InputTransform`,
`OutputTransform`, and each `OperationOverride.Result` may be called concurrently
by different invocations. Callers must make these functions and their captured
state safe for concurrent use. Within one invocation, content transforms remain
serialized.

Transforms run only for sampled-in invocations. `InputTransform` and
`OutputTransform` run at most once per invocation. A `Result` transform runs once
for an operation's result in an invocation, and again only if that result text
changes. Each new invocation replays checkpointed results, so it calls the
`Result` transform again. Transforms run while the plugin holds its
per-invocation lock. So a transform should return quickly and must not block.

Exporters are shared too. One `TelemetryPlugin` calls the `Export` and `Flush`
methods of one exporter value one at a time, for every invocation it serves. See
[Export order and concurrency](#export-order-and-concurrency).

## Configuration

`telemetry.Config` controls all plugin behavior:

```go
type Config struct {
    EmitMode        EmitMode
    OperationDetail OperationDetail
    SamplingRate    float64
    Exporters       []Exporter
    Content         ContentConfig
}
```

### EmitMode

Controls when a record is sent to exporters.

| Value | Behavior |
| --- | --- |
| `EmitOnComplete` | Emit only when the execution reaches a terminal state (succeeded or failed). This is the default. |
| `EmitAlways` | Emit after every invocation regardless of outcome. |
| `EmitOnChange` | Emit a running record at invocation start and after each checkpoint response that changes the status of an operation, plus the record at invocation end. |

### OperationDetail

Controls which operations appear in the record's `Operations` array.

| Value | Behavior |
| --- | --- |
| `OperationDetailTopLevel` | Only top-level operations (those without a ParentID). This is the default. |
| `OperationDetailFullTree` | Every operation, including children of contexts. |

### SamplingRate

Fraction of executions (0.0 to 1.0) that emit records. Defaults to 1.0 (every
execution). The decision is per-execution and deterministic, derived from an
FNV-1a hash of the execution ARN.

For a sampled-out execution, `CreatePlugin` returns a plugin with
`EnrichLogContext` only. So the SDK skips the work that it does only for a
plugin with `OnOperationChange` or `OnInvocationEnd`. The documentation of
`durable.Plugin` lists that work in the section "Work that depends on the
registered hooks". The log records of a sampled-out invocation still carry
`execution_arn` and `function_name`.

```go
plugin := telemetry.New(telemetry.Config{
    SamplingRate: 0.1, // 10% of executions
})
```

### ContentConfig

Controls what content appears in emitted records.

```go
type ContentConfig struct {
    ExcludeInput    bool
    InputTransform  func(any) any
    ExcludeOutput   bool
    OutputTransform func(any) any
    Operations      ContentOperations
}

type ContentOperations struct {
    Overrides     []OperationOverride
    ExcludeErrors bool
}

type OperationOverride struct {
    OperationName string
    Exclude       bool
    Result        func(any) any
}
```

The zero value includes the execution input and output unchanged, omits
operation results, and includes operation and execution errors. Each field
changes one thing, so set only the fields you need.

```go
telemetry.New(telemetry.Config{
    Content: telemetry.ContentConfig{
        // Remove a sensitive field from the recorded input.
        InputTransform: func(v any) any {
            if m, ok := v.(map[string]any); ok {
                delete(m, "password")
            }
            return v
        },
        // Do not record the output at all.
        ExcludeOutput: true,
        Operations: telemetry.ContentOperations{
            Overrides: []telemetry.OperationOverride{
                // Record this operation's result, masking one field.
                {OperationName: "fetch-user", Result: func(v any) any {
                    if m, ok := v.(map[string]any); ok {
                        m["email"] = "***"
                    }
                    return v
                }},
                // Drop this operation from the record.
                {OperationName: "debug-dump", Exclude: true},
            },
        },
    },
})
```

Content fields are JSON values (`json.RawMessage`):

- `Record.Input` and `Record.Output` are the handler's typed input and result,
  marshaled once. A Go `string` becomes a JSON string. A nil pointer, map, or
  slice becomes `null`, the same text the SDK checkpoints for that value.
- `OperationRecord.Result` is the checkpointed result. It is recorded only for
  operations named by an override that sets `Result`.

A transform receives the content decoded as a JSON value: `map[string]any`,
`[]any`, `string`, `json.Number`, `bool`, or `nil`. A struct arrives as a
`map[string]any`, so a field can be deleted or overwritten by key. Numbers
arrive as `json.Number` rather than `float64`. A `float64` holds 53 bits of
mantissa, so an integer above 2^53 would be rounded by the decode alone.
`json.Number` keeps the exact digits; call `Int64()` or `Float64()` on it to do
arithmetic. The return value is what the record carries. `InputTransform` and `OutputTransform` are
not called when the matching `Exclude*` field is true.

`OperationOverride.Result` receives the checkpointed text decoded as a JSON
value, or the text itself as a `string` when it is not valid JSON. The plugin
does not run the operation's own serializer, so an operation with a custom
Serdes delivers its serialized form. To record a result unchanged, return the
argument.

The value a transform returns is marshaled again. Marshaling writes no
whitespace and sorts the keys of every object. So a recorded result can differ
from the checkpointed text in key order, even when the transform returns its
argument.

Every exporter and `RenderRecord` write `<`, `>` and `&` literally, as the SDK
does in checkpoints. So a text search for one of these characters matches the
record. Calling `json.Marshal` on a `Record` yourself escapes them as
`\u003c`, `\u003e` and `\u0026`; use `RenderRecord`, or a `json.Encoder` with
`SetEscapeHTML(false)`.

If a transform panics, or returns a value that cannot be marshaled, the field
is omitted. The untransformed value is never recorded in its place.

`Overrides` are matched by `OperationName`. When several entries share a name,
the last one wins. `ExcludeErrors` omits the `error` field from operation
entries; the execution-level `error` on the record is always included.

There is no per-field length cap. An exporter that implements `SizeLimiter`
bounds the whole record instead; see [Size Limits](#size-limits).

Transforms may run concurrently across invocations. Their functions and
captured state must support concurrent use. They run only for sampled-in
invocations, and must not block. For how often each transform runs, see
[Invocation lifetime and concurrency](#invocation-lifetime-and-concurrency).

### OperationsFormat

Some exporters support an `OperationsFormat` field that controls how operations
are rendered in the serialized JSON body:

| Value | Behavior |
| --- | --- |
| `OperationsFormatArray` | Standard `operations` JSON array. This is the default. |
| `OperationsFormatByName` | Operations grouped by name (`operationsByName`), no array. |
| `OperationsFormatBoth` | Both the array and the by-name aggregation. |

Exporters that support this: File, HTTP, SQS, EventBridge, Firehose.

The LambdaLog, CloudWatch Logs, and DynamoDB exporters have no
`OperationsFormat` field. They always render `OperationsFormatByName`. See
[LambdaLog](#lambdalog-default), [CloudWatch Logs](#cloudwatch-logs), and
[DynamoDB](#dynamodb).

## Exporters

The plugin sends each record to every configured exporter. An error or a panic
of one exporter fails neither the execution nor the other exporters. If no
exporters are configured, a single `LambdaLogExporter` is used by default.

### Export order and concurrency

The exporter values in `Config.Exporters` serve every invocation that the
`TelemetryPlugin` serves. The plugin calls the `Export` and `Flush` methods of
one exporter value one at a time. No `Export` call overlaps another `Export`
call or a `Flush` call on the same value, also when invocations run at the same
time. So an exporter needs no lock for the state that only these two methods
use. Three rules limit this:

- Different exporter values receive the same record at the same time. Exporters
  that share state must synchronize it.
- The rule holds for one `TelemetryPlugin`. Two plugins that are given the same
  exporter value call it independently.
- The rule holds for a value that `Config.Exporters` lists once. A value that
  is listed twice receives each record in two `Export` calls at the same time.

The invocation start hook and the operation change hook do not wait for
`Export`. Each builds the record, queues it, and returns. The invocation end
hook waits, as described below. One background goroutine per
`TelemetryPlugin` exports the queued records:

- Each invocation has one place in the queue. The plugin serves the
  invocations in the order in which their records were queued. One exception
  exists. Before a `Flush` call, the plugin first exports the queued records
  of the invocations that are ending.
- A record is a complete snapshot of the execution. So a newer record of an
  invocation replaces an older one of the same invocation that is still
  queued. The older record is not exported. With `EmitOnChange`, a slow
  exporter therefore receives fewer running records. The record of the
  invocation end is never replaced.
- The plugin does not retry a failed `Export`.

When a sampled-in invocation ends, the plugin calls `Flush` on every exporter
that implements `Flusher`, after the last record of the invocation was handed
to every exporter. It calls `Flush` also when the invocation end emits no
record. Invocations that end at the same time can share one `Flush` call.

The invocation end waits for that export and flush. It returns when both are
done. It also returns when the invocation's `ctx` ends first. A record that is
still queued at that time is exported later, when the goroutine reaches it,
and flushed.

`Export` receives a context with the values of the `ctx` of the hook that
queued the record. That context is never canceled and has no deadline. So the
end of the invocation does not cancel an `Export` call. `Flush` receives no
context.

The plugin sets no deadline for either call. While one call blocks, the plugin
exports no other record. So an exporter that can block must apply a timeout of
its own.

### LambdaLog (default)

Writes records as a single JSON line to stdout. Lambda captures this to the
function's CloudWatch log group automatically.

```go
exporter := telemetry.NewLambdaLogExporter()
```

Each line carries `operationsByName` and no `operations` array. The format is
fixed. CloudWatch Logs Insights selects a field by a dotted path such as
`operationsByName.increment.count`. A query cannot select an element of the
`operations` array by its name.

Size limit: 256 KB (configurable via `MaxSizeBytes`). The limit applies to the
written line: the `operationsByName` rendering and the newline that ends it.

### File

Writes each record as a JSON file to a local directory.

```go
exporter := telemetry.NewFileExporter(telemetry.FileExporterConfig{
    Dir:              "/tmp/telemetry-records",
    OperationsFormat: telemetry.OperationsFormatByName, // optional
})
```

A custom `FileNamer` function can override the default filename scheme
(`{hash8}_{timestamp}.json`).

### HTTP

POSTs JSON records to an HTTP endpoint. Retries on 5xx responses with
exponential backoff.

```go
exporter := telemetry.NewHTTPExporter(telemetry.HTTPExporterConfig{
    URL: "https://example.com/ingest",
    Headers: map[string]string{
        "Authorization": "Bearer my-token",
    },
    Timeout:    5 * time.Second,
    MaxRetries: 2,
})
```

### S3

Writes records as JSON objects to an S3 bucket with configurable partitioning.

```go
exporter := &telemetry.S3Exporter{
    API:          s3Client,
    Bucket:       "my-telemetry-bucket",
    Prefix:       "durable-execution-telemetry/", // default
    Partitioning: telemetry.S3PartitioningDate, // default: year=YYYY/month=MM/day=DD/
}
```

Partitioning options: `S3PartitioningDate` (default), `S3PartitioningFunctionName`,
`S3PartitioningNone`.

Size limit: 5 MB (configurable via `MaxSizeBytes`).

### CloudWatch Logs

Writes records to a specific CloudWatch Logs log group via PutLogEvents. Unlike
LambdaLog (which relies on Lambda's stdout capture), this exporter lets you
centralize records from multiple functions into a shared, queryable log group.

```go
exporter := &telemetry.CloudWatchLogsExporter{
    API:             cwlClient,
    LogGroupName:    "/aws/durable-execution/telemetry",
    LogStreamPrefix: "durable-execution-telemetry/", // default
}
```

Log streams are named `{prefix}{YYYY}/{MM}/{DD}` (one per UTC calendar day,
auto-created on first write).

Each log event carries `operationsByName` and no `operations` array, for the
same reason as [LambdaLog](#lambdalog-default). The format is fixed.

Size limit: 256 KB (configurable via `MaxSizeBytes`). The limit applies to the
`operationsByName` rendering.

### SQS

Sends records as SQS messages. FIFO mode is auto-detected from a `.fifo` suffix
on the queue URL.

```go
exporter := &telemetry.SQSExporter{
    API:      sqsClient,
    QueueURL: "https://sqs.us-east-1.amazonaws.com/123456789012/telemetry-queue",
}
```

Message attributes `status` and `functionName` are always set for filtering.
In FIFO mode, `MessageGroupID` defaults to the execution ARN and deduplication
is based on `{ExecutionArn}:{EmittedAt}`.

Size limit: 256 KB (configurable via `MaxSizeBytes`).

### EventBridge

Publishes records as EventBridge events for event-driven reactions.

```go
exporter := &telemetry.EventBridgeExporter{
    API:          ebClient,
    EventBusName: "default", // default
    Source:       "software.amazon.lambda.durable.telemetry", // default
}
```

`DetailType` is the record's status (SUCCEEDED/FAILED/RUNNING). `Detail` is the
full rendered record JSON.

Size limit: 256 KB (configurable via `MaxSizeBytes`).

### Firehose

Sends records to a Kinesis Data Firehose delivery stream for delivery to S3,
Redshift, Splunk, or any configured HTTP endpoint.

```go
exporter := &telemetry.FirehoseExporter{
    API:                firehoseClient,
    DeliveryStreamName: "telemetry-delivery-stream",
}
```

Records are appended with a trailing newline (NDJSON) so they remain individually
parseable when Firehose batches multiple records into a single S3 object.

Size limit: 1 MB (configurable via `MaxSizeBytes`).

### DynamoDB

Writes records as items to a DynamoDB table.

```go
exporter := &telemetry.DynamoDBExporter{
    API:       ddbClient,
    TableName: "durable-execution-telemetry",
}
```

Each item holds the record in the by-name shape: `operationsByName` replaces
the `operations` array (see [OperationsFormat](#operationsformat)). Every
top-level key of that record JSON is its own item attribute. There is no
`recordJson` attribute.

Each JSON value becomes the matching DynamoDB attribute type:

| JSON value | Attribute type |
| --- | --- |
| object | `M` |
| array | `L` |
| string | `S` |
| number | `N` |
| boolean | `BOOL` |
| null | `NULL` |

So `input`, `output`, and `operationsByName` are `M` attributes when the value
is an object. A reader can address a nested value by its document path. Each
attribute and each map key has the name it has in the record. Such a name can
be a DynamoDB reserved word. In this case, name that path segment through
`ExpressionAttributeNames`. The following `GetItem` call is one example. It
reads `orderId` from the `input` attribute:

```go
out, err := ddbClient.GetItem(ctx, &dynamodb.GetItemInput{
    TableName: aws.String("durable-execution-telemetry"),
    Key: map[string]ddbtypes.AttributeValue{
        "pk": &ddbtypes.AttributeValueMemberS{Value: executionArn},
        "sk": &ddbtypes.AttributeValueMemberS{Value: emittedAt},
    },
    ProjectionExpression: aws.String("#input.orderId"),
    ExpressionAttributeNames: map[string]string{
        "#input": "input",
    },
})
```

A number keeps the digits of the record JSON. If DynamoDB rejects a number,
`PutItem` fails and `Export` returns that error.

Partition key (`pk` by default) is the execution ARN. Sort key (`sk` by default)
is the EmittedAt timestamp. Set `SortKeyField` to `telemetry.NoSortKey` to disable
the sort key (each export overwrites the previous record for the same execution).
The key attributes are written after the record attributes. So a key attribute
name that equals a record key, for example `PartitionKeyField: "executionName"`,
holds the key value.

Size limit: 400 KB (configurable via `MaxSizeBytes`). The exporter implements
`MeasuringSizeLimiter`, so the limit applies to the size of the written item,
key attributes included, computed with the rules in DynamoDB's
[item size documentation](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/CapacityUnitCalculations.html),
not to the length of the record JSON. The two can differ in either direction:
for example, a list element costs one byte more than its JSON comma.

### OpenSearch

Indexes records as documents via HTTP POST to the OpenSearch `_doc` API.

```go
exporter := &telemetry.OpenSearchExporter{
    Endpoint:  "https://search-my-domain.us-east-1.es.amazonaws.com",
    IndexName: "durable-execution-telemetry", // default
    Username:  "admin",
    Password:  "secret",
}
```

Supports Basic auth (Username/Password) or Bearer token authentication.

Size limit: 10 MB (configurable via `MaxSizeBytes`).

### Elastic

Indexes records as documents in Elastic Cloud Hosted, Elastic Cloud
Serverless, or self-managed Elasticsearch via HTTP POST to the Index API.
It does not use AWS SigV4.

```go
exporter := &telemetry.ElasticExporter{
    Endpoint:  "https://my-deployment.es.us-west-2.aws.elastic-cloud.com",
    IndexName: "durable-execution-telemetry", // default
    APIKey:    "<encoded value from POST /_security/api_key>",
}
```

`APIKey` is Elastic's base64-encoded `id:api_key` value (the `encoded` field)
and is sent as `Authorization: ApiKey <value>`. For self-managed clusters, set
`Username` and `Password` for HTTP Basic auth instead. `APIKey` takes
precedence when both are set. `Export` returns an error before any request
unless `APIKey` is set or both `Username` and `Password` are non-empty.

`Endpoint` must be a valid `http://` or `https://` URL. `IndexName` must be a
literal index or alias name without `/`, `?`, or `#`. `MaxSizeBytes` must be
positive; zero uses the default 10 MB.

Like the OpenSearch exporter, it POSTs to `{endpoint}/{index}/_doc`, so Elastic
assigns the document ID and each export appends a new document. It does not
overwrite an earlier export for the same execution; aggregate by `executionArn`
when querying. The exporter does not create indexes, templates or lifecycle
policies, and does not retry or batch.

`Timeout` bounds a single request and defaults to 10 seconds when `Client` is
nil. An injected `Client` keeps its own timeout and `Timeout` is ignored.

**An index template is required before the first export.** `input`, `output`
and `operations[].result` hold arbitrary JSON. With dynamic mapping,
Elasticsearch fixes each field's type from its first value. A later record
whose value has another type (string, object or number), or two operation
results of different types in one record, is rejected with a 400 error and
dropped. Create this template first. It sets `"dynamic": false`, maps the known
scalar fields explicitly, and keeps unmapped fields such as `input`, `output`
and `operations[].result` in `_source` without indexing them, so their type can
vary:

```
PUT _index_template/durable-execution-telemetry
{
  "index_patterns": [
    "durable-execution-telemetry*"
  ],
  "priority": 100,
  "template": {
    "mappings": {
      "dynamic": false,
      "properties": {
        "recordType": {
          "type": "keyword"
        },
        "schemaVersion": {
          "type": "keyword"
        },
        "emittedAt": {
          "type": "date"
        },
        "executionArn": {
          "type": "keyword"
        },
        "executionName": {
          "type": "keyword"
        },
        "functionName": {
          "type": "keyword"
        },
        "functionQualifier": {
          "type": "keyword"
        },
        "region": {
          "type": "keyword"
        },
        "accountId": {
          "type": "keyword"
        },
        "status": {
          "type": "keyword"
        },
        "startTime": {
          "type": "date"
        },
        "endTime": {
          "type": "date"
        },
        "durationMs": {
          "type": "long"
        },
        "error": {
          "properties": {
            "type": {
              "type": "keyword",
              "ignore_above": 8191
            },
            "message": {
              "type": "text"
            }
          }
        },
        "truncated": {
          "type": "boolean"
        },
        "operations": {
          "properties": {
            "id": {
              "type": "keyword"
            },
            "name": {
              "type": "keyword"
            },
            "type": {
              "type": "keyword"
            },
            "subType": {
              "type": "keyword"
            },
            "parentId": {
              "type": "keyword"
            },
            "status": {
              "type": "keyword"
            },
            "startTime": {
              "type": "date"
            },
            "endTime": {
              "type": "date"
            },
            "durationMs": {
              "type": "long"
            },
            "attempt": {
              "type": "long"
            },
            "error": {
              "properties": {
                "type": {
                  "type": "keyword",
                  "ignore_above": 8191
                },
                "message": {
                  "type": "text"
                }
              }
            }
          }
        }
      }
    }
  }
}
```

`error.type` and `operations[].error.type` use `ignore_above: 8191`. A longer value stays in `_source` but is not indexed, so it cannot make Elasticsearch reject the record.

The template matches indexes named `durable-execution-telemetry*`. If you set
another `IndexName`, change `index_patterns` to match it. Without this template,
records whose `input`, `output` or operation results change type are rejected
and dropped.

With the template, `executionArn` is a `keyword` field, so exact-match queries
and aggregations use `executionArn` directly.

The API key or user needs the `index` (or `write`) privilege on the index. To
let the first write create the index, it also needs `auto_configure` or
`create_index`.

This exporter appends records without a top-level `@timestamp`, which
Elasticsearch data streams require. Use a regular index. A data stream works
only with an ingest pipeline that sets `@timestamp` from `emittedAt`; that
pipeline setup is not covered by this exporter.

Size limit: 10 MB (configurable via `MaxSizeBytes`).

### Redshift

Writes records to Amazon Redshift via the Redshift Data API (HTTP-based, no VPC
required). Fire-and-forget: does not poll for statement completion.

```go
exporter := &telemetry.RedshiftExporter{
    API:           redshiftDataClient,
    WorkgroupName: "my-workgroup", // serverless mode
    Database:      "analytics",
    TableName:     "durable_execution_telemetry", // default
}
```

Supports two connection modes: serverless (`WorkgroupName`) or provisioned
(`ClusterIdentifier`). SQL is always parameterized.

### RDS/Aurora

Writes records to Aurora/RDS via the RDS Data API (HTTP-based, no VPC required).

```go
exporter := &telemetry.RDSExporter{
    API:         rdsDataClient,
    ResourceArn: "arn:aws:rds:us-east-1:123456789012:cluster:my-cluster",
    SecretArn:   "arn:aws:secretsmanager:us-east-1:123456789012:secret:my-creds",
    Database:    "app_db",
    TableName:   "durable_execution_telemetry", // default
}
```

Size limit: 1 MB (configurable via `MaxSizeBytes`).

## Custom Exporters

Implement the `Exporter` interface to send records to any destination:

```go
type Exporter interface {
    Export(ctx context.Context, record Record) error
}
```

Optional interfaces an exporter may additionally implement:

- `Flusher` - flush buffered data when an invocation ends, with a `Flush() error` method.
- `SizeLimiter` - opt into size-based truncation with a `MaxRecordSizeBytes() int` method.
- `RenderingSizeLimiter` - `SizeLimiter` plus a `Render(Record) ([]byte, error)` method for format-aware size checking.
- `MeasuringSizeLimiter` - `SizeLimiter` plus a `MeasureRecordSize(Record) (int, error)` method, for a destination that limits a size other than the length of the bytes sent.

```go
type MyExporter struct{}

func (e *MyExporter) Export(ctx context.Context, record telemetry.Record) error {
    // Send record to your destination
    return nil
}

// Optional: implement Flusher
func (e *MyExporter) Flush() error {
    return nil
}
```

The plugin calls `Export` and `Flush` of one exporter value one at a time. See
[Export order and concurrency](#export-order-and-concurrency).

## Record Structure

Each emitted `Record` contains:

| Field | Type | Description |
| --- | --- | --- |
| `RecordType` | string | Always `"DurableExecutionTelemetry"`. |
| `SchemaVersion` | string | Always `"1.0"`. |
| `ExecutionArn` | string | The durable execution's full ARN. |
| `ExecutionName` | string | Extracted from the execution-name segment of the ARN. |
| `FunctionName` | string | Function name parsed from the execution ARN. Always emitted. |
| `FunctionQualifier` | string | Function qualifier parsed from the execution ARN (`$LATEST`, a version, or an alias). JSON key `functionQualifier`. Always emitted. |
| `Region` | string | Region parsed from the execution ARN. Always emitted. |
| `AccountID` | string | Account ID parsed from the execution ARN. JSON key `accountId`. Always emitted. |
| `Status` | Status | `RUNNING`, `SUCCEEDED`, or `FAILED`. |
| `StartTimestamp` | *time.Time | When the execution started. JSON key `startTime`. Falls back to the oldest operation start, then the invocation time, when the payload omits it. |
| `EndTimestamp` | *time.Time | When the execution ended (terminal records only). JSON key `endTime`. |
| `DurationMs` | *int64 | End minus start in milliseconds. |
| `EmittedAt` | time.Time | When the plugin built this record. Strictly increases across the records of one invocation. |
| `Operations` | []OperationRecord | Operation snapshots (filtered by OperationDetail). |
| `Error` | *ErrorRecord | Execution-level error (failed executions only). |
| `Input` | json.RawMessage | Execution input as a JSON value (if ContentConfig allows). |
| `Output` | json.RawMessage | Execution output as a JSON value (if ContentConfig allows). |
| `Custom` | map[string]any | User-defined metadata. |
| `Truncated` | bool | True if the record was truncated for size. |
| `DroppedOperations` | int | Number of operations dropped during truncation. |
| `DroppedInput` | bool | True if input was dropped during truncation. |
| `DroppedOutput` | bool | True if output was dropped during truncation. |

Each `OperationRecord` contains ID, Name, Type, SubType, Status, ParentID,
timestamps (JSON keys `startTime` and `endTime`), DurationMs, Attempt count,
Result (a JSON value), and Error.

Every timestamp in the JSON output (`emittedAt`, `startTime`, `endTime`, at
both the record and operation level) is UTC with exactly three fraction digits
and a `Z` suffix, for example `2026-10-24T02:22:35.088Z`. The Go fields stay
`time.Time`; `Record.MarshalJSON` and `OperationRecord.MarshalJSON` apply the
format. `json.Unmarshal` into `Record` parses it back. The DynamoDB sort key,
the SQS FIFO deduplication ID, and the RDS/Redshift `emitted_at` column use the
same format.

## Size Limits

Exporters that implement `SizeLimiter` trigger automatic record truncation when
the record exceeds their limit. The size is measured on the `json.Marshal` form
of the record. An exporter that also implements `RenderingSizeLimiter` is
measured on its own `Render` output instead, which is the form it sends. An
exporter that implements `MeasuringSizeLimiter` is measured by its own
`MeasureRecordSize`, such as the DynamoDB item size.

Truncation removes content in this order. Each step runs only when the record
is still over the limit after the previous step:

1. Operation results, oldest operation first. Each operation that loses its
   result is marked `Truncated`. A binary search finds the count to clear.
2. Whole operations, oldest first. A binary search finds the count to drop.
3. The execution input. `DroppedInput` is set.
4. The execution output. `DroppedOutput` is set.

"Oldest" is the order of the `Operations` slice. The record's `Truncated`
field is set when anything was removed.

Each binary search renders the record about log2(n) times for n
operations, for every exporter. Each count that a search chooses was
rendered and fit. So the result fits whenever dropping everything
droppable fits. If even that does not fit, the result can be over the
limit.

A binary search returns the fewest drops only when each drop makes the
rendered record smaller. That is not always true. So truncation can clear
more results and drop more operations than the limit requires. This is
accepted, because it keeps the code simple and fast. These are the known
cases where a drop does not make the record smaller:

- In the `operations` array, `"truncated":true` replaces
  `"result":<value>`. So clearing a short result, such as `true`, makes
  the record larger.
- In `operationsByName`, an entry shows `error` and `result` only when its
  name occurs once. So dropping one of two operations that share a name
  makes the other one's `error` and `result` appear.

| Exporter | Default Limit |
| --- | --- |
| LambdaLog | 256 KB |
| CloudWatch Logs | 256 KB |
| SQS | 256 KB |
| EventBridge | 256 KB |
| DynamoDB | 400 KB |
| Firehose | 1 MB |
| RDS/Aurora | 1 MB |
| S3 | 5 MB |
| OpenSearch | 10 MB |
| Elastic | 10 MB |

All limits are configurable via the exporter's `MaxSizeBytes` field.

## License

Apache-2.0. See [LICENSE](../LICENSE).
