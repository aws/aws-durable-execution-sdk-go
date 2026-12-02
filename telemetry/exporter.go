package telemetry

import "context"

// Exporter is the interface a Durable Execution Telemetry destination
// implements.
// Export is called with the record whenever a new snapshot is ready to
// send, per the configured EmitMode.
//
// Export errors are swallowed by the plugin (never fail the execution or
// affect other configured exporters).
//
// One Exporter value serves every invocation that the TelemetryPlugin
// factory serves. The plugin does not make one invocation's Export call
// wait for another invocation's Export call. So when invocations run at
// the same time in one process, Export calls on one Exporter can overlap.
// An implementation must be safe for concurrent use.
type Exporter interface {
	Export(ctx context.Context, record Record) error
}

// Flusher is an optional interface an Exporter may additionally
// implement to flush any buffered data before the invocation returns.
// Checked via a type assertion at dispatch time rather than being part
// of the required Exporter interface.
//
// The plugin does not make Flush wait for the Export or Flush calls of
// another invocation. So Flush can run while another invocation's Export
// is in progress. An implementation must be safe for concurrent use.
type Flusher interface {
	Flush(ctx context.Context) error
}

// SizeLimiter is an optional interface an Exporter may additionally
// implement to opt into size-based truncation. When an Exporter
// implements SizeLimiter, the plugin sends that exporter its own,
// independently truncated copy of the record.
type SizeLimiter interface {
	MaxRecordSizeBytes() int
}

// RenderingSizeLimiter is SizeLimiter's companion interface for an
// exporter whose Export does not send the plain json.Marshal form of the
// record, such as an exporter with an OperationsFormat option or one that
// always renders operationsByName. Render must return the exact byte shape
// this exporter's Export call would actually send, so truncation sizes
// against the real rendered form.
type RenderingSizeLimiter interface {
	SizeLimiter
	Render(record Record) ([]byte, error)
}

// DefaultMaxRecordSizeBytesLog is the default maximum record size in
// bytes for the LambdaLogExporter (256 KB minus overhead).
const DefaultMaxRecordSizeBytesLog = 256 * 1024

// DefaultMaxRecordSizeBytesS3 is the default maximum record size in
// bytes for the S3Exporter (5 MB).
const DefaultMaxRecordSizeBytesS3 = 5 * 1024 * 1024

// DefaultMaxRecordSizeBytesFirehose is the default maximum record size
// in bytes for the FirehoseExporter (1 MB).
const DefaultMaxRecordSizeBytesFirehose = 1 * 1024 * 1024
