package telemetry

import "context"

// Exporter is the interface a Durable Execution Telemetry destination
// implements.
// Export is called with the record whenever a new snapshot is ready to
// send, per the configured EmitMode.
//
// Export errors are swallowed by the plugin (never fail the execution or
// affect other configured exporters).
type Exporter interface {
	Export(ctx context.Context, record Record) error
}

// Flusher is an optional interface an Exporter may additionally
// implement to flush any buffered data before the invocation returns.
// Checked via a type assertion at dispatch time rather than being part
// of the required Exporter interface.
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

// MeasuringSizeLimiter is SizeLimiter's companion interface for an
// exporter whose destination limits a size other than the length of the
// bytes it sends, such as DynamoDB, which limits the size of an item.
// MeasureRecordSize must return that size for the record as this
// exporter's Export call would send it. Truncation compares it with
// MaxRecordSizeBytes, and uses it in place of Render when the exporter
// implements both interfaces. A record that MeasureRecordSize returns an
// error for is treated as over the limit.
type MeasuringSizeLimiter interface {
	SizeLimiter
	MeasureRecordSize(record Record) (int, error)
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
