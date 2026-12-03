package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// DefaultMaxRecordSizeBytesDynamoDB is the default maximum item size in
// bytes for the DynamoDBExporter (DynamoDB 400 KB item limit). See
// DynamoDBExporter.MeasureRecordSize for how the item is measured.
const DefaultMaxRecordSizeBytesDynamoDB = 400 * 1024

// DynamoDBAPI is the subset of *dynamodb.Client this package depends on,
// exposed as an interface so tests can substitute a fake without needing
// real AWS credentials or network access.
type DynamoDBAPI interface {
	PutItem(ctx context.Context, params *dynamodb.PutItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
}

// DynamoDBExporter writes records to Amazon DynamoDB via PutItem.
//
// Each item holds the record in the by-name shape (see
// OperationsFormatByName): every top-level key of the rendered record JSON
// is its own item attribute, and operationsByName replaces the operations
// array. A JSON object becomes an M attribute, an array an L, a string an S,
// a number an N, a boolean a BOOL, and null a NULL. So input, output, and
// operationsByName are M attributes when the value is an object, and a
// reader can address a nested value by its document path.
//
// Partition key value is the record's ExecutionArn. Sort key value (when
// present) is the record's EmittedAt timestamp in the record's own
// timestamp format (UTC, millisecond precision, Z suffix) — so
// a full history of every record ever emitted for a given execution
// accumulates as separate items sharing the same partition key. The key
// attributes are set after the record attributes, so a key attribute name
// that equals a record key replaces that record attribute.
//
// Set SortKeyField to NoSortKey to explicitly disable the sort key —
// PutItem then overwrites the single item for a given partition key on
// every call (only the latest state is kept).
//
// A number is written as an N attribute with the exact digits of the
// record JSON. If DynamoDB rejects a number, PutItem fails and Export
// returns that error.
//
// MaxSizeBytes limits the size of the written item, key attributes
// included, as MeasureRecordSize computes it, not the length of the
// record JSON.
type DynamoDBExporter struct {
	// API is the underlying DynamoDB client. Required.
	API DynamoDBAPI

	// TableName is the target table. Required.
	TableName string

	// PartitionKeyField is the partition-key attribute name. Defaults to
	// "pk" when empty.
	PartitionKeyField string

	// SortKeyField is the sort-key attribute name, or nil to accept the
	// default ("sk"). Set to NoSortKey (a non-nil pointer to "") to
	// explicitly disable the sort key.
	SortKeyField *string

	// MaxSizeBytes overrides DefaultMaxRecordSizeBytesDynamoDB. Left at
	// its zero value, MaxRecordSizeBytes() returns
	// DefaultMaxRecordSizeBytesDynamoDB instead.
	MaxSizeBytes int
}

// NoSortKey is a *string pointing at the empty string, for use as
// DynamoDBExporter.SortKeyField to explicitly disable the sort key.
var NoSortKey = new(string)

// Export writes record as a DynamoDB item.
func (e *DynamoDBExporter) Export(ctx context.Context, record Record) error {
	if e.API == nil {
		return fmt.Errorf("telemetry.DynamoDBExporter: API is nil")
	}
	if e.TableName == "" {
		return fmt.Errorf("telemetry.DynamoDBExporter: TableName is required")
	}

	item, err := e.item(record)
	if err != nil {
		return err
	}

	_, err = e.API.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(e.TableName),
		Item:      item,
	})
	if err != nil {
		return fmt.Errorf("telemetry.DynamoDBExporter: PutItem: %w", err)
	}
	return nil
}

// MeasureRecordSize implements MeasuringSizeLimiter. It returns the size
// of the item that Export writes for record, key attributes included,
// computed with the rules in the DynamoDB developer guide's "DynamoDB item
// sizes and formats". So truncation compares the item size, not the length
// of the record JSON, with MaxRecordSizeBytes. The two can differ in either
// direction: for example, a list element costs one byte more than its JSON
// comma.
//
// A type that embeds *DynamoDBExporter inherits this method, which sizes
// the item the embedded exporter builds. Such a wrapper that changes the
// item it writes, for example by overriding Render or Export, must supply
// its own MeasureRecordSize. Otherwise truncation sizes an item the
// wrapper does not write, and can drop content the written item has room
// for.
func (e *DynamoDBExporter) MeasureRecordSize(record Record) (int, error) {
	item, err := e.item(record)
	if err != nil {
		return 0, err
	}
	size, err := itemSize(item)
	if err != nil {
		return 0, fmt.Errorf("telemetry.DynamoDBExporter: %w", err)
	}
	return size, nil
}

// item builds the item that Export writes for record. Export and
// MeasureRecordSize both use it, so the measured item is the written one.
func (e *DynamoDBExporter) item(record Record) (map[string]ddbtypes.AttributeValue, error) {
	pk := e.PartitionKeyField
	if pk == "" {
		pk = "pk"
	}

	rendered, err := e.Render(record)
	if err != nil {
		return nil, fmt.Errorf("telemetry.DynamoDBExporter: rendering record: %w", err)
	}
	item, err := dynamoDBItem(rendered)
	if err != nil {
		return nil, fmt.Errorf("telemetry.DynamoDBExporter: %w", err)
	}

	item[pk] = &ddbtypes.AttributeValueMemberS{Value: record.ExecutionArn}

	// Sort key: default "sk" = EmittedAt, NoSortKey = omit entirely.
	if e.SortKeyField == nil || *e.SortKeyField != "" {
		sk := "sk"
		if e.SortKeyField != nil {
			sk = *e.SortKeyField
		}
		item[sk] = &ddbtypes.AttributeValueMemberS{Value: formatTimestamp(record.EmittedAt)}
	}
	return item, nil
}

// MaxRecordSizeBytes implements SizeLimiter, returning e.MaxSizeBytes or
// DefaultMaxRecordSizeBytesDynamoDB when unset.
func (e *DynamoDBExporter) MaxRecordSizeBytes() int {
	if e.MaxSizeBytes > 0 {
		return e.MaxSizeBytes
	}
	return DefaultMaxRecordSizeBytesDynamoDB
}

// Render implements RenderingSizeLimiter. It returns the record rendered
// with OperationsFormatByName. Export calls Render and converts the
// returned JSON into item attributes. Truncation sizes the record with
// MeasureRecordSize, not with the length of Render's output.
func (e *DynamoDBExporter) Render(record Record) ([]byte, error) {
	return RenderRecord(record, OperationsFormatByName)
}

// dynamoDBItem converts rendered, the JSON object that Render returns, into
// one item attribute per top-level key.
//
// The JSON is decoded with UseNumber. So every number stays a
// json.Number with the exact digits of the record JSON, and attributevalue
// writes those digits as the N value. Decoding into float64 instead would
// round an integer above 2^53.
func dynamoDBItem(rendered []byte) (map[string]ddbtypes.AttributeValue, error) {
	dec := json.NewDecoder(bytes.NewReader(rendered))
	dec.UseNumber()
	var fields map[string]any
	if err := dec.Decode(&fields); err != nil {
		return nil, fmt.Errorf("decoding rendered record: %w", err)
	}

	item, err := attributevalue.MarshalMap(fields)
	if err != nil {
		return nil, fmt.Errorf("converting record to item attributes: %w", err)
	}
	return item, nil
}

// itemSize returns the size of item by the rules in the DynamoDB developer
// guide's "DynamoDB item sizes and formats": the UTF-8 length of each
// attribute name plus the size of its value.
func itemSize(item map[string]ddbtypes.AttributeValue) (int, error) {
	size := 0
	for name, value := range item {
		n, err := attributeValueSize(value)
		if err != nil {
			return 0, err
		}
		size += len(name) + n
	}
	return size, nil
}

// attributeValueSize returns the size of an attribute value, without its
// name. dynamoDBItem produces only the S, N, BOOL, NULL, L and M types. A
// list or map costs 3 bytes plus 1 byte per element, and a map element
// also counts its key.
func attributeValueSize(value ddbtypes.AttributeValue) (int, error) {
	switch v := value.(type) {
	case *ddbtypes.AttributeValueMemberS:
		return len(v.Value), nil
	case *ddbtypes.AttributeValueMemberN:
		return numberSize(v.Value), nil
	case *ddbtypes.AttributeValueMemberBOOL, *ddbtypes.AttributeValueMemberNULL:
		return 1, nil
	case *ddbtypes.AttributeValueMemberL:
		size := 3
		for _, elem := range v.Value {
			n, err := attributeValueSize(elem)
			if err != nil {
				return 0, err
			}
			size += 1 + n
		}
		return size, nil
	case *ddbtypes.AttributeValueMemberM:
		size := 3
		for key, elem := range v.Value {
			n, err := attributeValueSize(elem)
			if err != nil {
				return 0, err
			}
			size += 1 + len(key) + n
		}
		return size, nil
	default:
		return 0, fmt.Errorf("measuring item: unsupported attribute type %T", value)
	}
}

// numberSize returns the size of an N value, such as "-1230.0" or
// "1.5e-3": 1 byte per two significant digits, plus 1 byte. The
// significant digits are the digits of the mantissa without leading and
// trailing zeros, so zero has none.
func numberSize(number string) int {
	mantissa, _, _ := strings.Cut(strings.ToLower(number), "e")
	digits := strings.Map(func(r rune) rune {
		if r >= '0' && r <= '9' {
			return r
		}
		return -1
	}, mantissa)
	significant := len(strings.Trim(digits, "0"))
	return (significant+1)/2 + 1
}
