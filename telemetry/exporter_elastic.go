package telemetry

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// DefaultMaxRecordSizeBytesElastic is the default maximum record size in
// bytes for the ElasticExporter (practical 10 MB limit).
const DefaultMaxRecordSizeBytesElastic = 10 * 1024 * 1024

// elasticErrorBodyLimit is the most response-body bytes an error message
// includes.
const elasticErrorBodyLimit = 500

// ElasticExporter indexes records as documents in Elastic (Elastic Cloud
// Hosted, Elastic Cloud Serverless, or self-managed Elasticsearch) via
// HTTP POST to the Index API. It authenticates with an Elastic API key or
// HTTP Basic credentials. It does not use AWS SigV4.
//
// Document creation uses POST to {endpoint}/{index}/_doc, like
// OpenSearchExporter in this SDK. Elastic assigns the document ID, so each
// export appends a new document; it does not overwrite an earlier export
// for the same execution. Downstream queries can aggregate by
// executionArn. (The JS, Python, Java and Rust SDKs upsert by execution
// ARN instead.)
//
// The exporter does not create indexes, templates or lifecycle policies,
// and does not retry or batch.
type ElasticExporter struct {
	// Client is the HTTP client used for requests. If nil,
	// http.DefaultClient is used.
	Client HTTPDoer

	// Endpoint is the cluster's base URL, e.g.
	// "https://my-deployment.es.us-west-2.aws.elastic-cloud.com". Required.
	Endpoint string

	// IndexName is the target index. Defaults to "durable-execution-telemetry"
	// when empty.
	IndexName string

	// APIKey is Elastic's base64-encoded "id:api_key" value (the "encoded"
	// field returned by POST /_security/api_key). It is sent as
	// "Authorization: ApiKey <value>". It takes precedence over
	// Username/Password.
	APIKey string

	// Username and Password are used for HTTP Basic authentication when
	// APIKey is empty.
	Username string
	Password string

	// MaxSizeBytes overrides DefaultMaxRecordSizeBytesElastic. Left at its
	// zero value, MaxRecordSizeBytes() returns
	// DefaultMaxRecordSizeBytesElastic instead.
	MaxSizeBytes int
}

// Export indexes record as an Elastic document. Any 2xx status is success.
func (e *ElasticExporter) Export(ctx context.Context, record Record) error {
	if e.Endpoint == "" {
		return fmt.Errorf("telemetry.ElasticExporter: Endpoint is required")
	}
	if e.APIKey == "" && e.Username == "" && e.Password == "" {
		return fmt.Errorf("telemetry.ElasticExporter: APIKey or Username/Password is required")
	}

	indexName := e.IndexName
	if indexName == "" {
		indexName = "durable-execution-telemetry"
	}

	body, err := marshalNoHTMLEscape(record)
	if err != nil {
		return fmt.Errorf("telemetry.ElasticExporter: marshaling record: %w", err)
	}

	docURL := fmt.Sprintf("%s/%s/_doc", strings.TrimRight(e.Endpoint, "/"), indexName)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, docURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("telemetry.ElasticExporter: building request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	if e.APIKey != "" {
		req.Header.Set("Authorization", "ApiKey "+e.APIKey)
	} else {
		req.SetBasicAuth(e.Username, e.Password)
	}

	resp, err := e.httpClient().Do(req)
	if err != nil {
		return fmt.Errorf("telemetry.ElasticExporter: POST: %w", err)
	}
	defer func() { _, _ = io.Copy(io.Discard, resp.Body); _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, elasticErrorBodyLimit))
		return fmt.Errorf("telemetry.ElasticExporter: POST returned status %d: %s", resp.StatusCode, snippet)
	}
	return nil
}

// MaxRecordSizeBytes implements SizeLimiter, returning e.MaxSizeBytes or
// DefaultMaxRecordSizeBytesElastic when unset.
func (e *ElasticExporter) MaxRecordSizeBytes() int {
	if e.MaxSizeBytes > 0 {
		return e.MaxSizeBytes
	}
	return DefaultMaxRecordSizeBytesElastic
}

// httpClient returns the configured HTTP client or http.DefaultClient.
func (e *ElasticExporter) httpClient() HTTPDoer {
	if e.Client != nil {
		return e.Client
	}
	return http.DefaultClient
}
