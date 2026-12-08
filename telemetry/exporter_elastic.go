package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// DefaultMaxRecordSizeBytesElastic is the default maximum record size in
// bytes for the ElasticExporter (practical 10 MB limit).
const DefaultMaxRecordSizeBytesElastic = 10 * 1024 * 1024

// elasticErrorBodyLimit is the most response-body bytes an error message
// includes.
const elasticErrorBodyLimit = 500

// redactedSecret replaces configured credential values in String, GoString
// and JSON output.
const redactedSecret = "[REDACTED]"

// elasticExporterSafe is the credential-free view of ElasticExporter used
// by String, GoString and MarshalJSON. Credential fields hold redactedSecret
// when set and stay empty otherwise, so fmt and encoding/json never see the
// original values. It deliberately has no methods, which keeps formatting
// from recursing back into ElasticExporter.
type elasticExporterSafe struct {
	Endpoint     string `json:"endpoint"`
	IndexName    string `json:"indexName"`
	Username     string `json:"username"`
	APIKey       string `json:"apiKey,omitempty"`
	Password     string `json:"password,omitempty"`
	MaxSizeBytes int    `json:"maxSizeBytes"`
}

// safe returns a copy of e with credential values redacted.
func (e ElasticExporter) safe() elasticExporterSafe {
	s := elasticExporterSafe{
		Endpoint:     e.Endpoint,
		IndexName:    e.IndexName,
		Username:     e.Username,
		MaxSizeBytes: e.MaxSizeBytes,
	}
	if e.APIKey != "" {
		s.APIKey = redactedSecret
	}
	if e.Password != "" {
		s.Password = redactedSecret
	}
	return s
}

// String returns a redacted representation of e, so printing an exporter
// with fmt does not expose APIKey or Password. It has a value receiver so
// both ElasticExporter and *ElasticExporter use it.
func (e ElasticExporter) String() string {
	s := e.safe()
	return fmt.Sprintf("ElasticExporter{Endpoint:%q, IndexName:%q, Username:%q, APIKey:%q, Password:%q, MaxSizeBytes:%d}",
		s.Endpoint, s.IndexName, s.Username, s.APIKey, s.Password, s.MaxSizeBytes)
}

// GoString returns a redacted Go-syntax representation of e for %#v. Like
// String, it has a value receiver so values and pointers both use it.
func (e ElasticExporter) GoString() string {
	s := e.safe()
	return fmt.Sprintf("telemetry.ElasticExporter{Endpoint:%#v, IndexName:%#v, Username:%#v, APIKey:%#v, Password:%#v, MaxSizeBytes:%#v}",
		s.Endpoint, s.IndexName, s.Username, s.APIKey, s.Password, s.MaxSizeBytes)
}

// MarshalJSON encodes e with APIKey and Password redacted. It has a value
// receiver so values and pointers both use it.
func (e ElasticExporter) MarshalJSON() ([]byte, error) {
	return json.Marshal(e.safe())
}

// ElasticExporter indexes records as documents in Elastic (Elastic Cloud
// Hosted, Elastic Cloud Serverless, or self-managed Elasticsearch) via
// HTTP POST to the Index API. It authenticates with an Elastic API key or
// HTTP Basic credentials. It does not use AWS SigV4.
//
// Document creation uses POST to {endpoint}/{index}/_doc, like
// OpenSearchExporter in this SDK. Elastic assigns the document ID, so each
// export appends a new document; it does not overwrite an earlier export
// for the same execution. Downstream queries can aggregate by
// executionArn.
//
// The exporter does not create indexes, templates or lifecycle policies,
// and does not retry or batch.
type ElasticExporter struct {
	// Client is the HTTP client used for requests. If nil, a default
	// client with Timeout is used.
	Client HTTPDoer

	// Timeout bounds a single HTTP request. Defaults to
	// DefaultHTTPExporterTimeout when zero and Client is nil. Ignored
	// when Client is provided (the caller's client owns its timeout).
	Timeout time.Duration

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
	// APIKey is empty. Both must be non-empty for basic auth.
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
	if e.APIKey == "" && (e.Username == "" || e.Password == "") {
		return fmt.Errorf("telemetry.ElasticExporter: APIKey or both Username and Password are required")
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

// httpClient returns the configured HTTP client, or a client with the
// configured Timeout (DefaultHTTPExporterTimeout when zero).
func (e *ElasticExporter) httpClient() HTTPDoer {
	if e.Client != nil {
		return e.Client
	}
	timeout := e.Timeout
	if timeout == 0 {
		timeout = DefaultHTTPExporterTimeout
	}
	return &http.Client{Timeout: timeout}
}
