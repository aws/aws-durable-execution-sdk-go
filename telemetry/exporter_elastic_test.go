package telemetry

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type elasticCapture struct {
	req  *http.Request
	body []byte
}

func newElasticServer(t *testing.T, status int, respBody string) (*httptest.Server, *elasticCapture) {
	t.Helper()
	c := &elasticCapture{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.req = r
		c.body, _ = io.ReadAll(r.Body)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, respBody)
	}))
	t.Cleanup(srv.Close)
	return srv, c
}

func TestElasticExporter_APIKey_PostsRecordAsJSON(t *testing.T) {
	srv, c := newElasticServer(t, http.StatusCreated, "")
	exp := &ElasticExporter{Client: srv.Client(), Endpoint: srv.URL, APIKey: "abc123=="}

	rec := Record{RecordType: RecordType, SchemaVersion: SchemaVersion, ExecutionArn: "arn:test", Status: StatusSucceeded}
	if err := exp.Export(context.Background(), rec); err != nil {
		t.Fatalf("Export: %v", err)
	}
	if c.req.Method != http.MethodPost {
		t.Errorf("expected POST, got %s", c.req.Method)
	}
	if got := c.req.URL.Path; got != "/durable-execution-telemetry/_doc" {
		t.Errorf("unexpected path %q", got)
	}
	if got := c.req.Header.Get("Authorization"); got != "ApiKey abc123==" {
		t.Errorf("unexpected Authorization %q", got)
	}
	if got := c.req.Header.Get("Content-Type"); got != "application/json" {
		t.Errorf("unexpected Content-Type %q", got)
	}
	var decoded Record
	if err := json.Unmarshal(c.body, &decoded); err != nil {
		t.Fatalf("body is not valid JSON: %v", err)
	}
	if decoded.ExecutionArn != "arn:test" {
		t.Errorf("expected ExecutionArn arn:test, got %q", decoded.ExecutionArn)
	}
}

func TestElasticExporter_BasicAuth(t *testing.T) {
	srv, c := newElasticServer(t, http.StatusOK, "")
	exp := &ElasticExporter{Client: srv.Client(), Endpoint: srv.URL, Username: "elastic", Password: "secret"}

	if err := exp.Export(context.Background(), Record{ExecutionArn: "arn:test"}); err != nil {
		t.Fatalf("Export: %v", err)
	}
	user, pass, ok := c.req.BasicAuth()
	if !ok || user != "elastic" || pass != "secret" {
		t.Errorf("expected basic auth elastic/secret, got %s/%s ok=%v", user, pass, ok)
	}
}

func TestElasticExporter_PasswordOnly_SendsBasicAuth(t *testing.T) {
	srv, c := newElasticServer(t, http.StatusOK, "")
	exp := &ElasticExporter{Client: srv.Client(), Endpoint: srv.URL, Password: "secret"}

	if err := exp.Export(context.Background(), Record{}); err != nil {
		t.Fatalf("Export: %v", err)
	}
	want := "Basic " + base64.StdEncoding.EncodeToString([]byte(":secret"))
	if got := c.req.Header.Get("Authorization"); got != want {
		t.Errorf("Authorization = %q, want %q", got, want)
	}
}

func TestElasticExporter_APIKeyTakesPrecedenceOverBasic(t *testing.T) {
	srv, c := newElasticServer(t, http.StatusCreated, "")
	exp := &ElasticExporter{Client: srv.Client(), Endpoint: srv.URL, APIKey: "k", Username: "u", Password: "p"}

	if err := exp.Export(context.Background(), Record{}); err != nil {
		t.Fatalf("Export: %v", err)
	}
	if got := c.req.Header.Get("Authorization"); got != "ApiKey k" {
		t.Errorf("expected ApiKey header, got %q", got)
	}
}

func TestElasticExporter_CustomIndexAndTrailingSlash(t *testing.T) {
	srv, c := newElasticServer(t, http.StatusCreated, "")
	exp := &ElasticExporter{Client: srv.Client(), Endpoint: srv.URL + "/", IndexName: "my-index", APIKey: "k"}

	if err := exp.Export(context.Background(), Record{}); err != nil {
		t.Fatalf("Export: %v", err)
	}
	if got := c.req.URL.Path; got != "/my-index/_doc" {
		t.Errorf("expected /my-index/_doc, got %q", got)
	}
}

func TestElasticExporter_NonSuccessStatus_IncludesStatusAndBody(t *testing.T) {
	srv, _ := newElasticServer(t, http.StatusUnauthorized, `{"error":"security_exception"}`)
	exp := &ElasticExporter{Client: srv.Client(), Endpoint: srv.URL, APIKey: "k"}

	err := exp.Export(context.Background(), Record{})
	if err == nil {
		t.Fatal("expected an error for a non-2xx status")
	}
	if !strings.Contains(err.Error(), "401") || !strings.Contains(err.Error(), "security_exception") {
		t.Errorf("expected status and body in error, got: %v", err)
	}
}

func TestElasticExporter_RedirectStatus_ReturnsError(t *testing.T) {
	srv, _ := newElasticServer(t, http.StatusNotModified, "")
	exp := &ElasticExporter{Client: srv.Client(), Endpoint: srv.URL, APIKey: "k"}
	if err := exp.Export(context.Background(), Record{}); err == nil {
		t.Fatal("expected an error for a 3xx status")
	}
}

func TestElasticExporter_ErrorBodyTruncatedTo500Bytes(t *testing.T) {
	srv, _ := newElasticServer(t, http.StatusBadRequest, strings.Repeat("Q", 2000))
	exp := &ElasticExporter{Client: srv.Client(), Endpoint: srv.URL, APIKey: "k"}

	err := exp.Export(context.Background(), Record{})
	if err == nil {
		t.Fatal("expected an error")
	}
	if n := strings.Count(err.Error(), "Q"); n != 500 {
		t.Errorf("expected 500 body bytes in error, got %d", n)
	}
}

func TestElasticExporter_MissingEndpoint_ReturnsError(t *testing.T) {
	exp := &ElasticExporter{APIKey: "k"}
	if err := exp.Export(context.Background(), Record{}); err == nil {
		t.Fatal("expected an error when Endpoint is unset")
	}
}

func TestElasticExporter_MissingCredentials_ReturnsError(t *testing.T) {
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	defer srv.Close()

	exp := &ElasticExporter{Client: srv.Client(), Endpoint: srv.URL}
	if err := exp.Export(context.Background(), Record{}); err == nil {
		t.Fatal("expected an error when no credentials are set")
	}
	if called {
		t.Error("expected no request without credentials")
	}
}

func TestElasticExporter_HTTPError_Propagates(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	srv.Close()

	exp := &ElasticExporter{Client: srv.Client(), Endpoint: srv.URL, APIKey: "k"}
	err := exp.Export(context.Background(), Record{})
	if err == nil {
		t.Fatal("expected an error when the server is unreachable")
	}
	if !strings.Contains(err.Error(), "POST") {
		t.Errorf("expected error to mention POST, got: %v", err)
	}
}

func TestElasticExporter_MaxRecordSizeBytes(t *testing.T) {
	exp := &ElasticExporter{}
	if got := exp.MaxRecordSizeBytes(); got != DefaultMaxRecordSizeBytesElastic {
		t.Errorf("expected %d, got %d", DefaultMaxRecordSizeBytesElastic, got)
	}
	exp.MaxSizeBytes = 500
	if got := exp.MaxRecordSizeBytes(); got != 500 {
		t.Errorf("expected 500, got %d", got)
	}
}

var _ SizeLimiter = (*ElasticExporter)(nil)
