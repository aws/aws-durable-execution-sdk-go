package telemetry

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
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

func TestElasticExporter_PasswordOnly_ReturnsError(t *testing.T) {
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	defer srv.Close()

	exp := &ElasticExporter{Client: srv.Client(), Endpoint: srv.URL, Password: "secret"}
	err := exp.Export(context.Background(), Record{})
	if err == nil {
		t.Fatal("expected an error for password-only basic auth")
	}
	if !strings.Contains(err.Error(), "Username and Password") {
		t.Errorf("expected error to require both Username and Password, got: %v", err)
	}
	if called {
		t.Error("expected no request when Username is empty")
	}
}

func TestElasticExporter_UsernameOnly_ReturnsError(t *testing.T) {
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	defer srv.Close()

	exp := &ElasticExporter{Client: srv.Client(), Endpoint: srv.URL, Username: "elastic"}
	if err := exp.Export(context.Background(), Record{}); err == nil {
		t.Fatal("expected an error for username-only basic auth")
	}
	if called {
		t.Error("expected no request when Password is empty")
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

func TestElasticExporter_RedactsCredentials(t *testing.T) {
	const (
		apiKey   = "api-key-secret-7f3a91"
		password = "basic-password-secret-2c8d40"
	)
	value := ElasticExporter{
		Endpoint:     "https://elastic.example.com",
		IndexName:    "telemetry-index",
		Username:     "elastic",
		APIKey:       apiKey,
		Password:     password,
		MaxSizeBytes: 1234,
	}

	forms := []struct {
		name     string
		exporter any
	}{
		{name: "value", exporter: value},
		{name: "pointer", exporter: &value},
	}
	for _, form := range forms {
		t.Run(form.name, func(t *testing.T) {
			jsonBytes, err := json.Marshal(form.exporter)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			outputs := map[string]string{
				"%v":   fmt.Sprintf("%v", form.exporter),
				"%+v":  fmt.Sprintf("%+v", form.exporter),
				"%#v":  fmt.Sprintf("%#v", form.exporter),
				"json": string(jsonBytes),
			}
			for format, out := range outputs {
				if strings.Contains(out, apiKey) {
					t.Errorf("%s output contains the API key: %s", format, out)
				}
				if strings.Contains(out, password) {
					t.Errorf("%s output contains the password: %s", format, out)
				}
				if !strings.Contains(out, redactedSecret) {
					t.Errorf("%s output does not show a redaction marker: %s", format, out)
				}
				for _, want := range []string{value.Endpoint, value.IndexName, value.Username, "1234"} {
					if !strings.Contains(out, want) {
						t.Errorf("%s output is missing non-secret config %q: %s", format, want, out)
					}
				}
			}
		})
	}
}

var _ SizeLimiter = (*ElasticExporter)(nil)

func TestElasticExporter_Timeout_UnresponsiveServerFails(t *testing.T) {
	unblock := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-unblock:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(unblock) })

	exp := &ElasticExporter{Endpoint: srv.URL, APIKey: "k", Timeout: 100 * time.Millisecond}

	start := time.Now()
	err := exp.Export(context.Background(), Record{RecordType: RecordType, SchemaVersion: SchemaVersion})
	if err == nil {
		t.Fatal("expected timeout error, got nil")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("Export took %v, expected to fail near the 100ms timeout", elapsed)
	}
}

func TestElasticExporter_DefaultClientTimeout(t *testing.T) {
	c, ok := (&ElasticExporter{}).httpClient().(*http.Client)
	if !ok {
		t.Fatal("expected default client to be *http.Client")
	}
	if c.Timeout != DefaultHTTPExporterTimeout {
		t.Errorf("expected default Timeout %v, got %v", DefaultHTTPExporterTimeout, c.Timeout)
	}
}

func TestElasticExporter_InjectedClientUntouched(t *testing.T) {
	injected := &http.Client{}
	exp := &ElasticExporter{Client: injected, Timeout: time.Second}
	if exp.httpClient() != HTTPDoer(injected) {
		t.Error("injected Client must be used as is")
	}
	if injected.Timeout != 0 {
		t.Errorf("injected client Timeout changed to %v", injected.Timeout)
	}
}
