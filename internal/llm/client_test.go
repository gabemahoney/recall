// llama-server HTTPClient tests. Pins the wire
// shape, health envelope, typed error taxonomy, no-retry contract, and
// the loopback constraint. Follows the TEI client's httptest precedent
// (internal/embed/tei/client_test.go + localhost_test.go): every test
// runs against httptest.Server, no real llama-server, no GPU, no
// network. Canned llama-server JSON is a protocol fixture per the
// test-fixture rule — inline handlers are acceptable.
package llm

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/testkit/closedport"
	_ "github.com/gabemahoney/recall/testkit/proctmp" // a private, reaped TMPDIR for this test binary
)

// newTestServer wires an httptest.Server to a fresh *HTTPClient against
// its URL. httptest picks a 127.0.0.1 port so the loopback guard in
// New passes. A one-minute request timeout bounds stalled requests
// while leaving slack for a loaded host.
func newTestServer(t *testing.T, handler http.Handler) (*httptest.Server, *HTTPClient) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	c, err := New(Options{BaseURL: srv.URL, RequestTimeout: time.Minute})
	if err != nil {
		t.Fatalf("llm.New(%q): %v", srv.URL, err)
	}
	return srv, c
}

// writeJSON serialises v as JSON with the given status. Test-only.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// ---- Health probe ----

// TestHealth_Healthy asserts a {"status":"ok"} envelope from GET /health
// returns nil.
func TestHealth_Healthy(t *testing.T) {
	var (
		gotMethod string
		gotPath   string
		gotAccept string
		hits      int32
	)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotAccept = r.Header.Get("Accept")
		writeJSON(w, http.StatusOK, healthResponseWire{Status: "ok"})
	})
	_, c := newTestServer(t, handler)

	if err := c.Health(context.Background()); err != nil {
		t.Fatalf("Health: %v", err)
	}
	if gotMethod != http.MethodGet {
		t.Errorf("method = %q, want GET", gotMethod)
	}
	if gotPath != "/health" {
		t.Errorf("path = %q, want /health", gotPath)
	}
	if !strings.HasPrefix(gotAccept, "application/json") {
		t.Errorf("Accept = %q, want application/json", gotAccept)
	}
	if n := atomic.LoadInt32(&hits); n != 1 {
		t.Errorf("hits = %d, want 1 (no retry)", n)
	}
}

// TestHealth_UnhealthyStatus asserts a 200 envelope whose status field
// is not "ok" ("loading model", "no slot available") is *UnreachableError.
// llama-server uses status text to distinguish warm-up from ready; the
// client treats anything other than "ok" as not-ready.
func TestHealth_UnhealthyStatus(t *testing.T) {
	statuses := []string{"loading model", "no slot available", "error"}
	for _, s := range statuses {
		t.Run(s, func(t *testing.T) {
			var hits int32
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&hits, 1)
				writeJSON(w, http.StatusOK, healthResponseWire{Status: s})
			})
			_, c := newTestServer(t, handler)

			err := c.Health(context.Background())
			var un *UnreachableError
			if !errors.As(err, &un) {
				t.Fatalf("err = %v (%T), want *UnreachableError", err, err)
			}
			if un.Op != "health" {
				t.Errorf("Op = %q, want health", un.Op)
			}
			if !IsUnreachable(err) {
				t.Error("IsUnreachable returned false")
			}
			if n := atomic.LoadInt32(&hits); n != 1 {
				t.Errorf("hits = %d, want 1 (no retry)", n)
			}
		})
	}
}

// TestHealth_CaseInsensitiveOK verifies "OK" / "Ok" are accepted — the
// implementation uses EqualFold, and pinning that avoids silent
// regressions to a strict-cmp check that would break real llama-server
// builds that upper-case the token.
func TestHealth_CaseInsensitiveOK(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, healthResponseWire{Status: "OK"})
	})
	_, c := newTestServer(t, handler)
	if err := c.Health(context.Background()); err != nil {
		t.Fatalf("Health(uppercase OK): %v", err)
	}
}

// TestHealth_Non2xx maps a 4xx or 5xx on /health to *UnreachableError.
// Health is a coarse "reachable + ready" probe; any non-2xx counts as
// unreachable for the operator-facing gate.
func TestHealth_Non2xx(t *testing.T) {
	cases := []int{http.StatusServiceUnavailable, http.StatusInternalServerError, http.StatusNotFound}
	for _, code := range cases {
		t.Run(http.StatusText(code), func(t *testing.T) {
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "nope", code)
			})
			_, c := newTestServer(t, handler)
			err := c.Health(context.Background())
			var un *UnreachableError
			if !errors.As(err, &un) {
				t.Fatalf("err = %v (%T), want *UnreachableError", err, err)
			}
			if un.Op != "health" {
				t.Errorf("Op = %q", un.Op)
			}
		})
	}
}

// TestHealth_MalformedEnvelope asserts a 2xx body that will not decode
// as {"status":...} surfaces as *UnreachableError (health treats any
// envelope failure as not-ready, distinct from Complete's
// MalformedResponseError classification).
func TestHealth_MalformedEnvelope(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{not-json`)
	})
	_, c := newTestServer(t, handler)
	err := c.Health(context.Background())
	var un *UnreachableError
	if !errors.As(err, &un) {
		t.Fatalf("err = %v (%T), want *UnreachableError", err, err)
	}
}

// TestHealth_UnreachableServer asserts a client pointed at a closed
// port surfaces as *UnreachableError (dial failure).
func TestHealth_UnreachableServer(t *testing.T) {
	c := unreachableClient(t)
	err := c.Health(context.Background())
	var un *UnreachableError
	if !errors.As(err, &un) {
		t.Fatalf("err = %v (%T), want *UnreachableError", err, err)
	}
	if un.Op != "health" {
		t.Errorf("Op = %q, want health", un.Op)
	}
}

// ---- Complete: wire shape ----

// completionOutput is a stand-in for a caller's structured decision
// type. Fields exercised by the schema-round-trip test below.
type completionOutput struct {
	Label      string  `json:"label"`
	Confidence float64 `json:"confidence"`
}

// TestComplete_RequestWireShape pins method, path, Content-Type, and
// the presence + contents of the json_schema field on POST /completion.
// This is the one integration point the tier-2 code depends on —
// silent drift in field names would break the model-side grammar
// constraint.
func TestComplete_RequestWireShape(t *testing.T) {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"label":      map[string]any{"type": "string"},
			"confidence": map[string]any{"type": "number"},
		},
		"required": []string{"label", "confidence"},
	}
	var (
		gotMethod      string
		gotPath        string
		gotContentType string
		gotBody        map[string]any
		hits           int32
	)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotContentType = r.Header.Get("Content-Type")
		raw, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(raw, &gotBody); err != nil {
			t.Errorf("decode body: %v (raw=%s)", err, raw)
		}
		writeJSON(w, http.StatusOK, completionResponseWire{
			Content: `{"label":"topic-shift","confidence":0.87}`,
		})
	})
	_, c := newTestServer(t, handler)

	temperature := float32(0.1)
	var out completionOutput
	err := c.Complete(context.Background(), CompletionRequest{
		Prompt:      "assemble a decision for this window",
		Schema:      schema,
		MaxTokens:   64,
		Temperature: &temperature,
		Stop:        []string{"<|end|>"},
	}, &out)
	if err != nil {
		t.Fatalf("Complete: %v", err)
	}

	if gotMethod != http.MethodPost {
		t.Errorf("method = %q, want POST", gotMethod)
	}
	if gotPath != "/completion" {
		t.Errorf("path = %q, want /completion", gotPath)
	}
	if !strings.HasPrefix(gotContentType, "application/json") {
		t.Errorf("Content-Type = %q, want application/json", gotContentType)
	}
	if gotBody["prompt"] != "assemble a decision for this window" {
		t.Errorf("prompt = %v", gotBody["prompt"])
	}
	// json_schema must round-trip as an object with the caller's
	// keys — the grammar constraint mechanism depends on this field
	// name (llama-server compiles json_schema → GBNF).
	js, ok := gotBody["json_schema"].(map[string]any)
	if !ok {
		t.Fatalf("json_schema field missing or wrong shape: %#v", gotBody["json_schema"])
	}
	if js["type"] != "object" {
		t.Errorf("json_schema.type = %v, want object", js["type"])
	}
	props, _ := js["properties"].(map[string]any)
	if _, ok := props["label"]; !ok {
		t.Errorf("json_schema.properties.label missing: %#v", js)
	}
	// Numeric fields present when non-zero.
	if got, want := gotBody["n_predict"], float64(64); got != want {
		t.Errorf("n_predict = %v, want %v", got, want)
	}
	// Float precision: request temperature 0.1 arrives as a float64
	// close to but not exactly 0.1. Check with a tolerance.
	temp, ok := gotBody["temperature"].(float64)
	if !ok || temp < 0.09 || temp > 0.11 {
		t.Errorf("temperature = %v, want ~0.1", gotBody["temperature"])
	}
	stop, _ := gotBody["stop"].([]any)
	if len(stop) != 1 || stop[0] != "<|end|>" {
		t.Errorf("stop = %v, want [<|end|>]", stop)
	}
	if gotBody["cache_prompt"] != true {
		t.Errorf("cache_prompt = %v, want true", gotBody["cache_prompt"])
	}
	// Response round-tripped into caller type.
	if out.Label != "topic-shift" || out.Confidence < 0.86 || out.Confidence > 0.88 {
		t.Errorf("decoded output = %+v", out)
	}
	if n := atomic.LoadInt32(&hits); n != 1 {
		t.Errorf("hits = %d, want 1", n)
	}
}

// TestComplete_SchemaRawMessagePassthrough asserts a caller passing a
// json.RawMessage sends the bytes VERBATIM (no double-encoding). If
// the client mistakenly marshalled the RawMessage as a string, the
// server would see `"json_schema":"{...}"` instead of an object and
// llama-server would 400 on grammar compilation.
func TestComplete_SchemaRawMessagePassthrough(t *testing.T) {
	schema := json.RawMessage(`{"type":"object","properties":{"x":{"type":"integer"}}}`)
	var gotBody map[string]json.RawMessage
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(raw, &gotBody); err != nil {
			t.Errorf("decode: %v", err)
		}
		writeJSON(w, http.StatusOK, completionResponseWire{Content: `{"x":1}`})
	})
	_, c := newTestServer(t, handler)

	var out struct {
		X int `json:"x"`
	}
	if err := c.Complete(context.Background(), CompletionRequest{
		Prompt: "p", Schema: schema,
	}, &out); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	got := strings.TrimSpace(string(gotBody["json_schema"]))
	if got != string(schema) {
		t.Errorf("json_schema on wire = %s, want %s (verbatim RawMessage passthrough)", got, schema)
	}
	if out.X != 1 {
		t.Errorf("decoded X = %d, want 1", out.X)
	}
}

// TestComplete_SchemaByteSlicePassthrough mirrors the RawMessage test
// for the []byte accepted-type. Both branches route through the same
// wire path; splitting the tests keeps a regression on either narrow.
func TestComplete_SchemaByteSlicePassthrough(t *testing.T) {
	schema := []byte(`{"type":"object"}`)
	var gotBody map[string]json.RawMessage
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &gotBody)
		writeJSON(w, http.StatusOK, completionResponseWire{Content: `{}`})
	})
	_, c := newTestServer(t, handler)
	var out map[string]any
	if err := c.Complete(context.Background(), CompletionRequest{
		Prompt: "p", Schema: schema,
	}, &out); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if strings.TrimSpace(string(gotBody["json_schema"])) != string(schema) {
		t.Errorf("json_schema = %s, want %s (verbatim []byte passthrough)", gotBody["json_schema"], schema)
	}
}

// TestComplete_ModelForwarded verifies opts.Model round-trips as the
// request's "model" field so a mis-configured sidecar (wrong GGUF)
// shows up in the request log rather than in silent garbage output.
func TestComplete_ModelForwarded(t *testing.T) {
	var gotBody map[string]any
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &gotBody)
		writeJSON(w, http.StatusOK, completionResponseWire{Content: `{}`})
	})
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	c, err := New(Options{BaseURL: srv.URL, Model: "Qwen2.5-7B-Instruct-Q5_K_M", RequestTimeout: time.Minute})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var out map[string]any
	if err := c.Complete(context.Background(), CompletionRequest{
		Prompt: "p", Schema: map[string]any{"type": "object"},
	}, &out); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if gotBody["model"] != "Qwen2.5-7B-Instruct-Q5_K_M" {
		t.Errorf("model = %v", gotBody["model"])
	}
}

// TestComplete_TemperatureWireContract distinguishes an unset temperature
// (server default) from explicit zero (greedy) and fractional sampling.
// Other unset optional fields remain omitted in every case.
func TestComplete_TemperatureWireContract(t *testing.T) {
	zero, fractional := float32(0), float32(0.1)
	cases := []struct {
		name        string
		temperature *float32
		wantWire    string // empty means absent; otherwise the exact JSON number
	}{
		{name: "nil_uses_server_default", temperature: nil, wantWire: ""},
		{name: "zero_is_explicit_greedy", temperature: &zero, wantWire: "0"},
		{name: "fractional_is_explicit", temperature: &fractional, wantWire: "0.1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			captured := make(chan map[string]json.RawMessage, 1)
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Errorf("decode completion request: %v", err)
					http.Error(w, "invalid request JSON", http.StatusBadRequest)
					return
				}
				select {
				case captured <- body:
				default:
					t.Error("unexpected extra completion request")
				}
				writeJSON(w, http.StatusOK, completionResponseWire{Content: `{}`})
			})
			_, c := newTestServer(t, handler)
			var out map[string]any
			if err := c.Complete(t.Context(), CompletionRequest{
				Prompt: "p", Schema: map[string]any{"type": "object"},
				Temperature: tc.temperature,
			}, &out); err != nil {
				t.Fatalf("Complete: %v", err)
			}
			var gotBody map[string]json.RawMessage
			select {
			case gotBody = <-captured:
			default:
				t.Fatal("Complete sent no request")
			}
			got, present := gotBody["temperature"]
			if tc.wantWire == "" {
				if present {
					t.Errorf("nil temperature sent as %s, want omitted for server default", got)
				}
			} else if !present || string(got) != tc.wantWire {
				t.Errorf("temperature on wire = %s (present=%t), want numeric %s", got, present, tc.wantWire)
			}
			for _, k := range []string{"n_predict", "stop", "model"} {
				if value, present := gotBody[k]; present {
					t.Errorf("unset field %q present on wire: %s (want omitted)", k, value)
				}
			}
		})
	}
}

// ---- Complete: error taxonomy ----

// TestComplete_MalformedEnvelope asserts a 2xx body that will not
// decode as the /completion envelope surfaces as *MalformedResponseError
// (Reason "decode envelope"), and that exactly one HTTP call is made
// — no retry against garbage.
func TestComplete_MalformedEnvelope(t *testing.T) {
	var hits int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{not-json`)
	})
	_, c := newTestServer(t, handler)

	var out completionOutput
	err := c.Complete(context.Background(), CompletionRequest{
		Prompt: "p", Schema: map[string]any{"type": "object"},
	}, &out)
	var m *MalformedResponseError
	if !errors.As(err, &m) {
		t.Fatalf("err = %v (%T), want *MalformedResponseError", err, err)
	}
	if m.Op != "complete" {
		t.Errorf("Op = %q", m.Op)
	}
	if m.Reason != "decode envelope" {
		t.Errorf("Reason = %q, want %q", m.Reason, "decode envelope")
	}
	if !IsMalformedResponse(err) {
		t.Error("IsMalformedResponse returned false")
	}
	if n := atomic.LoadInt32(&hits); n != 1 {
		t.Errorf("hits = %d, want 1 (no retry)", n)
	}
}

// TestComplete_SchemaViolatingContent asserts a valid envelope whose
// `content` string cannot unmarshal into dst surfaces as
// *MalformedResponseError with Reason "unmarshal content into dst".
// This is the GBNF-divergence / schema-mismatch case these tests cover.
func TestComplete_SchemaViolatingContent(t *testing.T) {
	var hits int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		// content decodes as JSON but into the wrong shape for dst.
		writeJSON(w, http.StatusOK, completionResponseWire{
			Content: `{"label":42,"confidence":"not-a-number"}`,
		})
	})
	_, c := newTestServer(t, handler)

	var out completionOutput
	err := c.Complete(context.Background(), CompletionRequest{
		Prompt: "p", Schema: map[string]any{"type": "object"},
	}, &out)
	var m *MalformedResponseError
	if !errors.As(err, &m) {
		t.Fatalf("err = %v (%T), want *MalformedResponseError", err, err)
	}
	if m.Reason != "unmarshal content into dst" {
		t.Errorf("Reason = %q", m.Reason)
	}
	if m.Content == "" {
		t.Error("Content snapshot empty; operators need the raw output for debugging")
	}
	if n := atomic.LoadInt32(&hits); n != 1 {
		t.Errorf("hits = %d, want 1 (no retry on schema violation)", n)
	}
}

// TestComplete_ContentNotJSON covers the "GBNF let a plain string
// through" degenerate case: content is present but not JSON at all.
func TestComplete_ContentNotJSON(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, completionResponseWire{
			Content: "this is not json at all",
		})
	})
	_, c := newTestServer(t, handler)
	var out completionOutput
	err := c.Complete(context.Background(), CompletionRequest{
		Prompt: "p", Schema: map[string]any{"type": "object"},
	}, &out)
	if !IsMalformedResponse(err) {
		t.Fatalf("err = %v, want MalformedResponseError", err)
	}
}

// TestComplete_EmptyContent asserts an envelope-decodable body with
// content="" is *MalformedResponseError (Reason "empty content").
// Distinguishing this from generic decode failure gives operators a
// hint that the server produced a well-formed but empty envelope —
// typically a symptom of hitting n_predict=0 or an EOS at token 0.
func TestComplete_EmptyContent(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, completionResponseWire{Content: ""})
	})
	_, c := newTestServer(t, handler)
	var out completionOutput
	err := c.Complete(context.Background(), CompletionRequest{
		Prompt: "p", Schema: map[string]any{"type": "object"},
	}, &out)
	var m *MalformedResponseError
	if !errors.As(err, &m) {
		t.Fatalf("err = %v (%T), want *MalformedResponseError", err, err)
	}
	if m.Reason != "empty content" {
		t.Errorf("Reason = %q, want %q", m.Reason, "empty content")
	}
}

// TestComplete_HTTP4xx_BackendRejected asserts a 4xx from the server
// surfaces as *BackendRejectedRequestError carrying the exact status
// code — the caller uses this to distinguish caller-side bugs (bad
// schema, oversized prompt) from operational failure.
func TestComplete_HTTP4xx_BackendRejected(t *testing.T) {
	codes := []int{http.StatusBadRequest, http.StatusUnprocessableEntity, http.StatusRequestEntityTooLarge}
	for _, code := range codes {
		t.Run(http.StatusText(code), func(t *testing.T) {
			var hits int32
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&hits, 1)
				writeJSON(w, code, errorResponseWire{
					Error: struct {
						Message string `json:"message"`
						Type    string `json:"type"`
					}{Message: "schema invalid", Type: "invalid_request"},
				})
			})
			_, c := newTestServer(t, handler)

			var out completionOutput
			err := c.Complete(context.Background(), CompletionRequest{
				Prompt: "p", Schema: map[string]any{"type": "object"},
			}, &out)
			var rej *BackendRejectedRequestError
			if !errors.As(err, &rej) {
				t.Fatalf("err = %v (%T), want *BackendRejectedRequestError", err, err)
			}
			if rej.StatusCode != code {
				t.Errorf("StatusCode = %d, want %d", rej.StatusCode, code)
			}
			if rej.Op != "complete" {
				t.Errorf("Op = %q", rej.Op)
			}
			if !IsBackendRejectedRequest(err) {
				t.Error("IsBackendRejectedRequest returned false")
			}
			if IsUnreachable(err) {
				t.Error("4xx classified as unreachable")
			}
			if IsMalformedResponse(err) {
				t.Error("4xx classified as malformed-response")
			}
			// Server error message surfaces in the wrapped err so
			// operator logs read cleanly.
			if !strings.Contains(rej.Error(), "schema invalid") {
				t.Errorf("wrapped error missing server message: %v", rej)
			}
			if n := atomic.LoadInt32(&hits); n != 1 {
				t.Errorf("hits = %d, want 1 (no retry on 4xx)", n)
			}
		})
	}
}

// TestComplete_HTTP5xx_Unreachable asserts a 5xx from the server
// surfaces as *UnreachableError — a 5xx is transient / operational,
// not caller-side.
func TestComplete_HTTP5xx_Unreachable(t *testing.T) {
	codes := []int{http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable}
	for _, code := range codes {
		t.Run(http.StatusText(code), func(t *testing.T) {
			var hits int32
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&hits, 1)
				http.Error(w, "boom", code)
			})
			_, c := newTestServer(t, handler)

			var out completionOutput
			err := c.Complete(context.Background(), CompletionRequest{
				Prompt: "p", Schema: map[string]any{"type": "object"},
			}, &out)
			var un *UnreachableError
			if !errors.As(err, &un) {
				t.Fatalf("err = %v (%T), want *UnreachableError", err, err)
			}
			if un.Op != "complete" {
				t.Errorf("Op = %q", un.Op)
			}
			if IsBackendRejectedRequest(err) {
				t.Error("5xx classified as rejected-request")
			}
			if IsMalformedResponse(err) {
				t.Error("5xx classified as malformed")
			}
			if n := atomic.LoadInt32(&hits); n != 1 {
				t.Errorf("hits = %d, want 1 (no retry on 5xx)", n)
			}
		})
	}
}

// TestComplete_UnreachableServer asserts a dial-refused (server not
// listening) surfaces as *UnreachableError with Op="complete".
func TestComplete_UnreachableServer(t *testing.T) {
	c := unreachableClient(t)
	var out completionOutput
	err := c.Complete(context.Background(), CompletionRequest{
		Prompt: "p", Schema: map[string]any{"type": "object"},
	}, &out)
	var un *UnreachableError
	if !errors.As(err, &un) {
		t.Fatalf("err = %v (%T), want *UnreachableError", err, err)
	}
	if un.Op != "complete" {
		t.Errorf("Op = %q, want complete", un.Op)
	}
}

// TestComplete_ProgrammerErrors verifies local-side input checks
// (missing Prompt, nil Schema, nil dst, empty RawMessage) fail before
// any HTTP call. The handler flags any invocation.
func TestComplete_ProgrammerErrors(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("server should not be called on programmer error")
	})
	_, c := newTestServer(t, handler)
	var out completionOutput
	cases := []struct {
		name string
		req  CompletionRequest
		dst  any
	}{
		{"empty-prompt", CompletionRequest{Schema: map[string]any{"type": "object"}}, &out},
		{"nil-schema", CompletionRequest{Prompt: "p"}, &out},
		{"nil-dst", CompletionRequest{Prompt: "p", Schema: map[string]any{"type": "object"}}, nil},
		{"empty-raw-schema", CompletionRequest{Prompt: "p", Schema: json.RawMessage(nil)}, &out},
		{"empty-byte-schema", CompletionRequest{Prompt: "p", Schema: []byte{}}, &out},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := c.Complete(context.Background(), tc.req, tc.dst); err == nil {
				t.Fatal("Complete returned nil error on programmer input")
			}
		})
	}
}

// TestComplete_ContextCanceled asserts an already-canceled context
// short-circuits (or, if it does reach the server, surfaces as
// unreachable — not rejected-request or malformed).
func TestComplete_ContextCanceled(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	})
	_, c := newTestServer(t, handler)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var out completionOutput
	err := c.Complete(ctx, CompletionRequest{
		Prompt: "p", Schema: map[string]any{"type": "object"},
	}, &out)
	if err == nil {
		t.Fatal("Complete with canceled ctx returned nil error")
	}
	if IsBackendRejectedRequest(err) || IsMalformedResponse(err) {
		t.Errorf("canceled ctx classified incorrectly: %v", err)
	}
}

// ---- New: loopback enforcement ----

// TestNew_AcceptsLoopbackForms pins the loopback spellings the
// constructor accepts. Same rationale as tei/localhost_test.go — a
// regression that stops accepting one silently breaks operator config.
func TestNew_AcceptsLoopbackForms(t *testing.T) {
	cases := []string{
		"http://127.0.0.1:8081",
		"http://127.0.0.1",
		"http://localhost:8081",
		"http://localhost",
		"http://[::1]:8081",
		"http://[::1]",
		"https://127.0.0.1:8443",
	}
	for _, u := range cases {
		t.Run(u, func(t *testing.T) {
			c, err := New(Options{BaseURL: u, RequestTimeout: time.Second})
			if err != nil {
				t.Fatalf("New(%q) = %v", u, err)
			}
			if c == nil {
				t.Fatalf("nil client for %q", u)
			}
		})
	}
}

// TestNew_RejectsNonLoopback verifies non-loopback hosts are refused
// at construction with a loopback-mentioning error, before any dial.
// Uses documentation IPs / invalid TLDs so a bug never reaches real
// external targets.
func TestNew_RejectsNonLoopback(t *testing.T) {
	nonLoopback := []string{
		"http://example.com:8081",
		"http://8.8.8.8:8081",
		"http://192.0.2.1:8081",     // TEST-NET-1
		"http://198.51.100.5:8081",  // TEST-NET-2
		"http://[2001:db8::1]:8081", // IPv6 doc range
		"http://internal.corp.lan",
		"http://not-loopback.invalid",
	}
	for _, u := range nonLoopback {
		t.Run(u, func(t *testing.T) {
			c, err := New(Options{BaseURL: u, RequestTimeout: time.Second})
			if err == nil {
				t.Fatalf("New(%q) succeeded; want loopback error", u)
			}
			if c != nil {
				t.Fatalf("non-nil client on error for %q", u)
			}
			if !strings.Contains(strings.ToLower(err.Error()), "loopback") {
				t.Errorf("error %q does not mention loopback", err)
			}
		})
	}
}

// TestNew_RejectsEmptyAndBadScheme covers the remaining constructor
// validation branches: empty BaseURL, missing host, non-http scheme.
func TestNew_RejectsEmptyAndBadScheme(t *testing.T) {
	cases := []string{
		"",
		"ftp://127.0.0.1",
		"tcp://127.0.0.1:8081",
		"127.0.0.1:8081", // no scheme — url.Parse treats as opaque
		"http://",        // missing host
	}
	for _, u := range cases {
		t.Run(u, func(t *testing.T) {
			if _, err := New(Options{BaseURL: u}); err == nil {
				t.Fatalf("New(%q) succeeded; want error", u)
			}
		})
	}
}

// TestNew_DefaultTimeoutApplied verifies zero RequestTimeout falls
// through to DefaultRequestTimeout. Other HTTP tests set an explicit
// request backstop.
func TestNew_DefaultTimeoutApplied(t *testing.T) {
	c, err := New(Options{BaseURL: "http://127.0.0.1:8081"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.hc == nil || c.hc.Timeout != DefaultRequestTimeout {
		t.Errorf("hc.Timeout = %v, want %v", c.hc.Timeout, DefaultRequestTimeout)
	}
}

// TestNew_HTTPClientOverrideKeepsCallerTimeout verifies a supplied
// *http.Client is used as-is (its own timeout stands; RequestTimeout
// is ignored per the doc comment).
func TestNew_HTTPClientOverrideKeepsCallerTimeout(t *testing.T) {
	hc := &http.Client{Timeout: 42 * time.Second}
	c, err := New(Options{BaseURL: "http://127.0.0.1:8081", HTTPClient: hc, RequestTimeout: time.Second})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.hc != hc {
		t.Errorf("hc = %p, want %p (caller override)", c.hc, hc)
	}
	if c.hc.Timeout != 42*time.Second {
		t.Errorf("timeout = %v, want caller's 42s", c.hc.Timeout)
	}
}

// TestNew_BaseURLTrailingSlashStripped verifies trailing '/' on the
// base URL does not become '//health' or '//completion' on the wire.
func TestNew_BaseURLTrailingSlashStripped(t *testing.T) {
	var gotPath string
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		writeJSON(w, http.StatusOK, healthResponseWire{Status: "ok"})
	})
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	c, err := New(Options{BaseURL: srv.URL + "/", RequestTimeout: time.Minute})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := c.Health(context.Background()); err != nil {
		t.Fatalf("Health: %v", err)
	}
	if gotPath != "/health" {
		t.Errorf("path = %q, want /health (no double-slash)", gotPath)
	}
}

// ---- helpers ----

// unreachableClient returns a client pointed at a loopback port held
// closed until the test ends (closedport.Reserve): any dial gets
// ECONNREFUSED, and no other test's listener can take the port first.
func unreachableClient(t *testing.T) *HTTPClient {
	t.Helper()
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(closedport.Reserve(t)))
	c, err := New(Options{BaseURL: "http://" + addr, RequestTimeout: time.Minute})
	if err != nil {
		t.Fatalf("New(%q): %v", addr, err)
	}
	return c
}
