// TEI HTTP client tests. These pin the wire shape, batch-order
// preservation, decode behaviour, timeout enforcement, and the typed
// error taxonomy (t3.o7w.cc.v8.jp acceptance criteria). Everything
// runs against httptest.Server — the suite MUST pass with no real
// TEI, no GPU, and no external network.
package tei

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit/closedport"
	_ "github.com/gabemahoney/recall/testkit/proctmp" // a private, reaped TMPDIR for this test binary (b.hwb)
)

// newTestServer returns an httptest.Server serving handler and a
// *Client configured against it. The client uses a small default
// request timeout so misbehaving tests fail fast instead of hanging.
func newTestServer(t *testing.T, handler http.Handler) (*httptest.Server, *Client) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	// httptest.NewServer returns URLs like http://127.0.0.1:<port>,
	// which is loopback, so New's loopback guard is satisfied.
	c, err := New(Options{BaseURL: srv.URL, RequestTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("tei.New(%q): %v", srv.URL, err)
	}
	return srv, c
}

// TestEmbed_WireShape_Single pins the /embed request wire shape for
// a single-text call: method POST, path /embed, JSON body of shape
// {"inputs":["..."]}, Content-Type application/json.
func TestEmbed_WireShape_Single(t *testing.T) {
	var (
		gotMethod      string
		gotPath        string
		gotContentType string
		gotBody        embedRequest
	)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotContentType = r.Header.Get("Content-Type")
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
			t.Errorf("decode request body: %v", err)
		}
		writeJSON(w, http.StatusOK, [][]float32{makeVec(1024, 0.1)})
	})
	_, c := newTestServer(t, handler)

	if _, err := c.Embed(context.Background(), []string{"hello"}); err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if gotMethod != http.MethodPost {
		t.Errorf("method = %q, want POST", gotMethod)
	}
	if gotPath != "/embed" {
		t.Errorf("path = %q, want /embed", gotPath)
	}
	if !strings.HasPrefix(gotContentType, "application/json") {
		t.Errorf("Content-Type = %q, want application/json", gotContentType)
	}
	if len(gotBody.Inputs) != 1 || gotBody.Inputs[0] != "hello" {
		t.Errorf("request body inputs = %v, want [\"hello\"]", gotBody.Inputs)
	}
}

// TestEmbed_WireShape_Batch pins the batch request shape: multiple
// inputs are sent in a single POST /embed call, in caller order.
func TestEmbed_WireShape_Batch(t *testing.T) {
	texts := []string{"alpha", "bravo", "charlie", "delta"}
	var gotBody embedRequest
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
			t.Errorf("decode: %v", err)
		}
		out := make([][]float32, len(gotBody.Inputs))
		for i := range out {
			out[i] = makeVec(1024, float32(i)*0.01)
		}
		writeJSON(w, http.StatusOK, out)
	})
	_, c := newTestServer(t, handler)

	if _, err := c.Embed(context.Background(), texts); err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if len(gotBody.Inputs) != len(texts) {
		t.Fatalf("inputs len = %d, want %d", len(gotBody.Inputs), len(texts))
	}
	for i, w := range texts {
		if gotBody.Inputs[i] != w {
			t.Errorf("input[%d] = %q, want %q", i, gotBody.Inputs[i], w)
		}
	}
}

// TestEmbed_DecodeAndBatchOrder verifies the client returns the
// server's rows in the same order the server sends them, and that
// vectors round-trip byte-for-byte.
func TestEmbed_DecodeAndBatchOrder(t *testing.T) {
	rows := [][]float32{
		{1, 0, 0, 0},
		{0, 1, 0, 0},
		{0, 0, 1, 0},
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, rows)
	})
	_, c := newTestServer(t, handler)

	got, err := c.Embed(context.Background(), []string{"a", "b", "c"})
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if len(got) != len(rows) {
		t.Fatalf("got %d rows, want %d", len(got), len(rows))
	}
	for i := range rows {
		if len(got[i]) != len(rows[i]) {
			t.Fatalf("row %d dim = %d, want %d", i, len(got[i]), len(rows[i]))
		}
		for j := range rows[i] {
			if got[i][j] != rows[i][j] {
				t.Errorf("row %d col %d = %v, want %v", i, j, got[i][j], rows[i][j])
			}
		}
	}
}

// TestEmbedOne_UnwrapsSingleRow ensures the query-hot-path convenience
// returns the first (and only) row.
func TestEmbedOne_UnwrapsSingleRow(t *testing.T) {
	want := []float32{0.5, -0.5, 0.25}
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, [][]float32{want})
	})
	_, c := newTestServer(t, handler)

	got, err := c.EmbedOne(context.Background(), "solo")
	if err != nil {
		t.Fatalf("EmbedOne: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("dim = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("[%d] = %v, want %v", i, got[i], want[i])
		}
	}
}

// TestEmbed_HTTP4xx_RejectedInput asserts a 4xx response surfaces as
// *core.BackendRejectedInputError carrying the status code — the
// worker/query path uses this to distinguish "bug in our request"
// from "backend is down".
func TestEmbed_HTTP4xx_RejectedInput(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusBadRequest, errorResponse{
			Error: "input too long", ErrorType: "validation",
		})
	})
	_, c := newTestServer(t, handler)

	_, err := c.Embed(context.Background(), []string{"nope"})
	var rej *core.BackendRejectedInputError
	if !errors.As(err, &rej) {
		t.Fatalf("err = %v (%T), want *core.BackendRejectedInputError", err, err)
	}
	if rej.StatusCode != http.StatusBadRequest {
		t.Errorf("StatusCode = %d, want %d", rej.StatusCode, http.StatusBadRequest)
	}
	if rej.Op != "embed" {
		t.Errorf("Op = %q, want %q", rej.Op, "embed")
	}
	if core.IsBackendUnreachable(err) {
		t.Error("4xx classified as unreachable; must be rejected-input")
	}
	if !core.IsBackendRejectedInput(err) {
		t.Error("IsBackendRejectedInput returned false for 4xx")
	}
}

// TestEmbed_HTTP5xx_Unreachable asserts a 5xx response surfaces as
// *core.BackendUnreachableError — the 5xx is treated as a transient
// operational failure rather than a caller bug.
func TestEmbed_HTTP5xx_Unreachable(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	_, c := newTestServer(t, handler)

	_, err := c.Embed(context.Background(), []string{"x"})
	var un *core.BackendUnreachableError
	if !errors.As(err, &un) {
		t.Fatalf("err = %v (%T), want *core.BackendUnreachableError", err, err)
	}
	if un.Op != "embed" {
		t.Errorf("Op = %q, want %q", un.Op, "embed")
	}
	if !core.IsBackendUnreachable(err) {
		t.Error("IsBackendUnreachable returned false for 5xx")
	}
	if core.IsBackendRejectedInput(err) {
		t.Error("5xx classified as rejected-input; must be unreachable")
	}
}

// TestEmbed_MalformedJSON asserts an unparseable success body is a
// distinct BackendRejectedInputError (the backend replied "OK" but
// with garbage — the caller cannot recover by retrying).
func TestEmbed_MalformedJSON(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{not-json:::`)
	})
	_, c := newTestServer(t, handler)

	_, err := c.Embed(context.Background(), []string{"x"})
	var rej *core.BackendRejectedInputError
	if !errors.As(err, &rej) {
		t.Fatalf("err = %v (%T), want *core.BackendRejectedInputError", err, err)
	}
	if rej.StatusCode != 0 {
		t.Errorf("malformed-body StatusCode = %d, want 0 (non-HTTP rejection)", rej.StatusCode)
	}
	if core.IsBackendUnreachable(err) {
		t.Error("malformed JSON classified as unreachable; must be rejected-input")
	}
}

// TestEmbed_RowCountMismatch (a "wrong-dimension" style shape error:
// the server returned the wrong number of rows for the batch)
// surfaces as BackendRejectedInputError, distinct from unreachable.
func TestEmbed_RowCountMismatch(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// Client sent 3 inputs, server replies with 2 rows.
		writeJSON(w, http.StatusOK, [][]float32{{1}, {2}})
	})
	_, c := newTestServer(t, handler)

	_, err := c.Embed(context.Background(), []string{"a", "b", "c"})
	var rej *core.BackendRejectedInputError
	if !errors.As(err, &rej) {
		t.Fatalf("err = %v (%T), want *core.BackendRejectedInputError", err, err)
	}
	if !strings.Contains(rej.Err.Error(), "2 vectors") &&
		!strings.Contains(rej.Err.Error(), "sent 3") {
		t.Errorf("error message missing count detail: %v", rej.Err)
	}
	if core.IsBackendUnreachable(err) {
		t.Error("row-count mismatch classified as unreachable")
	}
}

// TestEmbed_ConnectionRefused asserts a client pointed at a closed
// port surfaces as *core.BackendUnreachableError (dial failure) —
// distinct from the JSON / status paths above.
func TestEmbed_ConnectionRefused(t *testing.T) {
	// The port is held closed until the test ends (closedport.Reserve,
	// b.zjo): a dial is refused at once, and no other test's listener
	// can take the port first.
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(closedport.Reserve(t)))

	c, err := New(Options{
		BaseURL:        "http://" + addr,
		RequestTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = c.Embed(context.Background(), []string{"x"})
	var un *core.BackendUnreachableError
	if !errors.As(err, &un) {
		t.Fatalf("err = %v (%T), want *core.BackendUnreachableError", err, err)
	}
	if un.Op != "embed" {
		t.Errorf("Op = %q, want %q", un.Op, "embed")
	}
	if core.IsBackendRejectedInput(err) {
		t.Error("connection-refused classified as rejected-input; must be unreachable")
	}
}

// TestEmbed_TimeoutHonored pins that a stalling server does not
// exceed the configured RequestTimeout. Uses a very short timeout so
// the test is quick; the stalling handler blocks until the test
// finishes.
func TestEmbed_TimeoutHonored(t *testing.T) {
	// Cleanup order matters: t.Cleanup is LIFO, so register srv.Close
	// FIRST (runs last) and close(stop) AFTER (runs first) — otherwise
	// httptest.Server.Close would block waiting for the stalled handler
	// to release the connection before the stop signal ever fires.
	stop := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-stop:
		case <-r.Context().Done():
		}
	})
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(stop) })

	c, err := New(Options{BaseURL: srv.URL, RequestTimeout: 150 * time.Millisecond})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	start := time.Now()
	_, err = c.Embed(context.Background(), []string{"stall"})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("Embed returned nil error against stalling server")
	}
	// http.Client's Timeout expresses itself as a URL/transport error;
	// the client wraps that in BackendUnreachableError.
	var un *core.BackendUnreachableError
	if !errors.As(err, &un) {
		t.Fatalf("err = %v (%T), want *core.BackendUnreachableError (timeout)", err, err)
	}
	// Ceiling gives generous room for scheduling jitter on a busy CI
	// box while still catching a client that ignores the timeout.
	if elapsed > 2*time.Second {
		t.Errorf("Embed took %v, want <= 2s (timeout 150ms)", elapsed)
	}
}

// TestProbe_WireShape pins Probe's wire behaviour: GET /info, then
// POST /embed once for dimension measurement. The returned
// ProbeResult carries the model_id verbatim and the dimension the
// backend actually produced.
func TestProbe_WireShape(t *testing.T) {
	var (
		gotInfo  int
		gotEmbed int
		lastPath string
	)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastPath = r.URL.Path
		switch r.URL.Path {
		case "/info":
			if r.Method != http.MethodGet {
				t.Errorf("/info method = %q, want GET", r.Method)
			}
			gotInfo++
			writeJSON(w, http.StatusOK, infoResponse{ModelID: "Qwen/Qwen3-Embedding-0.6B"})
		case "/embed":
			if r.Method != http.MethodPost {
				t.Errorf("/embed method = %q, want POST", r.Method)
			}
			gotEmbed++
			writeJSON(w, http.StatusOK, [][]float32{makeVec(1024, 0.01)})
		default:
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
	})
	_, c := newTestServer(t, handler)

	got, err := c.Probe(context.Background())
	if err != nil {
		t.Fatalf("Probe: %v (last path %q)", err, lastPath)
	}
	if gotInfo != 1 {
		t.Errorf("/info call count = %d, want 1", gotInfo)
	}
	if gotEmbed != 1 {
		t.Errorf("/embed call count = %d, want 1 (dimension measurement)", gotEmbed)
	}
	if got.ModelID != "Qwen/Qwen3-Embedding-0.6B" {
		t.Errorf("ModelID = %q, want Qwen3", got.ModelID)
	}
	if got.Dim != 1024 {
		t.Errorf("Dim = %d, want 1024", got.Dim)
	}
}

// TestProbe_NonStandardDimNotRejected asserts Probe reports the
// measured dimension AS-IS even when it disagrees with 1024. The
// dimension-mismatch refusal is owned by the E15 config loader
// (t3.o7w.zn.3b.fy) — Probe here just reports.
func TestProbe_NonStandardDimNotRejected(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/info":
			writeJSON(w, http.StatusOK, infoResponse{ModelID: "weird-model"})
		case "/embed":
			writeJSON(w, http.StatusOK, [][]float32{makeVec(768, 0.1)})
		}
	})
	_, c := newTestServer(t, handler)

	got, err := c.Probe(context.Background())
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if got.Dim != 768 {
		t.Errorf("Dim = %d, want 768 (Probe must report as-is)", got.Dim)
	}
	if got.ModelID != "weird-model" {
		t.Errorf("ModelID = %q, want weird-model", got.ModelID)
	}
}

// TestProbe_MissingModelID asserts a /info payload without model_id
// is a rejected-input error (backend spoke, but shape is wrong).
func TestProbe_MissingModelID(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/info" {
			writeJSON(w, http.StatusOK, map[string]string{"other": "value"})
			return
		}
		writeJSON(w, http.StatusOK, [][]float32{makeVec(1024, 0)})
	})
	_, c := newTestServer(t, handler)
	_, err := c.Probe(context.Background())
	if !core.IsBackendRejectedInput(err) {
		t.Fatalf("err = %v; want BackendRejectedInputError", err)
	}
}

// TestProbe_InfoUnreachable asserts /info connection refused surfaces
// as BackendUnreachableError with Op="probe". The port is held closed
// until the test ends (closedport.Reserve, b.zjo).
func TestProbe_InfoUnreachable(t *testing.T) {
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(closedport.Reserve(t)))

	c, err := New(Options{BaseURL: "http://" + addr, RequestTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = c.Probe(context.Background())
	var un *core.BackendUnreachableError
	if !errors.As(err, &un) {
		t.Fatalf("err = %v (%T), want *core.BackendUnreachableError", err, err)
	}
	if un.Op != "probe" {
		t.Errorf("Op = %q, want %q", un.Op, "probe")
	}
}

// TestEmbed_EmptyInputIsProgrammerError verifies the client rejects
// an empty batch locally rather than shipping it to TEI. Not a
// backend error class — a plain error is fine.
func TestEmbed_EmptyInputIsProgrammerError(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("server should not be called for empty input")
	})
	_, c := newTestServer(t, handler)
	if _, err := c.Embed(context.Background(), nil); err == nil {
		t.Fatal("Embed(nil) returned nil error")
	}
	if core.IsBackendUnreachable(nil) || core.IsBackendRejectedInput(nil) {
		t.Fatal("Is-helpers should return false for nil error")
	}
}

// TestEmbed_ContextCanceled asserts an already-canceled context
// short-circuits without touching the server (or, if it does touch
// the server, surfaces as unreachable — not rejected-input).
func TestEmbed_ContextCanceled(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	})
	_, c := newTestServer(t, handler)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.Embed(ctx, []string{"x"})
	if err == nil {
		t.Fatal("Embed with canceled ctx returned nil error")
	}
	if core.IsBackendRejectedInput(err) {
		t.Errorf("canceled ctx classified as rejected-input: %v", err)
	}
}

// --- helpers ---

// writeJSON serialises v as JSON and writes it with status. Test-only.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// makeVec returns a float32 slice of length n with a caller-supplied
// base value so different rows are trivially distinguishable.
func makeVec(n int, base float32) []float32 {
	v := make([]float32, n)
	for i := range v {
		v[i] = base + float32(i)*1e-6
	}
	return v
}

// Compile-time assertion the exported Client is what we test.
var _ = fmt.Sprintf
