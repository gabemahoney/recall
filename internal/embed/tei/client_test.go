// TEI HTTP client tests. These pin the wire shape, batch-order
// preservation, decode behaviour, timeout enforcement, and the typed
// error taxonomy (t3.o7w.cc.v8.jp acceptance criteria), and the
// "truncate" field that only no-truncation calls send (SR-10.8,
// SR-15.1), byte for byte. Everything runs against httptest.Server —
// the suite MUST pass with no real TEI, no GPU, and no external
// network.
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
	"sync"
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

// wireBatch is the batch input the wire tests send. It carries a quote
// and HTML-special characters so the byte-exact bodies below also pin
// the encoder's escaping, not only the field set.
var wireBatch = []string{"alpha", `say "hi"`, "a<b>&c", "delta"}

// wireBatchInputs is wireBatch's "inputs" array as the client has
// always encoded it (encoding/json, HTML escaping on, no trailing
// newline).
const wireBatchInputs = `["alpha","say \"hi\"","a` + "\\u003cb\\u003e\\u0026" + `c","delta"]`

// TestEmbed_WireShape pins every /embed request Embed and EmbedOne
// send, byte for byte (SR-10.8, SR-15.1). A plain call's body is the
// pre-truncate-field encoding {"inputs":[...]} exactly; a call whose
// context carries core.WithNoTruncation adds only "truncate":false.
// Method, path and headers are the same in both forms. Bodies are
// compared raw, never decoded, so an extra field cannot hide.
func TestEmbed_WireShape(t *testing.T) {
	embed := func(texts ...string) func(context.Context, *Client) error {
		return func(ctx context.Context, c *Client) error {
			_, err := c.Embed(ctx, texts)
			return err
		}
	}
	embedOne := func(ctx context.Context, c *Client) error {
		_, err := c.EmbedOne(ctx, "solo")
		return err
	}
	cases := []struct {
		name     string
		noTrunc  bool
		call     func(context.Context, *Client) error
		wantBody string
	}{
		{"Embed single, plain", false, embed("hello"), `{"inputs":["hello"]}`},
		{"Embed single, no truncation", true, embed("hello"), `{"inputs":["hello"],"truncate":false}`},
		{"Embed batch, plain", false, embed(wireBatch...), `{"inputs":` + wireBatchInputs + `}`},
		{"Embed batch, no truncation", true, embed(wireBatch...), `{"inputs":` + wireBatchInputs + `,"truncate":false}`},
		{"EmbedOne, plain", false, embedOne, `{"inputs":["solo"]}`},
		{"EmbedOne, no truncation", true, embedOne, `{"inputs":["solo"],"truncate":false}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, requests := newCaptureServer(t)
			ctx := context.Background()
			if tc.noTrunc {
				ctx = core.WithNoTruncation(ctx)
			}
			if err := tc.call(ctx, c); err != nil {
				t.Fatalf("call: %v", err)
			}
			got := requests()
			if len(got) != 1 {
				t.Fatalf("server saw %d requests, want 1: %+v", len(got), got)
			}
			assertEmbedRequest(t, got[0], tc.wantBody)
		})
	}
}

// TestEmbed_NoTruncation_MixedOnOneClient pins that the truncate field
// follows each call's own context on a shared client: a no-truncation
// call followed by a plain one, and the reverse, each send their own
// form, so no choice sticks to the client between calls.
func TestEmbed_NoTruncation_MixedOnOneClient(t *testing.T) {
	c, requests := newCaptureServer(t)
	plain := context.Background()
	marked := core.WithNoTruncation(plain)
	steps := []struct {
		ctx      context.Context
		one      bool // EmbedOne rather than Embed
		text     string
		wantBody string
	}{
		{marked, false, "first", `{"inputs":["first"],"truncate":false}`},
		{plain, false, "second", `{"inputs":["second"]}`},
		{marked, true, "third", `{"inputs":["third"],"truncate":false}`},
		{plain, true, "fourth", `{"inputs":["fourth"]}`},
		{plain, false, "fifth", `{"inputs":["fifth"]}`},
		{marked, false, "sixth", `{"inputs":["sixth"],"truncate":false}`},
	}
	for i, s := range steps {
		var err error
		if s.one {
			_, err = c.EmbedOne(s.ctx, s.text)
		} else {
			_, err = c.Embed(s.ctx, []string{s.text})
		}
		if err != nil {
			t.Fatalf("step %d (%q): %v", i, s.text, err)
		}
	}
	got := requests()
	if len(got) != len(steps) {
		t.Fatalf("server saw %d requests, want %d", len(got), len(steps))
	}
	for i, s := range steps {
		assertEmbedRequest(t, got[i], s.wantBody)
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
// *core.BackendRejectedInputError carrying the status code and the
// server's message, with no vectors — the worker/query path uses this
// to distinguish "bug in our request" from "backend is down". The 422
// cases are TEI's answer to an over-limit input on a no-truncation
// call (SR-10.8): its Validation envelope, refusing the whole request.
func TestEmbed_HTTP4xx_RejectedInput(t *testing.T) {
	embed := func(ctx context.Context, c *Client) (bool, error) {
		vecs, err := c.Embed(ctx, []string{"over-limit input"})
		return vecs != nil, err
	}
	embedOne := func(ctx context.Context, c *Client) (bool, error) {
		vec, err := c.EmbedOne(ctx, "over-limit input")
		return vec != nil, err
	}
	validation422 := errorResponse{
		Error:     "Input validation error: `inputs` must have less than 512 tokens. Given: 4096",
		ErrorType: "Validation",
	}
	cases := []struct {
		name     string
		noTrunc  bool
		call     func(context.Context, *Client) (gotVectors bool, err error)
		status   int
		envelope errorResponse
	}{
		{"400, plain Embed", false, embed, http.StatusBadRequest,
			errorResponse{Error: "input too long", ErrorType: "validation"}},
		{"422 Validation, no-truncation Embed", true, embed, http.StatusUnprocessableEntity, validation422},
		{"422 Validation, no-truncation EmbedOne", true, embedOne, http.StatusUnprocessableEntity, validation422},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				writeJSON(w, tc.status, tc.envelope)
			})
			_, c := newTestServer(t, handler)
			ctx := context.Background()
			if tc.noTrunc {
				ctx = core.WithNoTruncation(ctx)
			}

			gotVectors, err := tc.call(ctx, c)
			if gotVectors {
				t.Error("rejected call returned vectors; want none")
			}
			var rej *core.BackendRejectedInputError
			if !errors.As(err, &rej) {
				t.Fatalf("err = %v (%T), want *core.BackendRejectedInputError", err, err)
			}
			if rej.StatusCode != tc.status {
				t.Errorf("StatusCode = %d, want %d", rej.StatusCode, tc.status)
			}
			if rej.Op != "embed" {
				t.Errorf("Op = %q, want %q", rej.Op, "embed")
			}
			if !strings.Contains(err.Error(), tc.envelope.Error) {
				t.Errorf("err = %q, want it to carry the server's message %q", err, tc.envelope.Error)
			}
			if core.IsBackendUnreachable(err) {
				t.Error("4xx classified as unreachable; must be rejected-input")
			}
			if !core.IsBackendRejectedInput(err) {
				t.Error("IsBackendRejectedInput returned false for 4xx")
			}
		})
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
// exceed the configured RequestTimeout, for a plain call and for a
// no-truncation call alike (the option changes only the body). Uses a
// very short timeout so the test is quick; the stalling handler blocks
// until the subtest finishes.
func TestEmbed_TimeoutHonored(t *testing.T) {
	for _, tc := range []struct {
		name    string
		noTrunc bool
	}{
		{"plain", false},
		{"no truncation", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Cleanup order matters: t.Cleanup is LIFO, so register
			// srv.Close FIRST (runs last) and close(stop) AFTER (runs
			// first) — otherwise httptest.Server.Close would block
			// waiting for the stalled handler to release the connection
			// before the stop signal ever fires.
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
			ctx := context.Background()
			if tc.noTrunc {
				ctx = core.WithNoTruncation(ctx)
			}
			start := time.Now()
			_, err = c.Embed(ctx, []string{"stall"})
			elapsed := time.Since(start)
			if err == nil {
				t.Fatal("Embed returned nil error against stalling server")
			}
			// http.Client's Timeout expresses itself as a URL/transport
			// error reporting Timeout(); the client wraps that in
			// BackendUnreachableError.
			var un *core.BackendUnreachableError
			if !errors.As(err, &un) {
				t.Fatalf("err = %v (%T), want *core.BackendUnreachableError (timeout)", err, err)
			}
			var ne net.Error
			if !errors.As(un.Err, &ne) || !ne.Timeout() {
				t.Errorf("underlying err = %v (%T), want a net.Error reporting Timeout()", un.Err, un.Err)
			}
			// Ceiling gives generous room for scheduling jitter on a busy
			// CI box while still catching a client that ignores the
			// timeout.
			if elapsed > 2*time.Second {
				t.Errorf("Embed took %v, want <= 2s (timeout 150ms)", elapsed)
			}
		})
	}
}

// TestNew_DefaultRequestTimeout pins the 15 s default round-trip
// budget, which no-truncation calls share with every other call, and
// that New installs it when RequestTimeout is unset or non-positive.
// New never dials, so the placeholder port is never contacted.
func TestNew_DefaultRequestTimeout(t *testing.T) {
	if DefaultRequestTimeout != 15*time.Second {
		t.Errorf("DefaultRequestTimeout = %v, want 15s", DefaultRequestTimeout)
	}
	for _, to := range []time.Duration{0, -time.Second} {
		c, err := New(Options{BaseURL: "http://127.0.0.1:9", RequestTimeout: to})
		if err != nil {
			t.Fatalf("New(RequestTimeout=%v): %v", to, err)
		}
		if c.hc.Timeout != DefaultRequestTimeout {
			t.Errorf("RequestTimeout=%v: client timeout = %v, want %v", to, c.hc.Timeout, DefaultRequestTimeout)
		}
	}
}

// Health reads validated metadata without submitting inference; startup's
// Probe still measures the dimension (TestProbe_WireShape below).
func TestHealth_WireShape(t *testing.T) {
	c, requests := newCaptureServer(t)
	if err := c.Health(context.Background()); err != nil {
		t.Fatalf("Health: %v", err)
	}
	reqs := requests()
	if len(reqs) != 1 {
		t.Fatalf("Health sent %d requests, want only GET /info: %+v", len(reqs), reqs)
	}
	got := reqs[0]
	if got.Method != http.MethodGet || got.Path != "/info" || got.Accept != "application/json" || got.Body != "" {
		t.Errorf("Health request = %+v, want GET /info with JSON Accept and empty body", got)
	}
}

func TestHealth_InfoValidation(t *testing.T) {
	for _, tc := range []struct {
		name        string
		status      int
		body        string
		unreachable bool
	}{
		{"backend outage", http.StatusServiceUnavailable, `{"error":"unavailable"}`, true},
		{"rejected metadata request", http.StatusForbidden, `{"error":"forbidden"}`, false},
		{"malformed metadata", http.StatusOK, `{`, false},
		{"missing model identity", http.StatusOK, `{"max_input_length":512}`, false},
		{"empty model identity", http.StatusOK, `{"model_id":""}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, c := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/info" {
					t.Errorf("invalid metadata must not submit inference: %s", r.URL.Path)
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			err := c.Health(context.Background())
			if tc.unreachable {
				var backend *core.BackendUnreachableError
				if !errors.As(err, &backend) || backend.Op != "health" {
					t.Fatalf("Health error = %v, want BackendUnreachableError with health operation", err)
				}
			} else {
				var rejected *core.BackendRejectedInputError
				if !errors.As(err, &rejected) || rejected.Op != "health" {
					t.Fatalf("Health error = %v, want BackendRejectedInputError with health operation", err)
				}
			}
		})
	}
}

// TestProbe_WireShape pins Probe's wire behaviour: GET /info with no
// body, then exactly one POST /embed for dimension measurement whose
// raw body is {"inputs":["probe"]}, byte-identical to before the
// truncate field existed (SR-15.1). Probe never sends the field, even
// when its context carries core.WithNoTruncation. The returned
// ProbeResult carries the model_id verbatim and the dimension the
// backend actually produced.
func TestProbe_WireShape(t *testing.T) {
	for _, tc := range []struct {
		name    string
		noTrunc bool
	}{
		{"plain context", false},
		{"no-truncation context", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, requests := newCaptureServer(t)
			ctx := context.Background()
			if tc.noTrunc {
				ctx = core.WithNoTruncation(ctx)
			}

			got, err := c.Probe(ctx)
			if err != nil {
				t.Fatalf("Probe: %v", err)
			}
			reqs := requests()
			if len(reqs) != 2 {
				t.Fatalf("server saw %d requests, want 2 (/info then /embed): %+v", len(reqs), reqs)
			}
			info := reqs[0]
			if info.Method != http.MethodGet || info.Path != "/info" {
				t.Errorf("first request = %s %s, want GET /info", info.Method, info.Path)
			}
			if info.Accept != "application/json" {
				t.Errorf("/info Accept = %q, want application/json", info.Accept)
			}
			if info.Body != "" {
				t.Errorf("/info body = %q, want empty", info.Body)
			}
			assertEmbedRequest(t, reqs[1], `{"inputs":["probe"]}`)
			if got.ModelID != captureModelID {
				t.Errorf("ModelID = %q, want %q", got.ModelID, captureModelID)
			}
			if got.Dim != 1024 {
				t.Errorf("Dim = %d, want 1024", got.Dim)
			}
		})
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

// captureModelID is the model id newCaptureServer's /info reports.
const captureModelID = "Qwen/Qwen3-Embedding-0.6B"

// capturedRequest is one request as it arrived on the wire. Body is
// the raw bytes, never decoded into embedRequest, so a field the
// client should not send cannot hide.
type capturedRequest struct {
	Method, Path, ContentType, Accept, Body string
}

// newCaptureServer starts a test TEI that records every request in
// arrival order. /info answers captureModelID; /embed answers one
// 1024-dim row per input. requests returns a copy of the record.
func newCaptureServer(t *testing.T) (c *Client, requests func() []capturedRequest) {
	t.Helper()
	var (
		mu  sync.Mutex
		got []capturedRequest
	)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}
		mu.Lock()
		got = append(got, capturedRequest{
			Method:      r.Method,
			Path:        r.URL.Path,
			ContentType: r.Header.Get("Content-Type"),
			Accept:      r.Header.Get("Accept"),
			Body:        string(raw),
		})
		mu.Unlock()
		switch r.URL.Path {
		case "/info":
			writeJSON(w, http.StatusOK, infoResponse{ModelID: captureModelID})
		case "/embed":
			// Decoded only to size the reply; assertions use the raw body.
			var req embedRequest
			if err := json.Unmarshal(raw, &req); err != nil {
				t.Errorf("decode /embed body %q: %v", raw, err)
			}
			out := make([][]float32, len(req.Inputs))
			for i := range out {
				out[i] = makeVec(1024, float32(i)*0.01)
			}
			writeJSON(w, http.StatusOK, out)
		default:
			t.Errorf("unexpected path: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	_, c = newTestServer(t, handler)
	return c, func() []capturedRequest {
		mu.Lock()
		defer mu.Unlock()
		return append([]capturedRequest(nil), got...)
	}
}

// assertEmbedRequest checks one captured request is POST /embed with
// JSON Content-Type and Accept headers and exactly wantBody as its body.
func assertEmbedRequest(t *testing.T, got capturedRequest, wantBody string) {
	t.Helper()
	if got.Method != http.MethodPost || got.Path != "/embed" {
		t.Errorf("request = %s %s, want POST /embed", got.Method, got.Path)
	}
	if got.ContentType != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got.ContentType)
	}
	if got.Accept != "application/json" {
		t.Errorf("Accept = %q, want application/json", got.Accept)
	}
	if got.Body != wantBody {
		t.Errorf("body =\n  %s\nwant\n  %s", got.Body, wantBody)
	}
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
