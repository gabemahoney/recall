package acceptance

// Shared REST-client-over-loopback-TCP helpers for the E10 Task 3 REST
// acceptance suites (t3.o7w.w7.ox.88 — endpoint behavior;
// t3.o7w.w7.ox.qi — loopback-only enforcement). Owned by tw-endpoints;
// the sibling loopback suite is dial-level and may not consume any of
// these — kept exported by test-visibility only.
//
// The helpers layer on top of serve_lifecycle_test.go's binary harness
// (requireRecallBin / startServe / prepareStateDir / pickFreePort /
// waitForReadiness). startServe now allocates the MCP port internally
// and hands back its loopback base URL; waitForReadiness probes that
// URL at the HTTP level, which the SDK handler answers. What they add:
//
//   - startRESTServe: launch `recall serve` against a testkit-seeded
//     state dir, wait for both surfaces to be reachable, hand back a
//     restTest carrying the loopback base URL, an http.Client keyed to
//     that base, and the subprocess handle. t.Cleanup drives SIGTERM
//     teardown identically to the MCP helpers.
//
//   - restJSON / restRequest: minimal wire helpers that marshal a body,
//     do the round-trip, and hand back status code, the raw response
//     headers, and the (already-drained) response bytes. Test code
//     asserts on the response envelope directly — the helpers do NOT
//     decode into typed shapes so a codec regression is observable at
//     the wire.
//
//   - decodeErrorField / decodePageBody / decodeAnnotateBody: small
//     decoders for the two response shapes the surface emits. Kept
//     private to test code.
//
// State-dir seeding mirrors mcp_helpers_test.go: testkit.Load, then
// h.Close BEFORE the subprocess launches so SQLite is not double-opened.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/rest"
	"github.com/gabemahoney/recall/testkit"
)

// restTest bundles the transport-layer artifacts a REST endpoint test
// needs. Fields are exported so a failing test can, e.g., dump the
// subprocess's captured output from within an assertion helper.
type restTest struct {
	StateDir string
	MCPURL   string
	BaseURL  string
	Client   *http.Client
	Cmd      *exec.Cmd
	Output   *safeBuffer
}

// restRequestTimeout bounds a single REST round-trip. Generous enough
// that a cold `-race` binary + one-time index warm-up on a shared CI
// runner will not flake, tight enough to catch a genuinely wedged
// handler.
const restRequestTimeout = 10 * time.Second

// restSubprocessShutdown bounds the teardown Wait after SIGTERM.
// Mirrors mcpSubprocessShutdown's intent.
const restSubprocessShutdown = 15 * time.Second

// startRESTServe launches `recall serve` against a testkit-prepared
// state dir, waits for both surfaces to come up, and returns a
// restTest carrying an http.Client + loopback base URL ready to issue
// requests against the two /v1/ routes. t.Cleanup tears down the
// subprocess.
func startRESTServe(t *testing.T, opts ...testkit.Options) *restTest {
	t.Helper()
	h := testkit.Load(t, opts...)
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	stateDir := h.StateDir

	restPort := pickFreePort(t)

	// Detached ctx: shutdown is driven by t.Cleanup via SIGTERM so an
	// in-flight request cannot race a parent-ctx cancel. startServe
	// picks the MCP port itself and returns its loopback base URL.
	cmd, buf, _, mcpURL := startServe(t, context.Background(), stateDir, restPort)

	if err := waitForReadiness(restPort, mcpURL, serveReadinessTimeout); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("%v\n--- subprocess output ---\n%s", err, buf.String())
	}

	rt := &restTest{
		StateDir: stateDir,
		MCPURL:   mcpURL,
		BaseURL:  fmt.Sprintf("http://127.0.0.1:%d", restPort),
		Client:   &http.Client{Timeout: restRequestTimeout},
		Cmd:      cmd,
		Output:   buf,
	}
	t.Cleanup(func() { rt.teardown(t) })
	return rt
}

// teardown sends SIGTERM and waits, mirroring the MCP helper's
// bounded-wait discipline.
func (rt *restTest) teardown(t *testing.T) {
	t.Helper()
	if rt.Cmd == nil || rt.Cmd.ProcessState != nil {
		return
	}
	_ = rt.Cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan error, 1)
	go func() { done <- rt.Cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(restSubprocessShutdown):
		_ = rt.Cmd.Process.Kill()
		<-done
		t.Logf("rest subprocess did not exit within %s; killed\n--- subprocess output ---\n%s",
			restSubprocessShutdown, rt.Output.String())
	}
}

// restResponse is a helper carrying the fields tests want to inspect
// after a round-trip. Body is fully drained so callers can re-parse it
// multiple times without racing the transport.
type restResponse struct {
	Status int
	Header http.Header
	Body   []byte
}

// restJSON marshals body as JSON and POSTs it to path (relative to the
// server's base URL). The rawBody escape hatch (via restRaw) covers the
// malformed-JSON / empty-body tests.
func restJSON(t *testing.T, rt *restTest, path string, body interface{}) restResponse {
	t.Helper()
	buf, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal request body: %v", err)
	}
	return restRaw(t, rt, http.MethodPost, path, buf, "application/json")
}

// restRaw is the single wire helper the other REST test helpers wrap.
// The method, body bytes, and Content-Type are pass-through so a test
// can drive an unusual case (empty body, wrong verb, garbage JSON)
// through the same code path a happy-path call would.
func restRaw(t *testing.T, rt *restTest, method, path string, body []byte, contentType string) restResponse {
	t.Helper()
	var reqBody io.Reader
	if body != nil {
		reqBody = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, rt.BaseURL+path, reqBody)
	if err != nil {
		t.Fatalf("build %s %s request: %v", method, path, err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := rt.Client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v\n--- subprocess output ---\n%s",
			method, path, err, rt.Output.String())
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s %s body: %v", method, path, err)
	}
	return restResponse{
		Status: resp.StatusCode,
		Header: resp.Header.Clone(),
		Body:   out,
	}
}

// decodeErrorField pulls the "error" string out of a JSON error
// envelope. A missing / non-string value is a test failure — every
// non-2xx response on this surface is contract-obligated to carry it.
func decodeErrorField(t *testing.T, r restResponse) string {
	t.Helper()
	if ct := r.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q; want application/json", ct)
	}
	var env struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(r.Body, &env); err != nil {
		t.Fatalf("decode error envelope (status=%d): %v\n--- body ---\n%s",
			r.Status, err, string(r.Body))
	}
	if env.Error == "" {
		t.Fatalf("error envelope has empty error field (status=%d): %s",
			r.Status, string(r.Body))
	}
	return env.Error
}

// decodePageBody decodes a 200 response body as a *core.Page. Content-
// Type is asserted here so every happy-path caller inherits the pin.
func decodePageBody(t *testing.T, r restResponse) *core.Page {
	t.Helper()
	if r.Status != http.StatusOK {
		t.Fatalf("expected 200; got %d\n--- body ---\n%s", r.Status, string(r.Body))
	}
	if ct := r.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q; want application/json", ct)
	}
	var page core.Page
	if err := json.Unmarshal(r.Body, &page); err != nil {
		t.Fatalf("decode page: %v\n--- body ---\n%s", err, string(r.Body))
	}
	return &page
}

// decodeAnnotateBody decodes a 200 annotate response.
func decodeAnnotateBody(t *testing.T, r restResponse) core.AnnotateResult {
	t.Helper()
	if r.Status != http.StatusOK {
		t.Fatalf("expected 200; got %d\n--- body ---\n%s", r.Status, string(r.Body))
	}
	if ct := r.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q; want application/json", ct)
	}
	var res core.AnnotateResult
	if err := json.Unmarshal(r.Body, &res); err != nil {
		t.Fatalf("decode annotate result: %v\n--- body ---\n%s", err, string(r.Body))
	}
	return res
}

// restQueryPath is re-exported at the test level so an assertion can
// pin against the same constant the server uses — a rename in
// internal/rest.QueryPath fails at compile time here rather than in a
// silently-drifted literal.
var (
	restQueryPath    = rest.QueryPath
	restAnnotatePath = rest.AnnotatePath
)
