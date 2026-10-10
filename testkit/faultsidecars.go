package testkit

// Fault-injectable HTTP sidecar fakes for the E14 SR-8 acceptance
// suite (t3.o7w.kh.hh.r5).
//
// # Why HTTP sidecars, not in-process interface swaps
//
// availability.Probes.Embedder / .Chunker are availability.HealthChecker
// values — an in-process test COULD flip a bool inside a hand-written
// checker and be done. We stand up an httptest.Server per fake instead
// for three reasons the acceptance suite depends on:
//
//   - Same URL, changing behavior. Both cross-process (subprocess serve
//     under testkit.StartServe reads RECALL_TEI_ENDPOINT /
//     RECALL_LLM_ENDPOINT once at boot) and in-process (a tei.Client /
//     llm.HTTPClient constructed against the fake's URL) can flip fault
//     state via SetHealthy / SetHang without a URL rewrite — the fault
//     lives on the SERVER side.
//   - Real client wiring. Hitting a real HTTP endpoint exercises the
//     production tei.Client.Probe and llm.HTTPClient.Health code paths
//     end-to-end, including timeout propagation through the SDK — a
//     hand-written HealthChecker would elide the transport layer that
//     SR-9's "hung dependency uses the 500ms budget" acceptance
//     criterion is written against.
//   - Non-health endpoints keep working unless an /embed control (embed
//     outage, overload, input limit) is set. SetHealthy and SetHang act
//     on the health endpoint ONLY;
//     /embed on TEI and the other endpoints on llama-server stay
//     responsive so a health-fault test does not accidentally wedge the
//     query/ingest paths on top of what it wanted to fault. A test that
//     needs a real embedder outage (one that also stops embed work) sets
//     FakeTEIServer.SetEmbedOutage(true) beside SetHealthy(false).
//
// # Hang semantics
//
// A hung dependency is DIFFERENT from an erroring one — availability's
// per-probe 500ms deadline exists precisely so a hung backend cannot
// stall the status surface. SetHang(true) causes the health handler to
// block UNTIL either the request context is cancelled (the client's
// per-probe deadline firing) OR SetHang(false) is called (whichever
// happens first). A safety upper bound of 3× DefaultProbeTimeout
// keeps a leaked hang from wedging the httptest.Server itself.
//
// # Goroutine safety
//
// All setters and handler reads go through a single mutex per fake
// server. atomic booleans would suffice for the healthy/hang flags but
// the hang-release channel needs coordinated swap-and-close under the
// same lock — one mutex is simpler and no faster path is needed
// (health probes fire once per Status call, well under contention).

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/llm"
	llmfake "github.com/gabemahoney/recall/internal/llm/fake"
)

// hangSafetyMultiplier bounds a hung health handler at
// N × DefaultProbeTimeout so a caller who leaks SetHang(true) into a
// t.Cleanup gap does not wedge the fake server's shutdown. Chosen
// well above the 500ms probe budget so a client-side timeout always
// fires first in the normal path.
const hangSafetyMultiplier = 3

// fakeHealthState is the shared health/hang state under a single
// mutex, plus the release channel that SetHang(false) closes to wake
// any currently-blocking handler.
type fakeHealthState struct {
	mu      sync.Mutex
	healthy bool
	hang    bool
	release chan struct{}
}

// newFakeHealthState returns a state that starts HEALTHY (matching
// httptest.NewServer's "up unless told otherwise" convention).
func newFakeHealthState() *fakeHealthState {
	return &fakeHealthState{healthy: true}
}

// setHealthy atomically flips the healthy flag. Concurrent probes see
// the new value on the NEXT request; an in-flight probe is not
// interrupted.
func (s *fakeHealthState) setHealthy(v bool) {
	s.mu.Lock()
	s.healthy = v
	s.mu.Unlock()
}

// setHang flips the hang flag. A false→true transition allocates a
// release channel; a true→false transition closes it so any currently
// blocking handler unblocks and re-reads the healthy flag.
func (s *fakeHealthState) setHang(v bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v == s.hang {
		return
	}
	s.hang = v
	if v {
		s.release = make(chan struct{})
	} else if s.release != nil {
		close(s.release)
		s.release = nil
	}
}

// snapshot returns the current (healthy, hang, release) tuple under the
// lock. The caller holds no lock during the (potentially blocking) hang
// wait — grabbing snapshot is the atomic read against later SetHang
// mutations.
func (s *fakeHealthState) snapshot() (healthy, hang bool, release chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.healthy, s.hang, s.release
}

// waitHang blocks the health handler while hang mode is on. Returns when
// any of these fire: SetHang(false) closes the release channel; the
// request context is cancelled (client-side probe timeout); the safety
// upper bound elapses.
//
// After waking on release, the caller re-reads healthy so a test that
// flipped healthy=false WHILE hanging then flipped hang=false sees the
// down-with-error response, not a stale "up" answer.
func (s *fakeHealthState) waitHang(ctx context.Context, release chan struct{}) {
	if release == nil {
		return
	}
	safety := time.Duration(hangSafetyMultiplier) * availability.DefaultProbeTimeout
	timer := time.NewTimer(safety)
	defer timer.Stop()
	select {
	case <-release:
	case <-ctx.Done():
	case <-timer.C:
	}
}

// FakeTEIServer is an httptest-backed TEI fake with SetHealthy / SetHang
// fault controls on its health endpoint and opt-in SetEmbedOutage,
// SetOverloaded and SetInputLimit controls on /embed. /info is the
// health endpoint availability probes via tei.Client.Probe; /embed is a
// happy-path stub, unless an /embed control is set, so a caller wiring
// the fake as the actual query embedder does not crash when a query runs
// alongside a status probe.
//
// # /embed answers and their precedence
//
// Every /embed request is counted (EmbedRequests) and recorded
// (EmbedRequestLog) before it is answered, whatever the answer. The
// answer is the first of these that applies:
//
//  1. SetEmbedOutage(true): 503, TEI's envelope (error_type "unhealthy",
//     the bytes this control has always sent).
//  2. SetOverloaded(true): 429, TEI's envelope, error_type "Overloaded".
//  3. Not a POST: 405. A body that does not decode: 400.
//  4. SetInputLimit(n > 0), the request carries "truncate": false and at
//     least one input is longer than n bytes: 422, TEI's envelope,
//     error_type "Validation", and no input gets a vector.
//  5. Otherwise: 200 with one zero vector per input.
//
// Outage and overload therefore answer every request, including a
// non-POST or an undecodable one, and an over-limit request sent while
// either is on gets that answer, not the 422. With no /embed control set
// only 3 and 5 apply, exactly as before the controls existed.
//
// TEI's error envelope is the JSON object {"error": <message>,
// "error_type": <type>}, which tei.Client decodes (its errorResponse);
// the type names are TEI's ErrorType variants as it serialises them.
//
// All controls are safe to flip from any goroutine while requests are
// in flight; a request reads each control once, so a flip takes effect
// from the next request on.
type FakeTEIServer struct {
	// URL is the loopback base URL callers pass to tei.NewClient or set
	// as RECALL_TEI_ENDPOINT on a subprocess.
	URL string

	state *fakeHealthState
	srv   *httptest.Server
	// embeds counts /embed requests (EmbedRequests).
	embeds atomic.Int64
	// embedOutage fails every /embed request while set (SetEmbedOutage).
	embedOutage atomic.Bool
	// overloaded answers every /embed request 429 while set (SetOverloaded).
	overloaded atomic.Bool
	// inputLimit is the per-input byte limit for no-truncation requests
	// (SetInputLimit); 0 means no limit.
	inputLimit atomic.Int64

	// logMu guards embedLog, the per-request record (EmbedRequestLog).
	logMu    sync.Mutex
	embedLog []TEIEmbedRequest
}

// TEITruncate is the state of the "truncate" field of an /embed request
// body, as FakeTEIServer recorded it.
type TEITruncate int

const (
	// TEITruncateAbsent: the body had no "truncate" field, or it was
	// null or not a JSON boolean. TEI then applies its server-side
	// default (automatic truncation on the deployment recall targets).
	TEITruncateAbsent TEITruncate = iota
	// TEITruncateTrue: the body carried "truncate": true.
	TEITruncateTrue
	// TEITruncateFalse: the body carried "truncate": false, the
	// no-truncation choice that SetInputLimit acts on.
	TEITruncateFalse
)

// String returns "absent", "true" or "false".
func (t TEITruncate) String() string {
	switch t {
	case TEITruncateTrue:
		return "true"
	case TEITruncateFalse:
		return "false"
	default:
		return "absent"
	}
}

// TEIEmbedRequest is one entry of FakeTEIServer's /embed request record.
type TEIEmbedRequest struct {
	// Decoded is false when the request was not a POST or its body did
	// not decode as an /embed request; Inputs and Truncate are then zero.
	Decoded bool
	// Inputs is the number of entries in the body's "inputs" array.
	Inputs int
	// Truncate is the state of the body's "truncate" field.
	Truncate TEITruncate
	// Status is the HTTP status the fake answered with.
	Status int
}

// modelIDFakeTEI is the deterministic model identity /info returns on
// the happy path. Distinct from the real Qwen3 identifier so a test
// asserting the served-model wire matches the fake unambiguously.
const modelIDFakeTEI = "recall-fake-tei-v1"

// StartFakeTEIServer boots the fake, wires t.Cleanup to shut it down,
// and returns the ready-to-use handle. Starts HEALTHY (SetHealthy(true))
// and NOT hanging (SetHang(false)) — the default is the happy path.
func StartFakeTEIServer(tb testing.TB) *FakeTEIServer {
	tb.Helper()
	f := &FakeTEIServer{state: newFakeHealthState()}
	mux := http.NewServeMux()
	mux.HandleFunc("/info", f.handleInfo)
	mux.HandleFunc("/embed", f.handleEmbed)
	f.srv = httptest.NewServer(mux)
	f.URL = f.srv.URL
	tb.Cleanup(f.Close)
	return f
}

// SetHealthy flips the /info response. When true, /info returns 200
// with a stable model_id JSON. When false, /info returns 503 so
// tei.Client.Probe surfaces *core.BackendUnreachableError and the
// availability probe reports down with ReasonEmbedderDown.
func (f *FakeTEIServer) SetHealthy(healthy bool) { f.state.setHealthy(healthy) }

// SetHang causes /info to block until the request context is cancelled
// (typically by the client's per-probe 500ms deadline) or SetHang(false)
// is called. /embed is NOT hung by SetHang — the fault is scoped to
// the health endpoint per the availability suite's requirement.
func (f *FakeTEIServer) SetHang(hang bool) { f.state.setHang(hang) }

// SetEmbedOutage switches the embed outage on or off. While it is on,
// every /embed request answers 503 with TEI's error envelope, which
// tei.Client.Embed classifies as a retryable *core.BackendUnreachableError,
// never as rejected input, so the embed worker backs off and retries
// rather than failing the item. Off (the default) answers vectors again.
//
// The control is independent of SetHealthy and SetHang, whose /info-only
// semantics are unchanged: a real embedder outage fails both endpoints,
// so a test modelling one sets SetHealthy(false) and SetEmbedOutage(true),
// and undoes both for recovery. Requests refused by the outage still
// count in EmbedRequests and are recorded in EmbedRequestLog. The outage
// takes precedence over SetOverloaded and SetInputLimit (see
// FakeTEIServer).
func (f *FakeTEIServer) SetEmbedOutage(on bool) { f.embedOutage.Store(on) }

// SetOverloaded switches TEI's overload answer on or off. While it is on,
// every /embed request answers 429 with TEI's error envelope,
//
//	{"error":"Model is overloaded","error_type":"Overloaded"}
//
// which is what TEI sends when its request queue is full. Off (the
// default) answers vectors again. SetEmbedOutage takes precedence over
// it, and it takes precedence over SetInputLimit. Overloaded requests
// still count in EmbedRequests and are recorded in EmbedRequestLog.
func (f *FakeTEIServer) SetOverloaded(on bool) { f.overloaded.Store(on) }

// SetInputLimit sets the per-input limit, in tokens, that /embed applies
// to requests forbidding truncation; the fake counts one token per byte.
// A request whose body carries "truncate": false and holds any input
// longer than n bytes is refused whole: HTTP 422 with TEI's error
// envelope, error_type "Validation" and a message in TEI's words naming
// the limit and the offending length (never the input text), and no
// input of the request gets a vector. A request whose "truncate" field
// is absent or true gets one vector per input whatever its lengths, as a
// TEI with automatic truncation answers. An input of exactly n bytes is
// within the limit.
//
// A non-positive n clears the limit (the default), so no request is
// refused for its length. SetEmbedOutage and SetOverloaded take
// precedence over the limit. Refused requests still count in
// EmbedRequests and are recorded in EmbedRequestLog.
func (f *FakeTEIServer) SetInputLimit(n int) {
	if n < 0 {
		n = 0
	}
	f.inputLimit.Store(int64(n))
}

// EmbedRequestLog returns a copy of the /embed request record: one entry
// per request in the order the fake took them, including requests
// refused by the outage, the overload, the input limit, a wrong method
// or an undecodable body. Its length equals EmbedRequests once every
// request in flight has been answered. /info probes are not recorded.
func (f *FakeTEIServer) EmbedRequestLog() []TEIEmbedRequest {
	f.logMu.Lock()
	defer f.logMu.Unlock()
	return append([]TEIEmbedRequest(nil), f.embedLog...)
}

// Close shuts down the underlying httptest.Server. Registered via
// t.Cleanup by StartFakeTEIServer, so ordinary callers never need to
// invoke it explicitly. Idempotent.
func (f *FakeTEIServer) Close() {
	if f.srv != nil {
		f.srv.Close()
	}
}

// HealthChecker returns an availability.HealthChecker that pokes /info
// via a fresh http.Client. Useful for in-process tests that want to
// wire the fake into availability.Probes.Embedder without also standing
// up a full tei.Client.
func (f *FakeTEIServer) HealthChecker() availability.HealthChecker {
	base := f.URL
	return availability.HealthCheckFunc(func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/info", nil)
		if err != nil {
			return err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 400 {
			return fmt.Errorf("fake TEI /info: HTTP %d", resp.StatusCode)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	})
}

// handleInfo implements /info with the fault semantics documented on
// SetHealthy / SetHang.
func (f *FakeTEIServer) handleInfo(w http.ResponseWriter, r *http.Request) {
	healthy, hang, release := f.state.snapshot()
	if hang {
		f.state.waitHang(r.Context(), release)
		// After the hang releases we re-read state so a test that flips
		// healthy WHILE hanging sees the freshest answer on wake.
		healthy, _, _ = f.state.snapshot()
	}
	if err := r.Context().Err(); err != nil {
		// Client already timed out; skip writing a body.
		return
	}
	if !healthy {
		http.Error(w, `{"error":"fake TEI unhealthy","error_type":"unhealthy"}`, http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, fmt.Sprintf(`{"model_id":%q}`, modelIDFakeTEI))
}

// handleEmbed is a minimal /embed responder returning zero vectors of
// the store's canonical dimension per input. Only the /embed controls
// (SetEmbedOutage, SetOverloaded, SetInputLimit) fault it, in the
// precedence documented on FakeTEIServer — a down or hung /info must not
// wedge /embed. Every request is counted and recorded before its answer
// is written.
func (f *FakeTEIServer) handleEmbed(w http.ResponseWriter, r *http.Request) {
	f.embeds.Add(1)
	var (
		rec       TEIEmbedRequest
		inputs    []string
		decodeErr error
	)
	if r.Method == http.MethodPost {
		inputs, rec.Truncate, decodeErr = decodeTEIEmbedBody(r.Body)
		if decodeErr == nil {
			rec.Decoded = true
			rec.Inputs = len(inputs)
		}
	}

	switch {
	case f.embedOutage.Load():
		f.recordEmbed(rec, http.StatusServiceUnavailable)
		http.Error(w, `{"error":"fake TEI embed outage","error_type":"unhealthy"}`, http.StatusServiceUnavailable)
		return
	case f.overloaded.Load():
		f.recordEmbed(rec, http.StatusTooManyRequests)
		writeTEIError(w, http.StatusTooManyRequests, teiOverloadedMessage, teiErrorTypeOverloaded)
		return
	case r.Method != http.MethodPost:
		f.recordEmbed(rec, http.StatusMethodNotAllowed)
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	case decodeErr != nil:
		f.recordEmbed(rec, http.StatusBadRequest)
		http.Error(w, decodeErr.Error(), http.StatusBadRequest)
		return
	}

	if limit := f.inputLimit.Load(); limit > 0 && rec.Truncate == TEITruncateFalse {
		for _, in := range inputs {
			if int64(len(in)) > limit {
				f.recordEmbed(rec, http.StatusUnprocessableEntity)
				writeTEIError(w, http.StatusUnprocessableEntity,
					teiInputTooLongMessage(limit, len(in)), teiErrorTypeValidation)
				return
			}
		}
	}

	vecs := make([][]float32, len(inputs))
	for i := range vecs {
		vecs[i] = make([]float32, 1024) // store.EmbeddingDim; not imported to keep testkit's dep set tight.
	}
	f.recordEmbed(rec, http.StatusOK)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(vecs)
}

// recordEmbed appends one entry, with the status about to be answered,
// to the /embed request record.
func (f *FakeTEIServer) recordEmbed(rec TEIEmbedRequest, status int) {
	rec.Status = status
	f.logMu.Lock()
	f.embedLog = append(f.embedLog, rec)
	f.logMu.Unlock()
}

// decodeTEIEmbedBody decodes an /embed request body: the "inputs" array
// and the state of the "truncate" field. It decodes the first JSON value
// of the body and ignores any trailing bytes and unknown fields, as the
// fake always has, and a "truncate" value that is not a JSON boolean
// reads as absent rather than failing the request.
func decodeTEIEmbedBody(body io.Reader) ([]string, TEITruncate, error) {
	var req struct {
		Inputs   []string        `json:"inputs"`
		Truncate json.RawMessage `json:"truncate"`
	}
	if err := json.NewDecoder(body).Decode(&req); err != nil {
		return nil, TEITruncateAbsent, err
	}
	switch string(bytes.TrimSpace(req.Truncate)) {
	case "true":
		return req.Inputs, TEITruncateTrue, nil
	case "false":
		return req.Inputs, TEITruncateFalse, nil
	default:
		return req.Inputs, TEITruncateAbsent, nil
	}
}

// TEI's ErrorType names as its router serialises them in the error
// envelope, and its overload message (text-embeddings-inference:
// router/src/lib.rs ErrorType, core/src/lib.rs TextEmbeddingsError).
const (
	teiErrorTypeValidation = "Validation"
	teiErrorTypeOverloaded = "Overloaded"
	teiOverloadedMessage   = "Model is overloaded"
)

// teiInputTooLongMessage is TEI's message for an input over its limit
// when truncation is forbidden (core/src/tokenization.rs, prefixed by
// the Validation error's "Input validation error: "). It names the limit
// and the offending input's length, never the input.
func teiInputTooLongMessage(limit int64, given int) string {
	return fmt.Sprintf("Input validation error: `inputs` must have less than %d tokens. Given: %d", limit, given)
}

// writeTEIError writes TEI's error envelope, {"error":...,"error_type":...},
// with the given status, in the form tei.Client's errorResponse decodes.
func writeTEIError(w http.ResponseWriter, status int, msg, errorType string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		Error     string `json:"error"`
		ErrorType string `json:"error_type"`
	}{Error: msg, ErrorType: errorType})
}

// EmbedRequests returns the number of requests /embed has received,
// whatever their method or body and whether or not SetEmbedOutage,
// SetOverloaded or SetInputLimit refused them, so a test can prove an
// operation sends the embedder nothing by reading it before and after.
// /info probes are not counted. EmbedRequestLog holds the per-request
// detail.
func (f *FakeTEIServer) EmbedRequests() int64 { return f.embeds.Load() }

// ModelID returns the model identity /info reports on the happy path.
// A caller that writes a model_config.yaml for a serve pointed at this
// fake names this ID as embedding_model, so serve's startup probe of
// /info agrees with the config.
func (f *FakeTEIServer) ModelID() string { return modelIDFakeTEI }

// FakeLlamaServer is the fault-injectable llama-server chunker fake.
// /health is the endpoint availability probes via llm.HTTPClient.Health;
// hang/down semantics mirror FakeTEIServer.
//
// /completion answers the two schema-constrained prompts the resident
// process's workers send (the chunker's tier-2 boundary batch and the
// per-chunk topic summary), so a serve pointed at this fake can drain
// its chunk and summary queues to zero. See handleCompletion for the
// wire contract.
type FakeLlamaServer struct {
	// URL is the loopback base URL callers pass to llm.NewHTTPClient or
	// set as RECALL_LLM_ENDPOINT on a subprocess.
	URL string

	state *fakeHealthState
	srv   *httptest.Server

	// completer produces the /completion content. It is the
	// deterministic in-process fake llm.Client (internal/llm/fake) with
	// its defaults: boundary decisions are all split=true, summaries are
	// a pure function of the prompt bytes. Reusing it keeps one
	// definition of "the fake answer" for the in-process and HTTP fakes.
	completer *llmfake.Client

	// completions counts /completion requests answered with 200.
	completions atomic.Int64
}

// StartFakeLlamaServer boots the fake, wires t.Cleanup to shut it down,
// and returns the ready-to-use handle.
func StartFakeLlamaServer(tb testing.TB) *FakeLlamaServer {
	tb.Helper()
	f := &FakeLlamaServer{state: newFakeHealthState(), completer: llmfake.New()}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", f.handleHealth)
	mux.HandleFunc("/completion", f.handleCompletion)
	f.srv = httptest.NewServer(mux)
	f.URL = f.srv.URL
	tb.Cleanup(f.Close)
	return f
}

// SetHealthy flips the /health response between {"status":"ok"} (200)
// and {"status":"error"} (503). See FakeTEIServer.SetHealthy.
func (f *FakeLlamaServer) SetHealthy(healthy bool) { f.state.setHealthy(healthy) }

// SetHang causes /health to block per the semantics documented on
// FakeTEIServer.SetHang.
func (f *FakeLlamaServer) SetHang(hang bool) { f.state.setHang(hang) }

// Close shuts down the underlying httptest.Server.
func (f *FakeLlamaServer) Close() {
	if f.srv != nil {
		f.srv.Close()
	}
}

// HealthChecker returns an availability.HealthChecker that pokes
// /health via a fresh http.Client. Convenience for in-process tests.
func (f *FakeLlamaServer) HealthChecker() availability.HealthChecker {
	base := f.URL
	return availability.HealthCheckFunc(func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/health", nil)
		if err != nil {
			return err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 400 {
			return fmt.Errorf("fake llama-server /health: HTTP %d", resp.StatusCode)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	})
}

func (f *FakeLlamaServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	healthy, hang, release := f.state.snapshot()
	if hang {
		f.state.waitHang(r.Context(), release)
		healthy, _, _ = f.state.snapshot()
	}
	if err := r.Context().Err(); err != nil {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if !healthy {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"status":"error"}`)
		return
	}
	_, _ = io.WriteString(w, `{"status":"ok"}`)
}

// Completions returns how many /completion requests the fake has
// answered with a 200 since it started. Rejected requests (wrong
// method, malformed body, unknown schema) are not counted.
func (f *FakeLlamaServer) Completions() int { return int(f.completions.Load()) }

// handleCompletion implements POST /completion in llama-server's wire
// shape (see internal/llm/llm.go):
//
//	request  : {"prompt": "...", "json_schema": {...}, ...}
//	response : {"content": "<schema-conforming JSON string>",
//	            "stop": true, "stopped_eos": true}
//
// The content comes from the deterministic in-process fake, which picks
// its answer from the schema's top-level property:
//
//   - "decisions" (the chunker's boundary batch): exactly minItems
//     decisions, indexes 1..N, every one split=true;
//   - "summary" (the topic summary): a one-line string derived only
//     from the prompt bytes.
//
// The same request always gets the same response. Errors use
// llama-server's {"error":{"message":...}} envelope: 405 for a
// non-POST, 400 for an undecodable body, an empty prompt, a missing
// json_schema, or a schema with neither property.
//
// /completion is not fault-controlled: SetHealthy and SetHang act on
// /health only, matching FakeTEIServer's /embed, so the existing
// chunker-down and hang scenarios keep their meaning.
func (f *FakeLlamaServer) handleCompletion(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeLlamaError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		Prompt     string          `json:"prompt"`
		JSONSchema json.RawMessage `json:"json_schema"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeLlamaError(w, http.StatusBadRequest, "decode request: "+err.Error())
		return
	}
	if req.Prompt == "" {
		writeLlamaError(w, http.StatusBadRequest, "prompt is required")
		return
	}
	if len(req.JSONSchema) == 0 || string(req.JSONSchema) == "null" {
		writeLlamaError(w, http.StatusBadRequest, "json_schema is required")
		return
	}
	var content json.RawMessage
	if err := f.completer.Complete(r.Context(), llm.CompletionRequest{
		Prompt: req.Prompt,
		Schema: req.JSONSchema,
	}, &content); err != nil {
		writeLlamaError(w, http.StatusBadRequest, err.Error())
		return
	}
	resp := struct {
		Content    string `json:"content"`
		Stop       bool   `json:"stop"`
		StoppedEOS bool   `json:"stopped_eos"`
	}{Content: string(content), Stop: true, StoppedEOS: true}
	f.completions.Add(1)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// writeLlamaError writes llama-server's structured error envelope.
func writeLlamaError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]string{"message": msg, "type": "invalid_request_error"},
	})
}

// FakeTail implements availability.TailSignals with atomic setters
// suitable for concurrent flipping under a status-polling test. It
// ALSO implements availability.TailControl (E15 Task 3 D5 pause /
// release seam) with observable counters so an acceptance test can
// prove the upgrade wiring actually invoked Disconnect at the top of
// the window and Reconnect after flip commit + deletion — the
// structural-only "tail is never constructed" assertion is not enough
// to catch a regression that quietly skips the pause step.
//
// # Why atomics, not a mutex
//
// TailSignals is read on every Status() fan-out (once per surface
// call) and can be flipped from arbitrary test goroutines. The
// signals are strictly independent booleans / counters — no
// coordinated swap-and-release is needed like FakeHealthState.hang —
// so atomic loads/stores keep the probe hot path lock-free and the
// race detector happy.
type FakeTail struct {
	connected      atomic.Bool
	gap            atomic.Bool
	paused         atomic.Bool
	disconnectCnt  atomic.Int64
	reconnectCnt   atomic.Int64
	gapReplayQueue []string // events pre-loaded by EnqueueGapEvent; drained by DrainGapReplay
	gapMu          sync.Mutex
}

// NewFakeTail returns a tail whose signals start FALSE (both down).
// Tests flip to true to model a healthy tail: SetConnected(true) then
// SetGapRepairComplete(true) mirrors the E13 two-step recovery a
// tail-down acceptance test walks through.
func NewFakeTail() *FakeTail { return &FakeTail{} }

// SetConnected flips the TailConnected signal.
func (t *FakeTail) SetConnected(v bool) { t.connected.Store(v) }

// SetGapRepairComplete flips the GapRepairComplete signal.
func (t *FakeTail) SetGapRepairComplete(v bool) { t.gap.Store(v) }

// TailConnected implements availability.TailSignals. Returns false
// while paused — a Disconnected supervisor is by definition not
// connected, so an acceptance test that reads TailConnected() mid
// upgrade window observes the same "not connected" answer the E14
// aggregator produces from the real tail. Callers that need to
// distinguish paused-during-upgrade from transient-reconnect check
// IsPaused() explicitly.
func (t *FakeTail) TailConnected() bool {
	if t.paused.Load() {
		return false
	}
	return t.connected.Load()
}

// GapRepairComplete implements availability.TailSignals.
func (t *FakeTail) GapRepairComplete() bool { return t.gap.Load() }

// Disconnect implements availability.TailControl. Flips the paused
// flag on and increments the observation counter. Idempotent — a
// second Disconnect while already paused still bumps the counter so
// the caller can prove no spurious re-entries happened during the
// window.
func (t *FakeTail) Disconnect() {
	t.paused.Store(true)
	t.disconnectCnt.Add(1)
}

// Reconnect implements availability.TailControl. Flips paused off,
// increments the observation counter, and if the caller had loaded
// SetConnected(true) BEFORE the Disconnect the connected signal
// resumes reporting up. Idempotent per the interface contract but the
// counter still bumps for observability.
func (t *FakeTail) Reconnect() {
	t.paused.Store(false)
	t.reconnectCnt.Add(1)
}

// IsPaused reports whether Disconnect has been called without a
// subsequent Reconnect. Symmetric with slack.Tail.IsPaused so an
// acceptance test that reads this during the window sees true, and
// after the engine's Reconnect call sees false.
func (t *FakeTail) IsPaused() bool { return t.paused.Load() }

// DisconnectCount / ReconnectCount return the total observed calls
// since construction. An acceptance test typically asserts
// DisconnectCount() == 1 during the window and == ReconnectCount()
// after successful upgrade completion.
func (t *FakeTail) DisconnectCount() int { return int(t.disconnectCnt.Load()) }
func (t *FakeTail) ReconnectCount() int  { return int(t.reconnectCnt.Load()) }

// EnqueueGapEvent pre-loads an event identifier that a Reconnect-time
// gap repair pass would replay. This is a minimal helper for the
// "posted-during-outage" recovery scenario: the acceptance test
// enqueues one or more events during the paused window, then calls
// Reconnect and drains via DrainGapReplay to prove the replay queue
// was preserved across the window. FakeTail deliberately does NOT
// dispatch these into any real ingest pipeline — that plumbing is
// exercised by the slack.SocketFactory seam. The queue is a pure
// observable, not a live event source.
func (t *FakeTail) EnqueueGapEvent(id string) {
	t.gapMu.Lock()
	defer t.gapMu.Unlock()
	t.gapReplayQueue = append(t.gapReplayQueue, id)
}

// DrainGapReplay atomically returns and clears the pre-loaded event
// queue. Intended to be called after Reconnect so a test can assert
// the queue survived the window. Order preserved (FIFO).
func (t *FakeTail) DrainGapReplay() []string {
	t.gapMu.Lock()
	defer t.gapMu.Unlock()
	out := append([]string(nil), t.gapReplayQueue...)
	t.gapReplayQueue = nil
	return out
}

// Compile-time proof FakeTail satisfies availability.TailSignals AND
// availability.TailControl so interface drift on either side fails
// compilation here.
var (
	_ availability.TailSignals = (*FakeTail)(nil)
	_ availability.TailControl = (*FakeTail)(nil)
)
