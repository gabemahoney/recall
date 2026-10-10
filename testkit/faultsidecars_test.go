package testkit_test

// Unit-level checks that each fault control flips its probe result.
// Race-clean under concurrent flip + polling (go test -race).
//
// Coverage:
//
//   - FakeTEIServer.SetHealthy flips ProbeEmbedder up/down.
//   - FakeTEIServer.SetHang blocks longer than DefaultProbeTimeout
//     without wedging /embed.
//   - FakeTEIServer.SetEmbedOutage: on, /embed answers a 5xx the
//     production TEI client classifies as unreachable (never rejected
//     input) while /info stays up; off, vectors again; EmbedRequests
//     counts refused and answered requests alike. SetHealthy(false)
//     alone leaves /embed answering.
//   - FakeTEIServer.EmbedRequestLog: one entry per /embed request in
//     arrival order, with its input count, "truncate" state (false only
//     when the tei.Client call carries core.WithNoTruncation) and answer
//     status, refused requests included; its length matches
//     EmbedRequests.
//   - FakeTEIServer.SetInputLimit: an over-limit "truncate": false
//     request is refused whole (422, TEI's Validation envelope naming
//     the limit, no vectors; tei.Client reports rejected input with
//     422); an input of exactly the limit, a request allowing
//     truncation, or no limit gets vectors.
//   - FakeTEIServer.SetOverloaded: 429 with TEI's Overloaded envelope
//     (tei.Client reports rejected input with 429) until cleared.
//   - The /embed controls' precedence: outage, then overload, then
//     method and body, then the limit. /info stays healthy under each.
//   - FakeLlamaServer.SetHealthy flips ProbeChunker up/down.
//   - FakeLlamaServer.SetHang blocks longer than DefaultProbeTimeout.
//   - FakeLlamaServer /completion: answers the boundary-decision and
//     summary schemas through the production llm client in
//     llama-server's wire shape, deterministically; rejects a non-POST
//     (405) and a bad body, empty prompt, missing or unknown schema
//     (400) in llama-server's error envelope; ignores SetHealthy and
//     SetHang (HangWaits counts a /health probe, never /completion);
//     Completions counts only answered requests.
//   - SeedUpgradeState round-trips through the availability reader.
//   - DBFault.SetDown flips ProbeDB up/down while other probes still
//     answer.
//   - Concurrent flip + Status polling is race-clean.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/testkit"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embed/tei"
	"github.com/gabemahoney/recall/internal/llm"
	"github.com/gabemahoney/recall/internal/store"
)

// probeCtx returns a context bounded by testkit.ProbeBackstopTimeout, far
// above serve's per-probe deadline, so a hung probe surfaces through its
// per-probe budget, not the caller's context deadline. The SetHang tests
// keep serve's per-probe deadline: it is what they test.
func probeCtx(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
}

func TestFakeTEIServer_SetHealthy_FlipsProbeEmbedder(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeTEIServer(t)
	p := &availability.Probes{Embedder: f.HealthChecker(), Timeout: testkit.ProbeBackstopTimeout}
	ctx, cancel := probeCtx(t)
	defer cancel()

	if got := p.ProbeEmbedder(ctx); !got.Up {
		t.Fatalf("healthy default: ProbeEmbedder = %+v; want up", got)
	}
	f.SetHealthy(false)
	if got := p.ProbeEmbedder(ctx); got.Up || got.Reason != availability.ReasonEmbedderDown {
		t.Fatalf("after SetHealthy(false): ProbeEmbedder = %+v; want down/%q", got, availability.ReasonEmbedderDown)
	}
	f.SetHealthy(true)
	if got := p.ProbeEmbedder(ctx); !got.Up {
		t.Fatalf("after SetHealthy(true): ProbeEmbedder = %+v; want up", got)
	}
}

func TestFakeTEIServer_SetHang_ExceedsProbeTimeout_ButEmbedStillWorks(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeTEIServer(t)
	f.SetHang(true)
	defer f.SetHang(false)

	p := &availability.Probes{Embedder: f.HealthChecker()}
	ctx, cancel := probeCtx(t)
	defer cancel()

	start := time.Now()
	got := p.ProbeEmbedder(ctx)
	elapsed := time.Since(start)

	if got.Up {
		t.Fatalf("hung TEI: ProbeEmbedder = %+v; want down", got)
	}
	if elapsed < availability.DefaultProbeTimeout {
		t.Fatalf("hang mode returned in %s; want >= DefaultProbeTimeout=%s", elapsed, availability.DefaultProbeTimeout)
	}

	// /embed must still answer while /info is hanging — the hang is
	// scoped to the health endpoint.
	body, _ := json.Marshal(map[string]any{"inputs": []string{"hello"}})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.URL+"/embed", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build /embed request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /embed while /info hung: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /embed while /info hung: status = %d; want 200", resp.StatusCode)
	}
	// The probe above is not an embed request; the POST is.
	if got := f.EmbedRequests(); got != 1 {
		t.Errorf("EmbedRequests = %d after one POST /embed and one /info probe; want 1", got)
	}
}

// teiClient is the production TEI client pointed at f.
func teiClient(t *testing.T, f *testkit.FakeTEIServer) *tei.Client {
	t.Helper()
	c, err := tei.New(tei.Options{BaseURL: f.URL})
	if err != nil {
		t.Fatalf("tei.New(%s): %v", f.URL, err)
	}
	return c
}

// embedInputs is what the /embed tests send.
var embedInputs = []string{"alpha bravo", "charlie delta"}

// assertEmbedAnswers embeds embedInputs through c and fails t unless one
// vector of the store's dimension comes back per input.
func assertEmbedAnswers(t *testing.T, ctx context.Context, c *tei.Client, when string) {
	t.Helper()
	vecs, err := c.Embed(ctx, embedInputs)
	if err != nil {
		t.Fatalf("%s: Embed: %v; want vectors", when, err)
	}
	if len(vecs) != len(embedInputs) {
		t.Fatalf("%s: Embed returned %d vectors for %d inputs", when, len(vecs), len(embedInputs))
	}
	for i, v := range vecs {
		if len(v) != store.EmbeddingDim {
			t.Fatalf("%s: vector %d has dimension %d; want %d", when, i, len(v), store.EmbeddingDim)
		}
	}
}

func TestFakeTEIServer_SetEmbedOutage_FailsEmbedUntilCleared(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeTEIServer(t)
	c := teiClient(t, f)
	ctx, cancel := probeCtx(t)
	defer cancel()

	assertEmbedAnswers(t, ctx, c, "default")

	f.SetEmbedOutage(true)
	_, err := c.Embed(ctx, embedInputs)
	if !core.IsBackendUnreachable(err) || core.IsBackendRejectedInput(err) {
		t.Fatalf("Embed during the outage: err = %v; want a backend-unreachable error, not rejected input", err)
	}
	body, _ := json.Marshal(map[string]any{"inputs": embedInputs})
	resp, err := http.Post(f.URL+"/embed", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /embed during the outage: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode < http.StatusInternalServerError {
		t.Fatalf("POST /embed during the outage: status %d; want a 5xx", resp.StatusCode)
	}
	// The outage leaves the health switch alone.
	if got := (&availability.Probes{Embedder: f.HealthChecker(), Timeout: testkit.ProbeBackstopTimeout}).ProbeEmbedder(ctx); !got.Up {
		t.Fatalf("ProbeEmbedder during the embed outage alone = %+v; want up", got)
	}

	f.SetEmbedOutage(false)
	assertEmbedAnswers(t, ctx, c, "after the outage cleared")

	// One answered, two refused, one answered; the /info probe is not counted.
	if got := f.EmbedRequests(); got != 4 {
		t.Fatalf("EmbedRequests = %d; want 4", got)
	}
}

func TestFakeTEIServer_SetHealthyFalse_LeavesEmbedAnswering(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeTEIServer(t)
	f.SetHealthy(false)
	ctx, cancel := probeCtx(t)
	defer cancel()

	assertEmbedAnswers(t, ctx, teiClient(t, f), "health switch off")
	if got := f.EmbedRequests(); got != 1 {
		t.Fatalf("EmbedRequests = %d; want 1", got)
	}
}

// fakeTEIInputLimit is the per-input byte limit the SetInputLimit tests
// set. The inputs below are sized from it.
const fakeTEIInputLimit = 32

var (
	// withinLimitInput is well under fakeTEIInputLimit.
	withinLimitInput = "short input"
	// atLimitInput is exactly fakeTEIInputLimit bytes, which passes.
	atLimitInput = strings.Repeat("a", fakeTEIInputLimit)
	// overLimitInput is one byte over fakeTEIInputLimit.
	overLimitInput = strings.Repeat("o", fakeTEIInputLimit+1)
	// overLimitBatch holds one input within the limit and one over it.
	overLimitBatch = []string{withinLimitInput, overLimitInput}
)

// teiErrorEnvelope is TEI's error body, {"error":...,"error_type":...}.
type teiErrorEnvelope struct {
	Error     string `json:"error"`
	ErrorType string `json:"error_type"`
}

// TEI's error_type names the fake answers with.
const (
	teiErrorTypeValidation = "Validation"
	teiErrorTypeOverloaded = "Overloaded"
	teiErrorTypeOutage     = "unhealthy"
)

// teiEmbedBody builds an /embed request body with the given "truncate"
// state (absent leaves the field out).
func teiEmbedBody(t *testing.T, inputs []string, truncate testkit.TEITruncate) string {
	t.Helper()
	body := map[string]any{"inputs": inputs}
	switch truncate {
	case testkit.TEITruncateTrue:
		body["truncate"] = true
	case testkit.TEITruncateFalse:
		body["truncate"] = false
	}
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal /embed body: %v", err)
	}
	return string(raw)
}

// rawEmbed sends body to f's /embed with method and returns the status
// and response body.
func rawEmbed(t *testing.T, ctx context.Context, f *testkit.FakeTEIServer, method, body string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, f.URL+"/embed", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build %s /embed: %v", method, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s /embed: %v", method, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /embed response: %v", err)
	}
	return resp.StatusCode, raw
}

// embedWith embeds inputs at f with the given "truncate" state: through
// tei.Client for absent (a plain call) and false (a call carrying
// core.WithNoTruncation), and as a raw request for true, which
// tei.Client never sends.
func embedWith(t *testing.T, ctx context.Context, f *testkit.FakeTEIServer, truncate testkit.TEITruncate, inputs []string) ([][]float32, error) {
	t.Helper()
	switch truncate {
	case testkit.TEITruncateAbsent:
		return teiClient(t, f).Embed(ctx, inputs)
	case testkit.TEITruncateFalse:
		return teiClient(t, f).Embed(core.WithNoTruncation(ctx), inputs)
	}
	status, raw := rawEmbed(t, ctx, f, http.MethodPost, teiEmbedBody(t, inputs, truncate))
	if status != http.StatusOK {
		return nil, fmt.Errorf("raw /embed: HTTP %d: %s", status, raw)
	}
	var vecs [][]float32
	if err := json.Unmarshal(raw, &vecs); err != nil {
		return nil, fmt.Errorf("raw /embed: decode vectors: %w", err)
	}
	return vecs, nil
}

// assertVectors fails t unless vecs holds one vector of the store's
// dimension per input.
func assertVectors(t *testing.T, vecs [][]float32, inputs []string) {
	t.Helper()
	if len(vecs) != len(inputs) {
		t.Fatalf("%d vectors for %d inputs", len(vecs), len(inputs))
	}
	for i, v := range vecs {
		if len(v) != store.EmbeddingDim {
			t.Fatalf("vector %d has dimension %d; want %d", i, len(v), store.EmbeddingDim)
		}
	}
}

// assertRejectedInput fails t unless err is a
// *core.BackendRejectedInputError carrying status.
func assertRejectedInput(t *testing.T, err error, status int) {
	t.Helper()
	var rj *core.BackendRejectedInputError
	if !errors.As(err, &rj) {
		t.Fatalf("err = %v; want a *core.BackendRejectedInputError", err)
	}
	if rj.StatusCode != status {
		t.Fatalf("rejected-input status = %d; want %d (err %v)", rj.StatusCode, status, err)
	}
}

// assertEmbedLog fails t unless f's request record is want and its
// length matches EmbedRequests.
func assertEmbedLog(t *testing.T, f *testkit.FakeTEIServer, want []testkit.TEIEmbedRequest) {
	t.Helper()
	got := f.EmbedRequestLog()
	if len(got) != len(want) {
		t.Fatalf("EmbedRequestLog has %d entries %+v; want %d %+v", len(got), got, len(want), want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("EmbedRequestLog[%d] = %+v (truncate %s); want %+v (truncate %s)",
				i, got[i], got[i].Truncate, want[i], want[i].Truncate)
		}
	}
	if n := f.EmbedRequests(); n != int64(len(got)) {
		t.Errorf("EmbedRequests = %d; EmbedRequestLog has %d entries", n, len(got))
	}
}

func TestTEITruncate_String(t *testing.T) {
	t.Parallel()
	for truncate, want := range map[testkit.TEITruncate]string{
		testkit.TEITruncateAbsent: "absent",
		testkit.TEITruncateTrue:   "true",
		testkit.TEITruncateFalse:  "false",
	} {
		if got := truncate.String(); got != want {
			t.Errorf("TEITruncate(%d).String() = %q; want %q", int(truncate), got, want)
		}
	}
}

func TestFakeTEIServer_EmbedRequestLog_RecordsTruncateAndInputs(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeTEIServer(t)
	c := teiClient(t, f)
	ctx, cancel := probeCtx(t)
	defer cancel()

	if len(f.EmbedRequestLog()) != 0 {
		t.Fatalf("EmbedRequestLog before any request = %+v; want empty", f.EmbedRequestLog())
	}
	// Probes of /info are not recorded.
	if err := f.HealthChecker().Health(ctx); err != nil {
		t.Fatalf("/info: %v", err)
	}

	assertEmbedAnswers(t, ctx, c, "plain call")
	if _, err := c.EmbedOne(core.WithNoTruncation(ctx), withinLimitInput); err != nil {
		t.Fatalf("EmbedOne with no truncation: %v", err)
	}
	if _, err := c.Embed(core.WithNoTruncation(ctx), overLimitBatch); err != nil {
		t.Fatalf("Embed with no truncation and no limit: %v", err)
	}
	threeInputs := []string{"one", "two", "three"}
	rawCases := []struct {
		method, body string
	}{
		{http.MethodPost, teiEmbedBody(t, threeInputs, testkit.TEITruncateTrue)},
		{http.MethodPost, `{"inputs":["x"],"truncate":null}`},
		{http.MethodPost, `{"inputs":["x"],"truncate":"false"}`},
		{http.MethodGet, ""},
		{http.MethodPost, `{"inputs":`},
	}
	for _, rc := range rawCases {
		rawEmbed(t, ctx, f, rc.method, rc.body)
	}

	assertEmbedLog(t, f, []testkit.TEIEmbedRequest{
		{Decoded: true, Inputs: len(embedInputs), Truncate: testkit.TEITruncateAbsent, Status: http.StatusOK},
		{Decoded: true, Inputs: 1, Truncate: testkit.TEITruncateFalse, Status: http.StatusOK},
		{Decoded: true, Inputs: len(overLimitBatch), Truncate: testkit.TEITruncateFalse, Status: http.StatusOK},
		{Decoded: true, Inputs: len(threeInputs), Truncate: testkit.TEITruncateTrue, Status: http.StatusOK},
		// null and a non-boolean read as absent.
		{Decoded: true, Inputs: 1, Truncate: testkit.TEITruncateAbsent, Status: http.StatusOK},
		{Decoded: true, Inputs: 1, Truncate: testkit.TEITruncateAbsent, Status: http.StatusOK},
		{Decoded: false, Status: http.StatusMethodNotAllowed},
		{Decoded: false, Status: http.StatusBadRequest},
	})

	// The record is a copy: changing it leaves the fake's record alone.
	snapshot := f.EmbedRequestLog()
	snapshot[0].Status = http.StatusTeapot
	if got := f.EmbedRequestLog()[0].Status; got != http.StatusOK {
		t.Fatalf("EmbedRequestLog()[0].Status = %d after editing a returned copy; want %d", got, http.StatusOK)
	}
}

func TestFakeTEIServer_EmbedRequestLog_RecordsRefusedRequests(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeTEIServer(t)
	c := teiClient(t, f)
	ctx, cancel := probeCtx(t)
	defer cancel()
	noTrunc := core.WithNoTruncation(ctx)

	f.SetEmbedOutage(true)
	if _, err := c.Embed(noTrunc, overLimitBatch); err == nil {
		t.Fatal("Embed during the outage succeeded; want an error")
	}
	f.SetEmbedOutage(false)
	f.SetOverloaded(true)
	if _, err := c.Embed(noTrunc, overLimitBatch); err == nil {
		t.Fatal("Embed while overloaded succeeded; want an error")
	}
	f.SetOverloaded(false)
	f.SetInputLimit(fakeTEIInputLimit)
	if _, err := c.Embed(noTrunc, overLimitBatch); err == nil {
		t.Fatal("over-limit Embed with no truncation succeeded; want an error")
	}
	if _, err := c.Embed(noTrunc, []string{withinLimitInput}); err != nil {
		t.Fatalf("within-limit Embed with no truncation: %v", err)
	}

	refused := testkit.TEIEmbedRequest{Decoded: true, Inputs: len(overLimitBatch), Truncate: testkit.TEITruncateFalse}
	outage, overloaded, tooLong := refused, refused, refused
	outage.Status = http.StatusServiceUnavailable
	overloaded.Status = http.StatusTooManyRequests
	tooLong.Status = http.StatusUnprocessableEntity
	assertEmbedLog(t, f, []testkit.TEIEmbedRequest{
		outage, overloaded, tooLong,
		{Decoded: true, Inputs: 1, Truncate: testkit.TEITruncateFalse, Status: http.StatusOK},
	})
}

// TestFakeTEIServer_SetInputLimit_RefusesOverLimitNoTruncationWhole is
// demo evidence for the Epic: run with -v to see the refusal.
func TestFakeTEIServer_SetInputLimit_RefusesOverLimitNoTruncationWhole(t *testing.T) {
	t.Parallel()
	ctx, cancel := probeCtx(t)
	defer cancel()

	for _, tc := range []struct {
		name   string
		inputs []string
	}{
		{"one input within the limit and one over", overLimitBatch},
		{"a single input one byte over", []string{overLimitInput}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := testkit.StartFakeTEIServer(t)
			f.SetInputLimit(fakeTEIInputLimit)

			status, raw := rawEmbed(t, ctx, f, http.MethodPost, teiEmbedBody(t, tc.inputs, testkit.TEITruncateFalse))
			t.Logf("limit %d bytes, inputs of %v bytes, \"truncate\": false -> HTTP %d %s",
				fakeTEIInputLimit, byteLengths(tc.inputs), status, bytes.TrimSpace(raw))
			if status != http.StatusUnprocessableEntity {
				t.Fatalf("status %d; want %d", status, http.StatusUnprocessableEntity)
			}
			var env teiErrorEnvelope
			if err := json.Unmarshal(raw, &env); err != nil {
				t.Fatalf("body %q is not TEI's error envelope, so not vectors either: %v", raw, err)
			}
			if env.ErrorType != teiErrorTypeValidation {
				t.Errorf("error_type %q; want %q", env.ErrorType, teiErrorTypeValidation)
			}
			for _, want := range []string{
				fmt.Sprintf("less than %d tokens", fakeTEIInputLimit),
				fmt.Sprintf("Given: %d", len(overLimitInput)),
			} {
				if !strings.Contains(env.Error, want) {
					t.Errorf("error %q does not name %q", env.Error, want)
				}
			}
			if strings.Contains(env.Error, overLimitInput) {
				t.Errorf("error %q quotes the input; it must name only lengths", env.Error)
			}

			// Through the production client: rejected input carrying 422, no vectors.
			vecs, err := teiClient(t, f).Embed(core.WithNoTruncation(ctx), tc.inputs)
			t.Logf("tei.Client.Embed with core.WithNoTruncation -> vectors %d, err: %v", len(vecs), err)
			if vecs != nil {
				t.Errorf("Embed returned %d vectors; want none", len(vecs))
			}
			assertRejectedInput(t, err, http.StatusUnprocessableEntity)
		})
	}
}

// byteLengths returns each input's length in bytes, for log lines that
// must not carry the input text.
func byteLengths(inputs []string) []int {
	out := make([]int, len(inputs))
	for i, in := range inputs {
		out[i] = len(in)
	}
	return out
}

// TestFakeTEIServer_SetInputLimit_AnswersWithinLimitOrTruncationAllowed
// is demo evidence for the Epic: run with -v to see the over-limit batch
// get vectors when truncation is allowed.
func TestFakeTEIServer_SetInputLimit_AnswersWithinLimitOrTruncationAllowed(t *testing.T) {
	t.Parallel()
	ctx, cancel := probeCtx(t)
	defer cancel()

	for _, tc := range []struct {
		name     string
		setLimit func(f *testkit.FakeTEIServer)
		truncate testkit.TEITruncate
		inputs   []string
	}{
		{"limit, no truncation, input exactly at the limit",
			func(f *testkit.FakeTEIServer) { f.SetInputLimit(fakeTEIInputLimit) },
			testkit.TEITruncateFalse, []string{withinLimitInput, atLimitInput}},
		{"limit, truncate absent (plain call), over-limit batch",
			func(f *testkit.FakeTEIServer) { f.SetInputLimit(fakeTEIInputLimit) },
			testkit.TEITruncateAbsent, overLimitBatch},
		{"limit, truncate true (raw request), over-limit batch",
			func(f *testkit.FakeTEIServer) { f.SetInputLimit(fakeTEIInputLimit) },
			testkit.TEITruncateTrue, overLimitBatch},
		{"no limit, no truncation, over-limit batch",
			func(*testkit.FakeTEIServer) {},
			testkit.TEITruncateFalse, overLimitBatch},
		{"no limit, truncate absent, over-limit batch",
			func(*testkit.FakeTEIServer) {},
			testkit.TEITruncateAbsent, overLimitBatch},
		{"no limit, truncate true, over-limit batch",
			func(*testkit.FakeTEIServer) {},
			testkit.TEITruncateTrue, overLimitBatch},
		{"limit cleared with 0, no truncation, over-limit batch",
			func(f *testkit.FakeTEIServer) { f.SetInputLimit(fakeTEIInputLimit); f.SetInputLimit(0) },
			testkit.TEITruncateFalse, overLimitBatch},
		{"negative limit clears, no truncation, over-limit batch",
			func(f *testkit.FakeTEIServer) { f.SetInputLimit(fakeTEIInputLimit); f.SetInputLimit(-1) },
			testkit.TEITruncateFalse, overLimitBatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := testkit.StartFakeTEIServer(t)
			tc.setLimit(f)
			vecs, err := embedWith(t, ctx, f, tc.truncate, tc.inputs)
			t.Logf("inputs of %v bytes, truncate %s -> vectors %d, err: %v",
				byteLengths(tc.inputs), tc.truncate, len(vecs), err)
			if err != nil {
				t.Fatalf("Embed: %v; want vectors", err)
			}
			assertVectors(t, vecs, tc.inputs)
			// The case sent the "truncate" state it names.
			assertEmbedLog(t, f, []testkit.TEIEmbedRequest{
				{Decoded: true, Inputs: len(tc.inputs), Truncate: tc.truncate, Status: http.StatusOK},
			})
		})
	}
}

func TestFakeTEIServer_SetOverloaded_429UntilCleared(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeTEIServer(t)
	c := teiClient(t, f)
	ctx, cancel := probeCtx(t)
	defer cancel()

	f.SetOverloaded(true)
	for _, truncate := range []testkit.TEITruncate{testkit.TEITruncateAbsent, testkit.TEITruncateFalse} {
		vecs, err := embedWith(t, ctx, f, truncate, embedInputs)
		if vecs != nil {
			t.Errorf("truncate %s: %d vectors while overloaded; want none", truncate, len(vecs))
		}
		// tei.Client maps every 4xx, 429 included, to rejected input;
		// SR-10.7 classifies by the status it carries.
		assertRejectedInput(t, err, http.StatusTooManyRequests)
	}
	status, raw := rawEmbed(t, ctx, f, http.MethodPost, teiEmbedBody(t, embedInputs, testkit.TEITruncateTrue))
	if status != http.StatusTooManyRequests {
		t.Fatalf("raw /embed while overloaded: status %d; want %d", status, http.StatusTooManyRequests)
	}
	var env teiErrorEnvelope
	if err := json.Unmarshal(raw, &env); err != nil || env.ErrorType != teiErrorTypeOverloaded || env.Error == "" {
		t.Fatalf("raw /embed while overloaded: body %q; want TEI's envelope with error_type %q (err %v)",
			raw, teiErrorTypeOverloaded, err)
	}

	f.SetOverloaded(false)
	assertEmbedAnswers(t, ctx, c, "after the overload cleared")
}

func TestFakeTEIServer_EmbedControls_Precedence(t *testing.T) {
	t.Parallel()
	ctx, cancel := probeCtx(t)
	defer cancel()
	overLimitNoTrunc := teiEmbedBody(t, overLimitBatch, testkit.TEITruncateFalse)
	const undecodable = `{"inputs":`

	for _, tc := range []struct {
		name               string
		outage, overloaded bool
		limit              bool
		method, body       string
		wantStatus         int
		wantErrorType      string // "" skips the envelope check
	}{
		{"outage beats overload and limit", true, true, true,
			http.MethodPost, overLimitNoTrunc, http.StatusServiceUnavailable, teiErrorTypeOutage},
		{"outage beats a wrong method", true, false, false,
			http.MethodGet, "", http.StatusServiceUnavailable, teiErrorTypeOutage},
		{"overload beats limit", false, true, true,
			http.MethodPost, overLimitNoTrunc, http.StatusTooManyRequests, teiErrorTypeOverloaded},
		{"overload beats a wrong method", false, true, false,
			http.MethodGet, "", http.StatusTooManyRequests, teiErrorTypeOverloaded},
		{"overload beats an undecodable body", false, true, false,
			http.MethodPost, undecodable, http.StatusTooManyRequests, teiErrorTypeOverloaded},
		{"wrong method beats limit", false, false, true,
			http.MethodGet, "", http.StatusMethodNotAllowed, ""},
		{"undecodable body beats limit", false, false, true,
			http.MethodPost, undecodable, http.StatusBadRequest, ""},
		{"limit alone refuses", false, false, true,
			http.MethodPost, overLimitNoTrunc, http.StatusUnprocessableEntity, teiErrorTypeValidation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := testkit.StartFakeTEIServer(t)
			f.SetEmbedOutage(tc.outage)
			f.SetOverloaded(tc.overloaded)
			if tc.limit {
				f.SetInputLimit(fakeTEIInputLimit)
			}
			status, raw := rawEmbed(t, ctx, f, tc.method, tc.body)
			if status != tc.wantStatus {
				t.Fatalf("status %d (body %q); want %d", status, raw, tc.wantStatus)
			}
			if tc.wantErrorType != "" {
				var env teiErrorEnvelope
				if err := json.Unmarshal(raw, &env); err != nil || env.ErrorType != tc.wantErrorType {
					t.Fatalf("body %q; want TEI's envelope with error_type %q (err %v)", raw, tc.wantErrorType, err)
				}
			}
			if log := f.EmbedRequestLog(); len(log) != 1 || log[0].Status != tc.wantStatus {
				t.Fatalf("EmbedRequestLog = %+v; want one entry with status %d", log, tc.wantStatus)
			}
		})
	}
}

func TestFakeTEIServer_EmbedControls_LeaveInfoHealthy(t *testing.T) {
	t.Parallel()
	ctx, cancel := probeCtx(t)
	defer cancel()

	for _, tc := range []struct {
		name string
		set  func(f *testkit.FakeTEIServer)
	}{
		{"overloaded", func(f *testkit.FakeTEIServer) { f.SetOverloaded(true) }},
		{"input limit", func(f *testkit.FakeTEIServer) { f.SetInputLimit(fakeTEIInputLimit) }},
		{"every /embed control", func(f *testkit.FakeTEIServer) {
			f.SetEmbedOutage(true)
			f.SetOverloaded(true)
			f.SetInputLimit(fakeTEIInputLimit)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := testkit.StartFakeTEIServer(t)
			tc.set(f)
			if err := f.HealthChecker().Health(ctx); err != nil {
				t.Fatalf("/info with %s set: %v; want healthy", tc.name, err)
			}
			if got := f.EmbedRequests(); got != 0 {
				t.Fatalf("EmbedRequests = %d after /info alone; want 0", got)
			}
		})
	}
}

func TestFakeLlamaServer_SetHealthy_FlipsProbeChunker(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeLlamaServer(t)
	p := &availability.Probes{Chunker: f.HealthChecker(), Timeout: testkit.ProbeBackstopTimeout}
	ctx, cancel := probeCtx(t)
	defer cancel()

	if got := p.ProbeChunker(ctx); !got.Up {
		t.Fatalf("healthy default: ProbeChunker = %+v; want up", got)
	}
	f.SetHealthy(false)
	if got := p.ProbeChunker(ctx); got.Up || got.Reason != availability.ReasonChunkerDown {
		t.Fatalf("after SetHealthy(false): ProbeChunker = %+v; want down/%q", got, availability.ReasonChunkerDown)
	}
}

func TestFakeLlamaServer_SetHang_ExceedsProbeTimeout(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeLlamaServer(t)
	f.SetHang(true)
	defer f.SetHang(false)

	p := &availability.Probes{Chunker: f.HealthChecker()}
	ctx, cancel := probeCtx(t)
	defer cancel()

	start := time.Now()
	got := p.ProbeChunker(ctx)
	elapsed := time.Since(start)

	if got.Up {
		t.Fatalf("hung llama-server: ProbeChunker = %+v; want down", got)
	}
	if elapsed < availability.DefaultProbeTimeout {
		t.Fatalf("hang returned in %s; want >= DefaultProbeTimeout=%s", elapsed, availability.DefaultProbeTimeout)
	}
}

// decisionsSchema and summarySchema have the shape of the chunker's
// boundary-batch and topic-summary schemas (internal/worker), which
// the fake dispatches on.
func decisionsSchema(n int) map[string]any {
	return map[string]any{
		"type": "object",
		"properties": map[string]any{
			"decisions": map[string]any{
				"type": "array", "minItems": n, "maxItems": n,
				"items": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"index": map[string]any{"type": "integer", "minimum": 1, "maximum": n},
						"split": map[string]any{"type": "boolean"},
					},
					"required": []string{"index", "split"},
				},
			},
		},
		"required": []string{"decisions"},
	}
}

func summarySchema() map[string]any {
	return map[string]any{
		"type":       "object",
		"properties": map[string]any{"summary": map[string]any{"type": "string"}},
		"required":   []string{"summary"},
	}
}

// completionClient is the production llama-server client pointed at f.
func completionClient(t *testing.T, f *testkit.FakeLlamaServer) *llm.HTTPClient {
	t.Helper()
	c, err := llm.New(llm.Options{BaseURL: f.URL})
	if err != nil {
		t.Fatalf("llm.New(%s): %v", f.URL, err)
	}
	return c
}

type decisionsAnswer struct {
	Decisions []struct {
		Index int  `json:"index"`
		Split bool `json:"split"`
	} `json:"decisions"`
}

type summaryAnswer struct {
	Summary string `json:"summary"`
}

func TestFakeLlamaServer_Completion_AnswersWorkerSchemas(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeLlamaServer(t)
	c := completionClient(t, f)
	ctx, cancel := probeCtx(t)
	defer cancel()

	var d decisionsAnswer
	if err := c.Complete(ctx, llm.CompletionRequest{Prompt: "boundary batch prompt", Schema: decisionsSchema(3)}, &d); err != nil {
		t.Fatalf("Complete(decisions): %v", err)
	}
	if len(d.Decisions) != 3 {
		t.Fatalf("decisions = %+v; want exactly minItems (3)", d.Decisions)
	}
	for i, dec := range d.Decisions {
		if dec.Index != i+1 || !dec.Split {
			t.Fatalf("decision %d = %+v; want index %d, split true", i, dec, i+1)
		}
	}

	prompt := "summarise the alpha bravo charlie exchange"
	var s1, s2, other summaryAnswer
	for _, call := range []struct {
		prompt string
		dst    *summaryAnswer
	}{{prompt, &s1}, {prompt, &s2}, {"summarise the delta echo foxtrot exchange", &other}} {
		if err := c.Complete(ctx, llm.CompletionRequest{Prompt: call.prompt, Schema: summarySchema()}, call.dst); err != nil {
			t.Fatalf("Complete(summary, %q): %v", call.prompt, err)
		}
	}
	if s1.Summary == "" || strings.ContainsAny(s1.Summary, "\r\n") {
		t.Fatalf("summary %q; want a non-empty single line", s1.Summary)
	}
	if s1 != s2 {
		t.Fatalf("one prompt, two summaries: %q vs %q", s1.Summary, s2.Summary)
	}
	if other == s1 {
		t.Fatalf("different prompts gave the same summary %q; it must derive from the prompt", s1.Summary)
	}
	if got := f.Completions(); got != 4 {
		t.Fatalf("Completions() = %d; want 4", got)
	}
}

func TestFakeLlamaServer_Completion_WireShape(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeLlamaServer(t)
	body, _ := json.Marshal(map[string]any{"prompt": "p", "json_schema": decisionsSchema(2), "n_predict": 64})
	resp, err := http.Post(f.URL+"/completion", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /completion: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
		t.Fatalf("status %d, content type %q; want 200 application/json", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	var wire struct {
		Content    *string `json:"content"`
		Stop       bool    `json:"stop"`
		StoppedEOS bool    `json:"stopped_eos"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&wire); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if wire.Content == nil || !wire.Stop || !wire.StoppedEOS {
		t.Fatalf("response %+v; want a content string with stop and stopped_eos true", wire)
	}
	var d decisionsAnswer
	if err := json.Unmarshal([]byte(*wire.Content), &d); err != nil || len(d.Decisions) != 2 {
		t.Fatalf("content %q is not two decisions as a JSON string (err %v)", *wire.Content, err)
	}
}

func TestFakeLlamaServer_Completion_RejectsBadRequests(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeLlamaServer(t)
	cases := []struct {
		name   string
		method string
		body   string
		want   int
	}{
		{"GET", http.MethodGet, "", http.StatusMethodNotAllowed},
		{"PUT", http.MethodPut, `{"prompt":"p","json_schema":{}}`, http.StatusMethodNotAllowed},
		{"undecodable body", http.MethodPost, `{"prompt":`, http.StatusBadRequest},
		{"empty prompt", http.MethodPost, `{"prompt":"","json_schema":{"properties":{"summary":{"type":"string"}}}}`, http.StatusBadRequest},
		{"missing json_schema", http.MethodPost, `{"prompt":"p"}`, http.StatusBadRequest},
		{"null json_schema", http.MethodPost, `{"prompt":"p","json_schema":null}`, http.StatusBadRequest},
		{"schema with neither property", http.MethodPost, `{"prompt":"p","json_schema":{"properties":{"other":{"type":"string"}}}}`, http.StatusBadRequest},
		{"decisions schema without a count", http.MethodPost, `{"prompt":"p","json_schema":{"properties":{"decisions":{"type":"array"}}}}`, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(tc.method, f.URL+"/completion", strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("%s /completion: %v", tc.method, err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("status %d; want %d", resp.StatusCode, tc.want)
			}
			if tc.want == http.StatusMethodNotAllowed && resp.Header.Get("Allow") != http.MethodPost {
				t.Fatalf("Allow header %q; want POST", resp.Header.Get("Allow"))
			}
			var env struct {
				Error struct {
					Message string `json:"message"`
				} `json:"error"`
			}
			if err := json.NewDecoder(resp.Body).Decode(&env); err != nil || env.Error.Message == "" {
				t.Fatalf("body is not llama-server's error envelope with a message (err %v)", err)
			}
		})
	}
	if got := f.Completions(); got != 0 {
		t.Fatalf("Completions() = %d after only rejected requests; want 0", got)
	}

	// The production client sees a rejection, not a malformed answer.
	err := completionClient(t, f).Complete(context.Background(), llm.CompletionRequest{
		Prompt: "p", Schema: map[string]any{"properties": map[string]any{"other": map[string]any{}}},
	}, &summaryAnswer{})
	if !llm.IsBackendRejectedRequest(err) {
		t.Fatalf("client error for an unknown schema = %v; want a backend-rejected-request error", err)
	}
}

// TestFakeLlamaServer_Completion_IgnoresHealthFaults: with /health down
// and hung, /completion answers without waiting on the hang, and both
// faults still hold on /health. Whether a request waited on the hang is
// read from HangWaits, not from how long it took, so host load cannot
// flip the outcome (b.vya).
func TestFakeLlamaServer_Completion_IgnoresHealthFaults(t *testing.T) {
	t.Parallel()
	f := testkit.StartFakeLlamaServer(t)
	f.SetHealthy(false)
	f.SetHang(true)
	defer f.SetHang(false)
	c := completionClient(t, f)
	ctx, cancel := probeCtx(t)
	defer cancel()

	var s summaryAnswer
	if err := c.Complete(ctx, llm.CompletionRequest{Prompt: "still answering", Schema: summarySchema()}, &s); err != nil {
		t.Fatalf("Complete while /health is down and hung: %v", err)
	}
	if f.Completions() != 1 {
		t.Fatalf("Completions() = %d; want 1", f.Completions())
	}
	if n := f.HangWaits(); n != 0 {
		t.Fatalf("HangWaits() = %d after a /completion request; want 0: /completion waited on the /health hang", n)
	}

	// The faults still hold on /health: a probe there waits on the hang,
	// and once SetHang(false) releases it, reports the chunker down with
	// the bare reason, from SetHealthy(false).
	p := &availability.Probes{Chunker: f.HealthChecker(), Timeout: testkit.ProbeBackstopTimeout}
	probed := make(chan availability.ProbeResult, 1)
	go func() { probed <- p.ProbeChunker(ctx) }()
	deadline := time.Now().Add(testkit.ProbeBackstopTimeout)
	for f.HangWaits() == 0 && len(probed) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	f.SetHang(false)
	got := <-probed
	if n := f.HangWaits(); n != 1 {
		t.Fatalf("HangWaits() = %d after a /health probe while hung (probe result %+v); want 1: /health did not wait on the hang", n, got)
	}
	if got.Up || got.Reason != availability.ReasonChunkerDown {
		t.Fatalf("ProbeChunker = %+v while down and hung; want down/%q", got, availability.ReasonChunkerDown)
	}
}

// openTestStore opens a store at a fresh temp dir and registers cleanup.
func openTestStore(t *testing.T) *store.Store {
	t.Helper()
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open(%q): %v", dir, err)
	}
	t.Cleanup(func() { _ = s.Close() })
	// Belt-and-braces sanity: path resolves under dir.
	if !filepath.IsAbs(dir) {
		t.Fatalf("temp dir not absolute: %q", dir)
	}
	return s
}

func TestSeedUpgradeState_RoundTripsThroughReader(t *testing.T) {
	t.Parallel()
	s := openTestStore(t)
	testkit.SeedUpgradeState(t, s.DB(), 3, 7)

	reader := availability.NewUpgradeStateReader(s.DB())
	ctx, cancel := probeCtx(t)
	defer cancel()

	row, err := reader.Read(ctx)
	if err != nil {
		t.Fatalf("Read after seed: %v", err)
	}
	if !row.InProgress || row.Done != 3 || row.Total != 7 {
		t.Fatalf("Read after seed: got %+v; want {InProgress:true Done:3 Total:7}", row)
	}

	// Re-seed with new counters — INSERT OR REPLACE overwrites.
	testkit.SeedUpgradeState(t, s.DB(), 6, 7)
	row2, err := reader.Read(ctx)
	if err != nil {
		t.Fatalf("Read after re-seed: %v", err)
	}
	if !row2.InProgress || row2.Done != 6 || row2.Total != 7 {
		t.Fatalf("Read after re-seed: got %+v; want {InProgress:true Done:6 Total:7}", row2)
	}

	// Clear → reader reports not in progress.
	testkit.ClearUpgradeState(t, s.DB())
	row3, err := reader.Read(ctx)
	if err != nil {
		t.Fatalf("Read after clear: %v", err)
	}
	if row3.InProgress {
		t.Fatalf("Read after clear: got %+v; want InProgress=false", row3)
	}
}

func TestDBFault_FlipsProbeDB_StatusStillAnswers(t *testing.T) {
	t.Parallel()
	s := openTestStore(t)
	fault := testkit.NewDBFault(t, s.DB())
	// Second probe wired healthy so we can prove the aggregator still
	// runs (the status surface stays answerable) while DB is down.
	tei := testkit.StartFakeTEIServer(t)
	llama := testkit.StartFakeLlamaServer(t)

	build := func() *availability.Probes {
		return &availability.Probes{
			DB:                     fault.DB(),
			Embedder:               tei.HealthChecker(),
			Chunker:                llama.HealthChecker(),
			IngestSourceConfigured: true,
			Timeout:                testkit.ProbeBackstopTimeout,
		}
	}

	ctx, cancel := probeCtx(t)
	defer cancel()

	// Up: DB probe passes.
	if got := build().ProbeDB(ctx); !got.Up {
		t.Fatalf("fault-up: ProbeDB = %+v; want up", got)
	}
	// Down: DB probe reports down with the expected reason.
	fault.SetDown(true)
	if got := build().ProbeDB(ctx); got.Up || got.Reason != availability.ReasonDatabaseUnavailable {
		t.Fatalf("fault-down: ProbeDB = %+v; want down/%q", got, availability.ReasonDatabaseUnavailable)
	}
	// Status fan-out still answers under DB fault — this is the
	// "status path stays answerable" property.
	stat := build().Status(ctx)
	if stat.Query.State != availability.StateNotOperational || stat.Query.Reason != availability.ReasonDatabaseUnavailable {
		t.Fatalf("status with DB down: Query = %+v; want not_operational/%q", stat.Query, availability.ReasonDatabaseUnavailable)
	}
	if stat.Ingest.State != availability.StateNotOperational || stat.Ingest.Reason != availability.ReasonDatabaseUnavailable {
		t.Fatalf("status with DB down: Ingest = %+v; want not_operational/%q", stat.Ingest, availability.ReasonDatabaseUnavailable)
	}
	// Restore.
	fault.SetDown(false)
	if got := build().ProbeDB(ctx); !got.Up {
		t.Fatalf("post-restore: ProbeDB = %+v; want up", got)
	}
}

// TestFaultControls_ConcurrentFlip_RaceClean drives every fault flag
// from N goroutines while another goroutine polls the aggregator's
// Status fan-out. Under -race any lock discipline gap surfaces here.
// The assertion is intentionally weak on VALUES — the race detector is
// the primary observable; the loop count is picked to be long enough
// for the scheduler to interleave many flips.
func TestFaultControls_ConcurrentFlip_RaceClean(t *testing.T) {
	t.Parallel()
	s := openTestStore(t)
	fault := testkit.NewDBFault(t, s.DB())
	tei := testkit.StartFakeTEIServer(t)
	llama := testkit.StartFakeLlamaServer(t)

	build := func() *availability.Probes {
		return &availability.Probes{
			DB:       fault.DB(),
			Embedder: tei.HealthChecker(),
			Chunker:  llama.HealthChecker(),
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Flipper goroutines — one per fault control.
	flippers := []func(bool){
		func(v bool) { fault.SetDown(v) },
		func(v bool) { tei.SetHealthy(v) },
		func(v bool) { llama.SetHealthy(v) },
		func(v bool) { tei.SetEmbedOutage(v) },
		func(v bool) { tei.SetOverloaded(v) },
		func(v bool) {
			if v {
				tei.SetInputLimit(fakeTEIInputLimit)
			} else {
				tei.SetInputLimit(0)
			}
		},
	}
	for _, fn := range flippers {
		fn := fn
		wg.Add(1)
		go func() {
			defer wg.Done()
			toggle := true
			for {
				select {
				case <-stop:
					return
				default:
				}
				fn(toggle)
				toggle = !toggle
			}
		}()
	}

	// Poller goroutine — repeatedly invokes Status until stop closes.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = build().Status(ctx)
		}
	}()

	// Embedder goroutine — /embed requests read every /embed control and
	// append to the request record while the flippers run and the record
	// is read.
	embedder := teiClient(t, tei)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_, _ = embedder.Embed(core.WithNoTruncation(ctx), overLimitBatch)
			_ = tei.EmbedRequestLog()
		}
	}()

	// Let the interleaving run for a bounded time.
	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()
}
