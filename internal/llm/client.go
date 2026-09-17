package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/config"
)

// DefaultRequestTimeout bounds one completion HTTP round-trip. A
// 7B-class model on an L40 emits a schema-constrained ~200-token
// object in well under a minute; a ninety-second ceiling keeps a
// wedged server from stalling the caller without amputating a
// genuine warm-up stall or an unusually long boundary decision.
// Callers that need a different budget pass Options.RequestTimeout
// (or supply their own HTTPClient outright).
const DefaultRequestTimeout = 90 * time.Second

// Options configures a Client. The zero value is not valid; use
// New. Fields are additive.
type Options struct {
	// BaseURL is the llama-server root — scheme, host, port. Path
	// is preserved so an operator can front the server behind a
	// reverse proxy that adds a prefix, but SR-3.2's on-box posture
	// requires the host to be loopback (matches the TEI client's
	// stance — one file owns the predicate, config.IsLoopbackHost).
	BaseURL string

	// Model is the model identifier the caller expects the server
	// to be serving. Forwarded on the wire as the request's "model"
	// field so a mis-configured sidecar (wrong GGUF loaded) fails
	// loudly rather than silently producing garbage. Empty means
	// "do not send"; llama-server ignores the field either way, but
	// tests and probes benefit from having it echoed back.
	Model string

	// HTTPClient overrides the underlying transport. When nil the
	// constructor installs an http.Client with DefaultRequestTimeout.
	// Provided primarily as an injection seam for tests.
	HTTPClient *http.Client

	// RequestTimeout overrides DefaultRequestTimeout for the shared
	// http.Client the constructor builds. Ignored when HTTPClient
	// is set (the caller then owns the timeout).
	RequestTimeout time.Duration
}

// HTTPClient speaks llama-server's HTTP API. It satisfies the
// package's Client interface; callers that only need the interface
// (production wiring, tier-2 boundary code, topic summariser) hold
// a Client and never mention this concrete type.
type HTTPClient struct {
	base  string
	model string
	hc    *http.Client
}

// Compile-time assertion that *HTTPClient satisfies Client. Catches
// interface drift at build time so a signature change on Client
// fails compilation of this package rather than at the first caller.
var _ Client = (*HTTPClient)(nil)

// New constructs an HTTPClient. Loopback enforcement is structural: any
// non-loopback host in opts.BaseURL is a constructor error, matching
// SR-3.2's "the sidecar is on-box" posture. Accepted loopback
// spellings are 127.0.0.1, ::1, and localhost (config package owns
// the predicate — see internal/config.IsLoopbackHost).
func New(opts Options) (*HTTPClient, error) {
	if opts.BaseURL == "" {
		return nil, errors.New("llm.New: BaseURL is required")
	}
	u, err := url.Parse(opts.BaseURL)
	if err != nil {
		return nil, fmt.Errorf("llm.New: parse BaseURL: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("llm.New: BaseURL scheme must be http or https, got %q", u.Scheme)
	}
	if u.Host == "" {
		return nil, errors.New("llm.New: BaseURL missing host")
	}
	if !config.IsLoopbackHost(u.Host) {
		return nil, fmt.Errorf(
			"llm.New: BaseURL host %q is not loopback (allowed: 127.0.0.1, ::1, localhost) — "+
				"SR-3.2 requires the llama-server sidecar to be on-box",
			u.Host,
		)
	}

	hc := opts.HTTPClient
	if hc == nil {
		to := opts.RequestTimeout
		if to <= 0 {
			to = DefaultRequestTimeout
		}
		hc = &http.Client{Timeout: to}
	}

	// Strip any trailing slash so path joins produce a single '/'.
	base := strings.TrimRight(opts.BaseURL, "/")
	return &HTTPClient{base: base, model: opts.Model, hc: hc}, nil
}

// completionRequestWire is the JSON body sent to POST /completion.
// Kept private: nothing outside speaks this protocol. Field names
// mirror llama.cpp llama-server's server.cpp exactly — do not
// rename without checking the upstream source.
type completionRequestWire struct {
	Prompt      string   `json:"prompt"`
	JSONSchema  any      `json:"json_schema"`
	NPredict    int      `json:"n_predict,omitempty"`
	Temperature float32  `json:"temperature,omitempty"`
	Stop        []string `json:"stop,omitempty"`
	Model       string   `json:"model,omitempty"`
	// CachePrompt tells llama-server to reuse the KV cache across
	// calls that share a prefix. Boundary-resolution prompts in E8
	// share a long system template; this flag makes that reuse
	// automatic without callers having to manage cache slots.
	CachePrompt bool `json:"cache_prompt"`
}

// completionResponseWire is the subset of llama-server's /completion
// response the client consumes. llama-server ships many more fields
// (timings, tokens_predicted, stopping_word, ...) that we
// intentionally ignore — future consumers can extend this struct.
type completionResponseWire struct {
	Content string `json:"content"`
	// Stopped signals llama-server hit its own stop condition rather
	// than truncating mid-token. Not currently used by callers but
	// carried so log lines can distinguish clean-stop from budget-cap
	// without a second decode.
	Stopped bool `json:"stopped_eos"`
}

// healthResponseWire mirrors llama-server's /health envelope. The
// server returns {"status":"ok"} on ready and {"status":"loading
// model"} (or similar) during warm-up; the string is inspected so
// warm-up looks like unreachable to the caller rather than a
// spurious "ready".
type healthResponseWire struct {
	Status string `json:"status"`
}

// errorResponseWire mirrors llama-server's error envelope on
// 4xx / 5xx. The upstream shape is {"error": {"message": "...",
// "type": "..."}} but older builds emit a bare string; both are
// tolerated by decodeErrorMessage.
type errorResponseWire struct {
	Error struct {
		Message string `json:"message"`
		Type    string `json:"type"`
	} `json:"error"`
}

// Health issues GET /health and returns nil when the server reports
// ready. Any transport failure, non-2xx status, or non-"ok" status
// string is returned as *UnreachableError so a startup gate can
// treat warm-up and outage identically without inspecting the wrap
// chain.
func (c *HTTPClient) Health(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/health", nil)
	if err != nil {
		return fmt.Errorf("llm.HTTPClient.Health: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.hc.Do(req)
	if err != nil {
		return &UnreachableError{Op: "health", Err: err}
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return &UnreachableError{Op: "health", Err: fmt.Errorf("read /health body: %w", err)}
	}
	if resp.StatusCode >= 400 {
		return &UnreachableError{
			Op:  "health",
			Err: fmt.Errorf("HTTP %d from /health: %s", resp.StatusCode, decodeErrorMessage(raw)),
		}
	}

	var hr healthResponseWire
	if err := json.Unmarshal(raw, &hr); err != nil {
		return &UnreachableError{
			Op:  "health",
			Err: fmt.Errorf("decode /health envelope: %w", err),
		}
	}
	// llama-server's "ok" is the ready signal. Anything else
	// ("loading model", "no slot available") is not-yet-ready and
	// the operator-facing view treats that as unreachable.
	if !strings.EqualFold(hr.Status, "ok") {
		return &UnreachableError{
			Op:  "health",
			Err: fmt.Errorf("/health reports %q (not ok)", hr.Status),
		}
	}
	return nil
}

// Complete issues POST /completion with the caller's prompt and
// schema, then unmarshals the model's structured output into dst.
// See the Client interface comment for the exact error contract.
func (c *HTTPClient) Complete(ctx context.Context, r CompletionRequest, dst any) error {
	if r.Prompt == "" {
		return errors.New("llm.HTTPClient.Complete: Prompt must be non-empty")
	}
	if r.Schema == nil {
		return errors.New("llm.HTTPClient.Complete: Schema must be non-nil")
	}
	if dst == nil {
		return errors.New("llm.HTTPClient.Complete: dst must be non-nil")
	}

	// json.RawMessage is embedded verbatim; other Go values get
	// marshalled by the outer encoder. Doing the branch here keeps
	// the wire struct's field a single `any` and lets callers hand us
	// either a pre-serialised schema or a live map / struct.
	var schemaField any
	switch s := r.Schema.(type) {
	case json.RawMessage:
		if len(s) == 0 {
			return errors.New("llm.HTTPClient.Complete: Schema RawMessage is empty")
		}
		schemaField = s
	case []byte:
		if len(s) == 0 {
			return errors.New("llm.HTTPClient.Complete: Schema []byte is empty")
		}
		schemaField = json.RawMessage(s)
	default:
		schemaField = s
	}

	wire := completionRequestWire{
		Prompt:      r.Prompt,
		JSONSchema:  schemaField,
		NPredict:    r.MaxTokens,
		Temperature: r.Temperature,
		Stop:        r.Stop,
		Model:       c.model,
		CachePrompt: true,
	}
	body, err := json.Marshal(wire)
	if err != nil {
		return fmt.Errorf("llm.HTTPClient.Complete: marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/completion", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("llm.HTTPClient.Complete: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.hc.Do(req)
	if err != nil {
		return &UnreachableError{Op: "complete", Err: err}
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return &UnreachableError{Op: "complete", Err: fmt.Errorf("read body: %w", err)}
	}

	if resp.StatusCode >= 500 {
		return &UnreachableError{
			Op:  "complete",
			Err: fmt.Errorf("HTTP %d: %s", resp.StatusCode, decodeErrorMessage(raw)),
		}
	}
	if resp.StatusCode >= 400 {
		return &BackendRejectedRequestError{
			Op:         "complete",
			StatusCode: resp.StatusCode,
			Err:        fmt.Errorf("HTTP %d: %s", resp.StatusCode, decodeErrorMessage(raw)),
		}
	}

	// Envelope decode. A failure here means llama-server returned 2xx
	// but the body is not the shape we know — surfaced as a malformed
	// response so callers can treat it identically to a schema
	// violation (both are "server is up, output is unusable, do not
	// retry").
	var wireResp completionResponseWire
	if err := json.Unmarshal(raw, &wireResp); err != nil {
		return &MalformedResponseError{
			Op:      "complete",
			Reason:  "decode envelope",
			Content: truncateForLog(string(raw)),
			Err:     err,
		}
	}
	if wireResp.Content == "" {
		return &MalformedResponseError{
			Op:      "complete",
			Reason:  "empty content",
			Content: truncateForLog(string(raw)),
			Err:     errors.New("response `content` field is empty"),
		}
	}

	// The `content` string is grammar-constrained JSON. Unmarshal
	// directly into dst; a failure here is the schema-violation case
	// the ticket names (GBNF divergence, dst type mismatch). No
	// retry: return the typed error immediately.
	if err := json.Unmarshal([]byte(wireResp.Content), dst); err != nil {
		return &MalformedResponseError{
			Op:      "complete",
			Reason:  "unmarshal content into dst",
			Content: truncateForLog(wireResp.Content),
			Err:     err,
		}
	}
	return nil
}

// decodeErrorMessage returns llama-server's error string when the
// body decodes as its structured envelope; otherwise it returns a
// trimmed raw body so operator logs still show something useful.
// Handles both the newer {"error":{"message":...}} shape and the
// older bare-string body.
func decodeErrorMessage(raw []byte) string {
	var er errorResponseWire
	if err := json.Unmarshal(raw, &er); err == nil && er.Error.Message != "" {
		return er.Error.Message
	}
	return truncateForLog(string(raw))
}

// truncateForLog trims a candidate log payload to a bounded length
// so a runaway model output does not flood operator logs. 400 bytes
// is enough to see the failing prefix without turning a single log
// line into a page.
func truncateForLog(s string) string {
	s = strings.TrimSpace(s)
	const cap = 400
	if len(s) > cap {
		return s[:cap] + "..."
	}
	return s
}
