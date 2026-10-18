// Package tei is the ONLY package in this repo that speaks HTTP for
// embeddings (SR-4.1, SR-7.1). Grep-audit target: any `net/http`
// import that names embedding traffic outside this file is a
// violation. The client wraps the text-embeddings-inference server
// running on localhost.
//
// TEI wire shape used here (huggingface/text-embeddings-inference):
//
//	POST /embed
//	  request  : {"inputs": ["...", "..."]}
//	  request  : {"inputs": ["...", "..."], "truncate": false}  // no-truncation call
//	  response : [[f, f, ...], [f, f, ...]]         // one row per input
//
// The optional "truncate" field (SR-10.8) is sent, always as false,
// only when the Embed or EmbedOne context carries core.WithNoTruncation;
// every other request omits it, so its body is exactly
// {"inputs": [...]} (SR-15.1). TEI truncates when the field is absent,
// and with it false answers an over-limit input with HTTP 422, refusing
// the whole request; the client reports that as
// core.BackendRejectedInputError. A no-truncation call has the same
// request time-out as every other call (DefaultRequestTimeout unless
// Options sets another). Probe's dimension-measuring /embed request
// never carries the field, whatever context Probe is given.
//
//	GET /info
//	  response : {"model_id": "...", ...}           // served model identity
//
// Health uses only /info so runtime availability checks never queue
// inference behind production embeddings. TEI's /info does NOT report
// the embedding dimension, so the startup Probe additionally embeds a
// single-token probe string and measures the response. The reported
// dimension is the actual production dimension rather than a metadata
// claim. SR-1.4's dimension gate lives in the E15 config loader, which
// consumes ProbeResult verbatim.
package tei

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
	"github.com/gabemahoney/recall/internal/core"
)

// DefaultRequestTimeout bounds one embed or probe HTTP round-trip.
// TEI on a local GPU returns a small batch in tens of milliseconds;
// a several-second ceiling keeps a wedged server from stalling the
// caller without amputating a genuine cold-load stall. Callers that
// need a different budget pass Options.RequestTimeout.
const DefaultRequestTimeout = 15 * time.Second

// probeText is the input sent to /embed by Probe when it needs to
// measure the served dimension. A stable, non-empty ASCII string
// keeps the probe cache-friendly across restarts and guarantees TEI
// does not reject on empty input.
const probeText = "probe"

// Options configures a Client. The zero value is not valid; use
// New. Fields are additive.
type Options struct {
	// BaseURL is the TEI server root — scheme, host, port. Path is
	// preserved so an operator can front TEI behind a reverse proxy
	// that adds a prefix, but see SR-7.1: the host still must be
	// loopback.
	BaseURL string

	// HTTPClient overrides the underlying transport. When nil the
	// constructor installs an http.Client with a DefaultRequestTimeout
	// timeout. Provided primarily as an injection seam for tests.
	HTTPClient *http.Client

	// RequestTimeout overrides DefaultRequestTimeout. Ignored when
	// HTTPClient is set (the caller then owns the timeout).
	RequestTimeout time.Duration
}

// Client speaks TEI's HTTP API. It satisfies core.Embedder.
type Client struct {
	base string
	hc   *http.Client
}

// New constructs a Client. Loopback enforcement is structural: any
// non-loopback host in opts.BaseURL is a constructor error, matching
// SR-7.1's "no embedding traffic leaves the box" posture. Accepted
// loopback spellings are 127.0.0.1, ::1, and localhost (config
// package owns the predicate).
func New(opts Options) (*Client, error) {
	if opts.BaseURL == "" {
		return nil, errors.New("tei.New: BaseURL is required")
	}
	u, err := url.Parse(opts.BaseURL)
	if err != nil {
		return nil, fmt.Errorf("tei.New: parse BaseURL: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("tei.New: BaseURL scheme must be http or https, got %q", u.Scheme)
	}
	if u.Host == "" {
		return nil, errors.New("tei.New: BaseURL missing host")
	}
	if !config.IsLoopbackHost(u.Host) {
		return nil, fmt.Errorf(
			"tei.New: BaseURL host %q is not loopback (allowed: 127.0.0.1, ::1, localhost) — "+
				"SR-7.1 forbids off-box embedding traffic",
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
	return &Client{base: base, hc: hc}, nil
}

// embedRequest / embedResponse mirror TEI's /embed wire shape.
// Kept as private types in this package: nothing outside speaks
// this protocol (SR-7.1 grep-audit).
//
// Truncate is nil on every call except a no-truncation one, so
// omitempty drops it and the body stays {"inputs":[...]}; on a
// no-truncation call it points to false and the body becomes
// {"inputs":[...],"truncate":false}.
type embedRequest struct {
	Inputs   []string `json:"inputs"`
	Truncate *bool    `json:"truncate,omitempty"`
}

// infoResponse is the subset of TEI's /info we consume. TEI reports
// additional fields (max_input_length, docker_label, etc.) we
// intentionally ignore — future consumers can extend this struct.
type infoResponse struct {
	ModelID string `json:"model_id"`
}

// errorResponse mirrors TEI's error envelope on 4xx/5xx.
type errorResponse struct {
	Error     string `json:"error"`
	ErrorType string `json:"error_type"`
}

// Embed sends texts to POST /embed and returns one vector per input,
// preserving order. Returns *core.BackendRejectedInputError for
// 4xx / malformed responses and *core.BackendUnreachableError for
// transport failures and 5xx. When core.NoTruncation(ctx) reports
// true the request carries "truncate": false, so TEI refuses an
// over-limit input (HTTP 422, a *core.BackendRejectedInputError)
// instead of truncating it.
func (c *Client) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	return c.embed(ctx, texts, core.NoTruncation(ctx))
}

// embed is Embed with the no-truncation choice passed explicitly, so
// Probe can measure the dimension without ever sending the field.
func (c *Client) embed(ctx context.Context, texts []string, noTruncation bool) ([][]float32, error) {
	if len(texts) == 0 {
		return nil, errors.New("tei.Client.Embed: texts must be non-empty")
	}
	reqBody := embedRequest{Inputs: texts}
	if noTruncation {
		truncate := false
		reqBody.Truncate = &truncate
	}
	body, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("tei.Client.Embed: marshal request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/embed", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("tei.Client.Embed: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, &core.BackendUnreachableError{Op: "embed", Err: err}
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, &core.BackendUnreachableError{Op: "embed", Err: fmt.Errorf("read body: %w", err)}
	}

	if resp.StatusCode >= 500 {
		return nil, &core.BackendUnreachableError{
			Op:  "embed",
			Err: fmt.Errorf("HTTP %d: %s", resp.StatusCode, decodeErrorMessage(raw)),
		}
	}
	if resp.StatusCode >= 400 {
		return nil, &core.BackendRejectedInputError{
			Op:         "embed",
			StatusCode: resp.StatusCode,
			Err:        fmt.Errorf("HTTP %d: %s", resp.StatusCode, decodeErrorMessage(raw)),
		}
	}

	var vecs [][]float32
	if err := json.Unmarshal(raw, &vecs); err != nil {
		return nil, &core.BackendRejectedInputError{
			Op:  "embed",
			Err: fmt.Errorf("decode response: %w", err),
		}
	}
	if len(vecs) != len(texts) {
		return nil, &core.BackendRejectedInputError{
			Op:  "embed",
			Err: fmt.Errorf("response has %d vectors, sent %d inputs", len(vecs), len(texts)),
		}
	}
	return vecs, nil
}

// EmbedOne is a convenience wrapper for the query hot path. See
// core.Embedder.
func (c *Client) EmbedOne(ctx context.Context, text string) ([]float32, error) {
	vecs, err := c.Embed(ctx, []string{text})
	if err != nil {
		return nil, err
	}
	// Embed already validated len(vecs) == len(inputs).
	return vecs[0], nil
}

// Health checks that TEI serves valid model metadata without submitting
// inference. Unlike Probe, it does not spend the runtime availability
// budget waiting for queued embeddings. It checks HTTP availability;
// startup Probe and actual embedding calls validate inference correctness.
// TEI's /health can invoke the backend, so it is not used here.
func (c *Client) Health(ctx context.Context) error {
	_, err := c.readInfo(ctx, "health")
	return err
}

// readInfo shares metadata validation between runtime health and startup
// probing, preserving the calling operation in typed backend errors.
func (c *Client) readInfo(ctx context.Context, op string) (infoResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/info", nil)
	if err != nil {
		return infoResponse{}, fmt.Errorf("tei.Client.%s: build request: %w", op, err)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.hc.Do(req)
	if err != nil {
		return infoResponse{}, &core.BackendUnreachableError{Op: op, Err: err}
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return infoResponse{}, &core.BackendUnreachableError{
			Op: op, Err: fmt.Errorf("read /info body: %w", err),
		}
	}
	if resp.StatusCode >= 500 {
		return infoResponse{}, &core.BackendUnreachableError{
			Op:  op,
			Err: fmt.Errorf("HTTP %d from /info: %s", resp.StatusCode, decodeErrorMessage(raw)),
		}
	}
	if resp.StatusCode >= 400 {
		return infoResponse{}, &core.BackendRejectedInputError{
			Op:         op,
			StatusCode: resp.StatusCode,
			Err:        fmt.Errorf("HTTP %d from /info: %s", resp.StatusCode, decodeErrorMessage(raw)),
		}
	}

	var info infoResponse
	if err := json.Unmarshal(raw, &info); err != nil {
		return infoResponse{}, &core.BackendRejectedInputError{
			Op:  op,
			Err: fmt.Errorf("decode /info: %w", err),
		}
	}
	if info.ModelID == "" {
		return infoResponse{}, &core.BackendRejectedInputError{
			Op:  op,
			Err: errors.New("/info response missing model_id"),
		}
	}
	return info, nil
}

// Probe returns the served model identity (from /info) and the
// dimension the backend produces (measured by embedding probeText).
// This full startup validation submits inference; runtime availability
// uses Health instead. Probe does NOT refuse a non-1024 dimension —
// that refusal is owned by the E15 config loader (t3.o7w.zn.3b.fy).
func (c *Client) Probe(ctx context.Context) (core.ProbeResult, error) {
	info, err := c.readInfo(ctx, "probe")
	if err != nil {
		return core.ProbeResult{}, err
	}

	// Measure served dimension by embedding a stable probe input.
	// Errors here are already the correct typed shape (embed returns
	// BackendUnreachable / BackendRejectedInput); rewrap Op="probe"
	// so operator logs point at the right operation. The probe never
	// sends "truncate", even when ctx carries core.WithNoTruncation.
	vecs, err := c.embed(ctx, []string{probeText}, false)
	if err != nil {
		var un *core.BackendUnreachableError
		if errors.As(err, &un) {
			return core.ProbeResult{}, &core.BackendUnreachableError{Op: "probe", Err: un.Err}
		}
		var rj *core.BackendRejectedInputError
		if errors.As(err, &rj) {
			return core.ProbeResult{}, &core.BackendRejectedInputError{
				Op: "probe", StatusCode: rj.StatusCode, Err: rj.Err,
			}
		}
		return core.ProbeResult{}, fmt.Errorf("tei.Client.Probe: measure dimension: %w", err)
	}

	// embed already validated len(vecs) == 1.
	return core.ProbeResult{ModelID: info.ModelID, Dim: len(vecs[0])}, nil
}

// decodeErrorMessage returns TEI's error string when the body decodes
// as its error envelope; otherwise it returns a trimmed raw body so
// operator logs still show something useful. Keeps the two error
// paths above concise.
func decodeErrorMessage(raw []byte) string {
	var er errorResponse
	if err := json.Unmarshal(raw, &er); err == nil && er.Error != "" {
		return er.Error
	}
	s := strings.TrimSpace(string(raw))
	if len(s) > 200 {
		s = s[:200] + "..."
	}
	return s
}

// Compile-time assertion that *Client satisfies core.Embedder.
var _ core.Embedder = (*Client)(nil)
