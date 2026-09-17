// Package llm is the ONLY package in this repo that speaks HTTP for
// LLM completions (E8; SR-3.2). Grep-audit target: any `net/http`
// import that names completion / chat / generate traffic outside this
// file is a violation. The client wraps a llama.cpp `llama-server`
// sidecar running Qwen2.5-7B-Instruct (GGUF, Q5_K_M class) on
// localhost.
//
// # Design posture
//
// Every LLM interaction in E8 (tier-2 boundary resolution, topic
// summaries) routes through one narrow interface so real and fake
// backends are interchangeable — the fake backend in the sibling
// Task 4 satisfies the same Client interface and callers stay
// unaware of the difference.
//
// Output shape is constrained AT THE SERVER using llama-server's
// `json_schema` request field (llama.cpp compiles it to GBNF
// internally). This eliminates the entire class of "the model
// forgot the closing brace" parse-retry loops: a response either
// conforms to the schema and unmarshals into the caller-supplied
// destination, or it does not — in which case a typed error surfaces
// on the FIRST attempt. There is deliberately no retry logic
// anywhere in this package. Exactly one HTTP call per Complete;
// exactly one HTTP call per Health.
//
// Wire shape (llama.cpp llama-server, /completion):
//
//	POST /completion
//	  request  : {"prompt": "...", "json_schema": {...},
//	              "n_predict": N, "temperature": T, "stop": [...],
//	              "cache_prompt": true}
//	  response : {"content": "<json-string conforming to schema>",
//	              "stop": true, ...}
//
//	GET  /health
//	  response : {"status": "ok"}                  (200 when ready)
//
// The `content` field carries a string whose bytes are already
// schema-valid JSON (because GBNF forced it), so Complete unmarshals
// `content` into the caller's destination directly.
package llm

import (
	"context"
	"errors"
	"fmt"
)

// Client is the narrow contract every LLM backend implements. Two
// backends live behind it in E8: the HTTP client in this package
// that talks to the localhost llama-server sidecar, and the
// deterministic fake in internal/llm/fake (Task 4) that powers
// unit-tier decision tests. The seam is deliberately narrow — probe
// + one constrained completion call — so downstream tier-2 code and
// topic summarisation code depend only on this interface, never on
// a concrete HTTP type.
//
// Implementations MUST respect ctx cancellation and MUST NOT retry
// on parse / schema failures. A malformed response is a typed error,
// not an occasion to spin.
type Client interface {
	// Health probes the backend for reachability. Returns nil when
	// the server responds ready. Returns *UnreachableError for any
	// transport, timeout, or non-2xx response — this is the signal a
	// startup gate or readiness check consumes.
	Health(ctx context.Context) error

	// Complete issues one schema-constrained completion and unmarshals
	// the model's structured output into dst.
	//
	// The request carries a prompt (or a rendered messages string; see
	// CompletionRequest.Prompt) and a JSON schema — either a Go value
	// that marshals to a JSON Schema object, or a json.RawMessage
	// carrying pre-serialised schema bytes. dst must be a non-nil
	// pointer suitable for json.Unmarshal.
	//
	// Contract:
	//   - Exactly one HTTP round-trip per call. No retries.
	//   - Backend unreachable / timeout / 5xx → *UnreachableError.
	//   - 4xx from the server (bad schema, oversized prompt, etc.)
	//     → *BackendRejectedRequestError.
	//   - Response body decodes fine but the `content` string will not
	//     unmarshal into dst → *MalformedResponseError. (This should
	//     be rare in practice because GBNF constrains the grammar,
	//     but the client refuses to paper over a mismatch between the
	//     schema and dst's Go type.)
	Complete(ctx context.Context, req CompletionRequest, dst any) error
}

// CompletionRequest describes one constrained completion call. The
// zero value is not valid; Prompt and Schema are required.
//
// The struct is intentionally minimal: E8's decision heuristics
// (temperature choice, token budget bracketing, boundary-window
// sizing) live in the CALLERS and stay as internal constants per
// the PM lock. This package is a transport, not a policy engine.
type CompletionRequest struct {
	// Prompt is the fully rendered prompt string sent to the model.
	// Callers assemble their own chat / instruction template — the
	// client does not know or care about role tags. Passing a
	// pre-rendered messages transcript is the intended shape.
	Prompt string

	// Schema is the JSON Schema that constrains the model's output
	// grammar. Accepted concrete types:
	//   - json.RawMessage — pre-serialised schema bytes; passed
	//     through verbatim as the request's "json_schema" field.
	//   - any Go value — marshalled with encoding/json and embedded
	//     as the "json_schema" field. Useful for callers that build
	//     their schema as a map[string]any or a typed struct.
	// A nil Schema is a programmer error.
	Schema any

	// MaxTokens caps the model's generation length. Zero means "let
	// the server decide" (llama-server's default n_predict). Callers
	// that need deterministic bracketing pass an explicit value.
	MaxTokens int

	// Temperature overrides the sampling temperature. Zero means
	// "use server default". For structured decisions callers typically
	// pass a low positive value (e.g. 0.1); this package does not pick
	// for them.
	Temperature float32

	// Stop is an optional list of stop strings forwarded verbatim.
	// Usually empty for schema-constrained calls because GBNF already
	// terminates output at the schema boundary.
	Stop []string
}

// UnreachableError signals that the llama-server backend could not
// be contacted or responded with a 5xx / transport failure — DNS
// error, connection refused, TLS handshake failure, context
// cancellation while dialing, HTTP 5xx, request timeout, malformed
// /health envelope. The corrective action is operational (start the
// server, fix the port, wait for warm-up).
//
// Callers should test with errors.As on the pointer type, or via
// IsUnreachable, so future fields on the struct do not force a
// coordinated churn.
type UnreachableError struct {
	// Op names the failing operation ("health", "complete"). Present
	// so operator logs read cleanly without stringifying the wrap
	// chain.
	Op string
	// Err is the underlying transport / protocol error. Never nil.
	Err error
}

func (e *UnreachableError) Error() string {
	return fmt.Sprintf("llm backend unreachable during %s: %v", e.Op, e.Err)
}

func (e *UnreachableError) Unwrap() error { return e.Err }

// IsUnreachable reports whether err is, or wraps, an *UnreachableError.
func IsUnreachable(err error) bool {
	var u *UnreachableError
	return errors.As(err, &u)
}

// BackendRejectedRequestError signals that the backend was reached
// and deliberately refused the request — HTTP 4xx from llama-server
// (schema JSON invalid, prompt exceeds context, unknown field). It
// is distinct from UnreachableError because the corrective action
// is different: unreachable is an ops problem, rejected-request is
// a caller-side bug (built a malformed schema, oversized prompt).
type BackendRejectedRequestError struct {
	// Op names the failing operation.
	Op string
	// StatusCode is the HTTP status returned by the server (always
	// 4xx for this error class).
	StatusCode int
	// Err carries the server's error message. Never nil.
	Err error
}

func (e *BackendRejectedRequestError) Error() string {
	return fmt.Sprintf("llm backend rejected request during %s (status %d): %v",
		e.Op, e.StatusCode, e.Err)
}

func (e *BackendRejectedRequestError) Unwrap() error { return e.Err }

// IsBackendRejectedRequest reports whether err is, or wraps, a
// *BackendRejectedRequestError.
func IsBackendRejectedRequest(err error) bool {
	var b *BackendRejectedRequestError
	return errors.As(err, &b)
}

// MalformedResponseError signals that the backend returned an HTTP
// 2xx that the client could not turn into a caller-usable value —
// the outer envelope did not decode, or the inner `content` string
// would not unmarshal into the caller's destination type.
//
// This is the "schema violation" case named in the ticket. It is
// deliberately terminal: callers do NOT retry. Recovery means
// tightening the schema, changing dst, or logging and moving on —
// never spinning the model until it happens to produce something
// parseable.
//
// Content, when present, carries the raw model output that failed
// to decode so operators can inspect exactly what the model said
// without the client having to log it separately.
type MalformedResponseError struct {
	// Op names the failing operation.
	Op string
	// Reason is a short human-readable label for the failure mode
	// ("decode envelope", "unmarshal content into dst", "empty
	// content"). Kept as a stable string so log filters can key on
	// it.
	Reason string
	// Content is the raw model output that failed to decode, or a
	// truncated snapshot of the outer response body when the envelope
	// itself was malformed. May be empty.
	Content string
	// Err is the underlying decode error. Never nil.
	Err error
}

func (e *MalformedResponseError) Error() string {
	return fmt.Sprintf("llm backend produced malformed response during %s (%s): %v",
		e.Op, e.Reason, e.Err)
}

func (e *MalformedResponseError) Unwrap() error { return e.Err }

// IsMalformedResponse reports whether err is, or wraps, a
// *MalformedResponseError.
func IsMalformedResponse(err error) bool {
	var m *MalformedResponseError
	return errors.As(err, &m)
}
