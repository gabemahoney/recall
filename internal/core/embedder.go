package core

import (
	"context"
	"errors"
	"fmt"
)

// Embedder is the core-level contract every embedding backend
// implements (SR-4.1). Two backends live behind it in E3: the TEI
// HTTP client (internal/embed/tei) that talks to the localhost model
// server, and the deterministic fake (internal/embed/fake) that
// powers unit-tier ranking tests. The seam is deliberately narrow —
// batch, single, probe — so E14's availability signals and E15's
// upgrade lifecycle can bolt on without churning the shape.
//
// All three methods must respect ctx cancellation. Implementations
// return one of the typed errors below (BackendUnreachableError vs
// BackendRejectedInputError) for anything that touches the backend;
// programmer errors (empty input, invalid model, etc.) may return
// plain errors.
//
// No truncation (SR-10.8): a caller forbids truncation for one call by
// passing a context derived with WithNoTruncation to Embed or
// EmbedOne. When NoTruncation reports true for the call's context, a
// backend able to truncate input must refuse an over-limit input
// rather than truncate it, and report the refusal as a typed error
// (the TEI client's refusal is a BackendRejectedInputError). Wrappers
// pass the caller's context through unchanged and forward nothing
// else. A call whose context lacks the option is unaffected by it: the
// backend applies its own default (TEI truncates). Probe ignores the
// option: availability and dimension probes never carry it to the
// backend.
//
// Backends that honour the option: the TEI client, which sends
// "truncate": false and maps TEI's 422 refusal to a
// BackendRejectedInputError; and both test fakes. The deterministic
// fake (internal/embed/fake) refuses an over-limit no-truncation call
// whole with a 422 BackendRejectedInputError once its optional input
// byte limit is set; it never truncates. testkit.FakeTEIServer, reached
// through the TEI client, refuses an over-limit "truncate": false
// request whole with TEI's 422 once SetInputLimit is set. With no limit
// set, neither fake refuses any input for its length.
type Embedder interface {
	// Embed vectorises a batch of texts and returns one vector per
	// input in the same order. Implementations MUST NOT reorder or
	// deduplicate. An empty texts slice is a programmer error.
	Embed(ctx context.Context, texts []string) ([][]float32, error)

	// EmbedOne is the query-path convenience shape. Semantically it is
	// Embed with a single text; keeping it on the interface lets the
	// query hot path skip a slice allocation and lets fakes assert the
	// singleton call shape.
	EmbedOne(ctx context.Context, text string) ([]float32, error)

	// Probe returns the served model identity and the dimension the
	// backend produces. Probe does NOT refuse a non-1024 dimension —
	// SR-4.1's dimension gate is owned by the E15 config loader
	// (t3.o7w.zn.3b.fy), which consumes ProbeResult.Dim. Probe returns
	// BackendUnreachableError when the backend is not reachable so the
	// bootstrap can distinguish that from a genuine identity report.
	Probe(ctx context.Context) (ProbeResult, error)
}

// noTruncationKey is the context key WithNoTruncation sets. It is
// unexported, so no other package can set, spoof or clear the mark.
type noTruncationKey struct{}

// WithNoTruncation returns a context derived from ctx whose embed
// calls forbid truncation (see Embedder). The mark is inherited by
// every context derived from the result (cancellation, deadlines,
// further values, context.WithoutCancel) and never affects ctx
// itself. ctx must be non-nil.
func WithNoTruncation(ctx context.Context) context.Context {
	return context.WithValue(ctx, noTruncationKey{}, true)
}

// NoTruncation reports whether ctx carries the WithNoTruncation mark.
// It reports false for a nil context and for any context without the
// mark.
func NoTruncation(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	marked, _ := ctx.Value(noTruncationKey{}).(bool)
	return marked
}

// ProbeResult carries what the embed worker's bootstrap needs to
// populate the DB's active-model row (SR-1.4) and what E15 needs to
// validate the served dimension against store.EmbeddingDim.
type ProbeResult struct {
	// ModelID is the served model's canonical identity string. For
	// TEI this is the `model_id` reported by /info; for the fake it
	// is a fixed sentinel so unit tests exercise the same
	// active-model plumbing as production.
	ModelID string
	// Dim is the vector dimension the backend produces. Reported
	// as-is even when it disagrees with store.EmbeddingDim — the
	// refusal lives in E15's config loader, not here.
	Dim int
}

// BackendUnreachableError signals that the embedding backend could
// not be contacted: DNS failure, connection refused, TLS handshake
// failure, context cancellation while dialing, HTTP 5xx from the
// server, request timeout. E14 will wire an availability surface
// off this class of error; E3 only names it.
//
// Callers should test with errors.As on the pointer type, or via
// IsBackendUnreachable, so future fields on the struct do not force
// a coordinated churn.
type BackendUnreachableError struct {
	// Op names the failing operation ("probe", "embed"). Present so
	// error messages stay legible without callers stringifying the
	// wrap chain.
	Op string
	// Err is the underlying transport / protocol error. Never nil.
	Err error
}

func (e *BackendUnreachableError) Error() string {
	return fmt.Sprintf("embedder backend unreachable during %s: %v", e.Op, e.Err)
}

func (e *BackendUnreachableError) Unwrap() error { return e.Err }

// IsBackendUnreachable reports whether err is, or wraps, a
// *BackendUnreachableError.
func IsBackendUnreachable(err error) bool {
	var b *BackendUnreachableError
	return errors.As(err, &b)
}

// BackendRejectedInputError signals that the backend was reached and
// deliberately refused the request — HTTP 4xx, unparseable response
// shape, batch entry too long, etc. It is distinct from
// BackendUnreachableError because the corrective action is
// different: unreachable is an ops problem (E14), rejected-input is
// a caller problem (validate before send, or bug in the request
// builder).
type BackendRejectedInputError struct {
	// Op names the failing operation ("probe", "embed").
	Op string
	// StatusCode is the HTTP status if applicable (0 for non-HTTP
	// rejections such as response body malformed).
	StatusCode int
	// Err is the underlying error carrying the backend's message.
	// Never nil.
	Err error
}

func (e *BackendRejectedInputError) Error() string {
	if e.StatusCode != 0 {
		return fmt.Sprintf("embedder backend rejected input during %s (status %d): %v",
			e.Op, e.StatusCode, e.Err)
	}
	return fmt.Sprintf("embedder backend rejected input during %s: %v", e.Op, e.Err)
}

func (e *BackendRejectedInputError) Unwrap() error { return e.Err }

// IsBackendRejectedInput reports whether err is, or wraps, a
// *BackendRejectedInputError.
func IsBackendRejectedInput(err error) bool {
	var b *BackendRejectedInputError
	return errors.As(err, &b)
}
