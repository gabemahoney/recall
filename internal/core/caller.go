package core

// The caller declaration (SR-11.1, SR-11.4, SR-15.2).
//
// A caller declares who it is: on the CLI with --principal or
// --principal-env, over MCP with the X-Recall-Principal header that the
// stdio bridge sets. The declared value is a poster ID or, for the
// operator, the admin secret, so it must never reach a log line, an error
// text, status output or a stored row. CallerDeclaration makes that
// structural: the value sits behind a pointer in an unexported field, and
// every textual, JSON and debug rendering of the type is
// CallerPlaceholder.
//
// The pointer is what keeps the promise when the declaration is itself an
// unexported field of some other struct. fmt (and slog's text handler,
// which falls back to fmt) cannot call methods on an unexported field, so
// it walks such a declaration by reflection instead of calling Format.
// The walk reaches the pointer below the top level, where fmt prints only
// an address (for example {claim:0xc000012345}) and never follows it; a
// zero declaration prints {claim:<nil>}. A string field would print the
// value.
//
// # Where the declaration travels
//
// A surface builds the declaration with DeclareCaller and puts it on the
// request: PageRequest.Caller for every message read (fresh and
// continued, every mode) and AnnotateRequest.Caller for annotate. Core
// never copies it into the normalized query, a cursor payload, the query
// log or any other stored structure, so a cursor minted with and without
// a declaration is byte-identical. Status takes it through
// Deployment.StatusAudience, which classifies it with the same code the
// gate uses. Operator commands (the CLI admin gate) and annotate, before
// its gate, take it through Deployment.AuthorizeOperator (operator.go),
// which only compares it with the admin secret; the poster reads take no
// declaration.
//
// # Who reads the raw value
//
// Only the caller classification in this package (the gate, the status
// audience and the operator-command check, through audience.go) reads the
// raw value. Surfaces pass the declaration through and never interpret
// it.
//
// # Authentication seam
//
// Callers are trusted to declare their own poster ID; there is no
// authentication yet. The declaration is therefore a claim, and the type
// is shaped so that verifying the claim can be added later without
// touching the surfaces: DeclareCaller is the single constructor every
// surface calls, the gate is the single reader, and a future credential
// (for example a signed token carried beside the claim) would be a new
// field set by a sibling constructor and checked by the gate before it
// trusts the claim.

import (
	"encoding/json"
	"fmt"
	"io"
)

// CallerPlaceholder is the fixed text every rendering of a
// CallerDeclaration produces (fmt verbs, String, GoString, JSON and text
// marshalling), whether or not a value was declared. The CLI invocation
// log uses the same text in place of every --principal value.
const CallerPlaceholder = "[redacted]"

// CallerDeclaration is what a caller declared about itself: absent, or a
// value. The zero value is absent. A value is never rendered; see the
// file comment.
//
// Copies share the pointed-to value, which is never written after
// DeclareCaller, so a declaration is safe to copy and to share across
// goroutines. Two declarations are == only when they are copies of one
// DeclareCaller result (or both zero); reflect.DeepEqual compares the
// declared values.
type CallerDeclaration struct {
	// claim points at the declared value; nil means nothing was
	// declared. It is a pointer, not a string, so a reflective print of
	// an enclosing struct shows an address, never the value (see the
	// file comment). It never points at an empty string.
	claim *string
}

// DeclareCaller returns the declaration of value. An empty value is no
// declaration (SR-11.1: an absent or empty header, an empty --principal
// and an unset or empty --principal-env variable all count as nothing
// declared).
func DeclareCaller(value string) CallerDeclaration {
	if value == "" {
		return CallerDeclaration{}
	}
	return CallerDeclaration{claim: &value}
}

// Declared reports whether a value was declared.
func (d CallerDeclaration) Declared() bool { return d.claim != nil }

// value returns the declared value, or "" when nothing was declared. Only
// the caller classification (access.go, audience.go) calls it, and it
// never logs, stores, renders or wraps the result into an error.
func (d CallerDeclaration) value() string {
	if d.claim == nil {
		return ""
	}
	return *d.claim
}

// String returns CallerPlaceholder.
func (d CallerDeclaration) String() string { return CallerPlaceholder }

// GoString returns CallerPlaceholder, so %#v never shows the value.
func (d CallerDeclaration) GoString() string { return CallerPlaceholder }

// Format writes CallerPlaceholder for every verb and flag, so no fmt
// rendering (including %q, %x and %+v of an enclosing struct) shows the
// value.
func (d CallerDeclaration) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, CallerPlaceholder)
}

// MarshalJSON renders the declaration as the JSON string
// CallerPlaceholder.
func (d CallerDeclaration) MarshalJSON() ([]byte, error) {
	return json.Marshal(CallerPlaceholder)
}

// MarshalText renders the declaration as CallerPlaceholder, which covers
// text encoders such as encoding/xml and map keys in encoding/json.
func (d CallerDeclaration) MarshalText() ([]byte, error) {
	return []byte(CallerPlaceholder), nil
}
