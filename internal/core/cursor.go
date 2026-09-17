package core

// Stateless cursor codec (SR-5.4). The cursor is the ONLY piece of
// pagination state — no server session, no shared file, no in-process
// cache. A cursor produced by one process decodes byte-identically in
// another. Two design pins:
//
//   - Version byte first. The wire layout is exactly:
//         [ 1 byte version | JSON-encoded CursorPayload ]
//     then URL-safe unpadded base64. The version byte is bumped ONLY
//     for wire-INCOMPATIBLE payload changes — a rename, a type change,
//     a removed field, a semantics change on an existing field, or any
//     shape a v1 decoder would misread. Purely ADDITIVE fields tagged
//     `json:",omitempty"` extend v1 without a bump: an old encoder
//     omits the field and a new decoder reads its zero value, so both
//     directions round-trip cleanly (E6's NormalizedQuery.HalfLifeDays
//     is the reference case — added under v1, disabled sentinel is 0,
//     omitempty keeps pre-E6 tokens byte-identical). Fields do NOT get
//     reserved placeholders (PM decision).
//   - Typed errors carry re-issue guidance. Every decode failure mode —
//     empty input, malformed base64, empty payload after the version
//     byte, version mismatch, unparseable payload — returns a
//     *CursorError with a human-readable message telling the caller to
//     re-issue the query from page 1. Callers detect the class via
//     errors.As so the CLI can exit non-zero with a legible message.
//
// # Choice of JSON over gob
//
// stdlib-only + human-inspectable + forward-compatible field addition.
// gob would drag a wire schema; a hand-rolled binary layout would need
// bespoke tests for every field. JSON round-trips time.Time at RFC3339
// nanosecond precision, which is what the frozen ReferenceTime needs.

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
)

// cursorVersionV1 is the current wire version. Bumping this is how a
// future payload schema change signals incompatibility to old decoders.
const cursorVersionV1 byte = 1

// reIssueSuffix is appended to every decode-side error message. Keeping
// the wording centralized guarantees every surface (CLI today, future
// JSON API) tells the operator the same recovery action.
const reIssueSuffix = "; re-issue the query from page 1"

// CursorErrorKind names the class of decode failure. Callers switch on
// this only when they need to distinguish (e.g. metrics); the CLI just
// surfaces the Error() string.
type CursorErrorKind int

const (
	// CursorErrEmpty: the encoded cursor was the empty string. Distinct
	// from "malformed" so a caller can special-case an operator who
	// pasted a bare `--cursor ''` from a copy/paste truncation.
	CursorErrEmpty CursorErrorKind = iota + 1
	// CursorErrMalformed: base64 decode failed, the byte string was
	// shorter than one version byte, the payload was empty after the
	// version byte, or the payload JSON was unparseable.
	CursorErrMalformed
	// CursorErrVersion: base64 decoded fine and the payload had at
	// least one byte, but the leading version byte was not the codec's
	// current version. The caller should re-issue; the value is
	// captured on the error for logging.
	CursorErrVersion
)

// CursorError is the typed error returned by DecodeCursor for every
// decode-side failure. Msg is the human-facing message (already
// includes reIssueSuffix); Kind lets callers switch on the class. Err,
// if set, is the underlying stdlib error (e.g. base64.CorruptInputError,
// *json.SyntaxError) — surfaced via Unwrap so callers can inspect it
// but not required to.
type CursorError struct {
	Kind CursorErrorKind
	Msg  string
	// GotVersion is populated when Kind == CursorErrVersion so a caller
	// can log which incompatible wire version was seen.
	GotVersion byte
	Err        error
}

func (e *CursorError) Error() string { return e.Msg }
func (e *CursorError) Unwrap() error { return e.Err }

// ErrCursor is a sentinel useful for errors.Is checks that don't care
// about the class. `errors.Is(err, ErrCursor)` returns true for every
// *CursorError.
var ErrCursor = errors.New("core: cursor decode error")

// Is reports whether target is ErrCursor. Every *CursorError is-a
// cursor error regardless of Kind.
func (e *CursorError) Is(target error) bool { return target == ErrCursor }

// EncodeCursor serializes a CursorPayload into the wire format:
//
//	base64url-nopad( [ cursorVersionV1 ] ++ json(payload) )
//
// Returns the token string; a nil pointer is a programmer error and
// returns an error rather than encoding "null" — the caller should
// build a Page with NextCursor=nil for the final-page case instead of
// encoding a nil payload.
func EncodeCursor(p *CursorPayload) (string, error) {
	if p == nil {
		return "", fmt.Errorf("core.EncodeCursor: nil payload")
	}
	body, err := json.Marshal(p)
	if err != nil {
		return "", fmt.Errorf("core.EncodeCursor: marshal payload: %w", err)
	}
	buf := make([]byte, 0, 1+len(body))
	buf = append(buf, cursorVersionV1)
	buf = append(buf, body...)
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

// DecodeCursor is the inverse of EncodeCursor. Every failure mode
// returns a *CursorError whose Error() string tells the caller to
// re-issue from page 1; none panic.
func DecodeCursor(token string) (*CursorPayload, error) {
	if token == "" {
		return nil, &CursorError{
			Kind: CursorErrEmpty,
			Msg:  "cursor: empty" + reIssueSuffix,
		}
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return nil, &CursorError{
			Kind: CursorErrMalformed,
			Msg:  "cursor: malformed base64" + reIssueSuffix,
			Err:  err,
		}
	}
	if len(raw) < 1 {
		return nil, &CursorError{
			Kind: CursorErrMalformed,
			Msg:  "cursor: missing version byte" + reIssueSuffix,
		}
	}
	ver := raw[0]
	if ver != cursorVersionV1 {
		return nil, &CursorError{
			Kind:       CursorErrVersion,
			GotVersion: ver,
			Msg: fmt.Sprintf(
				"cursor: unsupported wire version %d (want %d)%s",
				ver, cursorVersionV1, reIssueSuffix),
		}
	}
	body := raw[1:]
	if len(body) == 0 {
		return nil, &CursorError{
			Kind: CursorErrMalformed,
			Msg:  "cursor: empty payload" + reIssueSuffix,
		}
	}
	var p CursorPayload
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, &CursorError{
			Kind: CursorErrMalformed,
			Msg:  "cursor: unparseable payload" + reIssueSuffix,
			Err:  err,
		}
	}
	return &p, nil
}
