package core

// Stateless cursor codec. The cursor is the ONLY piece of
// pagination state — no server session, no shared file, no in-process
// cache. A cursor produced by one process decodes byte-identically in
// another. Four design pins:
//
//   - Version byte first. The wire layout is exactly:
//         [ 1 byte version | JSON-encoded payload object ]
//     then URL-safe unpadded base64. The version byte is bumped ONLY
//     for wire-INCOMPATIBLE payload changes — a rename, a type change,
//     a removed field, a semantics change on an existing field, or any
//     shape a v1 decoder would misread. Purely ADDITIVE fields tagged
//     `json:",omitempty"` extend v1 without a bump: an old encoder
//     omits the field and a new decoder reads its zero value, so both
//     directions round-trip cleanly (NormalizedQuery.HalfLifeDays
//     is the reference case — added under v1, disabled sentinel is 0,
//     omitempty adds no bytes for disabled decay). ReferenceTime's
//     fixed-width formatting is also v1-compatible: old decoders read
//     it with the same nanosecond precision. Fields get no reserved
//     placeholders.
//   - Operation-bound. The payload object's top-level "Op" key
//     names the operation that issued the cursor (CursorOp). It is an
//     additive v1 extension: ABSENT means the query operation, and the
//     query encoder never writes it, so every query token minted before
//     the key existed decodes exactly as before and every query token
//     minted now is compatible with the old decoder. Every other
//     operation writes its own non-empty tag first in its payload. Each
//     operation has ONE decode entry point (DecodeCursor for query,
//     DecodePosterListCursor for the poster list,
//     DecodePosterLookupCursor for poster name lookup,
//     DecodePosterConversationsCursor and DecodeConversationMembersCursor
//     for the two membership reads, DecodeFetchCursor for full-text fetch,
//     DecodeTopicGetCursor,
//     DecodeTopicListCursor, DecodeTopicOwnersCursor and
//     DecodeTopicSearchCursor for the Topic operations); it reads the tag
//     before anything else and rejects a token whose tag is not its
//     own — another operation's, a future one's, or (for every
//     non-query operation) an absent one — as a CursorErrMalformed
//     *CursorError wrapping ErrCursorOperation, with the same re-issue
//     guidance as every other decode failure and no per-operation
//     wording. A new cursor-bearing operation adds a CursorOp constant,
//     its payload type and one decode entry point over decodeCursorAs;
//     no existing caller changes. Non-Topic payloads carry no visibility,
//     caller identity or other per-caller data; Topic payloads
//     follow the exception below.
//   - The Topic-cursor exception. Topic cursors
//     (topic_get, topic_list, topic_owners and topic_search)
//     are the one place a payload carries caller identity: it carries the
//     identity it is bound to (TopicCursorBinding) — the presenting
//     owner's own identity, or, for admin, a fixed admin marker (a flag:
//     never the admin secret or any declaration text) and, on a
//     single-owner operation, the target owner the admin named. An owners
//     cursor carries the marker and no target. Every other payload above
//     is unchanged and still carries none. A Topic payload holds only the
//     caller's own data and positions (owner-local Topic number, last
//     folded display key, last position, last owner identity): never an
//     internal row ID, value number, internal owner number, key version,
//     stage, phase number, global counter or request ID. Topic decoders
//     report every unusable token as a *CursorError; core turns every one
//     of them into the single Topic invalid-cursor text, and tells an
//     admin-marked token apart (TopicCursorCarriesAdminMarker) only to
//     refuse it from a non-admin. A Topic payload whose delivered count
//     equals its max_total is consistent (message cursors keep their
//     stricter rule). The set of Topic tags is registered in one place,
//     topicCursorBindingDecoders; its entry points are DecodeTopicGetCursor,
//     DecodeTopicListCursor, DecodeTopicOwnersCursor and
//     DecodeTopicSearchCursor. A topic_search payload also carries the
//     query's mode and text (the caller's own query, as message cursors
//     carry theirs) and its last result's score as the IEEE-754 bits of the
//     float64, so the resume comparison is bit-exact.
//   - Typed errors carry re-issue guidance. Every decode failure mode —
//     empty input, malformed base64, empty payload after the version
//     byte, version mismatch, unparseable payload, wrong operation,
//     invalid poster-list, poster-lookup, membership-read or fetch contents —
//     returns a
//     *CursorError with a human-readable message telling the caller to
//     re-issue the query from page 1. Callers detect the class via
//     errors.As so the CLI can exit non-zero with a legible message.
//
// # Choice of JSON over gob
//
// stdlib-only + human-inspectable + forward-compatible field addition.
// gob would drag a wire schema; a hand-rolled binary layout would need
// bespoke tests for every field. ReferenceTime uses UTC RFC3339 with exactly
// nine fractional digits: nanosecond precision without clock-dependent cursor
// lengths changing the rendered-page budget. time.Time decoding accepts both
// this fixed-width form and the original trimmed RFC3339Nano form.

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/gabemahoney/recall/internal/ident"
)

// cursorVersionV1 is the current wire version. Bumping this is how a
// future payload schema change signals incompatibility to old decoders.
const cursorVersionV1 byte = 1

// reIssueSuffix is appended to every decode-side error message. Keeping
// the wording centralized guarantees every surface (CLI today, future
// JSON API) tells the operator the same recovery action.
const reIssueSuffix = "; re-issue the query from page 1"

// CursorMsgPrefix starts every CursorError.Msg, naming the parameter.
// The MCP tools emit Msg after their tool name as is; the CLI swaps
// this prefix for its flag name.
const CursorMsgPrefix = "cursor: "

// CursorErrorKind names the class of decode failure. Callers switch on
// this only when they need to distinguish (e.g. metrics); the surfaces
// emit the Error() string (the CLI swapping CursorMsgPrefix for its
// flag name).
type CursorErrorKind int

const (
	// CursorErrEmpty: the encoded cursor was the empty string. Distinct
	// from "malformed" so a caller can special-case an operator who
	// pasted a bare `--cursor ''` from a copy/paste truncation.
	CursorErrEmpty CursorErrorKind = iota + 1
	// CursorErrMalformed: base64 decode failed, the byte string was
	// shorter than one version byte, the payload was empty after the
	// version byte, the payload JSON was unparseable, the payload's
	// operation tag was not the decoding operation's ("issued by a
	// different operation"; Err is ErrCursorOperation), or a poster-list
	// or another operation's payload failed its structural checks
	// ("invalid payload").
	CursorErrMalformed
	// CursorErrVersion: base64 decoded fine and the payload had at
	// least one byte, but the leading version byte was not the codec's
	// current version. The caller should re-issue; the value is
	// captured on the error for logging.
	CursorErrVersion
)

// CursorError is the typed error returned by every operation's decode
// entry point (DecodeCursor, DecodePosterListCursor,
// DecodePosterLookupCursor, DecodePosterConversationsCursor,
// DecodeConversationMembersCursor, DecodeFetchCursor and the Topic decoders)
// for every decode-side failure. Msg is the
// human-facing message: it always starts with CursorMsgPrefix and ends
// with reIssueSuffix, and the surfaces rely on that prefix; Kind lets
// callers switch on the class. Err, if set, is the underlying cause — a
// stdlib error (e.g. base64.CorruptInputError, *json.SyntaxError) or,
// for a token issued by a different operation, ErrCursorOperation —
// surfaced via Unwrap so callers can inspect it but not required to.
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

// CursorOp is the operation tag in a cursor payload: the
// operation that issued the cursor and the only one that accepts it.
// On the wire it is the payload object's top-level "Op" key.
type CursorOp string

const (
	// CursorOpQuery tags query cursors. It is the empty tag: query
	// payloads never carry the "Op" key, so absent means query.
	CursorOpQuery CursorOp = ""
	// CursorOpPosterList tags poster-list cursors.
	CursorOpPosterList CursorOp = "poster_list"
	// CursorOpPosterLookup tags poster name-lookup cursors.
	CursorOpPosterLookup CursorOp = "poster_lookup"
	// CursorOpPosterConversations tags poster-conversations cursors.
	CursorOpPosterConversations CursorOp = "poster_conversations"
	// CursorOpConversationMembers tags conversation-members cursors.
	CursorOpConversationMembers CursorOp = "conversation_members"
	// CursorOpFetch tags full-text fetch cursors.
	CursorOpFetch CursorOp = "fetch"
	// CursorOpTopicGet, CursorOpTopicList and CursorOpTopicOwners tag the
	// Topic read cursors; CursorOpTopicSearch tags Topic search.
	CursorOpTopicGet    CursorOp = "topic_get"
	CursorOpTopicList   CursorOp = "topic_list"
	CursorOpTopicOwners CursorOp = "topic_owners"
	CursorOpTopicSearch CursorOp = "topic_search"
)

// ErrCursorOperation is wrapped (as CursorError.Err) by the decode
// error for a token issued by a different operation than the decoding
// one. The error's Kind is CursorErrMalformed and its text carries the
// shared re-issue guidance; this sentinel only lets a caller or test
// tell the binding failure from the other malformed shapes.
var ErrCursorOperation = errors.New("core: cursor issued by a different operation")

// EncodeCursor serializes a query CursorPayload into the wire format:
//
//	base64url-nopad( [ cursorVersionV1 ] ++ json(payload) )
//
// The payload carries no "Op" key (absent means query). ReferenceTime is
// fixed-width UTC RFC3339, still readable by the original v1 decoder.
//
// Returns the token string; a nil pointer is a programmer error and
// returns an error rather than encoding "null" — the caller should
// build a Page with NextCursor=nil for the final-page case instead of
// encoding a nil payload.
func EncodeCursor(p *CursorPayload) (string, error) {
	if p == nil {
		return "", fmt.Errorf("core.EncodeCursor: nil payload")
	}
	ref := p.ReferenceTime.UTC()
	// Keep RFC3339's four-digit year bound: Format alone accepts years
	// that time.Time's JSON decoder would reject.
	if ref.Year() < 0 || ref.Year() > 9999 {
		return "", fmt.Errorf("core.EncodeCursor: reference time year outside [0,9999]")
	}
	wire := struct {
		Query         NormalizedQuery
		ReferenceTime string
		Position      KeysetPosition
		Delivered     int
		RequestID     string `json:",omitempty"`
	}{
		Query: p.Query, ReferenceTime: ref.Format("2006-01-02T15:04:05.000000000Z"),
		Position: p.Position, Delivered: p.Delivered, RequestID: p.RequestID,
	}
	tok, err := encodeCursorBody(wire)
	if err != nil {
		return "", fmt.Errorf("core.EncodeCursor: %w", err)
	}
	return tok, nil
}

// DecodeCursor is the query operation's decode entry point and the
// inverse of EncodeCursor. Every failure mode returns a *CursorError
// whose Error() string tells the caller to re-issue from page 1; none
// panic. A token issued by any other operation (a non-empty "Op") is
// rejected as CursorErrMalformed wrapping ErrCursorOperation.
func DecodeCursor(token string) (*CursorPayload, error) {
	var p CursorPayload
	if err := decodeCursorAs(token, CursorOpQuery, &p); err != nil {
		return nil, err
	}
	return &p, nil
}

// PosterListCursor is the poster-list cursor payload:
// the frozen fresh parameters of the chain plus its position. A
// continuation takes every value from here; no fresh parameter is
// accepted alongside it. It carries no reference time, request ID,
// caller or visibility data.
type PosterListCursor struct {
	// Bot is the bot filter: nil means none, otherwise the required
	// flag value.
	Bot *bool
	// Source is the instance-name filter; empty means none (an
	// explicitly empty source is rejected before page 1).
	Source string
	// IncludeGone keeps gone posters.
	IncludeGone bool
	// K and MaxTotal are the resolved page size and chain budget.
	K        int
	MaxTotal int
	// Delivered is the number of posters delivered by every previous
	// page of the chain.
	Delivered int
	// After is the last delivered poster ID; the next page starts
	// strictly after it in bytewise order.
	After string
}

// posterListCursorWire is the poster-list payload as written: the
// operation tag first, then the payload's fields.
type posterListCursorWire struct {
	Op CursorOp
	PosterListCursor
}

// EncodePosterListCursor serializes a poster-list payload, tagged
// CursorOpPosterList, into the shared wire format.
func EncodePosterListCursor(p *PosterListCursor) (string, error) {
	if p == nil {
		return "", fmt.Errorf("core.EncodePosterListCursor: nil payload")
	}
	tok, err := encodeCursorBody(posterListCursorWire{Op: CursorOpPosterList, PosterListCursor: *p})
	if err != nil {
		return "", fmt.Errorf("core.EncodePosterListCursor: %w", err)
	}
	return tok, nil
}

// DecodePosterListCursor is the poster-list operation's decode entry
// point. Besides the shared failure modes, it rejects a token issued by
// any other operation — a discriminator-less query token included — as
// CursorErrMalformed wrapping ErrCursorOperation, and a payload whose
// values no poster-list page could have issued (k outside 1..MaxK, a
// non-positive budget, a delivered count outside 0..budget-1, an empty
// position) as CursorErrMalformed.
func DecodePosterListCursor(token string) (*PosterListCursor, error) {
	var w posterListCursorWire
	if err := decodeCursorAs(token, CursorOpPosterList, &w); err != nil {
		return nil, err
	}
	p := w.PosterListCursor
	if p.K < 1 || p.K > MaxK || p.MaxTotal < 1 || p.Delivered < 0 || p.Delivered >= p.MaxTotal || p.After == "" {
		return nil, &CursorError{
			Kind: CursorErrMalformed,
			Msg:  "cursor: invalid payload" + reIssueSuffix,
		}
	}
	return &p, nil
}

// PosterLookupCursor is the poster name-lookup cursor payload: the frozen fresh
// parameters of the chain plus its keyset
// position. A continuation takes every value from here; no fresh
// parameter is accepted alongside it. It carries no reference time,
// request ID, caller or visibility data.
//
// The position is the (score, poster ID) of the last delivered
// candidate; the next page starts strictly after it in (score
// descending, poster ID ascending) order. AfterScore round-trips
// bit-exactly: encoding/json writes a float64 as the shortest decimal
// that parses back to the same value, and the decoder parses it with
// strconv.ParseFloat.
type PosterLookupCursor struct {
	// Query is the name as the chain's first request gave it, raw: the
	// matcher normalizes it on every page (normalization is not
	// idempotent, so the normalized form is never stored).
	Query string
	// Exact keeps the chain in exact mode.
	Exact bool
	// K and MaxTotal are the resolved page size and chain budget.
	K        int
	MaxTotal int
	// Delivered is the number of candidates delivered by every previous
	// page of the chain.
	Delivered int
	// AfterScore and AfterID are the score and poster ID of the last
	// delivered candidate.
	AfterScore float64
	AfterID    string
}

// posterLookupCursorWire is the poster-lookup payload as written: the
// operation tag first, then the payload's fields.
type posterLookupCursorWire struct {
	Op CursorOp
	PosterLookupCursor
}

// EncodePosterLookupCursor serializes a poster-lookup payload, tagged
// CursorOpPosterLookup, into the shared wire format.
func EncodePosterLookupCursor(p *PosterLookupCursor) (string, error) {
	if p == nil {
		return "", fmt.Errorf("core.EncodePosterLookupCursor: nil payload")
	}
	tok, err := encodeCursorBody(posterLookupCursorWire{Op: CursorOpPosterLookup, PosterLookupCursor: *p})
	if err != nil {
		return "", fmt.Errorf("core.EncodePosterLookupCursor: %w", err)
	}
	return tok, nil
}

// DecodePosterLookupCursor is the poster-lookup operation's decode
// entry point. Besides the shared failure modes, it rejects a token
// issued by any other operation — a discriminator-less query token and
// a poster-list token included — as CursorErrMalformed wrapping
// ErrCursorOperation, and a payload whose values no poster-lookup page
// could have issued (k outside 1..MaxK, a non-positive budget, a
// delivered count outside 0..budget-1, an empty query or position, a
// position score outside (0, 1]) as CursorErrMalformed.
func DecodePosterLookupCursor(token string) (*PosterLookupCursor, error) {
	var w posterLookupCursorWire
	if err := decodeCursorAs(token, CursorOpPosterLookup, &w); err != nil {
		return nil, err
	}
	p := w.PosterLookupCursor
	if p.K < 1 || p.K > MaxK || p.MaxTotal < 1 || p.Delivered < 0 || p.Delivered >= p.MaxTotal ||
		p.Query == "" || p.AfterID == "" || !(p.AfterScore > 0 && p.AfterScore <= 1) {
		return nil, errPosterLookupCursorPayload()
	}
	return &p, nil
}

// errPosterLookupCursorPayload is the decode error for a poster-lookup
// payload no page could have issued.
func errPosterLookupCursorPayload() *CursorError {
	return &CursorError{
		Kind: CursorErrMalformed,
		Msg:  "cursor: invalid payload" + reIssueSuffix,
	}
}

// PosterConversationsCursor is the poster-conversations cursor payload: the chain's
// poster ID, resolved k and max_total, and
// its keyset position. A continuation takes every value from here; no
// fresh parameter is accepted alongside it. It carries no visibility,
// caller identity, reference time or request ID: every page is
// answered under the decision of the call that presents it.
type PosterConversationsCursor struct {
	// PosterID is the poster whose conversations the chain lists.
	PosterID string
	// K and MaxTotal are the resolved page size and chain budget.
	K        int
	MaxTotal int
	// Delivered is the number of entries delivered by every previous page
	// of the chain.
	Delivered int
	// After is the last delivered conversation reference; the next page
	// starts strictly after it in bytewise order.
	After string
}

// posterConversationsCursorWire is the poster-conversations payload as
// written: the operation tag first, then the payload's fields.
type posterConversationsCursorWire struct {
	Op CursorOp
	PosterConversationsCursor
}

// EncodePosterConversationsCursor serializes a poster-conversations
// payload, tagged CursorOpPosterConversations, into the shared wire
// format.
func EncodePosterConversationsCursor(p *PosterConversationsCursor) (string, error) {
	if p == nil {
		return "", fmt.Errorf("core.EncodePosterConversationsCursor: nil payload")
	}
	tok, err := encodeCursorBody(posterConversationsCursorWire{Op: CursorOpPosterConversations, PosterConversationsCursor: *p})
	if err != nil {
		return "", fmt.Errorf("core.EncodePosterConversationsCursor: %w", err)
	}
	return tok, nil
}

// DecodePosterConversationsCursor is the poster-conversations operation's
// decode entry point. Besides the shared failure modes, it rejects a
// token issued by any other operation — a discriminator-less query token
// included — as CursorErrMalformed wrapping ErrCursorOperation, and a
// payload whose values no poster-conversations page could have issued (k
// outside 1..MaxK, a non-positive budget, a delivered count outside
// 0..budget-1, a malformed poster ID, a malformed position) as
// CursorErrMalformed.
func DecodePosterConversationsCursor(token string) (*PosterConversationsCursor, error) {
	var w posterConversationsCursorWire
	if err := decodeCursorAs(token, CursorOpPosterConversations, &w); err != nil {
		return nil, err
	}
	p := w.PosterConversationsCursor
	if !membershipCursorBoundsOK(p.K, p.MaxTotal, p.Delivered) ||
		ValidatePosterID(p.PosterID) != nil || ValidateConversationRef(p.After) != nil {
		return nil, errMembershipCursorPayload()
	}
	return &p, nil
}

// ConversationMembersCursor is the conversation-members cursor payload: the chain's
// conversation reference, resolved k, max_total and humans-only filter,
// and its keyset position. Like PosterConversationsCursor it
// carries no visibility, caller identity, reference time or request ID.
type ConversationMembersCursor struct {
	// Conversation is the conversation whose members the chain lists.
	Conversation string
	// HumansOnly is retained across pages; absent in older, unfiltered cursors.
	HumansOnly bool `json:",omitempty"`
	// K and MaxTotal are the resolved page size and chain budget.
	K        int
	MaxTotal int
	// Delivered is the number of entries delivered by every previous page
	// of the chain.
	Delivered int
	// After is the last delivered poster ID; the next page starts
	// strictly after it in bytewise order.
	After string
}

// conversationMembersCursorWire is the conversation-members payload as
// written: the operation tag first, then the payload's fields.
type conversationMembersCursorWire struct {
	Op CursorOp
	ConversationMembersCursor
}

// EncodeConversationMembersCursor serializes a conversation-members
// payload, tagged CursorOpConversationMembers, into the shared wire
// format.
func EncodeConversationMembersCursor(p *ConversationMembersCursor) (string, error) {
	if p == nil {
		return "", fmt.Errorf("core.EncodeConversationMembersCursor: nil payload")
	}
	tok, err := encodeCursorBody(conversationMembersCursorWire{Op: CursorOpConversationMembers, ConversationMembersCursor: *p})
	if err != nil {
		return "", fmt.Errorf("core.EncodeConversationMembersCursor: %w", err)
	}
	return tok, nil
}

// DecodeConversationMembersCursor is the conversation-members operation's
// decode entry point, with the same rejections as
// DecodePosterConversationsCursor: another operation's token as
// CursorErrMalformed wrapping ErrCursorOperation, and a payload no
// conversation-members page could have issued (bounds, a malformed
// conversation reference, a malformed position) as CursorErrMalformed.
func DecodeConversationMembersCursor(token string) (*ConversationMembersCursor, error) {
	var w conversationMembersCursorWire
	if err := decodeCursorAs(token, CursorOpConversationMembers, &w); err != nil {
		return nil, err
	}
	p := w.ConversationMembersCursor
	if !membershipCursorBoundsOK(p.K, p.MaxTotal, p.Delivered) ||
		ValidateConversationRef(p.Conversation) != nil || ValidatePosterID(p.After) != nil {
		return nil, errMembershipCursorPayload()
	}
	return &p, nil
}

// membershipCursorBoundsOK reports whether a membership-read payload's
// page size, budget and delivered count are values a page could have
// issued: one is issued only while the budget allows another page.
func membershipCursorBoundsOK(k, maxTotal, delivered int) bool {
	return k >= 1 && k <= MaxK && maxTotal >= 1 && delivered >= 0 && delivered < maxTotal
}

// errMembershipCursorPayload is the decode error for a membership-read
// payload no page could have issued.
func errMembershipCursorPayload() *CursorError {
	return &CursorError{
		Kind: CursorErrMalformed,
		Msg:  "cursor: invalid payload" + reIssueSuffix,
	}
}

// FetchCursor is the unanswered queue in request order, with a partial head
// first. Position counts delivered code points of that head. Digest is the
// SHA-256 of its full stored UTF-8 text, present only for a positive Position.
// It carries no caller, visibility, request ID or text.
type FetchCursor struct {
	IDs      []int64
	Position int
	Digest   []byte
}

// fetchCursorWire keeps the ordered IDs in one signed-delta varint stream.
// The logical integer slice is never serialized alongside it.
type fetchCursorWire struct {
	Op       CursorOp
	IDs      []byte
	Position int
	Digest   []byte `json:",omitempty"`
}

// EncodeFetchCursor serializes the pending queue in the shared v1 framing.
func EncodeFetchCursor(p *FetchCursor) (string, error) {
	if p == nil {
		return "", fmt.Errorf("core.EncodeFetchCursor: nil payload")
	}
	var packed []byte
	var previous int64
	for _, id := range p.IDs {
		// Differences of positive int64 IDs fit in a signed int64, including
		// descending order. Fresh validation and decoding enforce that domain.
		packed = binary.AppendVarint(packed, id-previous)
		previous = id
	}
	token, err := encodeCursorBody(fetchCursorWire{
		Op: CursorOpFetch, IDs: packed, Position: p.Position, Digest: p.Digest,
	})
	if err != nil {
		return "", fmt.Errorf("core.EncodeFetchCursor: %w", err)
	}
	return token, nil
}

// DecodeFetchCursor is fetch's sole decode entry point. After the shared
// framing and operation check, it validates the complete packed stream and
// position/digest coupling without consulting a store or historical state.
func DecodeFetchCursor(token string) (*FetchCursor, error) {
	var w fetchCursorWire
	if err := decodeCursorAs(token, CursorOpFetch, &w); err != nil {
		return nil, err
	}
	if w.Position < 0 || (w.Position > 0 && len(w.Digest) != sha256.Size) ||
		(w.Position == 0 && w.Digest != nil) {
		return nil, errFetchCursorPayload()
	}
	p := &FetchCursor{Position: w.Position, Digest: w.Digest}
	seen := make(map[int64]bool)
	var previous int64
	for remaining := w.IDs; len(remaining) > 0; {
		delta, n := binary.Varint(remaining)
		if n <= 0 || len(p.IDs) == MaxFetchIDs {
			return nil, errFetchCursorPayload()
		}
		if (delta > 0 && previous > math.MaxInt64-delta) ||
			(delta < 0 && previous < math.MinInt64-delta) {
			return nil, errFetchCursorPayload()
		}
		id := previous + delta
		if id < 1 || seen[id] {
			return nil, errFetchCursorPayload()
		}
		seen[id] = true
		p.IDs = append(p.IDs, id)
		previous = id
		remaining = remaining[n:]
	}
	if len(p.IDs) == 0 {
		return nil, errFetchCursorPayload()
	}
	return p, nil
}

func errFetchCursorPayload() *CursorError {
	return &CursorError{Kind: CursorErrMalformed, Msg: "cursor: invalid payload" + reIssueSuffix}
}

// TopicCursorBinding is the identity a Topic cursor is bound to,
// the codec's one exception to "no payload carries caller identity". A
// cursor issued to an owner carries Owner, the owner's identity. A cursor
// issued to admin carries Admin, the admin marker, and on a single-owner
// operation (get, list) Target, the owner the admin named; an owners
// cursor carries the marker and no Target. Exactly one of Owner and Admin
// is set. The marker is a flag: it never holds the admin secret or any
// declaration text.
type TopicCursorBinding struct {
	Owner  string `json:",omitempty"`
	Admin  bool   `json:",omitempty"`
	Target string `json:",omitempty"`
}

// fits reports whether the binding is one a page of a single-owner
// operation (singleOwner) or of owners could have issued: an owner alone;
// or the admin marker with, on a single-owner operation, a well-formed
// target and, on owners, none. An owners cursor is never bot-issued
// (owners is admin only).
func (b TopicCursorBinding) fits(singleOwner bool) bool {
	if b.Admin == (b.Owner != "") {
		return false // both, or neither
	}
	if !b.Admin {
		return singleOwner && b.Target == ""
	}
	if !singleOwner {
		return b.Target == ""
	}
	_, err := ident.ParsePosterID(b.Target)
	return err == nil
}

// topicCursorBoundsOK reports whether a Topic payload's page size, budget
// and delivered count are values a page could have issued. Unlike a
// message cursor, a delivered count equal to the budget is consistent: it
// answers an empty final page.
func topicCursorBoundsOK(k int, maxTotal, delivered int64) bool {
	return k >= 1 && k <= MaxK && maxTotal >= 1 && delivered >= 0 && delivered <= maxTotal
}

// errTopicCursorPayload is the decode error for a Topic payload no page
// could have issued.
func errTopicCursorPayload() *CursorError {
	return &CursorError{Kind: CursorErrMalformed, Msg: "cursor: invalid payload" + reIssueSuffix}
}

// TopicGetCursor is the Topic get cursor payload: the binding,
// the Topic by its owner-local number, the resolved k and max_total, the
// delivered count and the last delivered position, which the next page
// follows strictly.
type TopicGetCursor struct {
	TopicCursorBinding
	// TopicNumber is the owner-local Topic number the chain follows.
	TopicNumber int64
	K           int
	MaxTotal    int64
	Delivered   int64
	// AfterPosition is the last delivered value's position.
	AfterPosition int64
}

type topicGetCursorWire struct {
	Op CursorOp
	TopicGetCursor
}

// EncodeTopicGetCursor serializes a Topic get payload, tagged CursorOpTopicGet.
func EncodeTopicGetCursor(p *TopicGetCursor) (string, error) {
	if p == nil {
		return "", fmt.Errorf("core.EncodeTopicGetCursor: nil payload")
	}
	tok, err := encodeCursorBody(topicGetCursorWire{Op: CursorOpTopicGet, TopicGetCursor: *p})
	if err != nil {
		return "", fmt.Errorf("core.EncodeTopicGetCursor: %w", err)
	}
	return tok, nil
}

// DecodeTopicGetCursor is the Topic get operation's decode entry point.
// Besides the shared failure modes it rejects, as a *CursorError, another
// operation's token (the absent query tag included), an inconsistent
// payload (k outside 1..MaxK, a budget below 1, a delivered count outside
// 0..budget, a negative Topic number or position) and a binding that does
// not fit (see TopicCursorBinding).
func DecodeTopicGetCursor(token string) (*TopicGetCursor, error) {
	var w topicGetCursorWire
	if err := decodeCursorAs(token, CursorOpTopicGet, &w); err != nil {
		return nil, err
	}
	p := w.TopicGetCursor
	if !topicCursorBoundsOK(p.K, p.MaxTotal, p.Delivered) || p.TopicNumber < 0 || p.AfterPosition < 0 || !p.fits(true) {
		return nil, errTopicCursorPayload()
	}
	return &p, nil
}

// TopicListCursor is the Topic list cursor payload: the binding,
// the resolved k and max_total, the delivered count and the last
// delivered folded display key.
type TopicListCursor struct {
	TopicCursorBinding
	K         int
	MaxTotal  int64
	Delivered int64
	// AfterKey is the last delivered Topic's folded display key; the next
	// page starts strictly after it, bytewise.
	AfterKey string
}

type topicListCursorWire struct {
	Op CursorOp
	TopicListCursor
}

// EncodeTopicListCursor serializes a Topic list payload, tagged CursorOpTopicList.
func EncodeTopicListCursor(p *TopicListCursor) (string, error) {
	if p == nil {
		return "", fmt.Errorf("core.EncodeTopicListCursor: nil payload")
	}
	tok, err := encodeCursorBody(topicListCursorWire{Op: CursorOpTopicList, TopicListCursor: *p})
	if err != nil {
		return "", fmt.Errorf("core.EncodeTopicListCursor: %w", err)
	}
	return tok, nil
}

// DecodeTopicListCursor is the Topic list operation's decode entry point,
// with DecodeTopicGetCursor's rejections and an empty last folded key.
func DecodeTopicListCursor(token string) (*TopicListCursor, error) {
	var w topicListCursorWire
	if err := decodeCursorAs(token, CursorOpTopicList, &w); err != nil {
		return nil, err
	}
	p := w.TopicListCursor
	if !topicCursorBoundsOK(p.K, p.MaxTotal, p.Delivered) || p.AfterKey == "" || !p.fits(true) {
		return nil, errTopicCursorPayload()
	}
	return &p, nil
}

// TopicOwnersCursor is the Topic owners cursor payload: the
// binding (the admin marker alone), the resolved k and max_total, the
// delivered count and the last delivered owner identity.
type TopicOwnersCursor struct {
	TopicCursorBinding
	K         int
	MaxTotal  int64
	Delivered int64
	// AfterOwner is the last delivered owner identity; the next page
	// starts strictly after it, bytewise.
	AfterOwner string
}

type topicOwnersCursorWire struct {
	Op CursorOp
	TopicOwnersCursor
}

// EncodeTopicOwnersCursor serializes a Topic owners payload, tagged CursorOpTopicOwners.
func EncodeTopicOwnersCursor(p *TopicOwnersCursor) (string, error) {
	if p == nil {
		return "", fmt.Errorf("core.EncodeTopicOwnersCursor: nil payload")
	}
	tok, err := encodeCursorBody(topicOwnersCursorWire{Op: CursorOpTopicOwners, TopicOwnersCursor: *p})
	if err != nil {
		return "", fmt.Errorf("core.EncodeTopicOwnersCursor: %w", err)
	}
	return tok, nil
}

// DecodeTopicOwnersCursor is the Topic owners operation's decode entry
// point, with DecodeTopicGetCursor's rejections, an empty last owner
// identity, and a binding that is not the admin marker alone.
func DecodeTopicOwnersCursor(token string) (*TopicOwnersCursor, error) {
	var w topicOwnersCursorWire
	if err := decodeCursorAs(token, CursorOpTopicOwners, &w); err != nil {
		return nil, err
	}
	p := w.TopicOwnersCursor
	if !topicCursorBoundsOK(p.K, p.MaxTotal, p.Delivered) || p.AfterOwner == "" || !p.fits(false) {
		return nil, errTopicCursorPayload()
	}
	return &p, nil
}

// TopicSearchCursor is the Topic search cursor payload: the
// binding, the scope, the frozen query (mode and text), the resolved k and
// max_total, the delivered count and the last delivered result's place in
// score-descending, folded-key-ascending, position-ascending order.
type TopicSearchCursor struct {
	TopicCursorBinding
	// AllTopics says the chain searches every Topic of the owner; false, the
	// one Topic TopicNumber (its owner-local number, at least 1). When
	// AllTopics, TopicNumber is 0, so the two scopes cannot be confused.
	AllTopics   bool
	TopicNumber int64
	// Mode is one of the TopicSearchMode names; Text is the query text.
	Mode string
	Text string

	K         int
	MaxTotal  int64
	Delivered int64

	// LastScoreBits is math.Float64bits of the last delivered result's
	// score; LastKey its folded display key; LastPosition its position. The
	// next page starts strictly after this tuple in score-descending,
	// folded-key-ascending, position-ascending order.
	LastScoreBits uint64
	LastKey       string
	LastPosition  int64
}

type topicSearchCursorWire struct {
	Op CursorOp
	TopicSearchCursor
}

// LastScore is the last delivered result's score, bit-exact.
func (p *TopicSearchCursor) LastScore() float64 { return math.Float64frombits(p.LastScoreBits) }

// EncodeTopicSearchCursor serializes a Topic search payload, tagged CursorOpTopicSearch.
func EncodeTopicSearchCursor(p *TopicSearchCursor) (string, error) {
	if p == nil {
		return "", fmt.Errorf("core.EncodeTopicSearchCursor: nil payload")
	}
	tok, err := encodeCursorBody(topicSearchCursorWire{Op: CursorOpTopicSearch, TopicSearchCursor: *p})
	if err != nil {
		return "", fmt.Errorf("core.EncodeTopicSearchCursor: %w", err)
	}
	return tok, nil
}

// DecodeTopicSearchCursor is the Topic search operation's decode entry
// point. Besides DecodeTopicGetCursor's rejections it rejects a scope that
// is neither all Topics (with Topic number 0) nor one Topic (number at least
// 1), a mode that is not a Topic search mode, text a fresh search refuses
// (blank, not valid UTF-8, or in semantic or hybrid mode over
// TopicEmbeddingBound bytes), a last score that is not a finite number, an
// empty last folded key and a negative last position. Semantic and hybrid
// payloads are well-formed.
func DecodeTopicSearchCursor(token string) (*TopicSearchCursor, error) {
	var w topicSearchCursorWire
	if err := decodeCursorAs(token, CursorOpTopicSearch, &w); err != nil {
		return nil, err
	}
	p := w.TopicSearchCursor
	score := p.LastScore()
	scopeOK := (p.AllTopics && p.TopicNumber == 0) || (!p.AllTopics && p.TopicNumber >= 1)
	if !topicCursorBoundsOK(p.K, p.MaxTotal, p.Delivered) || !scopeOK || !p.fits(true) ||
		!TopicSearchModeValid(p.Mode) || !topicSearchTextUsable(p.Mode, p.Text) ||
		math.IsNaN(score) || math.IsInf(score, 0) || p.LastKey == "" || p.LastPosition < 0 {
		return nil, errTopicCursorPayload()
	}
	return &p, nil
}

// topicCursorBindingDecoders is the one registry of Topic cursor tags: each
// entry decodes a token through its own operation's entry point and returns
// its binding.
var topicCursorBindingDecoders = []func(token string) (TopicCursorBinding, error){
	func(t string) (TopicCursorBinding, error) {
		p, err := DecodeTopicSearchCursor(t)
		if err != nil {
			return TopicCursorBinding{}, err
		}
		return p.TopicCursorBinding, nil
	},
	func(t string) (TopicCursorBinding, error) {
		p, err := DecodeTopicGetCursor(t)
		if err != nil {
			return TopicCursorBinding{}, err
		}
		return p.TopicCursorBinding, nil
	},
	func(t string) (TopicCursorBinding, error) {
		p, err := DecodeTopicListCursor(t)
		if err != nil {
			return TopicCursorBinding{}, err
		}
		return p.TopicCursorBinding, nil
	},
	func(t string) (TopicCursorBinding, error) {
		p, err := DecodeTopicOwnersCursor(t)
		if err != nil {
			return TopicCursorBinding{}, err
		}
		return p.TopicCursorBinding, nil
	},
}

// TopicCursorCarriesAdminMarker reports whether token is a well-formed
// Topic cursor, of any Topic tag (it passes its own tag's decode entry),
// that carries the admin marker. Core's tier-4 check uses it to refuse
// such a cursor from a non-admin; bindings never call it.
func TopicCursorCarriesAdminMarker(token string) bool {
	for _, dec := range topicCursorBindingDecoders {
		if b, err := dec(token); err == nil && b.Admin {
			return true
		}
	}
	return false
}

// encodeCursorBody marshals v and frames it as a v1 token.
func encodeCursorBody(v any) (string, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("marshal payload: %w", err)
	}
	buf := make([]byte, 0, 1+len(body))
	buf = append(buf, cursorVersionV1)
	buf = append(buf, body...)
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

// cursorOpHeader reads only the operation tag of a payload.
type cursorOpHeader struct {
	Op CursorOp
}

// decodeCursorAs unframes token, checks that its operation tag is want
// and unmarshals the payload into dst. It is the one decode path every
// operation's entry point shares; the tag is checked before the payload
// is unmarshalled, so another operation's payload is never misread as
// this one's (JSON decoding ignores unknown keys).
func decodeCursorAs(token string, want CursorOp, dst any) error {
	if token == "" {
		return &CursorError{
			Kind: CursorErrEmpty,
			Msg:  "cursor: empty" + reIssueSuffix,
		}
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return &CursorError{
			Kind: CursorErrMalformed,
			Msg:  "cursor: malformed base64" + reIssueSuffix,
			Err:  err,
		}
	}
	if len(raw) < 1 {
		return &CursorError{
			Kind: CursorErrMalformed,
			Msg:  "cursor: missing version byte" + reIssueSuffix,
		}
	}
	ver := raw[0]
	if ver != cursorVersionV1 {
		return &CursorError{
			Kind:       CursorErrVersion,
			GotVersion: ver,
			Msg: fmt.Sprintf(
				"cursor: unsupported wire version %d (want %d)%s",
				ver, cursorVersionV1, reIssueSuffix),
		}
	}
	body := raw[1:]
	if len(body) == 0 {
		return &CursorError{
			Kind: CursorErrMalformed,
			Msg:  "cursor: empty payload" + reIssueSuffix,
		}
	}
	var hdr cursorOpHeader
	if err := json.Unmarshal(body, &hdr); err != nil {
		return &CursorError{
			Kind: CursorErrMalformed,
			Msg:  "cursor: unparseable payload" + reIssueSuffix,
			Err:  err,
		}
	}
	if hdr.Op != want {
		return &CursorError{
			Kind: CursorErrMalformed,
			Msg:  "cursor: issued by a different operation" + reIssueSuffix,
			Err:  ErrCursorOperation,
		}
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return &CursorError{
			Kind: CursorErrMalformed,
			Msg:  "cursor: unparseable payload" + reIssueSuffix,
			Err:  err,
		}
	}
	return nil
}
