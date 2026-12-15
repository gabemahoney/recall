package core

// Pagination types and service constants. One page of
// query results is emitted by the core; the cursor is the ONLY piece of
// state carried between pages (stateless server, self-contained
// cursor). The CLI (and any future surface) is parse/call/render only —
// pagination arithmetic never leaves this package.
//
// # Wire shape
//
// A page carries three things: the envelopes for THIS page, a has-more
// signal, and — on non-final pages — an opaque cursor token. The cursor
// field is ENTIRELY ABSENT on the final page (JSON omitempty, pointer
// semantics on the codec's payload struct). "Absent" is the design pin:
// the final page never emits a present-but-empty cursor value.
//
// # Sort keys
//
//   - Ranked modes (lexical, semantic, hybrid): score DESC with a
//     smallest-constituent-item-ID ASC tiebreak (matches the existing
//     pipeline's per-mode ordering, pinned by tests).
//   - Browse: timestamp DESC with a smallest-constituent-item-ID DESC
//     tiebreak (matches the existing pinned browse order —
//     `ORDER BY timestamp DESC, id DESC` at internal/core/query.go).
//
// Both sort keys are captured verbatim in the KeysetPosition; the resume
// step drops every envelope at-or-before the stored position under the
// mode's own compare direction.
//
// # Forward compatibility
//
// The payload grows by ADDITIVE fields tagged `json:",omitempty"` under
// the unchanged v1 version byte (cursor.go's version-byte rule): an old
// encoder omits the field, a new decoder reads its zero value, so tokens
// minted before the field existed decode and page unchanged, and a token
// that does not use the field is byte-identical to one minted before it.
// NormalizedQuery.HalfLifeDays, CursorPayload.RequestID,
// FilterSpec.Poster and NormalizedQuery.MatchedPosters are such fields.
// The version byte is bumped only for a wire-incompatible change (a
// rename, a type change, a removed field, a changed meaning). No field is
// reserved ahead of use.

import (
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// DefaultMaxTotal is the service constant capping the total
// results a single cursor chain will deliver. Documented on every
// surface (CLI --max-total help, future JSON surface schema): the
// default is 100 and the value is a hard ceiling — quota exhaustion
// stops pagination even mid-item-set.
//
// Non-positive max_total is rejected at the surface (see PageRequest
// validation); this constant is only the default applied when a caller
// omits the value.
const DefaultMaxTotal = 100

// PageRequest is the paginated analogue of QueryRequest. It carries the
// query shape (Filter, K, Text, Mode) plus the pagination knobs
// (MaxTotal, Cursor) and — critically — a KHasValue flag distinguishing
// "K was explicitly supplied" from "K is absent" so validation can
// reject an explicit K==0 while defaulting an absent K to DefaultK.
//
// This is the shape the CLI hands to the core; the CLI is responsible
// for setting KHasValue via cobra's Flags().Changed("k") lookup.
type PageRequest struct {
	Filter Filter
	// K is the maximum result count per page; rendered size may stop a
	// page earlier. When KHasValue is true, K must be
	// in (0, MaxK] or PageRequest validation returns an error. When
	// KHasValue is false, K is ignored and DefaultK is applied.
	K         int
	KHasValue bool
	Text      string
	Mode      coretype.RetrievalMode

	// MaxTotal is the cumulative delivery cap for this cursor chain. Zero means "apply
	// DefaultMaxTotal"; negative is
	// rejected at the surface. The value is captured in the outgoing
	// cursor's normalized query so a mid-chain change is observable.
	MaxTotal int

	// Cursor, when non-empty, resumes a prior chain. The CLI decodes
	// nothing on its own — the core's cursor codec (cursor.go) owns
	// decode + validation; the CLI only surfaces the typed error.
	Cursor string

	// HalfLifeDays > 0 arms the recency-bias decay stage; <= 0
	// is the disabled sentinel. Surface validation (rejecting
	// zero / negative / non-finite / non-numeric input naming the flag)
	// is the CLI's job — see cmd/recall/query.go — so QueryPage trusts
	// the value it receives here as already-finite and non-negative.
	// The value flows into the outgoing cursor's NormalizedQuery blob
	// so resumed pages decay against the same half-life the fresh
	// query captured.
	HalfLifeDays float64

	// Intent is the fresh-query diagnostic parameter: the
	// natural-language question behind the query, recorded ONLY in
	// query_log.intent. It is whitespace-trimmed at the core (empty
	// after trim ⇒ SQL NULL) and has NO effect on validation, ranking,
	// dispatch, or the served response. It is deliberately NOT carried
	// in the cursor (not a field of NormalizedQuery/CursorPayload), so
	// the cursor v1 wire shape is unchanged: continuations update the
	// originating row where the fresh query's intent already lives.
	// Only the two FRESH-row writes (the executed-query row and the
	// refused fresh-query row) consume it.
	Intent string

	// Caller is the caller's declaration (see caller.go): the
	// CLI's --principal / --principal-env, or MCP's X-Recall-Principal
	// header read on this request. It is an input to the access gate
	// only: it is never part of the normalized query, the cursor or any
	// query-log row, so a fresh query and its continuations carry it on
	// every call and cursors are identical with and without it. The zero
	// value is no declaration.
	Caller CallerDeclaration
}

// KeysetPosition is the deterministic resume anchor. SortKey is the
// last envelope's ordering scalar (score for ranked modes, unix-nanos
// for browse); ItemID is the smallest constituent item ID on that
// envelope (matches the existing pipeline's tiebreak). Together they
// name a unique point in the deterministic total order.
//
// Browse rows carry a real timestamp on the envelope, so we store the
// timestamp separately (Timestamp) rather than shoving it into
// SortKey; keeping the two representations distinct means the keyset
// compare can round-trip nanosecond precision without float loss.
type KeysetPosition struct {
	// SortKey is the ranked-mode ordering scalar (Envelope.Score). Zero
	// for browse pages — browse resume compares on Timestamp.
	SortKey float64
	// Timestamp is the browse ordering scalar (Envelope.Timestamp).
	// Zero for ranked pages — ranked resume compares on SortKey.
	Timestamp time.Time
	// ItemID is the smallest constituent item ID on the last delivered
	// envelope. Item-shaped envelopes have exactly one
	// constituent, so this is that item's ID. Chunk envelopes carry
	// multiple constituents and the smallest ID wins as tiebreak.
	ItemID int64
}

// CursorPayload is the self-contained state the cursor carries between
// pages. Fields:
//
//   - Query: the normalized query blob (mode, text, filters, k,
//     max_total, half-life and, with a poster filter, the frozen
//     matched-poster list). It grows by additive omitempty fields under
//     the unchanged version byte (see "Forward compatibility" above).
//   - ReferenceTime: frozen when page 1 is served, round-tripped
//     verbatim in every subsequent cursor. Recency decay consumes it;
//     the pagination codec preserves nanoseconds and encodes it at fixed
//     width in UTC so the clock cannot change the page's size budget.
//   - Position: the keyset anchor for resuming after the last
//     delivered envelope.
//   - Delivered: running count of envelopes delivered across all
//     previous pages of THIS cursor chain. Used to compute the
//     remaining max_total quota.
//   - RequestID: the request-id minted when the chain's fresh
//     query ran. Round-tripped verbatim so every continuation
//     echoes the originating id. omitempty tagged: this is an ADDITIVE
//     v1 extension (cursor.go's version-byte rule) — pre-feature cursors
//     omit it and decode to the empty string with no version bump.
type CursorPayload struct {
	Query         NormalizedQuery
	ReferenceTime time.Time
	Position      KeysetPosition
	Delivered     int
	RequestID     string `json:",omitempty"`
}

// NormalizedQuery is the frozen shape of the fresh-query parameters
// captured at page 1. Every subsequent page decodes this from the
// cursor and MUST use these values verbatim — the CLI does NOT accept
// any query-shaping flag alongside --cursor (surface validation
// enforces the exclusion, listing the offending flag).
//
// Filter is stored via its serialization-friendly FilterSpec so the
// blob survives round-tripping through JSON without depending on
// Filter's unexported fields.
type NormalizedQuery struct {
	Mode     coretype.RetrievalMode
	Text     string
	Filter   FilterSpec
	K        int
	MaxTotal int
	// HalfLifeDays is the decay parameter frozen at page 1.
	// The zero value is the disabled sentinel — omitempty keeps the
	// cursor wire compact for queries without recency decay so a caller that
	// never passes --half-life-days sees no bloat on the token. Every
	// page in a chain reads this field from the cursor VERBATIM so
	// resumption decays against the same half-life the fresh query
	// captured.
	HalfLifeDays float64 `json:",omitempty"`
	// MatchedPosters is the poster filter's resolved poster set,
	// the complete matched-poster list, frozen when the fresh query
	// resolved Filter.Poster (ResolvePosterFilter). Every page of the
	// chain filters by it and reports it verbatim as matched_posters; it
	// is never re-resolved, so a rename mid-chain changes neither the set
	// nor any entry's names. Additive and omitempty: absent when the
	// filter is unused, so such cursors are byte-identical to before. A
	// cursor is minted only with a non-empty set (no match gives an empty,
	// final page); a used filter whose list is absent is the empty set.
	MatchedPosters []MatchedPoster `json:",omitempty"`
}

// Page is the core's paginated response. Results is always non-nil (an
// empty page emits `[]`, never `null` — same invariant as Query's
// []Envelope contract). HasMore signals whether a subsequent page is
// available under the current cursor chain. NextCursor is a POINTER so
// the final page can serialize with the cursor field ENTIRELY ABSENT
// (encoding/json + omitempty on a nil pointer omits the key).
// A size-limited page advances only past the delivered prefix; it does
// not exhaust the chain's result-count budget.
// TotalMatching is the browse-only magnitude hint. On a browse
// response it is the COUNT of items matching the filter's first-class
// predicates (and, when pair predicates are present, the pair filter),
// independent of k/max_total — so a caller reading "showing newest 30 of
// 412" can SEE that ranking over the full history (add query text) would
// surface evidence beyond the newest-k window. It is a POINTER with
// omitempty so it is ABSENT on ranked responses (semantic/lexical/hybrid
// have no recency-truncation to signal — ranking already runs over the
// entire filtered population). nil == "not a browse response". A browse
// response over an empty population carries a non-nil *0.
//
// RequestID is the request-id echoed on every page of a chain, the SINGLE
// serialization source for all surfaces. It
// is a POINTER with omitempty following the SAME absent-not-empty pin
// as NextCursor/TotalMatching: nil (key ENTIRELY ABSENT in JSON) when
// the chain has no id — the pre-feature-cursor continuation case —
// non-nil holding the id otherwise. The final page still carries it;
// absence signals "no id", never "final page".
//
// MoreBeyondBudget is the truthful truncation signal. It is TRUE
// exactly when this page is the last page of the chain (HasMore=false,
// no cursor) BECAUSE the delivery quota (max_total) was exhausted while
// the store still had matching candidates — i.e. "delivered N, there
// are more". It is FALSE when the chain ends because the matching set
// was genuinely exhausted (the caller has everything). This lets a
// caller paginating to the end distinguish "you have everything" from
// "you hit your delivery budget and there is more". It is a plain bool
// (NOT omitempty): the field is present on EVERY page as `false` until
// the budget-exhausted terminal page flips it true, so a caller never
// has to infer completion from an absent key. Raising --max-total on
// a fresh chain retrieves the rest. Ranked modes do not report an exact
// remaining/total count; this field reports only whether more remain.
//
// MatchedPosters is the poster filter's resolved poster set, in
// poster ID order: present on every page of a chain whose fresh query
// used the filter, identical on each (taken from the cursor-frozen
// NormalizedQuery.MatchedPosters), and `[]` (never null) when nothing
// matched, which also gives an empty, final page and no error. It depends
// only on poster records, never on the caller's visibility. It is ABSENT
// (omitzero on a nil slice) when the filter is unused, so such pages are
// byte-identical to before.
type Page struct {
	Results          []coretype.Envelope `json:"results"`
	HasMore          bool                `json:"has_more"`
	MoreBeyondBudget bool                `json:"more_beyond_budget"`
	NextCursor       *string             `json:"cursor,omitempty"`
	TotalMatching    *int64              `json:"total_matching,omitempty"`
	RequestID        *string             `json:"request_id,omitempty"`
	MatchedPosters   []MatchedPoster     `json:"matched_posters,omitzero"`
}
