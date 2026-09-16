package coretype

import "time"

// RetrievalMode is the discriminator on Envelope.Mode identifying which
// query mode produced the envelope. Later Epics add values (text,
// semantic, recency, ...); browse is the E1 baseline.
type RetrievalMode string

const (
	// RetrievalModeUnspecified is the zero value. It means the caller
	// did not name a mode; core resolves it against the request's text
	// payload (no text → browse; text → semantic per SR-5.1's default).
	RetrievalModeUnspecified RetrievalMode = ""

	// RetrievalModeBrowse is SR-5.1: no-text query returning singleton
	// items in document-timestamp order. Score is a degenerate 0.
	RetrievalModeBrowse RetrievalMode = "browse"

	// RetrievalModeLexical is SR-5.1 lexical: FTS5/BM25 ranking over
	// the filtered candidate population. Envelope carries a real,
	// higher-is-better score.
	RetrievalModeLexical RetrievalMode = "lexical"

	// RetrievalModeSemantic is SR-5.1 semantic: dense-vector ranking.
	// Reserved here so E3 slots in without reshaping the enum; E2
	// dispatch returns ErrModeNotImplemented for this value.
	RetrievalModeSemantic RetrievalMode = "semantic"

	// RetrievalModeHybrid is SR-5.1 hybrid: RRF-blended lexical +
	// semantic. Reserved for E4; E2 dispatch returns
	// ErrModeNotImplemented for this value.
	RetrievalModeHybrid RetrievalMode = "hybrid"
)

// Constituent is one item reference inside an envelope. E1's browse
// envelopes always carry exactly one Constituent — the item itself.
// E7's chunk envelopes will carry multiple, but the shape is fixed here
// so serialization does not reshape between modes.
type Constituent struct {
	// ItemID is the stable internal identifier (SR-1.2). Serialized as
	// a JSON number for compactness; readers wanting the source-side
	// permalink use SourceRef.
	ItemID int64 `json:"item_id"`

	// SourceRef is the source system's stable reference (permalink,
	// URI, ...). Empty when the item did not carry one.
	SourceRef string `json:"source_ref,omitempty"`
}

// Envelope is the single serialization source for query results
// (SR-5.5). Every query mode returns []Envelope; later Epics extend by
// populating additional fields, not by shipping a parallel struct.
//
// # Field semantics
//
//   - Source, Scope, Timestamp — copied from the underlying item.
//   - Text — the matched text. Browse returns the item body verbatim;
//     text modes will return the matched chunk/snippet.
//   - Constituents — ordered item references contributing to this
//     envelope. Browse: exactly one, pointing at the item itself. E7
//     chunk envelopes: multiple, in constituent order.
//   - Score, Mode — the retrieval-mode discriminator plus its relevance
//     score. Browse degenerates to (score=0, mode="browse").
//   - MatchedConstituents — the subset of Constituents whose text
//     actually matched the query payload. Browse degenerates to the
//     same single-element list; later text modes carry the true subset.
//
// All slice fields serialize as [] (never null) so the JSON contract
// stays stable — see Query's construction sites.
type Envelope struct {
	Source              string        `json:"source"`
	Scope               string        `json:"scope,omitempty"`
	Author              string        `json:"author,omitempty"`
	Text                string        `json:"text"`
	Constituents        []Constituent `json:"constituents"`
	Timestamp           time.Time     `json:"timestamp"`
	Score               float64       `json:"score"`
	Mode                RetrievalMode `json:"mode"`
	MatchedConstituents []Constituent `json:"matched_constituents"`
}
