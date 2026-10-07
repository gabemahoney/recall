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

// TimestampRange brackets the earliest and latest constituent
// timestamps of a multi-item chunk envelope (SR-5.5, E7). Singletons
// deliberately do NOT populate this field: their single Timestamp is
// authoritative and a degenerate range (start==end) would blur the
// wire-visible distinction between "one item, one moment" and "one
// chunk spanning a window". The distinction is used by later Epics
// (E8 topic summaries, E10 cross-surface renderers) that need to know
// whether the envelope describes a moment or an interval.
type TimestampRange struct {
	// Start is the earliest constituent timestamp (TSStart on the
	// canonical chunks row). Always <= End.
	Start time.Time `json:"start"`
	// End is the latest constituent timestamp (TSEnd). Also used by the
	// SR-5.3 recency-decay stage as the chunk's "newest constituent" —
	// same instant, one source of truth.
	End time.Time `json:"end"`
}

// Envelope is the single serialization source for query results
// (SR-5.5). Every query mode returns []Envelope; later Epics extend by
// populating additional fields, not by shipping a parallel struct.
//
// # Field semantics
//
//   - Source, Scope — copied from the underlying item (singleton) or
//     from the chunk's shared source/scope (multi-item chunk envelope).
//   - Text — for singletons the item body; for chunk envelopes the
//     derived aggregate produced by the chunker (chunks.chunk_text).
//   - Constituents — ordered item references contributing to this
//     envelope. Singletons carry exactly one (the item itself). E7
//     chunk envelopes carry two or more in constituent order.
//   - Timestamp — the envelope's authoritative single-instant timestamp.
//     Singletons carry the item's own timestamp. Chunk envelopes carry
//     the LATEST constituent timestamp (== TimestampRange.End) so that
//     downstream stages with a single-instant contract — the SR-5.3
//     recency-decay stage's newest-constituent lookup, keyset browse
//     ordering — read one field with one meaning. The "single moment
//     vs. a window" distinction is encoded on the wire by the presence
//     or absence of the TimestampRange field, NOT by a degenerate
//     start==end range and NOT by making Timestamp optional.
//   - TimestampRange — earliest/latest constituent timestamps of a
//     multi-item chunk envelope (E7). Singletons leave this nil so the
//     JSON field is elided entirely (omitempty on a nil pointer). The
//     wire contract is thus explicit: singleton  = timestamp only;
//     chunk = timestamp + timestamp_range.
//   - Score, Mode — the retrieval-mode discriminator plus its relevance
//     score. Browse degenerates to (score=0, mode="browse").
//   - MatchedConstituents — the subset of Constituents whose text
//     actually matched the query payload. Singleton degenerate: the same
//     single-element list. Chunk envelopes carry the true subset (SR-5.2
//     admission: only constituents that passed all active filters).
//   - Posters — who posted (SR-9.2): one HitPoster per distinct author
//     of the envelope's constituents (matched and context alike) that is
//     a known poster, in order of first appearance among the
//     constituents. Computed from the constituent items, so chunk
//     envelopes (which carry no Author) have it too. Nil when no
//     constituent author is a known poster, so the JSON key is absent
//     (omitempty) and such an envelope is byte-identical to one built
//     before the field existed. Author is unchanged by it.
//   - TopicSummary — reserved for E8. Defined-but-empty in E7: the
//     canonical wire slot exists so E8 can populate it without a
//     coretype churn, but every envelope in this Epic serializes it as
//     absent (`omitempty` on the empty string). Singletons will never
//     populate this field even after E8 (only multi-item chunks summarise).
//
// All slice fields serialize as [] (never null) so the JSON contract
// stays stable — see the singleton synthesis and chunk-envelope
// construction sites in internal/core.
type Envelope struct {
	Source              string          `json:"source"`
	Scope               string          `json:"scope,omitempty"`
	Author              string          `json:"author,omitempty"`
	Posters             []HitPoster     `json:"posters,omitempty"`
	Text                string          `json:"text"`
	Constituents        []Constituent   `json:"constituents"`
	Timestamp           time.Time       `json:"timestamp"`
	TimestampRange      *TimestampRange `json:"timestamp_range,omitempty"`
	TopicSummary        string          `json:"topic_summary,omitempty"`
	Score               float64         `json:"score"`
	Mode                RetrievalMode   `json:"mode"`
	MatchedConstituents []Constituent   `json:"matched_constituents"`
}

// HitPoster is one entry of Envelope.Posters (SR-9.2): a known poster
// that authored at least one of the envelope's constituents.
type HitPoster struct {
	// PosterID is the poster ID `<instance>:<native-id>` (the
	// constituents' author).
	PosterID string `json:"poster_id"`
	// NamesAtIngest are the distinct author names recorded at ingest on
	// this envelope's constituents by this poster, in constituent order,
	// distinct by exact stored string. A constituent with no recorded
	// name contributes nothing; the current name never feeds it. Never
	// nil: an empty list when no constituent recorded a name, so it
	// serializes as [] (never null).
	NamesAtIngest []string `json:"names_at_ingest"`
	// CurrentName is the poster's current name, or nil (JSON null) when
	// unknown.
	CurrentName *string `json:"current_name"`
}
