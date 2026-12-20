package coretype

import "time"

// RetrievalMode is the discriminator on Envelope.Mode identifying which
// query mode produced the envelope.
type RetrievalMode string

const (
	// RetrievalModeUnspecified is the zero value. It means the caller
	// did not name a mode; core resolves it against the request's text
	// payload (no text → browse; text → semantic per the default).
	RetrievalModeUnspecified RetrievalMode = ""

	// RetrievalModeBrowse is a no-text query returning singleton
	// items in document-timestamp order. Score is a degenerate 0.
	RetrievalModeBrowse RetrievalMode = "browse"

	// RetrievalModeLexical is lexical: FTS5/BM25 ranking over
	// the filtered candidate population. Envelope carries a real,
	// higher-is-better score.
	RetrievalModeLexical RetrievalMode = "lexical"

	// RetrievalModeSemantic is semantic: dense-vector ranking.
	RetrievalModeSemantic RetrievalMode = "semantic"

	// RetrievalModeHybrid is hybrid: RRF-blended lexical +
	// semantic ranking.
	RetrievalModeHybrid RetrievalMode = "hybrid"
)

// Constituent is one item reference inside an envelope. Browse
// envelopes always carry exactly one Constituent — the item itself.
// Chunk envelopes carry multiple, with the same reference shape so
// serialization does not reshape between modes.
type Constituent struct {
	// ItemID is the stable internal identifier. Serialized as
	// a JSON number for compactness; readers wanting the source-side
	// permalink use SourceRef.
	ItemID int64 `json:"item_id"`

	// SourceRef is the source system's stable reference (permalink,
	// URI, ...). Empty when the item did not carry one.
	SourceRef string `json:"source_ref,omitempty"`

	// ConversationName and ConversationKind are this item's stored ingest
	// snapshot, omitted when unknown, including within a mixed chunk.
	ConversationName string `json:"conversation_name,omitempty"`
	ConversationKind string `json:"conversation_kind,omitempty"`
}

// TimestampRange brackets the earliest and latest constituent
// timestamps of a multi-item chunk envelope. Singletons
// deliberately do NOT populate this field: their single Timestamp is
// authoritative and a degenerate range (start==end) would blur the
// wire-visible distinction between "one item, one moment" and "one
// chunk spanning a window". Topic summaries and cross-surface renderers
// use this distinction to know
// whether the envelope describes a moment or an interval.
type TimestampRange struct {
	// Start is the earliest constituent timestamp (TSStart on the
	// canonical chunks row). Always <= End.
	Start time.Time `json:"start"`
	// End is the latest constituent timestamp (TSEnd). Also used by the
	// recency-decay stage as the chunk's "newest constituent" —
	// same instant, one source of truth.
	End time.Time `json:"end"`
}

// Envelope is the single serialization source for query results.
// Every query mode returns []Envelope; extend it by populating additional
// fields, not by shipping a parallel struct.
//
// # Field semantics
//
//   - Source, Scope — copied from the underlying item (singleton) or
//     from the chunk's shared source/scope (multi-item chunk envelope).
//   - Text — the item body or derived chunk aggregate, excerpted to at
//     most 2,000 Unicode code points. TextTruncated and TextFullLength
//     are present only when text omits part of the original body.
//   - Constituents — ordered item references contributing to this
//     envelope. Singletons carry exactly one (the item itself).
//     Chunk envelopes carry two or more in constituent order.
//   - Timestamp — the envelope's authoritative single-instant timestamp.
//     Singletons carry the item's own timestamp. Chunk envelopes carry
//     the LATEST constituent timestamp (== TimestampRange.End) so that
//     downstream stages with a single-instant contract — the
//     recency-decay stage's newest-constituent lookup, keyset browse
//     ordering — read one field with one meaning. The "single moment
//     vs. a window" distinction is encoded on the wire by the presence
//     or absence of the TimestampRange field, NOT by a degenerate
//     start==end range and NOT by making Timestamp optional.
//   - TimestampRange — earliest/latest constituent timestamps of a
//     multi-item chunk envelope. Singletons leave this nil so the
//     JSON field is elided entirely (omitempty on a nil pointer). The
//     wire contract is thus explicit: singleton  = timestamp only;
//     chunk = timestamp + timestamp_range.
//   - Score, Mode — the retrieval-mode discriminator plus its relevance
//     score. Browse degenerates to (score=0, mode="browse").
//   - MatchedConstituents — the subset of Constituents whose text
//     actually matched the query payload. Singleton degenerate: the same
//     single-element list. Chunk envelopes carry the true subset:
//     only constituents that passed all active filters.
//   - Posters — who posted: one HitPoster per distinct author
//     of the envelope's constituents (matched and context alike) that is
//     a known poster, in order of first appearance among the
//     constituents. Computed from the constituent items, so chunk
//     envelopes (which carry no Author) have it too. Nil when no
//     constituent author is a known poster, so the JSON key is absent
//     (omitempty) and such an envelope is byte-identical to one built
//     before the field existed. Author is unchanged by it.
//   - TopicSummary — the summary of a multi-item chunk, populated by the
//     summary worker. Until then it serializes as absent (`omitempty` on
//     the empty string). Singletons never populate this field.
//
// All slice fields serialize as [] (never null) so the JSON contract
// stays stable — see the singleton synthesis and chunk-envelope
// construction sites in internal/core.
type Envelope struct {
	Source string `json:"source"`
	Scope  string `json:"scope,omitempty"`
	// Conversation fields describe the item's ingest snapshot for a singleton.
	// A chunk carries them only when all constituents agree on the entire pair;
	// an unknown name disagrees with a known one. Constituents retain their own.
	ConversationName    string          `json:"conversation_name,omitempty"`
	ConversationKind    string          `json:"conversation_kind,omitempty"`
	Author              string          `json:"author,omitempty"`
	Posters             []HitPoster     `json:"posters,omitempty"`
	Text                string          `json:"text"`
	TextTruncated       bool            `json:"text_truncated,omitempty"`
	TextFullLength      int             `json:"text_full_length,omitempty"`
	Constituents        []Constituent   `json:"constituents"`
	Timestamp           time.Time       `json:"timestamp"`
	TimestampRange      *TimestampRange `json:"timestamp_range,omitempty"`
	TopicSummary        string          `json:"topic_summary,omitempty"`
	Score               float64         `json:"score"`
	Mode                RetrievalMode   `json:"mode"`
	MatchedConstituents []Constituent   `json:"matched_constituents"`
}

// HitPoster is one entry of Envelope.Posters: a known poster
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
