// Package coretype defines the canonical data shapes that cross the
// binding / core / store boundary (SR-7.1): cmd/recall renders them,
// internal/core operates on them, and internal/store reads/writes them.
//
// This package holds ONLY value types and enum constants — no
// behaviour, no imports beyond stdlib. Living below both core and
// store lets core import store (for dispatch) without an import
// cycle, which is required by SR-2.1's core-owned-effects rule.
package coretype

import "time"

// Source identifies where an item originated. It is a plain string
// (Slack, Discord, GitHub, ...) — the schema does not enumerate valid
// sources because ingest connectors land Epic-by-Epic.
type Source = string

// Item is the canonical, human-authored record recall stores verbatim.
// It maps 1:1 to a row in the `items` table (SR-1.2). The `Annotations`
// slice is populated only by read paths that ask for it — inserts must
// use the store's annotate API, which lives on a separate write path.
type Item struct {
	// ID is the stable internal identifier assigned at insert. It never
	// changes across edits and is never reused after delete (SR-1.2).
	ID int64

	// Source and ExternalID together form the natural key from the
	// upstream system. Unique per source in the items table.
	Source     Source
	ExternalID string

	// Scope is a source-defined sub-namespace (Slack channel, GitHub
	// repo, etc.). Optional.
	Scope string

	// Timestamp is when the item happened in the source system.
	Timestamp time.Time

	// Author is the item's originator as reported by the source. Optional.
	Author string

	// SourceRef is a stable reference back to the source system —
	// typically a permalink or URI. Optional.
	SourceRef string

	// Text is the verbatim item body. Never mutated on edit — edits
	// arrive as new items pointing at the same ExternalID plus a
	// pending-work propagation record.
	Text string

	// MetadataJSON is opaque source-specific JSON. The store treats it
	// as a blob; callers own its shape.
	MetadataJSON string

	// Annotations is the item's current annotation set. Populated only
	// when the store method was asked to include annotations.
	Annotations []Annotation
}

// AnnotationKind discriminates the two shapes annotations take.
type AnnotationKind string

const (
	// AnnotationTag is a bare tag: key is the tag name, value is unused.
	AnnotationTag AnnotationKind = "tag"
	// AnnotationKV is a key/value pair.
	AnnotationKV AnnotationKind = "kv"
)

// Annotation is one tag or key/value entry attached to an item.
type Annotation struct {
	ID         int64
	ItemID     int64
	Kind       AnnotationKind
	Key        string
	Value      string // empty when Kind == AnnotationTag
	AttachedAt time.Time
}

// Chunk is a derived, ordered grouping of Items produced by the E7
// heuristic chunker. It maps 1:1 to a row in the `chunks` table
// (SR-1.3). A Chunk always references two or more items in the same
// source and same scope — single-item spans are stored as items only,
// not as chunk rows.
type Chunk struct {
	// ID is the stable internal identifier assigned at insert.
	ID int64

	// Source and Scope are the source+scope shared by every constituent
	// item. The store rejects a Chunk whose constituent items disagree
	// on either field.
	Source Source
	Scope  string

	// ConstituentItemIDs is the ordered list of items that make up
	// this chunk. Order matches the chunker's input traversal order
	// (source+scope batch, oldest first).
	ConstituentItemIDs []int64

	// ChunkText is the derived aggregate text — for the tier-1
	// heuristic chunker this is the constituent items' text joined
	// with newlines. Later tiers may reshape it (e.g. summarised),
	// but the store layer treats it as an opaque blob.
	ChunkText string

	// TSStart / TSEnd bracket the constituent timestamp range —
	// earliest and latest item timestamp respectively.
	TSStart time.Time
	TSEnd   time.Time
}

// PendingKind enumerates the background-work kinds that can be enqueued.
// The concrete workers land in later Epics; E1 only stores the entries.
type PendingKind string

const (
	PendingChunk           PendingKind = "chunk"
	PendingEmbed           PendingKind = "embed"
	PendingEditPropagate   PendingKind = "edit-propagate"
	PendingDeletePropagate PendingKind = "delete-propagate"
)
