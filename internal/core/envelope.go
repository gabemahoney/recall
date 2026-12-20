package core

// Envelope synthesis. This file consolidates the "map one item
// to an envelope" call sites that used to live inline in
// browseEnvelope (query.go), lexicalEnvelope (query_lexical.go), and
// semanticEnvelope (query_semantic.go). Each of those was building the
// same singleton shape with a different score value and a different
// mode label, so the shape itself lives here and the callers pick the
// score/mode.
//
// # Singleton contract
//
// A singleton envelope describes one item under one query mode. It is
// the ONLY shape browse ever emits — even for items that belong to a
// multi-item chunk (browse always returns items, never
// chunks, because browse has no query payload to admit a chunk on).
// Text and ranked modes emit singletons for items that do not belong
// to any chunk; items that DO belong to a chunk get folded into a chunk
// envelope by the envelope-construction stage (chunkify.go) after
// dispatch.
//
// A singleton envelope carries:
//
//   - Exactly one Constituent whose ItemID is the item itself.
//   - A single Timestamp equal to the item's timestamp.
//   - No TimestampRange (nil pointer -> omitempty on the wire).
//   - No TopicSummary (empty string -> omitempty on the wire; the field
//     is reserved for multi-item chunk summaries).
//   - matched_constituents == constituents (the one item WAS the match).
//
// # Why the consolidation
//
// Previously, three constructors did the same singleton assembly by
// hand. Each was one code path where a future refactor could drift the
// wire shape between modes (a missing comma, an unset MatchedConstituents,
// a subtle ordering divergence). Routing all three through singleton
// keeps the "one serialization source" honest: the struct lives in
// coretype, and this file is the single Go constructor that ever fills
// it in for the item-shaped case.

import (
	"github.com/gabemahoney/recall/internal/coretype"
)

// singleton assembles an envelope from one item, a score, and a
// mode. It is the one and only singleton-envelope constructor in the
// core package; browse, lexical, and semantic dispatch each call it
// with their mode's score/mode label.
//
// Design pins (see file header for rationale):
//   - Constituents has length 1.
//   - MatchedConstituents == Constituents in shape and content.
//   - TimestampRange stays nil (singleton is a moment, not a window).
//   - TopicSummary stays empty (only multi-item chunks have summaries).
//
// The two constituent slices are separate allocations even though they
// carry the same element today, because a caller mutating one MUST NOT
// silently mutate the other. Cheap for a one-element list; the
// invariant survives any future extension.
func singleton(it coretype.Item, score float64, mode coretype.RetrievalMode) coretype.Envelope {
	c := itemConstituent(it)
	env := coretype.Envelope{
		Source:              it.Source,
		Scope:               it.Scope,
		ConversationName:    c.ConversationName,
		ConversationKind:    c.ConversationKind,
		Author:              it.Author,
		Text:                it.Text,
		Constituents:        []coretype.Constituent{c},
		Timestamp:           it.Timestamp,
		Score:               score,
		Mode:                mode,
		MatchedConstituents: []coretype.Constituent{c},
	}
	setExcerpt(&env, boundedBody(it.Text, queryTextLimit, nil))
	return env
}

// itemConstituent keeps the per-message shape identical in singleton, folded
// chunk and direct chunk results, including each matched constituent list.
func itemConstituent(it coretype.Item) coretype.Constituent {
	name, kind := coretype.ConversationAtIngest(it.MetadataJSON)
	return coretype.Constituent{
		ItemID: it.ID, SourceRef: it.SourceRef,
		ConversationName: name, ConversationKind: kind,
	}
}
