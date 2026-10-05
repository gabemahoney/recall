package testkit

// Chunker-heuristic and chunker-worker test fixtures (SR-10.1 constant
// surface). Everything the E7 test subtasks type as an author/scope/
// source/text/thread-marker value routes through a constant here so
// the lint rule stays honest and so a future edit lands in one place.
//
// This file is APPEND-ONLY relative to constants.go — the chunker
// fixtures do not repurpose any existing constant. Placing them in
// their own file keeps a teammate's concurrent edit of constants.go
// merge-clean (t3.o7w.23.x2 coordination rule).

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/worker"
)

// -----------------------------------------------------------------------
// Chunker fixture constants.
//
// Values are deliberately verbose ("chunker-fixture-*") so the lint's
// deny-set (corpus authors / IDs / channels / text-fragments) never
// intersects a chunker-fixture literal — the fixtures are byte-disjoint
// from every corpus row so a heuristic-boundary test can never
// accidentally match a real-corpus author or thread marker.
// -----------------------------------------------------------------------

// ChunkFixtureSource and ChunkFixtureSourceAlt are the two source names
// heuristic and worker tests use to prove per-source isolation.
// ChunkFixtureSource is the default; ChunkFixtureSourceAlt is the
// second source used to construct an adjacent-in-time pair that must
// never share a chunk row (SR-3.1 per-source isolation).
const (
	ChunkFixtureSource    = "chunker-fixture-source"
	ChunkFixtureSourceAlt = "chunker-fixture-source-alt"
)

// ChunkFixtureScope and ChunkFixtureScopeAlt are the two scope names
// used for the per-scope isolation proof. Same rationale as the source
// pair — an adjacent-in-time pair whose only difference is scope must
// never share a chunk row.
const (
	ChunkFixtureScope    = "chunker-fixture-scope"
	ChunkFixtureScopeAlt = "chunker-fixture-scope-alt"
)

// Chunker fixture author names. Three authors so tests can distinguish
// "same author" from "author change" AND from "third-party arrival"
// (the return-of-original-author case).
const (
	ChunkAuthorAlpha = "chunker-fixture-author-alpha"
	ChunkAuthorBeta  = "chunker-fixture-author-beta"
	ChunkAuthorGamma = "chunker-fixture-author-gamma"
)

// ChunkThreadA / ChunkThreadB are two distinct Slack thread_ts marker
// values used by the Slack-marker heuristic branch. Values are shaped
// like real Slack timestamps (dot-separated Unix seconds) so a lax
// consumer of MetadataJSON does not choke; the chunker itself treats
// them as opaque strings.
const (
	ChunkThreadA = "1700000001.000100"
	ChunkThreadB = "1700000002.000200"
)

// ChunkConnectorRootA / ChunkConnectorRootB are two distinct
// source-neutral thread keys (coretype.MetaThreadKey) for connector
// items. A thread key is the native message ID of the thread's root,
// so each value also names that root message: a spec for root A
// itself carries ChunkConnectorRootA as its own key. Deliberately not
// thread_ts-shaped, so a test can never pass because a key happened
// to equal a ChunkThread* marker.
const (
	ChunkConnectorRootA = "chunker-fixture-root-alpha"
	ChunkConnectorRootB = "chunker-fixture-root-beta"
)

// ChunkConnectorKind is the conversation kind
// (coretype.MetaConversationKind) BuildChunkSequence stamps on every
// connector item. Its presence, not its value, is what marks an item
// as a connector item to the chunker.
const ChunkConnectorKind = string(ingest.ConversationPublicChannel)

// Chunker-fixture message body texts. Named A-H so a boundary sequence
// with up to eight messages can address every message uniquely without
// re-typing prose. Each body is byte-disjoint from every corpus row's
// text prefix — the lint's text-fragment deny-set derives from the
// LOADED corpus, so keeping these strings distinct from corpus rows
// keeps the lint quiet.
const (
	ChunkTextA = "chunker fixture body alpha for boundary sequences"
	ChunkTextB = "chunker fixture body beta for boundary sequences"
	ChunkTextC = "chunker fixture body gamma for boundary sequences"
	ChunkTextD = "chunker fixture body delta for boundary sequences"
	ChunkTextE = "chunker fixture body epsilon for boundary sequences"
	ChunkTextF = "chunker fixture body zeta for boundary sequences"
	ChunkTextG = "chunker fixture body eta for boundary sequences"
	ChunkTextH = "chunker fixture body theta for boundary sequences"
)

// ChunkUniqueTermA is a distinctive token used by the worker-behavioral
// FTS attribution test. It appears in exactly ONE chunker-fixture
// message body so an FTS MATCH on the token resolves unambiguously to
// the enclosing chunk row after the chunker runs.
const ChunkUniqueTermA = "chunkeruniquephraseQZ47XT"

// ChunkTextWithUniqueTermA is a chunker fixture body that carries
// ChunkUniqueTermA verbatim. Kept separate from ChunkText* so the
// unique-term test is grep-visible and doesn't force every other test
// to reason about the marker token.
const ChunkTextWithUniqueTermA = "chunker fixture body with " + ChunkUniqueTermA + " for FTS attribution"

// ChunkBaseTime is the fixed instant every synthetic chunker sequence
// grows from. UTC, deterministic, well outside the corpus range so a
// wall-clock drift never bleeds into a chunker fixture time. Every
// ChunkMsgSpec.OffsetFromBase is added to this instant to produce the
// item timestamp.
var ChunkBaseTime = time.Date(2029, 6, 1, 12, 0, 0, 0, time.UTC)

// -----------------------------------------------------------------------
// Message-sequence builder.
//
// A ChunkMsgSpec is the declarative shape a heuristic or worker test
// uses to describe one item in a synthetic sequence. BuildChunkSequence
// turns a slice of specs into fully-populated coretype.Items ready to
// hand to partitionSpans (heuristic tests) or Store.InsertItem (worker
// tests). No two callers hand-build items — the lint's no-literals
// rule + the "one place path knowledge lives" convention both benefit.
// -----------------------------------------------------------------------

// ChunkMsgSpec describes one message in a heuristic-sequence fixture.
// Zero-value fields resolve to sensible defaults:
//
//   - Source == ""      → ChunkFixtureSource
//   - Scope == ""       → ChunkFixtureScope
//   - Author == ""      → ChunkAuthorAlpha
//   - Text == ""        → ChunkTextA
//   - ID == 0           → position+1 within the input slice
//   - ExternalID == ""  → "chunker-fixture-msg-<ID>"
//
// A legacy spec (Connector false, ThreadKey "") is built exactly as
// before connector items existed: ThreadTS == "" leaves MetadataJSON
// empty (no Slack thread marker); a non-empty value produces
// `{"thread_ts":"<value>"}` verbatim.
//
// A connector spec (Connector true, or ThreadKey non-empty) produces a
// connector item: MetadataJSON carries coretype.MetaConversationKind
// (ChunkConnectorKind), plus coretype.MetaThreadKey when ThreadKey is
// set, plus thread_ts when ThreadTS is set (so a test can prove the
// chunker ignores a connector item's thread_ts).
type ChunkMsgSpec struct {
	// ID pins the item's in-memory ID. Zero uses the 1-based position.
	// Callers rarely set this — the position default keeps the
	// sequence's chronological order aligned with numeric ID order,
	// mirroring the "timestamp ASC, id ASC" order the chunker walks.
	ID int64

	// Author is the ChunkAuthor* constant this message is credited to.
	Author string

	// Text is the message body. Assign one of the ChunkText* constants
	// (or ChunkTextWithUniqueTermA for the FTS attribution proof).
	Text string

	// OffsetFromBase is the delta from ChunkBaseTime for this message's
	// timestamp. Ordering the specs by this offset produces the natural
	// chronological batch order the chunker consumes.
	OffsetFromBase time.Duration

	// ThreadTS, if non-empty, stamps a Slack thread_ts marker on the
	// item's MetadataJSON. On a legacy spec, empty leaves the item
	// metadata blank so the chunker reads "no thread".
	ThreadTS string

	// Connector makes the item a connector item (see the type doc).
	// Set it alone for a connector item with no thread key ("no
	// thread"); ThreadKey implies it.
	Connector bool

	// ThreadKey, if non-empty, makes the item a connector item and
	// stamps it as the source-neutral thread key. Assign one of the
	// ChunkConnectorRoot* constants.
	ThreadKey string

	// Source and Scope override the fixture defaults. Setting either
	// (or both) is how the per-source and per-scope isolation tests
	// construct an adjacent-in-time pair that must never share a chunk.
	Source string
	Scope  string

	// ExternalID overrides the default position-derived ID. Callers
	// only set this when a worker test needs a stable external-ID
	// handle (e.g. to seed a pending_chunk row keyed on it).
	ExternalID string
}

// BuildChunkSequence turns a slice of specs into ready-to-use items.
// The output preserves the input order — callers that need
// chronological order sort by OffsetFromBase up front. Item timestamps
// are ChunkBaseTime + OffsetFromBase; item IDs default to 1-based
// position, ExternalID defaults to "chunker-fixture-msg-<ID>".
func BuildChunkSequence(specs []ChunkMsgSpec) []coretype.Item {
	out := make([]coretype.Item, 0, len(specs))
	for i, s := range specs {
		id := s.ID
		if id == 0 {
			id = int64(i + 1)
		}
		src := s.Source
		if src == "" {
			src = ChunkFixtureSource
		}
		scope := s.Scope
		if scope == "" {
			scope = ChunkFixtureScope
		}
		author := s.Author
		if author == "" {
			author = ChunkAuthorAlpha
		}
		text := s.Text
		if text == "" {
			text = ChunkTextA
		}
		ext := s.ExternalID
		if ext == "" {
			ext = fmt.Sprintf("chunker-fixture-msg-%d", id)
		}
		var meta string
		if s.Connector || s.ThreadKey != "" {
			meta = chunkConnectorMetadata(s)
		} else if s.ThreadTS != "" {
			b, _ := json.Marshal(map[string]string{"thread_ts": s.ThreadTS})
			meta = string(b)
		}
		out = append(out, coretype.Item{
			ID:           id,
			Source:       src,
			ExternalID:   ext,
			Scope:        scope,
			Timestamp:    ChunkBaseTime.Add(s.OffsetFromBase),
			Author:       author,
			Text:         text,
			MetadataJSON: meta,
		})
	}
	return out
}

// chunkConnectorMetadata renders a connector spec's MetadataJSON: the
// conversation kind always, the thread key and thread_ts when set.
func chunkConnectorMetadata(s ChunkMsgSpec) string {
	m := map[string]string{coretype.MetaConversationKind: ChunkConnectorKind}
	if s.ThreadKey != "" {
		m[coretype.MetaThreadKey] = s.ThreadKey
	}
	if s.ThreadTS != "" {
		m["thread_ts"] = s.ThreadTS
	}
	b, _ := json.Marshal(m)
	return string(b)
}

// -----------------------------------------------------------------------
// Recording tier-2 boundary Resolver (E8).
//
// The chunker-side tests assert that unresolved decisions REACH the
// tier-2 seam (t3.o7w.23.x2.9m acceptance: "unresolved spans carry the
// tier-2-deferred marker and are asserted PRESENT on the seam's
// inputs — not merely absent from chunk output"). Under E8 the seam
// is a decision-returning Resolver, not a fire-and-forget handler; the
// recorder captures inputs and returns a caller-supplied verdict slice
// so the same recorder can drive both the "was the seam invoked?"
// assertion and the "does merging land the expected chunk shape?"
// assertion in one type. The Reply field's semantics:
//
//   - nil (zero value) → return all-split verdicts, exactly matching
//     the E7 drop-the-boundary semantics so pre-existing tests that
//     merely assert seam invocation see the same chunk output they
//     saw before wiring E8.
//   - non-nil          → return Reply verbatim, so a test can pin the
//     verdict per boundary and assert on the resulting merges.
//
// A Resolve invocation with more boundaries than Reply entries is a
// programmer error the recorder returns as an explicit error so a
// misaligned test fails loudly rather than silently truncating.
// -----------------------------------------------------------------------

// RecordingResolver captures every UnresolvedBoundary the chunker
// forwards, in call order, and returns a caller-configured verdict
// slice. Safe for concurrent use — the chunker's pool may fire
// multiple resolver calls in parallel across distinct rows. Zero
// value is ready to use.
type RecordingResolver struct {
	mu         sync.Mutex
	boundaries []worker.UnresolvedBoundary

	// Reply, if set, is returned verbatim on every Resolve call. It
	// must be at least as long as the boundary slice passed in.
	// Nil means "return all-split" (E7-equivalent no-merge behaviour).
	Reply []worker.BoundaryVerdict
}

// Resolve records every input boundary and returns the configured
// verdicts. See RecordingResolver's doc for Reply semantics.
func (r *RecordingResolver) Resolve(_ context.Context, bs []worker.UnresolvedBoundary) ([]worker.BoundaryVerdict, error) {
	r.mu.Lock()
	r.boundaries = append(r.boundaries, bs...)
	reply := r.Reply
	r.mu.Unlock()

	if reply == nil {
		out := make([]worker.BoundaryVerdict, len(bs))
		for i := range out {
			out[i] = worker.BoundaryVerdict{Split: true}
		}
		return out, nil
	}
	if len(reply) < len(bs) {
		return nil, fmt.Errorf("testkit.RecordingResolver: Reply has %d entries, need >= %d",
			len(reply), len(bs))
	}
	out := make([]worker.BoundaryVerdict, len(bs))
	copy(out, reply[:len(bs)])
	return out, nil
}

// Boundaries returns a copy of the captured boundary list in call order.
func (r *RecordingResolver) Boundaries() []worker.UnresolvedBoundary {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]worker.UnresolvedBoundary, len(r.boundaries))
	copy(out, r.boundaries)
	return out
}

// Reset clears the recorded boundaries so a single recorder can be
// reused across sub-cases in a table-driven test without allocating a
// fresh instance per row.
func (r *RecordingResolver) Reset() {
	r.mu.Lock()
	r.boundaries = r.boundaries[:0]
	r.mu.Unlock()
}

// Compile-time proof RecordingResolver satisfies the seam.
var _ worker.Resolver = (*RecordingResolver)(nil)
