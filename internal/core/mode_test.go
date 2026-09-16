package core_test

// Tests: E3 revision of the E2 mode pins (t3.o7w.cc.6t.gw). E2
// deliberately pinned an interim semantic sentinel with a comment
// flagging E3 revision — this file IS that revision. The four
// contracts locked here now read:
//
//   1. Browse degeneracy: no-text queries (Text=="" or whitespace-only)
//      still return byte-identical envelopes to the E1 browse path
//      REGARDLESS of Mode. Any mode value (including semantic/hybrid)
//      is ignored when there is no payload, per SR-5.1's degenerate
//      framing.
//   2. Default-mode resolution: text with Mode=Unspecified now resolves
//      to semantic AND executes — full result equality with an explicit
//      Mode=Semantic call (the E2 sentinel branch is deleted).
//   3. No silent fallback: text + explicit HYBRID still returns the
//      typed ModeNotImplementedError sentinel naming hybrid. This pin
//      is flagged for E4 revision; DO NOT weaken it here.
//   4. Whitespace + semantic default → browse semantics with ZERO
//      fake-embedder invocations (a regression here silently burns an
//      embed call).
//   5. Unknown-mode rejection and case-handling pins are unchanged.
//   6. SR-9 lexical isolation: the lexical query path touches only
//      SQLite (extends the E1 browse pending_work snapshot approach).
//
// Corpus knowledge stays behind testkit constants and Handle lookups —
// SR-10.1 meta-lint (testkit/lint_test.go) fails the build if a raw
// corpus literal creeps in. Helpers use the M suffix to avoid clashing
// with the Ka (browse) and B (filters) helpers in the same package_test.

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// runQueryM is the "run a QueryRequest through core.Query" one-liner
// the tests below share. Forwards WithEmbedder / other QueryOptions so
// semantic-touching cases can inject the deterministic fake without a
// second call shape.
func runQueryM(t *testing.T, h *testkit.Handle, req core.QueryRequest, opts ...core.QueryOption) ([]coretype.Envelope, error) {
	t.Helper()
	return core.Query(context.Background(), h.Store, req, opts...)
}

// pendingRowM mirrors one pending_work row for before/after diffing.
// Fields match browse_test.go's pendingRowKa exactly so an SR-9
// regression reads identically across the two files.
type pendingRowM struct {
	ID         int64
	Kind       string
	Payload    string
	EnqueuedAt int64
	Status     string
}

func snapshotPendingM(t *testing.T, db *sql.DB) []pendingRowM {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT id, kind, payload_json, enqueued_at, status FROM pending_work ORDER BY id`)
	if err != nil {
		t.Fatalf("snapshot pending_work: %v", err)
	}
	defer rows.Close()
	var out []pendingRowM
	for rows.Next() {
		var r pendingRowM
		if err := rows.Scan(&r.ID, &r.Kind, &r.Payload, &r.EnqueuedAt, &r.Status); err != nil {
			t.Fatalf("scan pending row: %v", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("pending rows err: %v", err)
	}
	return out
}

// loadFakeM loads the corpus with the fake embedder wired and the
// embed queue fully drained so the semantic KNN sees a populated
// embeddings table. Every semantic-touching test in this file shares
// this setup so a change to the harness posture (e.g. a shift from
// full-drain to partial-drain) is a one-line edit.
func loadFakeM(t *testing.T) *testkit.Handle {
	t.Helper()
	table, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("build concept table: %v", err)
	}
	return testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{
			Kind:         testkit.EmbedderFake,
			ConceptTable: table,
		},
		Drain: &testkit.DrainOptions{Mode: testkit.DrainFull},
	})
}

// countingEmbedderM wraps a core.Embedder and counts calls. Threading
// it through the query path proves the "zero fake-embedder invocations
// on whitespace text" contract without depending on private state.
//
// Wiring seam: the counter is written onto the Handle via
// Handle.Embedder (see loadFakeM). Post-Task-2, the query path picks
// up the Handle's embedder via the same store-level attachment the
// production CLI uses; a regression that dispatches to the embedder
// on whitespace text increments the counter and fails the test.
type countingEmbedderM struct {
	inner core.Embedder
	// Calls is the total Embed + EmbedOne count. Probe is deliberately
	// excluded: it is a bootstrap call, not a query-path call, and
	// the zero-invocation contract is a query-path contract.
	Calls atomic.Int64
}

func (c *countingEmbedderM) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	c.Calls.Add(1)
	return c.inner.Embed(ctx, texts)
}

func (c *countingEmbedderM) EmbedOne(ctx context.Context, text string) ([]float32, error) {
	c.Calls.Add(1)
	return c.inner.EmbedOne(ctx, text)
}

func (c *countingEmbedderM) Probe(ctx context.Context) (core.ProbeResult, error) {
	// Probe is intentionally NOT counted (see doc-comment above).
	return c.inner.Probe(ctx)
}

// TestMode_NoTextAllModesEquivBrowse pins SR-5.1: a request with no text
// payload (empty OR whitespace-only) takes the E1 browse path regardless
// of Mode. Re-verified under the E3 default: mode=semantic and
// mode=unspecified with no text are now first-class cases in the table
// (E2 covered them via the sentinel, E3 covers them via real execution
// short-circuited by the empty-text check).
func TestMode_NoTextAllModesEquivBrowse(t *testing.T) {
	h := loadFakeM(t)
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}

	baseline, err := runQueryM(t, h, core.QueryRequest{Filter: f})
	if err != nil {
		t.Fatalf("baseline browse: %v", err)
	}
	if len(baseline) == 0 {
		t.Fatalf("baseline empty; corpus should populate browse result")
	}
	for i, e := range baseline {
		if e.Mode != coretype.RetrievalModeBrowse {
			t.Fatalf("baseline[%d].Mode = %q, want %q",
				i, e.Mode, coretype.RetrievalModeBrowse)
		}
	}
	// Semantic/hybrid cases carry the fake embedder so a bug that
	// misses the no-text short-circuit surfaces as an equality failure
	// (real result) rather than a swallowed embedder-not-configured
	// error masquerading as browse.
	embOpt := core.WithEmbedder(h.Embedder)

	cases := []struct {
		name string
		text string
		mode coretype.RetrievalMode
	}{
		{"unspecified/empty text", "", coretype.RetrievalModeUnspecified},
		{"unspecified/whitespace only", "   \t\n ", coretype.RetrievalModeUnspecified},
		{"browse/empty text", "", coretype.RetrievalModeBrowse},
		{"browse/whitespace only", " ", coretype.RetrievalModeBrowse},
		{"lexical/empty text", "", coretype.RetrievalModeLexical},
		{"lexical/whitespace only", "\t\n", coretype.RetrievalModeLexical},
		// E3: semantic + no text still degenerates to browse (byte-
		// identical to E1) — proves the no-text check fires BEFORE
		// the semantic dispatch.
		{"semantic/empty text degenerates to browse", "", coretype.RetrievalModeSemantic},
		{"semantic/whitespace only degenerates to browse", "  \n ", coretype.RetrievalModeSemantic},
		// Hybrid degenerates too — pinning prevents an E4 refactor from
		// short-circuiting to its sentinel BEFORE the no-text check.
		{"hybrid/empty text degenerates to browse", "", coretype.RetrievalModeHybrid},
		{"hybrid/whitespace degenerates to browse", "  ", coretype.RetrievalModeHybrid},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			got, err := runQueryM(t, h, core.QueryRequest{
				Filter: f,
				Text:   tc.text,
				Mode:   tc.mode,
			}, embOpt)
			if err != nil {
				t.Fatalf("query: %v", err)
			}
			if !reflect.DeepEqual(got, baseline) {
				t.Fatalf("mode=%q text=%q must degenerate to browse (byte-identical envelopes)\n  got=%+v\n  want=%+v",
					tc.mode, tc.text, got, baseline)
			}
		})
	}
}

// TestMode_WhitespaceTextZeroEmbedCalls pins the SR-5.1 hot-path
// invariant that the E3 default flip introduces: whitespace-only text
// under the new default (unspecified → semantic) MUST take the browse
// short-circuit and never invoke the embedder. A regression here
// silently burns an embed call per whitespace query — expensive at
// scale, and observably different only via the invocation count.
//
// The countingEmbedderM wraps testkit's fake and is attached to the
// Handle via the Task-2 embedder seam. Whitespace queries in every
// mode must leave Calls == 0.
func TestMode_WhitespaceTextZeroEmbedCalls(t *testing.T) {
	h := loadFakeM(t)
	counter := &countingEmbedderM{inner: h.Embedder}
	embOpt := core.WithEmbedder(counter)

	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}

	// Every mode value combined with whitespace/empty text must
	// short-circuit before the embedder is consulted.
	cases := []struct {
		name string
		text string
		mode coretype.RetrievalMode
	}{
		{"unspecified+empty", "", coretype.RetrievalModeUnspecified},
		{"unspecified+ws", "  \t\n ", coretype.RetrievalModeUnspecified},
		{"semantic+empty", "", coretype.RetrievalModeSemantic},
		{"semantic+ws", " \t ", coretype.RetrievalModeSemantic},
		{"browse+ws", "  ", coretype.RetrievalModeBrowse},
		{"lexical+ws", "  \n", coretype.RetrievalModeLexical},
		{"hybrid+empty", "", coretype.RetrievalModeHybrid},
	}
	for _, tc := range cases {
		if _, err := runQueryM(t, h, core.QueryRequest{
			Filter: f,
			Text:   tc.text,
			Mode:   tc.mode,
		}, embOpt); err != nil {
			t.Fatalf("%s: query err: %v", tc.name, err)
		}
	}
	if got := counter.Calls.Load(); got != 0 {
		t.Fatalf("whitespace/empty text must never invoke embedder; got %d call(s) (a regression silently burns an embed per whitespace query)", got)
	}
}

// TestMode_TextUnspecifiedEqualsExplicitSemantic pins the SR-5.1 E3
// default: a text query with no --mode resolves to semantic AND
// executes to a full result envelope equal to what an explicit
// --mode=semantic returns for the same text. This REPLACES the E2
// interim sentinel assertion (semantic is now shipped).
//
// Full result equality (reflect.DeepEqual on the envelope slice)
// catches any drift on ordering, discriminator, scores, or the
// matched-constituent shape between the "default-resolved" and
// "explicit" dispatch paths. If they diverge, semantic-as-default
// silently means something different than semantic-as-explicit.
func TestMode_TextUnspecifiedEqualsExplicitSemantic(t *testing.T) {
	h := loadFakeM(t)
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}

	// A canonical conceptual paraphrase from the testkit corpus. Using
	// a real paraphrase target guarantees a non-empty semantic result
	// so the equality check has content to compare, not two empty
	// slices.
	text := testkit.ConceptQueryCostSurprise

	embOpt := core.WithEmbedder(h.Embedder)
	explicit, err := runQueryM(t, h, core.QueryRequest{
		Filter: f,
		Text:   text,
		Mode:   coretype.RetrievalModeSemantic,
	}, embOpt)
	if err != nil {
		t.Fatalf("explicit semantic: %v", err)
	}
	if len(explicit) == 0 {
		t.Fatalf("test setup: explicit semantic must return >=1 envelope for a paraphrase query")
	}
	for i, e := range explicit {
		if e.Mode != coretype.RetrievalModeSemantic {
			t.Fatalf("explicit[%d].Mode = %q, want %q",
				i, e.Mode, coretype.RetrievalModeSemantic)
		}
	}

	defaulted, err := runQueryM(t, h, core.QueryRequest{
		Filter: f,
		Text:   text,
		// Mode intentionally unset (Unspecified) — must resolve to
		// semantic per SR-5.1 and return a byte-identical result.
	}, embOpt)
	if err != nil {
		t.Fatalf("defaulted (unspecified): %v", err)
	}
	if !reflect.DeepEqual(explicit, defaulted) {
		t.Fatalf("SR-5.1 default flip: unspecified+text must equal explicit semantic\n  explicit=%+v\n  defaulted=%+v",
			explicit, defaulted)
	}
}

// TestMode_HybridSentinelStillPinnedForE4 pins the "hybrid keeps its
// typed not-implemented sentinel until E4 ships" contract. The E3
// change removed the semantic sentinel; the hybrid sentinel MUST NOT
// be collaterally removed. E4 revises THIS test — leave the flag
// comment in place so the next revisor sees it.
//
// NOTE for the E4 test-writer: when hybrid ships, this test flips to
// asserting a real envelope. Do not weaken it before then.
func TestMode_HybridSentinelStillPinnedForE4(t *testing.T) {
	h := loadFakeM(t)
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := runQueryM(t, h, core.QueryRequest{
		Filter: f,
		Text:   "any text payload",
		Mode:   coretype.RetrievalModeHybrid,
	})
	if envs != nil {
		t.Fatalf("envelopes must be nil on sentinel error; got len=%d (silent fallback?)", len(envs))
	}
	if !errors.Is(err, core.ErrModeNotImplemented) {
		t.Fatalf("hybrid: want ErrModeNotImplemented, got %v", err)
	}
	var mnie *core.ModeNotImplementedError
	if !errors.As(err, &mnie) {
		t.Fatalf("hybrid: errors.As *ModeNotImplementedError = false; got %v", err)
	}
	if mnie.Mode != coretype.RetrievalModeHybrid {
		t.Fatalf("sentinel Mode = %q, want %q (must name the caller-requested mode)",
			mnie.Mode, coretype.RetrievalModeHybrid)
	}
}

// TestMode_UnknownModeRejected pins that mode strings outside the
// RetrievalMode enum are rejected with the typed ErrUnknownMode sentinel.
// Case handling is explicit: RetrievalMode string comparison is
// case-sensitive, so "LEXICAL" / "Lexical" / "BROWSE" are unknown —
// bindings that accept user input are on the hook for canonicalizing
// case before handing the value to core. Unchanged from E2.
func TestMode_UnknownModeRejected(t *testing.T) {
	h := loadFakeM(t)
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	cases := []struct {
		name string
		mode coretype.RetrievalMode
		text string
	}{
		{"garbage without text", "not-a-mode", ""},
		{"garbage with text", "not-a-mode", "text"},
		{"uppercase LEXICAL rejected (case-sensitive)", "LEXICAL", "text"},
		{"titlecase Lexical rejected (case-sensitive)", "Lexical", "text"},
		{"uppercase BROWSE rejected (case-sensitive)", "BROWSE", ""},
		{"uppercase SEMANTIC rejected (case-sensitive)", "SEMANTIC", "text"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			envs, err := runQueryM(t, h, core.QueryRequest{
				Filter: f,
				Text:   tc.text,
				Mode:   tc.mode,
			})
			if envs != nil {
				t.Fatalf("envelopes must be nil on unknown-mode error; got len=%d", len(envs))
			}
			if !errors.Is(err, core.ErrUnknownMode) {
				t.Fatalf("mode=%q: want ErrUnknownMode, got %v", tc.mode, err)
			}
			var ume *core.UnknownModeError
			if !errors.As(err, &ume) {
				t.Fatalf("mode=%q: errors.As *UnknownModeError = false; got %v", tc.mode, err)
			}
			if ume.Mode != tc.mode {
				t.Fatalf("typed error must carry the offending value: got %q, want %q",
					ume.Mode, tc.mode)
			}
		})
	}
}

// TestMode_LexicalNeverTouchesPendingWork extends the E1 SR-9 isolation
// contract to the E2 lexical path. A text+lexical query must leave the
// pending_work queue byte-for-byte identical — no embedding backend
// call, no queue read (those are semantic's job in E3, and even
// semantic reads embeddings, not pending_work). The snapshot approach
// mirrors browse_test.go's TestBrowse_QueryNeverTouchesPendingWork so
// a regression across either mode reads the same way.
func TestMode_LexicalNeverTouchesPendingWork(t *testing.T) {
	h := testkit.Load(t)
	before := snapshotPendingM(t, h.Store.DB())
	if len(before) == 0 {
		t.Fatalf("test setup: expected Load to enqueue pending work, got 0 rows")
	}

	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	fPair, err := core.NewFilter(core.FilterSpec{
		Pairs: []core.KV{{Key: "nonexistent-key-m", Value: "x"}},
	})
	if err != nil {
		t.Fatalf("NewFilter(pairs): %v", err)
	}

	for _, req := range []core.QueryRequest{
		{Filter: f, Text: "the", Mode: coretype.RetrievalModeLexical},
		{Filter: fPair, Text: "anything", Mode: coretype.RetrievalModeLexical},
		{Filter: f, Text: "zzzz-no-such-token-zzzz", Mode: coretype.RetrievalModeLexical},
	} {
		if _, err := runQueryM(t, h, req); err != nil {
			t.Fatalf("lexical query: %v", err)
		}
	}

	after := snapshotPendingM(t, h.Store.DB())
	if len(before) != len(after) {
		t.Fatalf("pending_work row count changed: before=%d after=%d", len(before), len(after))
	}
	for i := range before {
		if before[i] != after[i] {
			t.Errorf("pending_work row %d mutated:\n  before=%+v\n  after= %+v",
				i, before[i], after[i])
		}
	}
}
