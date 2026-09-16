package core_test

// Tests: E2 mode plumbing (t3.o7w.co.d4.2k). Covers the four contracts
// that lock the E2 dispatch shape so E3 (semantic) and E4 (hybrid) can
// slot in without contract drift:
//
//   1. Browse degeneracy: no-text queries (Text=="" or whitespace-only)
//      return byte-identical envelopes to the E1 browse path REGARDLESS
//      of Mode. Any mode value (including semantic/hybrid, which are
//      otherwise unimplemented) is ignored when there is no payload,
//      per SR-5.1's degenerate framing.
//   2. Default-mode resolution: text with Mode=Unspecified resolves to
//      semantic (SR-5.1) and — until E3 lands — returns the typed
//      ModeNotImplementedError sentinel naming "semantic". This is
//      flagged for E3 revision: when semantic ships, that test flips
//      from sentinel to real envelope.
//   3. No silent fallback: text + explicit semantic/hybrid returns the
//      typed sentinel naming that mode, never a lexical result.
//   4. SR-9 lexical isolation: the lexical query path touches only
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
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// runQueryM is the "run a QueryRequest through core.Query" one-liner
// the tests below share.
func runQueryM(t *testing.T, h *testkit.Handle, req core.QueryRequest) ([]coretype.Envelope, error) {
	t.Helper()
	return core.Query(context.Background(), h.Store, req)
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

// TestMode_NoTextAllModesEquivBrowse pins SR-5.1: a request with no text
// payload (empty OR whitespace-only) takes the E1 browse path regardless
// of Mode. The baseline is one browse run; every other case must be
// byte-identical via reflect.DeepEqual — any drift on score, discriminator,
// or constituent shape would trip the equality check.
func TestMode_NoTextAllModesEquivBrowse(t *testing.T) {
	h := testkit.Load(t)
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
	// Every envelope in the baseline must carry the browse discriminator;
	// otherwise the "no-text-is-browse" equivalence below is meaningless.
	for i, e := range baseline {
		if e.Mode != coretype.RetrievalModeBrowse {
			t.Fatalf("baseline[%d].Mode = %q, want %q",
				i, e.Mode, coretype.RetrievalModeBrowse)
		}
	}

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
		// semantic + hybrid with no text also degenerate to browse —
		// pinning this prevents an E3/E4 refactor from accidentally
		// short-circuiting to the sentinel BEFORE the no-text check.
		{"semantic/empty text degenerates to browse", "", coretype.RetrievalModeSemantic},
		{"hybrid/whitespace degenerates to browse", "  ", coretype.RetrievalModeHybrid},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			got, err := runQueryM(t, h, core.QueryRequest{
				Filter: f,
				Text:   tc.text,
				Mode:   tc.mode,
			})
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

// TestMode_TextUnspecifiedResolvesSemantic pins the SR-5.1 default: a
// text query with no --mode resolves to semantic and — until E3 lands —
// returns the typed ModeNotImplementedError sentinel naming "semantic".
//
// NOTE for the E3 test-writer: when semantic ships, this test flips
// from asserting the sentinel to asserting a real result envelope with
// Mode == RetrievalModeSemantic. Keep the "unspecified+text ⇒ semantic"
// half; only the sentinel assertion below is the revision point.
func TestMode_TextUnspecifiedResolvesSemantic(t *testing.T) {
	h := testkit.Load(t)
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	envs, err := runQueryM(t, h, core.QueryRequest{Filter: f, Text: "any text payload"})
	if envs != nil {
		t.Fatalf("envelopes must be nil on sentinel error; got len=%d", len(envs))
	}
	if err == nil {
		t.Fatalf("expected typed sentinel; got nil (silent fallback would be an SR-5.1 regression)")
	}
	if !errors.Is(err, core.ErrModeNotImplemented) {
		t.Fatalf("errors.Is(err, ErrModeNotImplemented) = false; got %v", err)
	}
	var mnie *core.ModeNotImplementedError
	if !errors.As(err, &mnie) {
		t.Fatalf("errors.As *ModeNotImplementedError = false; got %v", err)
	}
	if mnie.Mode != coretype.RetrievalModeSemantic {
		t.Fatalf("sentinel Mode = %q, want %q (unspecified+text must resolve to semantic)",
			mnie.Mode, coretype.RetrievalModeSemantic)
	}
}

// TestMode_SemanticHybridSentinelNoSilentLexicalFallback pins that
// explicit semantic/hybrid modes with text return the typed
// not-implemented sentinel naming the requested mode. This is the
// "never silently fall back to lexical" guarantee: a lexical envelope
// would type-DeepEqual against the sentinel path and pass this check
// only if the error is nil, which it must not be.
func TestMode_SemanticHybridSentinelNoSilentLexicalFallback(t *testing.T) {
	h := testkit.Load(t)
	f, err := core.NewFilter(core.FilterSpec{})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	for _, m := range []coretype.RetrievalMode{
		coretype.RetrievalModeSemantic,
		coretype.RetrievalModeHybrid,
	} {
		m := m
		t.Run(string(m), func(t *testing.T) {
			envs, err := runQueryM(t, h, core.QueryRequest{
				Filter: f,
				Text:   "any text payload",
				Mode:   m,
			})
			if envs != nil {
				t.Fatalf("envelopes must be nil on sentinel error; got len=%d (silent fallback?)", len(envs))
			}
			if !errors.Is(err, core.ErrModeNotImplemented) {
				t.Fatalf("mode=%q: want ErrModeNotImplemented, got %v", m, err)
			}
			var mnie *core.ModeNotImplementedError
			if !errors.As(err, &mnie) {
				t.Fatalf("mode=%q: errors.As *ModeNotImplementedError = false; got %v", m, err)
			}
			if mnie.Mode != m {
				t.Fatalf("sentinel Mode = %q, want %q (must name the caller-requested mode, not the resolved fallback)",
					mnie.Mode, m)
			}
		})
	}
}

// TestMode_UnknownModeRejected pins that mode strings outside the
// RetrievalMode enum are rejected with the typed ErrUnknownMode sentinel.
// Case handling is explicit: RetrievalMode string comparison is
// case-sensitive, so "LEXICAL" / "Lexical" / "BROWSE" are unknown —
// bindings that accept user input are on the hook for canonicalizing
// case before handing the value to core.
func TestMode_UnknownModeRejected(t *testing.T) {
	h := testkit.Load(t)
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
// call, no queue read (those are semantic's job in E3). The snapshot
// approach mirrors browse_test.go's TestBrowse_QueryNeverTouchesPendingWork
// so a regression across either mode reads the same way.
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

	// Exercise lexical dispatch across representative shapes: a common
	// stopword-ish term (likely to match something), a pair-predicate
	// filter (forces the annotation-attach branch), and a term that
	// matches nothing. All must leave pending_work untouched.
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
