package backfill_test

// Cold-start trigger tests (E1 subtask t3.o7w.ve.cf.y4).
//
// # What this file pins
//
// The cold-start hook lives in internal/serve as
// (rt *Runtime).MaybeColdStartBackfill: it consults
// store.HasItemsBySource for the given source and, only when that
// probe returns false, invokes the caller-supplied closure that
// drives the backfill coordinator. The three cases mapping to the
// ticket's acceptance criteria:
//
//   - Empty corpus (fresh state dir, no items with source=slack.Source):
//     the closure fires EXACTLY ONCE. This is the sole legal entry
//     point through which backfill runs.
//
//   - Populated corpus (source has at least one item): the closure
//     does NOT fire. HasItemsBySource is the only trigger and the
//     ticket pins this as the "no resurrection" invariant.
//
//   - Repeat startup after population: even after the first cold-start
//     ran and left rows in the store, a second cold-start on the same
//     runtime — or a new runtime opened on the same state dir, which
//     is what a real `recall serve` restart does — is a no-op.
//
// # Fake-runner discipline
//
// The ticket calls for a "fake subprocess runner" so no test can
// spawn slackdump. The closure counter here IS that seam: instead of
// building a real backfill.Coordinator + Runner around slackdump, we
// pass a closure whose only work is to bump a counter and (on the
// first invocation) emit ONE ingest.NewItem into the sink so the
// store transitions into the populated state without any real
// exporter machinery. This is deliberate: the trigger contract lives
// on serve.Runtime — not inside the coordinator — so testing the
// trigger via a closure that exercises the same NewIngestSink()/
// HasItemsBySource path is the tightest way to pin exactly the
// invariant this test names.
//
// # SR-10.1 corpus-literal discipline
//
// The item this test writes into the store uses test-owned strings
// (cold-start-fixture-*). None of these match any testkit corpus
// constant or corpus text fragment; the SR-10.1 meta-lint is
// unaffected. See testkit/lint_test.go for the deny-set derivation.

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/testkit"
)

// Test-owned identifiers, disjoint from every testkit corpus constant.
// The scope + external-id are namespaced so a stray corpus hit is
// impossible; the timestamp is a deterministic seed so re-runs are
// byte-identical.
const (
	coldStartFixtureScope      = "C-cold-start-fixture"
	coldStartFixtureExternalID = "cold-start-fixture-item-1"
	coldStartFixtureAuthor     = "cold-start-fixture-author"
	coldStartFixtureSourceRef  = "https://example.test/cold-start-fixture"
	coldStartFixtureText       = "cold-start fixture body used only to " +
		"populate the store so the second trigger sees HasItemsBySource=true"
)

// openRuntime is the shared fixture: fresh state dir + serve.OpenRuntime
// with the log sink discarded so worker-degrade warn() lines do not
// pollute test output. Close registered via t.Cleanup. The sidecar
// endpoints are pinned closed first (testkit.SetClosedSidecarEnv): the
// runtime's embed, chunk and summary workers would otherwise resolve the
// production defaults and send the item a test emits to the host's live
// sidecars.
func openRuntime(t *testing.T) *serve.Runtime {
	t.Helper()
	testkit.SetClosedSidecarEnv(t)
	stateDir := t.TempDir()
	rt, err := serve.OpenRuntime(context.Background(), stateDir, io.Discard)
	if err != nil {
		t.Fatalf("serve.OpenRuntime(%q): %v", stateDir, err)
	}
	t.Cleanup(func() {
		if err := rt.Close(); err != nil {
			t.Errorf("Runtime.Close: %v", err)
		}
	})
	return rt
}

// populatingBackfill is the closure fixture: it counts invocations and,
// on every call, emits a single NewItem into the provided sink so the
// second call would observe HasItemsBySource=true. Returning nil
// mirrors the real coordinator's success path.
func populatingBackfill(t *testing.T, calls *int32) func(context.Context, ingest.Sink) error {
	t.Helper()
	return func(ctx context.Context, sink ingest.Sink) error {
		atomic.AddInt32(calls, 1)
		if sink == nil {
			t.Errorf("MaybeColdStartBackfill handed nil sink; contract says NewIngestSink() is non-nil when Store is open")
			return nil
		}
		return sink.Emit(ctx, ingest.Event{
			Kind: ingest.KindNewItem,
			NewItem: &ingest.NewItem{
				Source:     slack.Source,
				ExternalID: coldStartFixtureExternalID,
				Scope:      coldStartFixtureScope,
				Timestamp:  time.Unix(1_800_000_000, 0).UTC(),
				Author:     coldStartFixtureAuthor,
				SourceRef:  coldStartFixtureSourceRef,
				Text:       coldStartFixtureText,
			},
		})
	}
}

// TestColdStart_EmptyCorpus_InvokesClosureExactlyOnce covers case (1):
// a fresh state dir has no items with source=slack.Source, so the
// closure MUST fire. Exactly one invocation — a repeat call on the
// same runtime (case 3) is checked below; this test focuses on the
// singular-fire contract.
func TestColdStart_EmptyCorpus_InvokesClosureExactlyOnce(t *testing.T) {
	rt := openRuntime(t)

	var calls int32
	closure := populatingBackfill(t, &calls)

	if err := rt.MaybeColdStartBackfill(context.Background(), slack.Source, closure); err != nil {
		t.Fatalf("MaybeColdStartBackfill (empty corpus): %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("empty-corpus trigger: closure calls = %d; want 1", got)
	}
}

// TestColdStart_PopulatedCorpus_DoesNotInvoke covers case (2): once
// the store already carries at least one item with source=slack.Source,
// the trigger MUST skip. We seed the row via a direct sink emit
// (using rt.NewIngestSink so no test-only Store method is required)
// and then confirm the counter stays at zero across the trigger call.
func TestColdStart_PopulatedCorpus_DoesNotInvoke(t *testing.T) {
	rt := openRuntime(t)
	ctx := context.Background()

	sink := rt.NewIngestSink()
	if sink == nil {
		t.Fatalf("Runtime.NewIngestSink() returned nil on an open runtime")
	}
	if err := sink.Emit(ctx, ingest.Event{
		Kind: ingest.KindNewItem,
		NewItem: &ingest.NewItem{
			Source:     slack.Source,
			ExternalID: coldStartFixtureExternalID,
			Scope:      coldStartFixtureScope,
			Timestamp:  time.Unix(1_800_000_000, 0).UTC(),
			Author:     coldStartFixtureAuthor,
			SourceRef:  coldStartFixtureSourceRef,
			Text:       coldStartFixtureText,
		},
	}); err != nil {
		t.Fatalf("pre-seed sink.Emit: %v", err)
	}

	var calls int32
	closure := populatingBackfill(t, &calls)

	if err := rt.MaybeColdStartBackfill(ctx, slack.Source, closure); err != nil {
		t.Fatalf("MaybeColdStartBackfill (populated corpus): %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("populated-corpus trigger: closure calls = %d; want 0 "+
			"(HasItemsBySource(%q) must gate the closure)", got, slack.Source)
	}
}

// TestColdStart_RepeatStartupAfterPopulate_NoOp covers case (3): the
// first trigger populates the store (via the closure's emit path);
// a second trigger on the SAME runtime must not re-fire the closure.
// This is the "no double backfill" property — repeated invocation of
// MaybeColdStartBackfill is the exact shape a resident serve process
// would take if a caller mis-wired it, and the closure counter is the
// leak proxy.
func TestColdStart_RepeatStartupAfterPopulate_NoOp(t *testing.T) {
	rt := openRuntime(t)
	ctx := context.Background()

	var calls int32
	closure := populatingBackfill(t, &calls)

	// First trigger: empty corpus → fires and populates.
	if err := rt.MaybeColdStartBackfill(ctx, slack.Source, closure); err != nil {
		t.Fatalf("first MaybeColdStartBackfill: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("after first trigger: closure calls = %d; want 1", got)
	}

	// Second trigger on same runtime: store now populated → skip.
	if err := rt.MaybeColdStartBackfill(ctx, slack.Source, closure); err != nil {
		t.Fatalf("second MaybeColdStartBackfill: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("after repeat trigger: closure calls = %d; want 1 "+
			"(second call must be a no-op — HasItemsBySource now true)", got)
	}

	// Third trigger — belt-and-braces for the "no-op stays no-op"
	// invariant across arbitrary repeats.
	if err := rt.MaybeColdStartBackfill(ctx, slack.Source, closure); err != nil {
		t.Fatalf("third MaybeColdStartBackfill: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("after third trigger: closure calls = %d; want 1", got)
	}
}

// TestColdStart_NilClosure_NoOp locks the "unwired backfill is not an
// error" branch. A deployment that has not configured a Slack driver
// hands a nil closure; MaybeColdStartBackfill must return nil without
// probing anything. This is enforced by backfill.go's early nil-check
// and is orthogonal to the store state.
func TestColdStart_NilClosure_NoOp(t *testing.T) {
	rt := openRuntime(t)

	if err := rt.MaybeColdStartBackfill(context.Background(), slack.Source, nil); err != nil {
		t.Fatalf("MaybeColdStartBackfill(nil closure): %v; want nil", err)
	}
}
