package acceptance

// Connector deployment refusals and the enforcement latch, at the
// surfaces (Epic 10 AC 2 and AC 5; SR-11.3 step 4, SR-13).
//
// Covered here:
//
//   - In a connector deployment, every message read (browse, lexical,
//     semantic, hybrid, a cursor continuation) is refused on the CLI and
//     over MCP with core.RefusalCallerIdentityMissing, and every
//     annotate (by item ID, by external ref), admin only (b.hat), with
//     core.RefusalAdminCallerRequired, each byte-identical apart from
//     the CLI's "recall: " prefix, with no page, items or counts, and a
//     refused annotate writes nothing (read back through the store).
//   - `recall status` and recall_status keep working there.
//   - The latch: serve sets it at start, and a one-shot `recall status`
//     sets it in a fresh directory, for an enabled instance and for a
//     disabled-only one. Removing connectors.yaml afterwards (no
//     instance data, so no config error) leaves the directory a
//     deployment: reads and annotate are still refused.
//   - A directory holding only the testkit corpus (items of no connector
//     instance, no connectors.yaml) stays open: a query succeeds and
//     leaves the latch unset. The existing open-mode suites prove the
//     rest of open mode.
//
// Not covered here: the mode and config-problem status fields (the
// status unit tests), config-error refusals and serve's refusal to start
// (connector_config_refusal_test.go), refused-query query_log rows,
// request_id placement and invocation-log classification of caller
// refusals (later work).
//
// Every surface call goes through the testkit refusal runner
// (testkit/refusalrunner.go), with connectorServeEnv's fake chunker. The
// configured source path need not exist: serve's cycles over it fail,
// which no assertion here reads.

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// deploymentRefusalQueryText is the text of the ranked reads. The
	// gate refuses before any retrieval, so its content is irrelevant.
	deploymentRefusalQueryText = "hello"

	// deploymentRefusalTimeout bounds one test's surface calls.
	deploymentRefusalTimeout = 90 * time.Second
)

// TestConnectorDeployment_RefusesEveryReadAndAnnotate drives every read
// kind and both annotate forms through both surfaces of one serve
// started on a connector deployment, plus status, the latch set by
// serve, and the open baseline the directory starts from (the testkit
// corpus only).
func TestConnectorDeployment_RefusesEveryReadAndAnnotate(t *testing.T) {
	t.Parallel()
	env := connectorServeEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), deploymentRefusalTimeout)
	defer cancel()

	h := testkit.Load(t)
	target := h.Item(testkit.ItemInfraOncallBoot)
	annotationsBefore := itemAnnotations(t, ctx, h.Store, target)
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	stateDir := h.StateDir

	// Open phase (the testkit corpus only): a browse query succeeds, issues the
	// cursor continued below, and leaves the latch unset.
	open, err := testkit.NewCLIOnlyHarness(stateDir, env)
	if err != nil {
		t.Fatalf("testkit.NewCLIOnlyHarness: %v", err)
	}
	k := 1
	page, err := testkit.RunCLI(ctx, open, testkit.SurfaceRequest{
		Mode:   string(coretype.RetrievalModeBrowse),
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      &k,
	})
	if err != nil {
		t.Fatalf("open-mode browse query: %v", err)
	}
	if page.NextCursor == nil || *page.NextCursor == "" {
		t.Fatalf("open-mode browse page has no cursor (has_more=%v); want one to continue", page.HasMore)
	}
	openCursor := *page.NextCursor
	assertLatch(t, ctx, stateDir, false, "open directory after a query")

	// The directory becomes a connector deployment; serve sets the latch.
	srv, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:   stateDir,
		Env:        env,
		Connectors: ptr(testkit.ConnectorsSingle(filepath.Join(t.TempDir(), "source.jsonl"))),
		Visibility: ptr(testkit.VisibilityEmpty()),
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	assertLatch(t, ctx, stateDir, true, "after serve started with a configured instance")

	cases := []struct {
		name string
		op   testkit.RefusalOp
		want string
	}{
		{"browse", queryOp(testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse)}), core.RefusalCallerIdentityMissing},
		{"lexical", queryOp(testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeLexical), Text: deploymentRefusalQueryText}), core.RefusalCallerIdentityMissing},
		{"semantic", queryOp(testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeSemantic), Text: deploymentRefusalQueryText}), core.RefusalCallerIdentityMissing},
		{"hybrid", queryOp(testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeHybrid), Text: deploymentRefusalQueryText}), core.RefusalCallerIdentityMissing},
		{"cursor issued while open", queryOp(testkit.SurfaceRequest{Cursor: openCursor}), core.RefusalCallerIdentityMissing},
		{"annotate by item id", testkit.RefusalOp{Annotate: &testkit.RefusalAnnotate{ItemID: target.ID}}, core.RefusalAdminCallerRequired},
		{"annotate by external ref", testkit.RefusalOp{Annotate: &testkit.RefusalAnnotate{
			Source: target.Source, ExternalID: target.ExternalID,
		}}, core.RefusalAdminCallerRequired},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			results, err := testkit.RunRefusal(ctx, srv, tc.op)
			if err != nil {
				t.Fatalf("%s: %v", tc.op, err)
			}
			if err := testkit.CheckRefusal(results, tc.want); err != nil {
				t.Errorf("%s: %v", tc.op, err)
			}
		})
	}

	t.Run("refused annotates wrote nothing", func(t *testing.T) {
		s, err := store.Open(stateDir)
		if err != nil {
			t.Fatalf("store.Open: %v", err)
		}
		defer func() { _ = s.Close() }()
		if got := itemAnnotations(t, ctx, s, target); !reflect.DeepEqual(got, annotationsBefore) {
			t.Errorf("annotations of item %d changed by refused annotates:\n got %+v\nwant %+v", target.ID, got, annotationsBefore)
		}
	})

	t.Run("status keeps working", func(t *testing.T) {
		if _, err := testkit.RunCLIStatus(ctx, srv); err != nil {
			t.Errorf("recall status: %v", err)
		}
		if _, err := testkit.RunMCPStatus(ctx, srv); err != nil {
			t.Errorf("recall_status: %v", err)
		}
	})
}

// TestConnectorDeployment_OneShotStatusSetsLatch: in a fresh directory
// with a valid connectors.yaml, one `recall status` sets the latch, for
// an enabled instance and for a disabled-only file (still a connector
// deployment). Removing the file leaves the directory a deployment: it
// holds no instance data, so this is no config error, and CLI reads are
// still refused with "caller identity missing" and annotate, admin only
// (b.hat), with "admin caller required".
func TestConnectorDeployment_OneShotStatusSetsLatch(t *testing.T) {
	t.Parallel()
	env := connectorServeEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), deploymentRefusalTimeout)
	defer cancel()

	cases := []struct {
		name    string
		fixture func(jsonlPath string) testkit.ConnectorsFixture
	}{
		{"enabled instance", testkit.ConnectorsSingle},
		{"disabled-only instance", testkit.ConnectorsSingleDisabled},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stateDir := t.TempDir()
			tc.fixture(filepath.Join(t.TempDir(), "source.jsonl")).Write(t, stateDir)
			testkit.VisibilityEmpty().Write(t, stateDir)
			assertLatch(t, ctx, stateDir, false, "fresh directory")

			cli, err := testkit.NewCLIOnlyHarness(stateDir, env)
			if err != nil {
				t.Fatalf("testkit.NewCLIOnlyHarness: %v", err)
			}
			if _, err := testkit.RunCLIStatus(ctx, cli); err != nil {
				t.Fatalf("recall status: %v", err)
			}
			assertLatch(t, ctx, stateDir, true, "after one recall status")

			testkit.ConnectorsAbsent().Write(t, stateDir)
			for _, c := range []struct {
				op   testkit.RefusalOp
				want string
			}{
				{queryOp(testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse)}), core.RefusalCallerIdentityMissing},
				// The refusal comes before the item is resolved, so the
				// empty database needs no item 1.
				{testkit.RefusalOp{Annotate: &testkit.RefusalAnnotate{ItemID: 1}}, core.RefusalAdminCallerRequired},
			} {
				res, err := testkit.RunCLIRefusal(ctx, cli, c.op)
				if err != nil {
					t.Fatalf("%s: %v", c.op, err)
				}
				if err := testkit.CheckRefusal(map[string]testkit.RefusalResult{res.Surface: res}, c.want); err != nil {
					t.Errorf("%s after connectors.yaml was removed: %v", c.op, err)
				}
			}
			assertLatch(t, ctx, stateDir, true, "after connectors.yaml was removed")
		})
	}
}

// queryOp wraps a query request as a refusal-runner operation.
func queryOp(req testkit.SurfaceRequest) testkit.RefusalOp {
	return testkit.RefusalOp{Query: &req}
}

// ptr returns a pointer to v.
func ptr[T any](v T) *T { return &v }

// assertLatch reads the enforcement latch of stateDir read-only through
// the store and fails unless its Set is want.
func assertLatch(t *testing.T, ctx context.Context, stateDir string, want bool, when string) {
	t.Helper()
	latch, err := store.ReadEnforcementLatch(ctx, stateDir)
	if err != nil {
		t.Fatalf("store.ReadEnforcementLatch (%s): %v", when, err)
	}
	if latch.Set != want {
		t.Fatalf("enforcement latch set = %v %s; want %v", latch.Set, when, want)
	}
}

// itemAnnotations returns the annotations of item it, read through the
// store.
func itemAnnotations(t *testing.T, ctx context.Context, s *store.Store, it coretype.Item) []coretype.Annotation {
	t.Helper()
	items, err := s.ListItems(ctx, store.ListFilter{Source: it.Source, Scope: it.Scope, WithAnnotations: true})
	if err != nil {
		t.Fatalf("store.ListItems: %v", err)
	}
	for _, got := range items {
		if got.ID == it.ID {
			return got.Annotations
		}
	}
	t.Fatalf("item %d not found in %s/%s", it.ID, it.Source, it.Scope)
	return nil
}
