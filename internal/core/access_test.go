package core_test

// Scope: the access gate (access.go; SR-11.3 steps 1 and 4, SR-3.4,
// SR-13) as core applies it to every message read and every annotate.
//
//   - The refusal table: read kind (browse, lexical, semantic, hybrid,
//     cursor continuation, annotate by internal ID, annotate by external
//     ref) x deployment state (open with valid config; invalid config
//     with no deployment; a valid connector deployment; a connector
//     deployment with invalid config; a missing file over instance
//     data), each resolved from a real state directory. Each cell
//     proceeds, refuses with the config error, or refuses with
//     core.RefusalCallerIdentityMissing. A refusal carries no page,
//     items or counts, writes no query_log row, and annotate writes
//     nothing. The table runs again with the availability gates seeded
//     down: the access refusal wins, and open mode keeps the
//     availability reason unchanged.
//   - The gate runs before request validation, cursor decode,
//     item-reference resolution and opening the store.
//   - Hand-built deployment values fail closed.
//
// Not here: how a state directory resolves (deployment_test.go) and the
// surfaces' rendering of a refusal (cmd/recall, internal/mcp,
// test/acceptance).

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// accessStateA is one deployment state of the refusal table.
type accessStateA struct {
	name string
	// d is the deployment resolved from the state's directory.
	d core.Deployment
	// want is the expected refusal text; empty means proceed.
	want string
	// planted are values from the state's connectors.yaml that no
	// refusal may echo.
	planted []string
}

// configErrorTextA is the config-error text the gate must render for
// dir, derived from the config package alone: the file's own problem,
// or else its name-permanence problem against the instance data.
func configErrorTextA(t *testing.T, dir string) string {
	t.Helper()
	err := func() error {
		cfg, err := config.ReadConnectorsConfig(dir)
		if err != nil {
			return err
		}
		names, err := core.InstanceDataStateDir(context.Background(), dir)
		if err != nil {
			t.Fatalf("InstanceDataStateDir: %v", err)
		}
		return config.CheckConnectorNamePermanence(cfg, names)
	}()
	var cerr *config.ConnectorsConfigError
	if !errors.As(err, &cerr) {
		t.Fatalf("state %q: config reports %v, want a config problem", dir, err)
	}
	text := config.FormatConnectorsConfigError(cerr)
	if !strings.Contains(text, config.ConnectorsConfigPath(dir)) {
		t.Fatalf("config error text %q does not name the file", text)
	}
	return text
}

// accessStatesA resolves the five states of the refusal table, each
// from its own state directory, and checks each resolved to the kind
// the state names.
func accessStatesA(t *testing.T) []accessStateA {
	t.Helper()
	resolve := func(dir string, wantKind core.DeploymentKind) core.Deployment {
		d := resolveCLID(t, dir)
		if d.Kind != wantKind {
			t.Fatalf("state %q resolved to %q, want %q", dir, d.Kind, wantKind)
		}
		return d
	}

	openDir := t.TempDir()
	testkit.ConnectorsEmpty().Write(t, openDir)

	invalid := testkit.ConnectorsInvalidUnknownKey()
	invalidDir := t.TempDir()
	invalid.Write(t, invalidDir)

	deployDir := t.TempDir()
	testkit.ConnectorsSingle(jsonlSourcePathD(t)).Write(t, deployDir)

	// A connector deployment (the latch set by a valid file) whose file
	// then became invalid.
	deployInvalid := testkit.ConnectorsInvalidReservedName()
	deployInvalidDir := t.TempDir()
	testkit.ConnectorsSingle(jsonlSourcePathD(t)).Write(t, deployInvalidDir)
	resolve(deployInvalidDir, core.DeploymentConnector)
	deployInvalid.Write(t, deployInvalidDir)

	missingDir := testkit.PrepareConnectorInstanceData(t).StateDir

	return []accessStateA{
		{name: "open with valid config", d: resolve(openDir, core.DeploymentOpen)},
		{
			name: "invalid config, no deployment", d: resolve(invalidDir, core.DeploymentConfigError),
			want: configErrorTextA(t, invalidDir), planted: invalid.Planted,
		},
		{
			name: "connector deployment", d: resolve(deployDir, core.DeploymentConnector),
			want: core.RefusalCallerIdentityMissing,
		},
		{
			name: "connector deployment with invalid config", d: resolve(deployInvalidDir, core.DeploymentConfigError),
			want: configErrorTextA(t, deployInvalidDir), planted: deployInvalid.Planted,
		},
		{
			name: "missing file over instance data", d: resolve(missingDir, core.DeploymentConfigError),
			want: configErrorTextA(t, missingDir),
		},
	}
}

// readKindA is one read kind of the refusal table. run performs the
// read in deployment d, with the availability gates seeded down when
// down is set, and reports whether a result came back (a page or an
// annotate result) with the error.
type readKindA struct {
	name     string
	annotate bool
	run      func(ctx context.Context, d core.Deployment, down bool) (delivered bool, err error)
}

// readKindsA builds the seven read kinds over h. cursor is a
// continuation token issued in open mode.
func readKindsA(t *testing.T, h *testkit.Handle, cursor string) []readKindA {
	t.Helper()
	page := func(req core.PageRequest) func(context.Context, core.Deployment, bool) (bool, error) {
		return func(ctx context.Context, d core.Deployment, down bool) (bool, error) {
			opts := []core.QueryOption{core.WithDeployment(d), core.WithEmbedder(h.Embedder)}
			if down {
				opts = append(opts, core.WithAvailability(&stubAvailability{reason: availability.ReasonEmbedderDown, refuse: true}))
			}
			p, err := core.QueryPage(ctx, h.Store, req, testkit.OpenVisibility, opts...)
			return p != nil, err
		}
	}
	ranked := func(mode coretype.RetrievalMode) core.PageRequest {
		req := browseCaptureRequest(t, 3, 100)
		req.Text = testkit.TokenBeacon
		req.Mode = mode
		return req
	}
	annotate := func(ref core.ItemRef, tag string) func(context.Context, core.Deployment, bool) (bool, error) {
		return func(ctx context.Context, d core.Deployment, down bool) (bool, error) {
			opts := []core.AnnotateOption{core.WithWriteDeployment(d)}
			if down {
				gate := &testkit.FakeIngestGate{}
				gate.Close()
				opts = append(opts, core.WithIngestAvailability(gate))
			}
			res, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{Ref: ref, Tags: []string{tag}}, testkit.OpenVisibility, opts...)
			return !reflect.DeepEqual(res, core.AnnotateResult{}), err
		}
	}
	target := h.Item(testkit.ItemInfraOncallBoot)
	return []readKindA{
		{name: "browse", run: page(browseCaptureRequest(t, 3, 100))},
		{name: "lexical", run: page(ranked(coretype.RetrievalModeLexical))},
		{name: "semantic", run: page(ranked(coretype.RetrievalModeSemantic))},
		{name: "hybrid", run: page(ranked(coretype.RetrievalModeHybrid))},
		{name: "cursor continuation", run: page(core.PageRequest{Cursor: cursor})},
		{name: "annotate by internal ID", annotate: true, run: annotate(core.ItemRefByID(target.ID), "access-gate-by-id")},
		{name: "annotate by external ref", annotate: true, run: annotate(core.ItemRefByExternal(target.Source, target.ExternalID), "access-gate-by-ref")},
	}
}

// assertAccessRefusalA checks err is the gate's refusal with exactly
// want as its text, echoing none of planted.
func assertAccessRefusalA(t *testing.T, err error, want string, planted []string) {
	t.Helper()
	var refusal *core.AccessRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("err = %T (%v), want *core.AccessRefusalError", err, err)
	}
	if !errors.Is(err, core.ErrAccessRefused) {
		t.Error("refusal does not unwrap to core.ErrAccessRefused")
	}
	if refusal.Text != want || err.Error() != want {
		t.Errorf("refusal text = %q (Error() %q), want %q", refusal.Text, err.Error(), want)
	}
	if errors.Is(err, core.ErrQueryRefused) || errors.Is(err, core.ErrIngestRefused) {
		t.Errorf("access refusal %v also reads as an availability refusal", err)
	}
	for _, p := range planted {
		if strings.Contains(err.Error(), p) {
			t.Errorf("refusal text %q echoes the file value %q", err.Error(), p)
		}
	}
}

// TestAccessGate_RefusalTable runs every read kind in every state, with
// the availability gates up and then seeded down (embedder down for
// queries, the ingest gate closed for annotate).
func TestAccessGate_RefusalTable(t *testing.T) {
	ctx := context.Background()
	h := loadSemanticSM(t)
	states := accessStatesA(t)

	// A continuation token issued while the directory was open.
	first, err := core.QueryPage(ctx, h.Store, browseCaptureRequest(t, 1, 100), testkit.OpenVisibility)
	if err != nil || first.NextCursor == nil {
		t.Fatalf("issue an open-mode cursor: page %+v, err %v", first, err)
	}
	kinds := readKindsA(t, h, *first.NextCursor)

	for _, down := range []bool{false, true} {
		availabilityName := "availability up"
		if down {
			availabilityName = "availability down"
		}
		for _, st := range states {
			for _, k := range kinds {
				t.Run(availabilityName+"/"+st.name+"/"+k.name, func(t *testing.T) {
					logsBefore := len(readQueryLog(t, h.Store))
					annBefore := countAnnotations2b(t, h.Store.DB())

					delivered, err := k.run(ctx, st.d, down)

					logsAfter := len(readQueryLog(t, h.Store))
					annAfter := countAnnotations2b(t, h.Store.DB())

					switch {
					case st.want != "":
						assertAccessRefusalA(t, err, st.want, st.planted)
						if delivered {
							t.Error("refusal delivered a page or an annotate result")
						}
						if logsAfter != logsBefore {
							t.Errorf("refusal wrote query_log rows: %d -> %d", logsBefore, logsAfter)
						}
						if annAfter != annBefore {
							t.Errorf("refusal wrote annotations: %d -> %d", annBefore, annAfter)
						}
					case down && k.annotate:
						var refusal *core.IngestRefusalError
						if !errors.As(err, &refusal) || refusal.Reason != testkit.FakeIngestGateReason {
							t.Fatalf("open mode, ingest gate closed: err = %v, want the ingest refusal %q", err, testkit.FakeIngestGateReason)
						}
					case down:
						refusal := asRefusal(t, err)
						if refusal.Reason != availability.ReasonEmbedderDown {
							t.Fatalf("open mode, embedder down: reason = %q, want %q", refusal.Reason, availability.ReasonEmbedderDown)
						}
					default:
						if err != nil {
							t.Fatalf("open mode: err = %v, want the read to proceed", err)
						}
						if !delivered {
							t.Fatal("open mode: no page or annotate result")
						}
						if k.annotate && annAfter == annBefore {
							t.Error("open-mode annotate wrote no annotation")
						}
					}
				})
			}
		}
	}
}

// TestAccessGate_RunsBeforeEverythingElse: in a connector deployment the
// refusal comes before request validation, cursor decode, item-reference
// resolution and opening the store, so no other error can mask it and a
// state-directory entry point creates no database.
func TestAccessGate_RunsBeforeEverythingElse(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	d := core.Deployment{Kind: core.DeploymentConnector}
	emptyDir := t.TempDir()

	cases := []struct {
		name string
		run  func() error
	}{
		{"query page with an invalid page size", func() error {
			_, err := core.QueryPage(ctx, nil, core.PageRequest{K: -1, KHasValue: true}, testkit.OpenVisibility, core.WithDeployment(d))
			return err
		}},
		{"query page with a malformed cursor", func() error {
			_, err := core.QueryPage(ctx, nil, core.PageRequest{Cursor: "not-a-cursor"}, testkit.OpenVisibility, core.WithDeployment(d))
			return err
		}},
		{"bare query with no store", func() error {
			_, err := core.Query(ctx, nil, core.QueryRequest{K: 3, Mode: coretype.RetrievalModeBrowse}, testkit.OpenVisibility, core.WithDeployment(d))
			return err
		}},
		{"annotate with nothing to attach and no store", func() error {
			_, err := core.Annotate(ctx, nil, core.AnnotateRequest{Ref: core.ItemRefByID(-1)}, testkit.OpenVisibility, core.WithWriteDeployment(d))
			return err
		}},
		{"query page state-dir form", func() error {
			_, err := core.QueryPageStateDir(ctx, emptyDir, core.PageRequest{Mode: coretype.RetrievalModeBrowse}, testkit.OpenVisibility, core.WithDeployment(d))
			return err
		}},
		{"annotate state-dir form", func() error {
			_, err := core.AnnotateStateDir(ctx, emptyDir, core.AnnotateRequest{Ref: core.ItemRefByID(1), Tags: []string{"access-gate"}}, testkit.OpenVisibility, core.WithWriteDeployment(d))
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assertAccessRefusalA(t, tc.run(), core.RefusalCallerIdentityMissing, nil)
		})
	}
	if dbExistsD(t, emptyDir) {
		t.Error("a refused state-dir entry point created a database")
	}
}

// TestCheckMessageAccess_HandBuiltDeployments: the gate is a pure
// function of the deployment value, and a value that is not open fails
// closed even when built by hand.
func TestCheckMessageAccess_HandBuiltDeployments(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		d    core.Deployment
		want string // empty: proceed
	}{
		{"zero value is open", core.Deployment{}, ""},
		{"open", core.Deployment{Kind: core.DeploymentOpen}, ""},
		{"connector", core.Deployment{Kind: core.DeploymentConnector}, core.RefusalCallerIdentityMissing},
		{"config error without its problem", core.Deployment{Kind: core.DeploymentConfigError}, core.RefusalCallerIdentityMissing},
		{"unknown kind", core.Deployment{Kind: core.DeploymentKind("unknown")}, core.RefusalCallerIdentityMissing},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.d.CheckMessageAccess()
			if tc.want == "" {
				if err != nil {
					t.Fatalf("CheckMessageAccess = %v, want nil", err)
				}
				return
			}
			assertAccessRefusalA(t, err, tc.want, nil)
		})
	}
}

// TestCheckMessageAccess_EveryConfigProblem: each invalid connectors.yaml
// variant refuses with its own config-error text, naming the file and
// echoing no value from it.
func TestCheckMessageAccess_EveryConfigProblem(t *testing.T) {
	t.Parallel()
	for _, f := range testkit.AllConnectorsInvalidFixtures() {
		dir := t.TempDir()
		f.Write(t, dir)
		d := resolveCLID(t, dir)
		if d.Kind != core.DeploymentConfigError {
			t.Fatalf("%s: resolved to %q, want %q", f.Name, d.Kind, core.DeploymentConfigError)
		}
		assertAccessRefusalA(t, d.CheckMessageAccess(), configErrorTextA(t, dir), f.Planted)
	}
}
