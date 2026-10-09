package core_test

// Scope: the access gate (access.go; SR-11.3, SR-3.4, SR-13) as core
// applies it to every message read, every annotate and every membership
// read, with nothing declared.
//
//   - The refusal table: read kind (browse, lexical, semantic, hybrid,
//     cursor continuation, annotate by internal ID, annotate by external
//     ref, poster conversations, conversation members) x deployment
//     state (open with valid config; open with
//     enforce: false; invalid config with no deployment; a valid
//     connector deployment with visibility.yaml present; one without
//     it; one in disabled mode; a connector deployment with an invalid
//     connectors.yaml, an invalid visibility.yaml (saying enforce:
//     false) or an invalid pair; a missing file over instance data),
//     each resolved from a real state directory. Each cell proceeds,
//     refuses with the config error (kind core.AccessRefusalConfig),
//     refuses with core.RefusalVisibilityConfigMissing (kind
//     core.AccessRefusalVisibilityConfigMissing, step 3), or refuses
//     with core.RefusalCallerIdentityMissing (kind
//     core.AccessRefusalCaller). Annotate is admin only (b.hat): in
//     every state but open mode, the disabled one included, it refuses
//     with *core.OperatorRefusalError ("admin caller required") ahead
//     of the gate and of the ingest gate. A refusal carries no page,
//     items or counts, and annotate writes nothing. A fresh query refused at
//     step 3 or by the caller refusal writes exactly one refused
//     query_log row (the refusal text as its reason, the requested k
//     and mode, no query_results); a continuation and every
//     config-error refusal write none. The table runs again with the
//     availability gates seeded down: the access refusal wins (the
//     row's reason is the access refusal, never the availability
//     reason), and open and disabled modes keep the availability
//     reason unchanged. The membership reads take no availability gate
//     (SR-8.1), so they run only with the gates up.
//   - The refused query_log row's contents and when it is written, for
//     the caller refusals and step 3: logging off, a continuation, k
//     absent, an unknown mode, the state-directory form over an
//     existing database.
//   - The gate runs before request validation, cursor decode,
//     item-reference resolution and opening the store, membership
//     reads included; annotate's admin-only refusal does too.
//   - Hand-built deployment values fail closed, and the zero and an
//     unknown kind never grant admin; the missing condition refuses all
//     but admin, and only a connector deployment with a present
//     enforce: false file is disabled.
//   - Every invalid connectors.yaml, visibility.yaml and pair refuses
//     with its own config-error text.
//
// Not here: the gate's precedence over declarations and admin states
// (access_precedence_test.go), how a state directory resolves
// (deployment_test.go) and the surfaces' rendering of a refusal
// (cmd/recall, internal/mcp, test/acceptance).

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// accessStateA is one deployment state of the refusal table.
type accessStateA struct {
	name string
	// d is the deployment resolved from the state's directory.
	d core.Deployment
	// want is the expected refusal text; empty means proceed.
	want string
	// kind is the expected refusal kind when want is set.
	kind core.AccessRefusalKind
	// planted are values from the state's connectors.yaml that no
	// refusal may echo.
	planted []string
}

// configErrorTextA is the config-error text the gate must render for
// dir, derived from the config package alone: connectors.yaml's own
// problem, else its name-permanence problem against the instance data,
// else visibility.yaml's problem, else the pair's.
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
		if err := config.CheckConnectorNamePermanence(cfg, names); err != nil {
			return err
		}
		vis, err := config.ReadVisibilityConfig(dir)
		if err != nil {
			return err
		}
		return config.CheckConfigPair(cfg, vis)
	}()
	var (
		cerr  *config.ConnectorsConfigError
		verr  *config.VisibilityConfigError
		perr  *config.ConfigPairError
		text  string
		files []string
	)
	switch {
	case errors.As(err, &cerr):
		text, files = config.FormatConnectorsConfigError(cerr), []string{config.ConnectorsConfigPath(dir)}
	case errors.As(err, &verr):
		text, files = config.FormatVisibilityConfigError(verr), []string{config.VisibilityConfigPath(dir)}
	case errors.As(err, &perr):
		text, files = config.FormatConfigPairError(perr), []string{config.ConnectorsConfigPath(dir), config.VisibilityConfigPath(dir)}
	default:
		t.Fatalf("state %q: config reports %v, want a config problem", dir, err)
	}
	for _, f := range files {
		if !strings.Contains(text, f) {
			t.Fatalf("config error text %q does not name the file %q", text, f)
		}
	}
	return text
}

// accessStatesA resolves the states of the refusal table, each from
// its own state directory, and checks each resolved to the kind (and
// disabled or missing condition) the state names.
func accessStatesA(t *testing.T) []accessStateA {
	t.Helper()
	resolve := func(dir string, wantKind core.DeploymentKind) core.Deployment {
		d := resolveCLID(t, dir)
		if d.Kind != wantKind {
			t.Fatalf("state %q resolved to %q, want %q", dir, d.Kind, wantKind)
		}
		return d
	}
	// deployment is a connector deployment (the latch set by a valid
	// connectors.yaml declaring an instance) with vis as its
	// visibility.yaml.
	deployment := func(vis testkit.VisibilityFixture) string {
		dir := t.TempDir()
		testkit.ConnectorsSingle(jsonlSourcePathD(t)).Write(t, dir)
		vis.Write(t, dir)
		return dir
	}

	openDir := t.TempDir()
	testkit.ConnectorsEmpty().Write(t, openDir)

	openDisabledDir := t.TempDir()
	testkit.ConnectorsEmpty().Write(t, openDisabledDir)
	testkit.VisibilityDisabled().Write(t, openDisabledDir)

	invalid := testkit.ConnectorsInvalidUnknownKey()
	invalidDir := t.TempDir()
	invalid.Write(t, invalidDir)

	deployDir := deployment(testkit.VisibilityEmpty())
	missingVisDir := deployment(testkit.VisibilityAbsent())
	disabledDir := deployment(testkit.VisibilityDisabled())
	missingVis := resolve(missingVisDir, core.DeploymentConnector)
	if !missingVis.VisibilityConfigMissing {
		t.Fatal("premise: a connector deployment without visibility.yaml lacks the missing condition")
	}
	disabled := resolve(disabledDir, core.DeploymentConnector)
	if !disabled.EnforcementDisabled() {
		t.Fatal("premise: a connector deployment with enforce: false is not disabled")
	}

	// A connector deployment (the latch set by a valid file) whose file
	// then became invalid.
	deployInvalid := testkit.ConnectorsInvalidReservedName()
	deployInvalidDir := deployment(testkit.VisibilityEmpty())
	resolve(deployInvalidDir, core.DeploymentConnector)
	deployInvalid.Write(t, deployInvalidDir)

	// A disabled connector deployment whose visibility.yaml, still
	// saying enforce: false, then became invalid.
	visInvalid := testkit.VisibilityInvalidDisabled()
	visInvalidDir := deployment(testkit.VisibilityDisabled())
	resolve(visInvalidDir, core.DeploymentConnector)
	visInvalid.Write(t, visInvalidDir)

	pair := testkit.ConfigPairCycleEqualMaxAge()
	pairDir := t.TempDir()
	pair.Write(t, pairDir)

	missingDir := testkit.PrepareConnectorInstanceData(t).StateDir

	return []accessStateA{
		{name: "open with valid config", d: resolve(openDir, core.DeploymentOpen)},
		{name: "open with enforce: false", d: resolve(openDisabledDir, core.DeploymentOpen)},
		{
			name: "invalid config, no deployment", d: resolve(invalidDir, core.DeploymentConfigError),
			want: configErrorTextA(t, invalidDir), kind: core.AccessRefusalConfig, planted: invalid.Planted,
		},
		{
			name: "connector deployment", d: resolve(deployDir, core.DeploymentConnector),
			want: core.RefusalCallerIdentityMissing, kind: core.AccessRefusalCaller,
		},
		{
			name: "connector deployment, visibility.yaml missing", d: missingVis,
			want: core.RefusalVisibilityConfigMissing, kind: core.AccessRefusalVisibilityConfigMissing,
		},
		{name: "connector deployment, disabled", d: disabled},
		{
			name: "connector deployment with invalid config", d: resolve(deployInvalidDir, core.DeploymentConfigError),
			want: configErrorTextA(t, deployInvalidDir), kind: core.AccessRefusalConfig, planted: deployInvalid.Planted,
		},
		{
			name: "connector deployment with enforce: false in an invalid visibility.yaml", d: resolve(visInvalidDir, core.DeploymentConfigError),
			want: configErrorTextA(t, visInvalidDir), kind: core.AccessRefusalConfig, planted: []string{testkit.VisibilityPlantMalformedDuration},
		},
		{
			name: "invalid pair declaring an instance", d: resolve(pairDir, core.DeploymentConfigError),
			want: configErrorTextA(t, pairDir), kind: core.AccessRefusalConfig, planted: pair.Planted,
		},
		{
			name: "missing file over instance data", d: resolve(missingDir, core.DeploymentConfigError),
			want: configErrorTextA(t, missingDir), kind: core.AccessRefusalConfig,
		},
	}
}

// accessRefusalLoggedA reports whether a fresh query refused with kind
// writes a refused query_log row (logging on): step 3 and the caller
// refusals do, a config error does not.
func accessRefusalLoggedA(kind core.AccessRefusalKind) bool {
	return kind == core.AccessRefusalCaller || kind == core.AccessRefusalVisibilityConfigMissing
}

// readKindA is one read kind of the refusal table. run performs the
// read in deployment d, with the availability gates seeded down when
// down is set, and reports whether a result came back (a page or an
// annotate result) with the error.
type readKindA struct {
	name     string
	annotate bool
	// membership marks a membership read: no availability gate applies
	// to it (SR-8.1), so it runs only with the gates up.
	membership bool
	// logMode is the mode a refused query_log row records for a fresh
	// query; empty for a continuation and annotate, which log nothing.
	logMode string
	run     func(ctx context.Context, d core.Deployment, down bool) (delivered bool, err error)
}

// accessRefusalKA is the page size every fresh query of the refusal
// table requests, and so the k its refused query_log row records.
const accessRefusalKA = 3

// readKindsA builds the nine read kinds over h. cursor is a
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
		req := browseCaptureRequest(t, accessRefusalKA, 100)
		req.Text = testkit.TokenBeacon
		req.Mode = mode
		return req
	}
	// Each annotate call attaches a fresh tag, so every state that
	// passes the gate adds an annotation of its own.
	annotate := func(ref core.ItemRef, tag string) func(context.Context, core.Deployment, bool) (bool, error) {
		calls := 0
		return func(ctx context.Context, d core.Deployment, down bool) (bool, error) {
			calls++
			tag := tag + "-" + strconv.Itoa(calls)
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
	// The membership reads take the deployment as the gated decision, as
	// every surface passes it; past the gate each gives a (here empty)
	// page.
	poster, conv := testkit.CallerUnknownPosterID, testkit.MembershipNonexistentConversationRef
	posterConvs := func(ctx context.Context, d core.Deployment, _ bool) (bool, error) {
		p, err := core.PosterConversations(ctx, h.Store, core.PosterConversationsRequest{PosterID: &poster}, core.GatedVisibility(d))
		return p != nil, err
	}
	convMembers := func(ctx context.Context, d core.Deployment, _ bool) (bool, error) {
		p, err := core.ConversationMembers(ctx, h.Store, core.ConversationMembersRequest{Conversation: &conv}, core.GatedVisibility(d))
		return p != nil, err
	}
	return []readKindA{
		{name: "browse", logMode: string(coretype.RetrievalModeBrowse), run: page(browseCaptureRequest(t, accessRefusalKA, 100))},
		{name: "lexical", logMode: string(coretype.RetrievalModeLexical), run: page(ranked(coretype.RetrievalModeLexical))},
		{name: "semantic", logMode: string(coretype.RetrievalModeSemantic), run: page(ranked(coretype.RetrievalModeSemantic))},
		{name: "hybrid", logMode: string(coretype.RetrievalModeHybrid), run: page(ranked(coretype.RetrievalModeHybrid))},
		{name: "cursor continuation", run: page(core.PageRequest{Cursor: cursor})},
		{name: "annotate by internal ID", annotate: true, run: annotate(core.ItemRefByID(target.ID), "access-gate-by-id")},
		{name: "annotate by external ref", annotate: true, run: annotate(core.ItemRefByExternal(target.Source, target.ExternalID), "access-gate-by-ref")},
		{name: "poster conversations", membership: true, run: posterConvs},
		{name: "conversation members", membership: true, run: convMembers},
	}
}

// assertAccessRefusalA checks err is the gate's refusal with exactly
// want as its text and kind as its kind, echoing none of planted.
func assertAccessRefusalA(t *testing.T, err error, want string, kind core.AccessRefusalKind, planted []string) {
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
	if refusal.Kind != kind {
		t.Errorf("refusal kind = %q, want %q", refusal.Kind, kind)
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
				if down && k.membership {
					continue
				}
				t.Run(availabilityName+"/"+st.name+"/"+k.name, func(t *testing.T) {
					logsBefore := len(readQueryLog(t, h.Store))
					annBefore := countAnnotations2b(t, h.Store.DB())

					delivered, err := k.run(ctx, st.d, down)

					logsAfter := len(readQueryLog(t, h.Store))
					annAfter := countAnnotations2b(t, h.Store.DB())

					switch {
					case k.annotate && st.d.Kind != core.DeploymentOpen:
						// Admin only (b.hat): outside open mode the
						// undeclared caller gets the operator refusal,
						// ahead of the gate's own outcome and of the
						// ingest gate, and nothing is written or logged.
						assertOperatorRefusalOA(t, err, "")
						if delivered {
							t.Error("the admin-only refusal delivered an annotate result")
						}
						if logsAfter != logsBefore {
							t.Errorf("the admin-only refusal wrote query_log rows: %d -> %d", logsBefore, logsAfter)
						}
						if annAfter != annBefore {
							t.Errorf("the admin-only refusal wrote annotations: %d -> %d", annBefore, annAfter)
						}
					case st.want != "":
						assertAccessRefusalA(t, err, st.want, st.kind, st.planted)
						if delivered {
							t.Error("refusal delivered a page or an annotate result")
						}
						if accessRefusalLoggedA(st.kind) && k.logMode != "" {
							row := assertRefusedRowA(t, h.Store, logsBefore, st.want)
							if !row.K.Valid || row.K.Int64 != accessRefusalKA {
								t.Errorf("refused row k = %+v, want %d", row.K, accessRefusalKA)
							}
							if !row.Mode.Valid || row.Mode.String != k.logMode {
								t.Errorf("refused row mode = %+v, want %q", row.Mode, k.logMode)
							}
						} else if logsAfter != logsBefore {
							t.Errorf("refusal wrote query_log rows: %d -> %d", logsBefore, logsAfter)
						}
						if annAfter != annBefore {
							t.Errorf("refusal wrote annotations: %d -> %d", annBefore, annAfter)
						}
					case down && k.annotate:
						var refusal *core.IngestRefusalError
						if !errors.As(err, &refusal) || refusal.Reason != testkit.FakeIngestGateReason {
							t.Fatalf("gate passed, ingest gate closed: err = %v, want the ingest refusal %q", err, testkit.FakeIngestGateReason)
						}
					case down:
						refusal := asRefusal(t, err)
						if refusal.Reason != availability.ReasonEmbedderDown {
							t.Fatalf("gate passed, embedder down: reason = %q, want %q", refusal.Reason, availability.ReasonEmbedderDown)
						}
					default:
						if err != nil {
							t.Fatalf("gate passed: err = %v, want the read to proceed", err)
						}
						if !delivered {
							t.Fatal("gate passed: no page or annotate result")
						}
						if k.annotate && annAfter == annBefore {
							t.Error("annotate past the gate wrote no annotation")
						}
					}
				})
			}
		}
	}
}

// assertRefusedRowA checks that exactly one query_log row was added to s
// since it held before rows, and that the row is a refused one: a
// request id, reason as its refusal reason, nothing delivered and no
// query_results rows. It returns the row.
func assertRefusedRowA(t *testing.T, s *store.Store, before int, reason string) testkit.QueryLogEntry {
	t.Helper()
	rows := readQueryLog(t, s)
	if len(rows) != before+1 {
		t.Fatalf("query_log went from %d to %d row(s), want exactly one refused row added", before, len(rows))
	}
	row := rows[before]
	if !row.Refused {
		t.Error("query_log row is not marked refused")
	}
	if !row.RefusalReason.Valid || row.RefusalReason.String != reason {
		t.Errorf("refusal_reason = %+v, want %q", row.RefusalReason, reason)
	}
	if row.RequestID == "" {
		t.Error("refused row has no request id")
	}
	if !row.ResultCount.Valid || row.ResultCount.Int64 != 0 {
		t.Errorf("result_count = %+v, want 0", row.ResultCount)
	}
	if !row.HasMore.Valid || row.HasMore.Bool {
		t.Errorf("has_more = %+v, want false", row.HasMore)
	}
	if n := len(readQueryResults(t, s, row.ID)); n != 0 {
		t.Errorf("refused row has %d query_results row(s), want none", n)
	}
	return row
}

// TestAccessGate_RefusedQueryLogRow: a fresh query refused by the caller
// gate (steps 4 and 5) or at step 3 ("visibility config missing")
// writes one refused query_log row while logging is on, through
// QueryPage and through QueryPageStateDir over an existing database. The
// gate decides before request validation, so the row records the
// request as given: the default k when none was requested, the effective
// mode when the requested one is valid and the requested mode when it
// is not. Logging off and a continuation write nothing.
func TestAccessGate_RefusedQueryLogRow(t *testing.T) {
	ctx := context.Background()
	h := testkit.Load(t)
	enforced := core.Deployment{Kind: core.DeploymentConnector}
	// The step-3 deployment: a connector deployment without
	// visibility.yaml, as the resolver reports it.
	missing := core.Deployment{Kind: core.DeploymentConnector, VisibilityConfigMissing: true}

	browse := func(caller core.CallerDeclaration) core.PageRequest {
		req := browseCaptureRequest(t, accessRefusalKA, 100)
		req.Caller = caller
		return req
	}
	withText := func(mode coretype.RetrievalMode) core.PageRequest {
		req := browse(core.CallerDeclaration{})
		req.Text = testkit.TokenBeacon
		req.Mode = mode
		return req
	}
	noK := browseCaptureRequest(t, 0, 100)
	if noK.KHasValue {
		t.Fatal("premise: the request carries a page size")
	}
	const unknownMode = coretype.RetrievalMode("no-such-mode")

	cases := []struct {
		name       string
		req        core.PageRequest
		missing    bool // step 3: the deployment lacks visibility.yaml
		stateDir   bool
		loggingOff bool
		wantText   string // refusal text; the row's reason when one is written
		wantRow    bool
		wantK      int64
		wantMode   coretype.RetrievalMode
	}{
		{name: "nothing declared", req: browse(core.CallerDeclaration{}),
			wantText: core.RefusalCallerIdentityMissing, wantRow: true, wantK: accessRefusalKA, wantMode: coretype.RetrievalModeBrowse},
		{name: "declared and not recognized", req: browse(core.DeclareCaller(testkit.ContractPosterID)),
			wantText: core.RefusalCallerNotRecognized, wantRow: true, wantK: accessRefusalKA, wantMode: coretype.RetrievalModeBrowse},
		{name: "no k records the default k", req: noK,
			wantText: core.RefusalCallerIdentityMissing, wantRow: true, wantK: core.DefaultK, wantMode: coretype.RetrievalModeBrowse},
		{name: "text with no mode records the effective mode", req: withText(coretype.RetrievalModeUnspecified),
			wantText: core.RefusalCallerIdentityMissing, wantRow: true, wantK: accessRefusalKA, wantMode: coretype.RetrievalModeSemantic},
		{name: "unknown mode records the requested mode", req: withText(unknownMode),
			wantText: core.RefusalCallerIdentityMissing, wantRow: true, wantK: accessRefusalKA, wantMode: unknownMode},
		{name: "state-directory form over an existing database", req: browse(core.CallerDeclaration{}), stateDir: true,
			wantText: core.RefusalCallerIdentityMissing, wantRow: true, wantK: accessRefusalKA, wantMode: coretype.RetrievalModeBrowse},
		{name: "logging off", req: browse(core.CallerDeclaration{}), loggingOff: true,
			wantText: core.RefusalCallerIdentityMissing},
		{name: "state-directory form with logging off", req: browse(core.CallerDeclaration{}), stateDir: true, loggingOff: true,
			wantText: core.RefusalCallerIdentityMissing},
		{name: "continuation", req: core.PageRequest{Cursor: testkit.InvalidCursorMalformed},
			wantText: core.RefusalCallerIdentityMissing},

		// Step 3.
		{name: "visibility config missing, nothing declared", req: browse(core.CallerDeclaration{}), missing: true,
			wantText: core.RefusalVisibilityConfigMissing, wantRow: true, wantK: accessRefusalKA, wantMode: coretype.RetrievalModeBrowse},
		{name: "visibility config missing, declared and not recognized", req: browse(core.DeclareCaller(testkit.ContractPosterID)), missing: true,
			wantText: core.RefusalVisibilityConfigMissing, wantRow: true, wantK: accessRefusalKA, wantMode: coretype.RetrievalModeBrowse},
		{name: "visibility config missing, text with no mode", req: withText(coretype.RetrievalModeUnspecified), missing: true,
			wantText: core.RefusalVisibilityConfigMissing, wantRow: true, wantK: accessRefusalKA, wantMode: coretype.RetrievalModeSemantic},
		{name: "visibility config missing, state-directory form", req: browse(core.CallerDeclaration{}), missing: true, stateDir: true,
			wantText: core.RefusalVisibilityConfigMissing, wantRow: true, wantK: accessRefusalKA, wantMode: coretype.RetrievalModeBrowse},
		{name: "visibility config missing, logging off", req: browse(core.CallerDeclaration{}), missing: true, loggingOff: true,
			wantText: core.RefusalVisibilityConfigMissing},
		{name: "visibility config missing, state-directory form with logging off", req: browse(core.CallerDeclaration{}), missing: true, stateDir: true, loggingOff: true,
			wantText: core.RefusalVisibilityConfigMissing},
		{name: "visibility config missing, continuation", req: core.PageRequest{Cursor: testkit.InvalidCursorMalformed}, missing: true,
			wantText: core.RefusalVisibilityConfigMissing},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, wantKind := enforced, core.AccessRefusalCaller
			if tc.missing {
				d, wantKind = missing, core.AccessRefusalVisibilityConfigMissing
			}
			opts := []core.QueryOption{core.WithDeployment(d), core.WithSurface(core.SurfaceMCP)}
			if tc.loggingOff {
				opts = append(opts, core.WithQueryLogging(false))
			}
			before := len(readQueryLog(t, h.Store))
			var (
				p   *core.Page
				err error
			)
			if tc.stateDir {
				p, err = core.QueryPageStateDir(ctx, h.StateDir, tc.req, testkit.OpenVisibility, opts...)
			} else {
				p, err = core.QueryPage(ctx, h.Store, tc.req, testkit.OpenVisibility, opts...)
			}
			assertAccessRefusalA(t, err, tc.wantText, wantKind, nil)
			if p != nil {
				t.Error("a refused query delivered a page")
			}
			if !tc.wantRow {
				if n := len(readQueryLog(t, h.Store)); n != before {
					t.Errorf("query_log went from %d to %d row(s), want no row", before, n)
				}
				return
			}
			row := assertRefusedRowA(t, h.Store, before, tc.wantText)
			if !row.K.Valid || row.K.Int64 != tc.wantK {
				t.Errorf("k = %+v, want %d", row.K, tc.wantK)
			}
			if !row.Mode.Valid || row.Mode.String != string(tc.wantMode) {
				t.Errorf("mode = %+v, want %q", row.Mode, tc.wantMode)
			}
			if row.Surface != core.SurfaceMCP {
				t.Errorf("surface = %q, want %q", row.Surface, core.SurfaceMCP)
			}
			if tc.req.Text != "" && (!row.Text.Valid || row.Text.String != tc.req.Text) {
				t.Errorf("text = %+v, want the request's text", row.Text)
			}
		})
	}
}

// TestAccessGate_RunsBeforeEverythingElse: in a connector deployment the
// refusal (for annotate, its admin-only refusal, which comes first)
// comes before request validation, cursor decode, item-reference
// resolution and opening the store, so no other error can mask it and a
// state-directory entry point creates no database.
func TestAccessGate_RunsBeforeEverythingElse(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	d := core.Deployment{Kind: core.DeploymentConnector}
	emptyDir := t.TempDir()
	malformedPoster, malformedRef := testkit.CallerMalformedPosterID, testkit.MembershipMalformedConversationRef

	cases := []struct {
		name string
		// annotate: the admin-only refusal (b.hat) is expected rather
		// than the gate's.
		annotate bool
		run      func() error
	}{
		{"query page with an invalid page size", false, func() error {
			_, err := core.QueryPage(ctx, nil, core.PageRequest{K: -1, KHasValue: true}, testkit.OpenVisibility, core.WithDeployment(d))
			return err
		}},
		{"query page with a malformed cursor", false, func() error {
			_, err := core.QueryPage(ctx, nil, core.PageRequest{Cursor: "not-a-cursor"}, testkit.OpenVisibility, core.WithDeployment(d))
			return err
		}},
		{"bare query with no store", false, func() error {
			_, err := core.Query(ctx, nil, core.QueryRequest{K: 3, Mode: coretype.RetrievalModeBrowse}, testkit.OpenVisibility, core.WithDeployment(d))
			return err
		}},
		{"annotate with nothing to attach and no store", true, func() error {
			_, err := core.Annotate(ctx, nil, core.AnnotateRequest{Ref: core.ItemRefByID(-1)}, testkit.OpenVisibility, core.WithWriteDeployment(d))
			return err
		}},
		{"query page state-dir form", false, func() error {
			_, err := core.QueryPageStateDir(ctx, emptyDir, core.PageRequest{Mode: coretype.RetrievalModeBrowse}, testkit.OpenVisibility, core.WithDeployment(d))
			return err
		}},
		{"annotate state-dir form", true, func() error {
			_, err := core.AnnotateStateDir(ctx, emptyDir, core.AnnotateRequest{Ref: core.ItemRefByID(1), Tags: []string{"access-gate"}}, testkit.OpenVisibility, core.WithWriteDeployment(d))
			return err
		}},
		{"poster conversations with a malformed poster ID and no store", false, func() error {
			_, err := core.PosterConversations(ctx, nil, core.PosterConversationsRequest{PosterID: &malformedPoster}, core.GatedVisibility(d))
			return err
		}},
		{"conversation members with a malformed cursor and no store", false, func() error {
			_, err := core.ConversationMembers(ctx, nil, core.ConversationMembersRequest{Cursor: "not-a-cursor"}, core.GatedVisibility(d))
			return err
		}},
		{"poster conversations state-dir form with a malformed cursor", false, func() error {
			_, err := core.PosterConversationsStateDir(ctx, emptyDir, core.PosterConversationsRequest{Cursor: "not-a-cursor"}, core.GatedVisibility(d))
			return err
		}},
		{"conversation members state-dir form with a malformed reference", false, func() error {
			_, err := core.ConversationMembersStateDir(ctx, emptyDir, core.ConversationMembersRequest{Conversation: &malformedRef}, core.GatedVisibility(d))
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.annotate {
				assertOperatorRefusalOA(t, tc.run(), "")
				return
			}
			assertAccessRefusalA(t, tc.run(), core.RefusalCallerIdentityMissing, core.AccessRefusalCaller, nil)
		})
	}
	if dbExistsD(t, emptyDir) {
		t.Error("a refused state-dir entry point created a database")
	}
}

// TestCallerGate_HandBuiltDeployments: the gate is a pure
// function of the deployment value and the declaration (no row reaches
// step 5, so the empty state dir is never opened). A value that is
// not open fails closed even when built by hand, the zero (unresolved)
// kind included, and every kind carries an enabled admin secret here:
// only a connector deployment lets the matching declaration through, so
// the zero kind, a config error without its problem and an unknown kind
// never grant admin. The missing condition refuses everyone but admin at
// step 3, and a present enforce: false file
// disables only a connector deployment: on a config error or an
// unknown kind it changes nothing, and an absent file saying the same
// is never disabled.
func TestCallerGate_HandBuiltDeployments(t *testing.T) {
	t.Parallel()
	admin := testkit.NewAdminSecret(t)
	enabled := config.ClassifyAdminSecret(admin.Reveal())
	if !enabled.Enabled() {
		t.Fatalf("premise: a generated admin secret classifies %q, want present", enabled.State())
	}
	type outcome struct {
		text string // empty: proceed
		kind core.AccessRefusalKind
	}
	proceed := outcome{}
	// disabledVis is a loaded, present visibility.yaml saying enforce:
	// false; absentVis is the same values with the file absent.
	disabledVis := config.VisibilityConfig{Present: true, Enforce: false}
	absentVis := config.VisibilityConfig{Present: false, Enforce: false}
	missing := outcome{core.RefusalVisibilityConfigMissing, core.AccessRefusalVisibilityConfigMissing}
	cases := []struct {
		name       string
		kind       core.DeploymentKind
		vis        config.VisibilityConfig
		missing    bool
		undeclared outcome
		asAdmin    outcome
	}{
		{"zero value fails closed", "", config.VisibilityConfig{}, false,
			outcome{core.RefusalCallerIdentityMissing, core.AccessRefusalCaller},
			outcome{core.RefusalCallerNotRecognized, core.AccessRefusalCaller}},
		{"open", core.DeploymentOpen, config.VisibilityConfig{}, false, proceed, proceed},
		{"open with enforce: false", core.DeploymentOpen, disabledVis, false, proceed, proceed},
		{"connector", core.DeploymentConnector, config.VisibilityConfig{}, false,
			outcome{core.RefusalCallerIdentityMissing, core.AccessRefusalCaller}, proceed},
		{"connector, visibility config missing", core.DeploymentConnector, config.VisibilityConfig{}, true, missing, proceed},
		{"connector, enforce: false", core.DeploymentConnector, disabledVis, false, proceed, proceed},
		{"connector, enforce: false with the file absent", core.DeploymentConnector, absentVis, false,
			outcome{core.RefusalCallerIdentityMissing, core.AccessRefusalCaller}, proceed},
		{"config error without its problem", core.DeploymentConfigError, config.VisibilityConfig{}, false,
			outcome{core.RefusalCallerIdentityMissing, core.AccessRefusalConfig},
			outcome{core.RefusalCallerIdentityMissing, core.AccessRefusalConfig}},
		{"config error with enforce: false", core.DeploymentConfigError, disabledVis, false,
			outcome{core.RefusalCallerIdentityMissing, core.AccessRefusalConfig},
			outcome{core.RefusalCallerIdentityMissing, core.AccessRefusalConfig}},
		{"unknown kind", core.DeploymentKind("unknown"), config.VisibilityConfig{}, false,
			outcome{core.RefusalCallerIdentityMissing, core.AccessRefusalCaller},
			outcome{core.RefusalCallerNotRecognized, core.AccessRefusalCaller}},
		{"unknown kind with enforce: false and the missing condition", core.DeploymentKind("unknown"), disabledVis, true,
			outcome{core.RefusalCallerIdentityMissing, core.AccessRefusalCaller},
			outcome{core.RefusalCallerNotRecognized, core.AccessRefusalCaller}},
	}
	for _, tc := range cases {
		d := core.Deployment{
			Kind: tc.kind, AdminSecret: enabled,
			Config: core.DeploymentConfig{Visibility: tc.vis}, VisibilityConfigMissing: tc.missing,
		}
		for _, decl := range []struct {
			name   string
			caller core.CallerDeclaration
			want   outcome
		}{
			{"nothing declared", core.CallerDeclaration{}, tc.undeclared},
			{"admin declared", core.DeclareCaller(admin.Reveal()), tc.asAdmin},
		} {
			t.Run(tc.name+"/"+decl.name, func(t *testing.T) {
				_, err := d.CallerVisibilityStateDir(context.Background(), t.TempDir(), decl.caller)
				if decl.want.text == "" {
					if err != nil {
						t.Fatalf("CallerVisibilityStateDir = %v, want nil", err)
					}
					return
				}
				assertAccessRefusalA(t, err, decl.want.text, decl.want.kind, nil)
			})
		}
	}
}

// TestCallerGate_EveryConfigProblem: each invalid
// connectors.yaml variant, each invalid visibility.yaml variant (beside
// a connectors.yaml declaring an instance, and in open mode) and each
// invalid pair refuses with its own config-error text, naming the file
// or files and echoing no value from them.
func TestCallerGate_EveryConfigProblem(t *testing.T) {
	t.Parallel()
	type stateE struct {
		name    string
		write   func(dir string)
		planted []string
	}
	var states []stateE
	for _, f := range testkit.AllConnectorsInvalidFixtures() {
		states = append(states, stateE{"connectors.yaml " + f.Name, func(dir string) { f.Write(t, dir) }, f.Planted})
	}
	for _, f := range testkit.AllVisibilityInvalidFixtures() {
		states = append(states,
			stateE{"visibility.yaml " + f.Name + " beside an instance", func(dir string) {
				testkit.ConnectorsSingle(jsonlSourcePathD(t)).Write(t, dir)
				f.Write(t, dir)
			}, f.Planted},
			stateE{"visibility.yaml " + f.Name + " in open mode", func(dir string) { f.Write(t, dir) }, f.Planted},
		)
	}
	for _, p := range testkit.AllConfigPairInvalidFixtures() {
		states = append(states, stateE{"pair " + p.Name, func(dir string) { p.Write(t, dir) }, p.Planted})
	}
	for _, st := range states {
		dir := t.TempDir()
		st.write(dir)
		d := resolveCLID(t, dir)
		if d.Kind != core.DeploymentConfigError {
			t.Fatalf("%s: resolved to %q, want %q", st.name, d.Kind, core.DeploymentConfigError)
		}
		_, err := d.CallerVisibilityStateDir(context.Background(), dir, core.CallerDeclaration{})
		assertAccessRefusalA(t, err, configErrorTextA(t, dir), core.AccessRefusalConfig, st.planted)
	}
}
