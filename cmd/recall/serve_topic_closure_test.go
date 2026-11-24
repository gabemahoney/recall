package main

// Serve's recall_topic_usage and recall_topic_add bindings (buildMCPDeps'
// TopicUsage and TopicAdd, which wrap buildTopicUsageClosure and
// buildTopicAddClosure), run in process over a real store, the way
// serve's RunE assembles it: the deployment resolved and the admin secret
// loaded, the topics.yaml snapshot read, and the database probe of the
// availability probes bound to the runtime. Its database fault is
// testkit.DBFault, the one the status suites use; the other probes
// (chunker, embedder, ingest source, upgrade state) are never built here,
// which is the point: only the database probe is consulted.
//
// It pins:
//
//   - Probe down: exactly "database unavailable" for an admin, an owner and
//     an undeclared caller alike, the tier-2 text before any other check.
//   - Probe up: an admin naming an owner and the owner itself read that
//     owner's seeded figures against the topics.yaml snapshot's limits; an
//     undeclared caller gets the bare identity refusal.
//   - No caching: the probe is consulted on every call, in both directions.
//   - The in-process MCP session (no listener, so no port is bound) renders
//     the same texts a real surface does for the one caller it can express,
//     an undeclared one.
//
// For add the same footing holds: only the database probe is consulted, so a
// call is served whatever the other probes would say. The rig builds none of
// them, so the chunker, the embedder and the ingest source cannot refuse it,
// and a model upgrade recorded in the database does not either; that the
// same holds against a real serve with a chunker that is down is the
// acceptance suites'.
//
// The read closures (buildTopicGetClosure, buildTopicListClosure and
// buildTopicOwnersClosure) hold the same footing, pinned by
// TestServeTopicClosure_Reads: probe down, every caller gets exactly
// "database unavailable" from each; probe up, each reads what an add wrote,
// with a model upgrade recorded and none of the other probes built; the probe
// is read once per call.
//
// The remove and delete closures (buildTopicRemoveClosure and
// buildTopicDeleteClosure) hold the same footing, pinned by
// TestServeTopicClosure_RemoveDelete: probe down, exactly "database
// unavailable"; probe up with an upgrade recorded, a remove and a delete are
// served, the probe read once per call.
//
// The two surfaces' equivalence over a real serve, and the caller's header,
// are the acceptance suites'.

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// topicClosureRig is serve's Topic closure over a real store, with its
// database probe behind a fault.
type topicClosureRig struct {
	stateDir string
	runtime  *serve.Runtime
	store    *store.Store
	deps     mcp.Deps
	fault    *testkit.DBFault
	admin    testkit.TestSecret
	caps     testkit.TopicsCaps
	probes   int
}

func newTopicClosureRig(t *testing.T) *topicClosureRig {
	t.Helper()
	return newTopicClosureRigSeed(t, true)
}

// newTopicClosureRigSeed is newTopicClosureRig, seeding the usage figure sets
// only when seed: an add needs an owner no direct seed has touched (the
// seeds write rows without the indexes a real add keeps).
func newTopicClosureRigSeed(t *testing.T, seed bool) *topicClosureRig {
	t.Helper()
	isolate(t)
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	w.Setenv(t)
	h := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
	if seed {
		testkit.SeedTopicUsageOwners(t, h.Store.DB())
	}
	testkit.ConnectorsSingle(h.JSONL.Path).Write(t, h.StateDir)
	testkit.VisibilityEmpty().Write(t, h.StateDir)
	testkit.TopicsConfigAllPlanted().Write(t, h.StateDir)

	ctx := context.Background()
	topicsConfig, err := config.ReadTopicsConfig(h.StateDir)
	if err != nil {
		t.Fatalf("ReadTopicsConfig: %v", err)
	}
	dep, err := core.ResolveTopicDeploymentStateDir(ctx, h.StateDir)
	if err != nil {
		t.Fatalf("ResolveTopicDeploymentStateDir: %v", err)
	}
	dep = dep.LoadAdminSecret(h.StateDir)
	dep.Clock = h.JSONL.Clock
	if dep.Kind != core.DeploymentConnector || dep.AdminSecret.State() != config.AdminSecretPresent {
		t.Fatalf("premise: deployment kind %q, admin secret state %v; want a connector deployment with a present admin secret", dep.Kind, dep.AdminSecret.State())
	}

	rig := &topicClosureRig{stateDir: h.StateDir, store: h.Store, fault: testkit.NewDBFault(t, h.Store.DB()), admin: w.AdminSecret, caps: testkit.TopicsConfigPlantedCaps()}
	rt := &serve.Runtime{
		Store:        h.Store,
		Deployment:   dep,
		TopicsConfig: topicsConfig,
		// As RunE binds it: the availability probes' database probe, here
		// over the fault's handle on every call.
		TopicDatabaseProbe: func(ctx context.Context) bool {
			rig.probes++
			p := &availability.Probes{DB: rig.fault.DB(), Timeout: testkit.ProbeBackstopTimeout}
			return p.ProbeDB(ctx).Up
		},
	}
	rig.runtime = rt
	rig.deps = buildMCPDeps(rt, nil, io.Discard, false, nil)
	return rig
}

// callers are the three callers the probe-down case covers, each with the
// owner it names (the admin and an undeclared caller; the owner itself names
// none).
func (r *topicClosureRig) callers(bot testkit.TopicUsageSeed) []struct {
	name string
	req  core.TopicRequest
} {
	return []struct {
		name string
		req  core.TopicRequest
	}{
		{"admin naming an owner", core.TopicRequest{Caller: core.DeclareCaller(r.admin.Reveal()), Owner: bot.Owner, OwnerSupplied: true}},
		{"owner", core.TopicRequest{Caller: core.DeclareCaller(bot.Owner)}},
		{"undeclared caller", core.TopicRequest{}},
	}
}

func (r *topicClosureRig) want(seed testkit.TopicUsageSeed) core.TopicUsageResult {
	return core.TopicUsageResult{
		TopicsUsed: seed.Usage.TopicsUsed, TopicsLimit: r.caps.MaxTopics,
		ValuesUsed: seed.Usage.ValuesUsed, ValuesLimit: r.caps.MaxValues,
		BytesUsed: seed.Usage.BytesUsed, BytesLimit: r.caps.MaxStorageBytes,
	}
}

func TestServeTopicClosure_DatabaseProbeDown(t *testing.T) {
	rig := newTopicClosureRig(t)
	bot := testkit.TopicUsageBotOne
	rig.fault.SetDown(true)
	ctx := context.Background()
	for _, c := range rig.callers(bot) {
		t.Run(c.name, func(t *testing.T) {
			res, err := rig.deps.TopicUsage(ctx, c.req)
			if !errors.Is(err, core.ErrTopicDatabaseUnavailable) {
				t.Fatalf("err = %v, result %+v; want core.ErrTopicDatabaseUnavailable", err, res)
			}
			var te *core.TopicError
			if !errors.As(err, &te) || te.Text() != core.TopicTextDatabaseUnavailable {
				t.Errorf("error text = %v; want %q", err, core.TopicTextDatabaseUnavailable)
			}
		})
	}

	t.Run("in-process MCP session, no port", func(t *testing.T) {
		session, closeFn, err := mcp.NewInProcess(ctx, rig.deps)
		if err != nil {
			t.Fatalf("NewInProcess: %v", err)
		}
		t.Cleanup(closeFn)
		res := callTopicTool(t, session)
		if !res.IsError || toolText(res) != core.TopicTextDatabaseUnavailable {
			t.Errorf("IsError=%v text %q; want the bare %q", res.IsError, toolText(res), core.TopicTextDatabaseUnavailable)
		}
	})
}

func TestServeTopicClosure_DatabaseProbeUp(t *testing.T) {
	rig := newTopicClosureRig(t)
	bot := testkit.TopicUsageBotOne
	ctx := context.Background()
	want := rig.want(bot)
	for _, c := range rig.callers(bot)[:2] {
		t.Run(c.name, func(t *testing.T) {
			got, err := rig.deps.TopicUsage(ctx, c.req)
			if err != nil {
				t.Fatalf("TopicUsage: %v", err)
			}
			if got != want {
				t.Errorf("usage = %+v; want %+v (the seeded figures against the topics.yaml snapshot's limits)", got, want)
			}
		})
	}
	t.Run("undeclared caller", func(t *testing.T) {
		_, err := rig.deps.TopicUsage(ctx, core.TopicRequest{})
		if !errors.Is(err, core.ErrTopicCallerIdentityRequired) {
			t.Errorf("err = %v; want core.ErrTopicCallerIdentityRequired", err)
		}
	})
	t.Run("in-process MCP session, no port", func(t *testing.T) {
		session, closeFn, err := mcp.NewInProcess(ctx, rig.deps)
		if err != nil {
			t.Fatalf("NewInProcess: %v", err)
		}
		t.Cleanup(closeFn)
		res := callTopicTool(t, session)
		if !res.IsError || toolText(res) != core.ErrTopicCallerIdentityRequired.Text() {
			t.Errorf("IsError=%v text %q; want the bare %q", res.IsError, toolText(res), core.ErrTopicCallerIdentityRequired.Text())
		}
	})
}

// TestServeTopicClosure_ProbeConsultedOnEveryCall: the probe is read on each
// call, so a database that goes down answers "database unavailable" on the
// next call and one that returns answers again on the next, with nothing
// cached between them.
func TestServeTopicClosure_ProbeConsultedOnEveryCall(t *testing.T) {
	rig := newTopicClosureRig(t)
	bot := testkit.TopicUsageBotOne
	ctx := context.Background()
	req := core.TopicRequest{Caller: core.DeclareCaller(bot.Owner)}
	for i, down := range []bool{false, true, false, true, true, false} {
		rig.fault.SetDown(down)
		before := rig.probes
		got, err := rig.deps.TopicUsage(ctx, req)
		if rig.probes != before+1 {
			t.Errorf("call %d: the probe ran %d time(s); want once", i, rig.probes-before)
		}
		if down {
			if !errors.Is(err, core.ErrTopicDatabaseUnavailable) {
				t.Errorf("call %d (down): err = %v; want core.ErrTopicDatabaseUnavailable", i, err)
			}
			continue
		}
		if err != nil || got != rig.want(bot) {
			t.Errorf("call %d (up): %+v, %v; want %+v", i, got, err, rig.want(bot))
		}
	}
}

// TestServeTopicClosure_Add: the add closure consults only the database
// probe. Down, every caller gets exactly "database unavailable"; up, an add
// is served with a model upgrade recorded in the database and none of the
// other probes built; the probe is read on every call; and an in-process
// MCP session answers an undeclared add with the bare identity refusal.
func TestServeTopicClosure_Add(t *testing.T) {
	first, second := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond
	owner := testkit.TopicUsageBotOne.Owner
	ctx := context.Background()

	t.Run("probe down", func(t *testing.T) {
		rig := newTopicClosureRigSeed(t, false)
		rig.fault.SetDown(true)
		for _, c := range []struct {
			name string
			req  core.TopicAddRequest
		}{
			{"admin naming an owner", rig.addAs(owner, first)},
			{"undeclared caller", testkit.CoreTopicAddRequest(core.CallerDeclaration{}, testkit.TopicAddKeys(1)[0], []byte(first))},
		} {
			res, err := rig.deps.TopicAdd(ctx, c.req)
			if !errors.Is(err, core.ErrTopicDatabaseUnavailable) {
				t.Errorf("%s: err = %v, result %+v; want core.ErrTopicDatabaseUnavailable", c.name, err, res)
			}
		}
	})

	t.Run("probe up, an upgrade recorded, no other probe", func(t *testing.T) {
		rig := newTopicClosureRigSeed(t, false)
		testkit.SeedUpgradeState(t, rig.store.DB(), 1, 3)
		before := rig.probes
		res, err := rig.deps.TopicAdd(ctx, rig.addAs(owner, first, second))
		if err != nil {
			t.Fatalf("TopicAdd: %v", err)
		}
		if want := testkit.TopicStoredOutcomes(2); !slices.Equal(res.Outcomes, want) {
			t.Errorf("result = %+v; want outcomes %v", res, want)
		}
		if rig.probes != before+1 {
			t.Errorf("the database probe ran %d time(s); want once", rig.probes-before)
		}
	})

	t.Run("the probe is consulted on every call", func(t *testing.T) {
		rig := newTopicClosureRigSeed(t, false)
		for i, down := range []bool{false, true, false, true, false} {
			rig.fault.SetDown(down)
			before := rig.probes
			_, err := rig.deps.TopicAdd(ctx, rig.addAs(owner, first))
			if rig.probes != before+1 {
				t.Errorf("call %d: the probe ran %d time(s); want once", i, rig.probes-before)
			}
			if down != errors.Is(err, core.ErrTopicDatabaseUnavailable) || (!down && err != nil) {
				t.Errorf("call %d (down %v): err = %v", i, down, err)
			}
		}
	})

	t.Run("in-process MCP session, undeclared caller", func(t *testing.T) {
		rig := newTopicClosureRigSeed(t, false)
		session, closeFn, err := mcp.NewInProcess(ctx, rig.deps)
		if err != nil {
			t.Fatalf("NewInProcess: %v", err)
		}
		t.Cleanup(closeFn)
		args := map[string]any{string(testkit.TopicParamKey): testkit.TopicAddKeys(1)[0], string(testkit.TopicParamValues): []string{first}}
		res, err := session.CallTool(ctx, &sdk.CallToolParams{Name: topicAddToolName(t), Arguments: args})
		if err != nil {
			t.Fatalf("CallTool transport error: %v", err)
		}
		if !res.IsError || toolText(res) != core.ErrTopicCallerIdentityRequired.Text() {
			t.Errorf("IsError=%v text %q; want the bare %q", res.IsError, toolText(res), core.ErrTopicCallerIdentityRequired.Text())
		}
	})
}

// readCalls are the four read closures called as caller, with owner named
// when supplied: each returns the error and whether the call delivered.
func (r *topicClosureRig) readCalls(caller core.CallerDeclaration, owner string, named bool) map[testkit.TopicOp]func(context.Context) (bool, error) {
	base := core.TopicRequest{Caller: caller, Owner: owner, OwnerSupplied: named}
	return map[testkit.TopicOp]func(context.Context) (bool, error){
		testkit.TopicOpGet: func(ctx context.Context) (bool, error) {
			res, err := r.deps.TopicGet(ctx, core.TopicGetRequest{TopicRequest: base, Key: testkit.TopicAddKeys(1)[0], KeySupplied: true})
			return res.Found, err
		},
		testkit.TopicOpList: func(ctx context.Context) (bool, error) {
			res, err := r.deps.TopicList(ctx, core.TopicListRequest{TopicRequest: base})
			return len(res.Results) > 0, err
		},
		testkit.TopicOpOwners: func(ctx context.Context) (bool, error) {
			res, err := r.deps.TopicOwners(ctx, core.TopicOwnersRequest{TopicRequest: core.TopicRequest{Caller: caller}})
			return len(res.Results) > 0, err
		},
		testkit.TopicOpSearch: func(ctx context.Context) (bool, error) {
			// A lexical search needs no embedder: only the probe is consulted.
			res, err := r.deps.TopicSearch(ctx, core.TopicSearchRequest{
				TopicRequest: base,
				Text:         testkit.TopicAddValueFirst, TextSupplied: true,
				Mode: core.TopicSearchModeLexical, ModeSupplied: true,
			})
			return len(res.Results) > 0, err
		},
	}
}

// TestServeTopicClosure_Reads: get, list and owners consult only the database
// probe, once per call.
func TestServeTopicClosure_Reads(t *testing.T) {
	first, second := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond
	owner := testkit.TopicUsageBotOne.Owner
	ctx := context.Background()
	ops := []testkit.TopicOp{testkit.TopicOpGet, testkit.TopicOpList, testkit.TopicOpOwners, testkit.TopicOpSearch}

	t.Run("probe down", func(t *testing.T) {
		rig := newTopicClosureRigSeed(t, false)
		rig.fault.SetDown(true)
		admin := core.DeclareCaller(rig.admin.Reveal())
		for name, calls := range map[string]map[testkit.TopicOp]func(context.Context) (bool, error){
			"admin naming an owner": rig.readCalls(admin, owner, true),
			"owner":                 rig.readCalls(core.DeclareCaller(owner), "", false),
			"undeclared caller":     rig.readCalls(core.CallerDeclaration{}, "", false),
		} {
			for _, op := range ops {
				if _, err := calls[op](ctx); !errors.Is(err, core.ErrTopicDatabaseUnavailable) {
					t.Errorf("%s %s: err = %v; want core.ErrTopicDatabaseUnavailable", name, op, err)
				}
			}
		}
		// Tier 2 precedes tier-5 mode validation: a browse-mode search with
		// the database down is the database refusal, as on the CLI.
		_, err := rig.deps.TopicSearch(ctx, core.TopicSearchRequest{
			TopicRequest: core.TopicRequest{Caller: admin, Owner: owner, OwnerSupplied: true},
			Text:         testkit.TopicAddValueFirst, TextSupplied: true,
			Mode: "browse", ModeSupplied: true,
		})
		if !errors.Is(err, core.ErrTopicDatabaseUnavailable) {
			t.Errorf("browse-mode search: err = %v; want core.ErrTopicDatabaseUnavailable", err)
		}
	})

	t.Run("probe up, an upgrade recorded, no other probe", func(t *testing.T) {
		rig := newTopicClosureRigSeed(t, false)
		if _, err := rig.deps.TopicAdd(ctx, rig.addAs(owner, first, second)); err != nil {
			t.Fatalf("seed add: %v", err)
		}
		testkit.SeedUpgradeState(t, rig.store.DB(), 1, 3)
		admin := core.DeclareCaller(rig.admin.Reveal())
		for _, op := range ops {
			calls := rig.readCalls(admin, owner, true)
			if op == testkit.TopicOpOwners {
				calls = rig.readCalls(admin, "", false)
			}
			before := rig.probes
			delivered, err := calls[op](ctx)
			if err != nil || !delivered {
				t.Errorf("%s: delivered %v, err %v; want what the add wrote", op, delivered, err)
			}
			if rig.probes != before+1 {
				t.Errorf("%s: the database probe ran %d time(s); want once", op, rig.probes-before)
			}
		}
	})

	t.Run("an undeclared caller gets the bare identity refusal", func(t *testing.T) {
		rig := newTopicClosureRigSeed(t, false)
		for op, call := range rig.readCalls(core.CallerDeclaration{}, "", false) {
			if _, err := call(ctx); !errors.Is(err, core.ErrTopicCallerIdentityRequired) {
				t.Errorf("%s: err = %v; want core.ErrTopicCallerIdentityRequired", op, err)
			}
		}
	})
}

// topicAddToolName is the add tool's MCP name, from testkit's name table.
func topicAddToolName(t *testing.T) string {
	t.Helper()
	return topicToolNameOf(t, testkit.TopicOpAdd)
}

// callTopicTool calls the Topic tool with no arguments over session. The
// tool's name is testkit's table's.
func callTopicTool(t *testing.T, session *mcp.InProcessSession) *sdk.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := session.CallTool(ctx, &sdk.CallToolParams{Name: topicToolName(t), Arguments: map[string]any{}})
	if err != nil {
		t.Fatalf("Topic CallTool transport error: %v", err)
	}
	return res
}

// addAs is an add request by admin as caller, to owner's Topic of key.
func (r *topicClosureRig) addAs(owner string, items ...string) core.TopicAddRequest {
	req := testkit.CoreTopicAddRequest(core.DeclareCaller(r.admin.Reveal()), testkit.TopicAddKeys(1)[0], testkit.TopicAddBytes(items...)...)
	req.Owner, req.OwnerSupplied = owner, true
	return req
}

func toolText(res *sdk.CallToolResult) string {
	if len(res.Content) == 0 {
		return ""
	}
	if tc, ok := res.Content[0].(*sdk.TextContent); ok {
		return tc.Text
	}
	return ""
}

// TestServeTopicClosure_RemoveDelete: the remove and delete closures consult
// only the database probe. Down, every caller gets exactly "database
// unavailable"; up, with a model upgrade recorded and none of the other probes
// built, a remove takes the value away (the last one deleting the Topic) and a
// delete takes the Topic, each reading the probe once per call; an undeclared
// caller gets the bare identity refusal.
func TestServeTopicClosure_RemoveDelete(t *testing.T) {
	first, second := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond
	owner := testkit.TopicUsageBotOne.Owner
	key := testkit.TopicAddKeys(1)[0]
	ctx := context.Background()
	asAdmin := func(r *topicClosureRig) core.TopicRequest {
		return core.TopicRequest{Caller: core.DeclareCaller(r.admin.Reveal()), Owner: owner, OwnerSupplied: true}
	}
	removeReq := func(r *topicClosureRig, items ...string) core.TopicRemoveRequest {
		req := testkit.CoreTopicRemoveRequest(core.DeclareCaller(r.admin.Reveal()), key, testkit.TopicAddBytes(items...)...)
		req.TopicRequest = asAdmin(r)
		return req
	}
	deleteReq := func(r *topicClosureRig) core.TopicDeleteRequest {
		req := testkit.CoreTopicDeleteRequest(core.DeclareCaller(r.admin.Reveal()), key)
		req.TopicRequest = asAdmin(r)
		return req
	}

	t.Run("probe down", func(t *testing.T) {
		rig := newTopicClosureRigSeed(t, false)
		rig.fault.SetDown(true)
		undeclaredRemove := testkit.CoreTopicRemoveRequest(core.CallerDeclaration{}, key, testkit.TopicAddBytes(first)...)
		undeclaredDelete := testkit.CoreTopicDeleteRequest(core.CallerDeclaration{}, key)
		if res, err := rig.deps.TopicRemove(ctx, removeReq(rig, first)); !errors.Is(err, core.ErrTopicDatabaseUnavailable) {
			t.Errorf("admin remove: err = %v, result %+v; want core.ErrTopicDatabaseUnavailable", err, res)
		}
		if res, err := rig.deps.TopicDelete(ctx, deleteReq(rig)); !errors.Is(err, core.ErrTopicDatabaseUnavailable) {
			t.Errorf("admin delete: err = %v, result %+v; want core.ErrTopicDatabaseUnavailable", err, res)
		}
		if _, err := rig.deps.TopicRemove(ctx, undeclaredRemove); !errors.Is(err, core.ErrTopicDatabaseUnavailable) {
			t.Errorf("undeclared remove: err = %v; want core.ErrTopicDatabaseUnavailable", err)
		}
		if _, err := rig.deps.TopicDelete(ctx, undeclaredDelete); !errors.Is(err, core.ErrTopicDatabaseUnavailable) {
			t.Errorf("undeclared delete: err = %v; want core.ErrTopicDatabaseUnavailable", err)
		}
	})

	t.Run("probe up, an upgrade recorded, no other probe", func(t *testing.T) {
		rig := newTopicClosureRigSeed(t, false)
		if _, err := rig.deps.TopicAdd(ctx, rig.addAs(owner, first, second)); err != nil {
			t.Fatalf("seed add: %v", err)
		}
		testkit.SeedUpgradeState(t, rig.store.DB(), 1, 3)

		before := rig.probes
		res, err := rig.deps.TopicRemove(ctx, removeReq(rig, first))
		if err != nil || !slices.Equal(res.Outcomes, testkit.TopicNotStoredOutcomes(1)) {
			t.Fatalf("remove one of two: %+v, %v; want not_stored", res, err)
		}
		if rig.probes != before+1 {
			t.Errorf("remove: the database probe ran %d time(s); want once", rig.probes-before)
		}
		res, err = rig.deps.TopicRemove(ctx, removeReq(rig, second))
		if err != nil {
			t.Fatalf("remove the last value: %+v, %v; want not_stored", res, err)
		}

		if _, err := rig.deps.TopicAdd(ctx, rig.addAs(owner, first, second)); err != nil {
			t.Fatalf("re-add: %v", err)
		}
		before = rig.probes
		del, err := rig.deps.TopicDelete(ctx, deleteReq(rig))
		if err != nil {
			t.Fatalf("delete: %+v, %v; want state absent", del, err)
		}
		if rig.probes != before+1 {
			t.Errorf("delete: the database probe ran %d time(s); want once", rig.probes-before)
		}
		if del, err = rig.deps.TopicDelete(ctx, deleteReq(rig)); err != nil || del.State != core.TopicStateAbsent {
			t.Errorf("second delete: %+v, %v; want state absent", del, err)
		}
	})

	t.Run("an undeclared caller gets the bare identity refusal", func(t *testing.T) {
		rig := newTopicClosureRigSeed(t, false)
		if _, err := rig.deps.TopicRemove(ctx, testkit.CoreTopicRemoveRequest(core.CallerDeclaration{}, key, testkit.TopicAddBytes(first)...)); !errors.Is(err, core.ErrTopicCallerIdentityRequired) {
			t.Errorf("remove: err = %v; want core.ErrTopicCallerIdentityRequired", err)
		}
		if _, err := rig.deps.TopicDelete(ctx, testkit.CoreTopicDeleteRequest(core.CallerDeclaration{}, key)); !errors.Is(err, core.ErrTopicCallerIdentityRequired) {
			t.Errorf("delete: err = %v; want core.ErrTopicCallerIdentityRequired", err)
		}
	})
}

func TestServeTopicClosure_Merge(t *testing.T) {
	rig := newTopicClosureRigSeed(t, false)
	ctx, cancel := context.WithTimeout(t.Context(), testkit.ProbeBackstopTimeout)
	defer cancel()
	req := testkit.CoreTopicMergeRequest(core.CallerDeclaration{}, testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written)
	rig.fault.SetDown(true)
	if _, err := rig.deps.TopicMerge(ctx, req); !errors.Is(err, core.ErrTopicDatabaseUnavailable) {
		t.Fatalf("database before identity: %v", err)
	}
	rig.fault.SetDown(false)
	if _, err := rig.deps.TopicMerge(ctx, req); !errors.Is(err, core.ErrTopicCallerIdentityRequired) {
		t.Fatalf("identity with readable database: %v", err)
	}
	req.Caller = core.DeclareCaller(rig.admin.Reveal())
	req.Owner = testkit.TopicUsageBotOne.Owner
	req.OwnerSupplied = true
	testkit.SeedUpgradeState(t, rig.store.DB(), 1, 3)
	if got, err := rig.deps.TopicMerge(ctx, req); err != nil || got.Outcome != core.TopicOutcomeNotFound {
		t.Fatalf("merge while upgrading: %+v, %v", got, err)
	}
	rig.fault.SetDown(true)
	if _, err := rig.deps.TopicMerge(ctx, req); !errors.Is(err, core.ErrTopicDatabaseUnavailable) {
		t.Fatalf("probe must be read on each merge: %v", err)
	}
}

func TestServeTopicClosure_SemanticProbeAndMissingEmbedder(t *testing.T) {
	rig := newTopicClosureRigSeed(t, false)
	e := testkit.TopicSemanticEmbedder(t)
	ctx := context.Background()
	p, err := e.Probe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	testkit.RecordTopicTx(t, rig.store)
	if err := rig.store.RecordTopicModelAtNormalStart(ctx, p.ModelID); err != nil {
		t.Fatal(err)
	}
	owner := testkit.TopicUsageBotOne.Owner
	if _, err := rig.deps.TopicAdd(ctx, rig.addAs(owner, testkit.TopicAddValueFirst)); err != nil {
		t.Fatal(err)
	}
	testkit.SeedTopicVectors(t, rig.store, owner, e, nil)
	up := true
	rig.runtime.Embedder = e
	rig.runtime.TopicEmbedderProbe = func(context.Context) bool { return up }
	search := buildTopicSearchClosure(rig.runtime, io.Discard, false)
	req := core.TopicSearchRequest{TopicRequest: core.TopicRequest{Caller: core.DeclareCaller(owner)}, Text: testkit.TopicSemanticQuery, TextSupplied: true}
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		req.Mode, req.ModeSupplied = mode, true
		up = true
		if p, err := search(ctx, req); err != nil || len(p.Results) != 1 {
			t.Fatalf("%s up: %+v %v", mode, p, err)
		}
		up = false
		if _, err := search(ctx, req); !errors.Is(err, core.ErrTopicEmbedderUnavailable) {
			t.Fatalf("%s down: %v", mode, err)
		}
		rig.runtime.Embedder = nil
		if _, err := buildTopicSearchClosure(rig.runtime, io.Discard, false)(ctx, req); !errors.Is(err, core.ErrTopicEmbedderUnavailable) {
			t.Fatalf("%s missing embedder: %v", mode, err)
		}
		rig.runtime.Embedder = e
	}
	req.Mode = core.TopicSearchModeLexical
	req.Text = testkit.TopicAddValueFirst
	if p, err := search(ctx, req); err != nil || len(p.Results) != 1 {
		t.Fatalf("lexical while probe down: %+v %v", p, err)
	}
	rig.fault.SetDown(true)
	req.Mode = core.TopicSearchModeSemantic
	if _, err := search(ctx, req); !errors.Is(err, core.ErrTopicDatabaseUnavailable) {
		t.Fatalf("database before embedder: %v", err)
	}
}

func TestServeTopicClosure_SemanticSwitchRetained(t *testing.T) {
	rig := newTopicClosureRigSeed(t, false)
	serve.WithSemanticSearch(false)(rig.runtime)
	t.Setenv(config.EmbedderEnvVar, "invalid-tier")
	t.Setenv(config.TEIEndpointEnvVar, ":invalid")
	owner := testkit.TopicUsageBotOne.Owner
	if _, err := rig.deps.TopicAdd(t.Context(), rig.addAs(owner, testkit.TopicAddValueFirst)); err != nil {
		t.Fatal(err)
	}
	search := buildTopicSearchClosure(rig.runtime, io.Discard, false)
	probes := 0
	rig.runtime.Embedder = testkit.TopicSemanticEmbedder(t)
	rig.runtime.TopicEmbedderProbe = func(context.Context) bool { probes++; return true }
	// Editing the file cannot change the accepted runtime choice.
	model, err := rig.runtime.Embedder.Probe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	testkit.WithSemanticSearchConfig(t, rig.stateDir, "on", model.ModelID)
	for _, mode := range []string{"", core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		req := core.TopicSearchRequest{TopicRequest: core.TopicRequest{Caller: core.DeclareCaller(owner)}, Text: testkit.TopicAddValueFirst, TextSupplied: true, Mode: mode, ModeSupplied: mode != ""}
		if res, err := search(t.Context(), req); !errors.Is(err, core.ErrTopicSemanticSearchOff) || err.Error() != core.TopicTextSemanticSearchOff || len(res.Results) != 0 {
			t.Fatalf("%s: %+v %v", mode, res, err)
		}
		req.Mode, req.ModeSupplied = core.TopicSearchModeLexical, true
		if res, err := search(t.Context(), req); err != nil || len(res.Results) != 1 {
			t.Fatalf("lexical: %+v %v", res, err)
		}
	}
	if probes != 0 {
		t.Fatalf("off probed %d times", probes)
	}
}
