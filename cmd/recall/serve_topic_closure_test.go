package main

// Serve's recall_topic_usage binding (buildMCPDeps' TopicUsage, which wraps
// buildTopicUsageClosure), run in process over a real store, the way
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
// The two surfaces' equivalence over a real serve, and the caller's header,
// are the acceptance suites'.

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/testkit"
)

// topicClosureRig is serve's Topic closure over a real store, with its
// database probe behind a fault.
type topicClosureRig struct {
	deps   mcp.Deps
	fault  *testkit.DBFault
	admin  testkit.TestSecret
	caps   testkit.TopicsCaps
	probes int
}

func newTopicClosureRig(t *testing.T) *topicClosureRig {
	t.Helper()
	isolate(t)
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	w.Setenv(t)
	h := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
	testkit.SeedTopicUsageOwners(t, h.Store.DB())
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

	rig := &topicClosureRig{fault: testkit.NewDBFault(t, h.Store.DB()), admin: w.AdminSecret, caps: testkit.TopicsConfigPlantedCaps()}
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

func toolText(res *sdk.CallToolResult) string {
	if len(res.Content) == 0 {
		return ""
	}
	if tc, ok := res.Content[0].(*sdk.TextContent); ok {
		return tc.Text
	}
	return ""
}
