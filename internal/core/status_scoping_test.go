package core_test

// Scope: caller-scoped status (status.go and
// audience.go) at the unit level: core.Status under the audience
// Deployment.StatusAudience builds over a store, asserted on the Go
// struct and raw serialized connector entries. The store holds the JSONL main
// fixture with every admin-only population, loaded and drained in process (testkit.Load with
// Options.JSONL), plus one included conversation that has not synced yet
// (no item, no ingest state, no snapshot). Deployments are resolved from
// the state directory's real config files, load the admin secret from
// the test's own secrets file, and measure freshness, lag and snapshot
// age on an injected clock (core.Deployment.Clock), never wall time.
//
//   - TestStatusScoping_CallerByStateTable: deployment state (enforced,
//     disabled, visibility.yaml missing, an invalid connectors.yaml, open
//     mode), each with and without an upgrade in progress, x caller class
//     (nothing declared, an unknown poster ID, a wrong admin secret, the
//     insecure admin secret a weak secrets file holds, a gone bot, an
//     accepted bot, an accepted human in human_callers, a bot that is a
//     member of nothing visible, admin). Every row checks the elements
//     every caller sees, then the caller block, the rows (which, and
//     whether they carry lag), the upgrade counts and the connector
//     entries' per-method request counts, against
//     expectations computed from fixture constants (the accepted posters'
//     visible sets through testkit.CallerRosterEntry): refused and
//     undeclared callers get no row, no count and no lag; accepted
//     callers their visible rows only, with the zero-count warning only
//     at zero; admin every row with lag, the counts (upgrade and
//     request counts), Tenant and purge; every
//     caller the connector entries' state, rate-limited flag, thread
//     windows, rescan window and period; no audience, admin included,
//     receives the retired dm_list_warning key, even as null or empty.
//     Disabled-mode non-admin gets every row without lag, counts or poster IDs, with the identity
//     enforced mode would give; open mode omits Credentials, Tenant and
//     purge and keeps the provider's other fields.
//     The provider axis also carries the outages: the
//     embedder down (plain and probe-timeout reason), the database down,
//     and the database or an upgrade with the embedder down, each
//     aggregated by availability.Aggregate. Every row checks the
//     served-modes element: exactly browse and lexical, for every caller
//     class, in a connector deployment (enforced, disabled, or without
//     visibility.yaml) whose embedder alone is down, and absent in every
//     other on-state row. Off retains its block for every tier, including
//     open and zero audiences, and serves browse and lexical unless DB or
//     upgrade refuses. The provider's embedder-only fact comes back cleared.
//     Catch-Up counts follow the same audience rule, including the zero
//     audience; a non-admin read followed by admin reuses the provider and
//     must retain its original counts, Credentials, Tenant and nested purge
//     data. Withheld counts are zero in memory.
//   - TestStatusScoping_AdminRowsAndAges: each admin row's columns against
//     the durable state read through the store's own primitives (an
//     included conversation with an ingest error and one with a failed
//     snapshot attempt among them), and lag and snapshot age on the
//     injected clock: exact whole seconds, null lag with no stored item,
//     and a century-old newest item reported uncapped.
//   - TestStatusScoping_RowReadFailure: a status whose row read fails
//     (an unreadable table, a closed store) answers with no row for every
//     audience, never more, and a declared caller whose resolution cannot
//     complete reads not_recognized.
//   - TestStatusScoping_TopicsBlockByStateAndRoster, _TopicsBlockIndependentOfCallerBlock
//     and _TopicsBlockReadFailure: the Topic block, over a
//     Topic fixture (topics_identity_test.go's), per Topic deployment state
//     x roster caller, its independence from the caller block, and a failed,
//     panicking, overrunning or cancelled read omitting it while the status
//     answers (the seam, core.SetTopicsStatusHook).
//
// Not here: other on-state zero audiences, audiences built with no store and the
// provider-shape variants of the upgrade redaction
// (visibility_test.go, TestVisibility_StatusTable); the row reader's
// restriction and empty-set rule (internal/store/conversation_status_test.go);
// the other JSON key sets, rendering and cross-surface parity (internal/availability,
// cmd/recall and test/acceptance).
//
// Helpers use the SS suffix. visStatusProviderV, visStatusBlocksV,
// visUpgradeStatusV and statusJSONV are shared from visibility_test.go,
// resolveCLID from deployment_test.go.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

// statusFixtureSS is the loaded state directory.
type statusFixtureSS struct {
	h *testkit.Handle
	// included are the refs of every conversation the instance includes,
	// sorted bytewise: the main fixture's and emptyRef.
	included []string
	// emptyRef is the included conversation that has not synced yet.
	emptyRef string
}

// loadStatusFixtureSS loads the fixture. The extra conversation is
// included the way a cycle's listing includes one
// (SyncIncludedConversations with the main fixture's conversations),
// before its first sync. The never-snapshotted admin-only conversation
// has stored items but is not included.
func loadStatusFixtureSS(t *testing.T) *statusFixtureSS {
	t.Helper()
	ctx := context.Background()
	h := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}, AdminOnly: testkit.AllAdminOnlyPopulations})
	h.JSONL.DrainQueues(t)
	if h.JSONL.InstanceName != testkit.JSONLInstance {
		t.Fatalf("premise: the JSONL instance is %q, want %q", h.JSONL.InstanceName, testkit.JSONLInstance)
	}

	var ds []store.ConversationDescriptor
	fx := &statusFixtureSS{h: h, emptyRef: testkit.JSONLConversationRef(testkit.ContractConversationNativeOther)}
	for _, c := range testkit.JSONLExpectedConversations {
		ds = append(ds, store.ConversationDescriptor{Instance: testkit.JSONLInstance, NativeID: c.ID, Name: c.Name, Kind: string(c.Kind)})
		fx.included = append(fx.included, testkit.JSONLConversationRef(c.ID))
	}
	ds = append(ds, store.ConversationDescriptor{Instance: testkit.JSONLInstance, NativeID: testkit.ContractConversationNativeOther, Kind: string(ingest.ConversationPublicChannel)})
	fx.included = append(fx.included, fx.emptyRef)
	slices.Sort(fx.included)
	if err := h.Store.SyncIncludedConversations(ctx, testkit.JSONLInstance, ds); err != nil {
		t.Fatalf("SyncIncludedConversations: %v", err)
	}

	never, err := h.Store.GetConversation(ctx, testkit.JSONLConversationRef(testkit.JSONLNeverSnapshottedConversation))
	if err != nil || never.Included {
		t.Fatalf("premise: the never-snapshotted conversation is %+v (%v), want stored and not included", never, err)
	}
	if n := len(itemsOfSS(t, h.Store, testkit.JSONLNeverSnapshottedConversation)); n == 0 {
		t.Fatal("premise: the never-snapshotted conversation has no stored item")
	}
	if n := len(itemsOfSS(t, h.Store, testkit.ContractConversationNativeOther)); n != 0 {
		t.Fatalf("premise: the not-yet-synced conversation has %d stored item(s)", n)
	}
	return fx
}

// itemsOfSS is every stored item of the JSONL instance's conversation
// native.
func itemsOfSS(t *testing.T, s *store.Store, native string) []time.Time {
	t.Helper()
	items, err := s.ListItems(context.Background(), store.ListFilter{Source: testkit.JSONLInstance, Scope: native})
	if err != nil {
		t.Fatalf("ListItems(%s): %v", native, err)
	}
	out := make([]time.Time, 0, len(items))
	for _, it := range items {
		out = append(out, it.Timestamp)
	}
	return out
}

// statusSecretsSS are the test's secrets: the strong admin secret, a weak
// one (the insecure state: a poster-ID-shaped value, so declaring it
// reaches poster resolution), and another strong value (a wrong secret).
type statusSecretsSS struct {
	strong, weak *testkit.WrittenSecrets
	wrong        testkit.TestSecret
}

func newStatusSecretsSS(t *testing.T) statusSecretsSS {
	t.Helper()
	strong := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	return statusSecretsSS{
		strong: strong,
		weak:   testkit.WriteSecretsFile(t, testkit.SecretsFixture{AdminSecret: testkit.NewWeakSecret(t, testkit.WeakSecretPosterID)}),
		wrong:  testkit.NewWrongSecret(t, strong.AdminSecret),
	}
}

// all is every secret, for the no-secret check.
func (s statusSecretsSS) all() []testkit.TestSecret {
	return []testkit.TestSecret{s.strong.AdminSecret, s.weak.AdminSecret, s.wrong}
}

// The accepted posters of the enforced and disabled states, each a roster
// entry whose visible set testkit computes from fixture constants.
var (
	// statusBotSS is bot one: channel one and the DM.
	statusBotSS = testkit.RosterBotFresh
	// statusHumanSS is the human, listed in human_callers and denied the
	// group DM: every main fixture conversation but that one.
	statusHumanSS = testkit.CallerRosterEntry{Name: "accepted human", Poster: testkit.JSONLPosterID(testkit.JSONLHuman),
		HumanCaller: true, Denies: []string{testkit.JSONLNoBotConversation}}
	// statusNothingSS is bot two denied channel two, its one membership:
	// an accepted bot that is a member of nothing visible.
	statusNothingSS = testkit.CallerRosterEntry{Name: "member-of-nothing bot", Poster: testkit.JSONLPosterID(testkit.JSONLBotTwo),
		Denies: []string{testkit.JSONLChannelTwo}}
)

// statusVisibilitySS is the visibility.yaml of the enforced and disabled
// states: every accepted poster's entries, with enforce as given.
func statusVisibilitySS(name string, enforce bool) testkit.VisibilityFixture {
	spec := testkit.VisibilitySpec{Enforce: testkit.JSONLBool(enforce)}
	for _, e := range []testkit.CallerRosterEntry{statusBotSS, statusHumanSS, statusNothingSS} {
		es := e.VisibilitySpec()
		spec.Grants = append(spec.Grants, es.Grants...)
		spec.Denies = append(spec.Denies, es.Denies...)
		spec.HumanCallers = append(spec.HumanCallers, es.HumanCallers...)
	}
	return testkit.VisibilityPresent(name, spec)
}

// statusStateSS is one deployment state: the deployment with the strong
// admin secret loaded, and the same with the weak one.
type statusStateSS struct {
	name     string
	d        core.Deployment
	insecure core.Deployment
	// mode, warnings and problem are what every caller must see; problem
	// is the config problem's code, "" for none.
	mode     availability.DeploymentMode
	warnings []string
	problem  string
}

// Deployment states of the table.
const (
	stEnforcedSS    = "enforced"
	stDisabledSS    = "disabled"
	stMissingSS     = "visibility.yaml missing"
	stConfigErrorSS = "invalid connectors.yaml"
	stOpenSS        = "open"
)

// statesSS resolves every state of the table against fx, with clock as
// each deployment's clock, then leaves the strong secrets file in the
// process environment.
func (fx *statusFixtureSS) statesSS(t *testing.T, sec statusSecretsSS, clock core.Clock) []statusStateSS {
	t.Helper()
	conn := testkit.ConnectorsSingle(fx.h.JSONL.Path)
	load := func(dir string) (core.Deployment, core.Deployment) {
		t.Helper()
		sec.weak.Setenv(t)
		insecure := resolveCLID(t, dir).LoadAdminSecret(dir)
		sec.strong.Setenv(t)
		d := resolveCLID(t, dir).LoadAdminSecret(dir)
		d.Clock, insecure.Clock = clock, clock
		return d, insecure
	}
	resolve := func(c testkit.ConnectorsFixture, v testkit.VisibilityFixture) (core.Deployment, core.Deployment) {
		t.Helper()
		c.Write(t, fx.h.StateDir)
		v.Write(t, fx.h.StateDir)
		return load(fx.h.StateDir)
	}
	var states []statusStateSS
	add := func(st statusStateSS, kind core.DeploymentKind, missing, disabled bool) {
		t.Helper()
		for _, d := range []core.Deployment{st.d, st.insecure} {
			if d.Kind != kind || d.VisibilityConfigMissing != missing || d.EnforcementDisabled() != disabled {
				t.Fatalf("premise: %s resolved to {%q, missing %v, disabled %v}, want {%q, %v, %v}",
					st.name, d.Kind, d.VisibilityConfigMissing, d.EnforcementDisabled(), kind, missing, disabled)
			}
		}
		if kind != core.DeploymentOpen && (st.d.AdminSecret.State() != config.AdminSecretPresent || st.insecure.AdminSecret.State() != config.AdminSecretInsecure) {
			t.Fatalf("premise: %s loaded admin secrets %q and %q, want present and insecure", st.name, st.d.AdminSecret.State(), st.insecure.AdminSecret.State())
		}
		states = append(states, st)
	}

	d, insecure := resolve(conn, statusVisibilitySS("status-enforced", true))
	add(statusStateSS{name: stEnforcedSS, d: d, insecure: insecure, mode: availability.ModeEnforced}, core.DeploymentConnector, false, false)
	d, insecure = resolve(conn, statusVisibilitySS("status-disabled", false))
	add(statusStateSS{name: stDisabledSS, d: d, insecure: insecure, mode: availability.ModeDisabled, warnings: []string{core.DisabledModeWarning}},
		core.DeploymentConnector, false, true)
	d, insecure = resolve(conn, testkit.VisibilityAbsent())
	add(statusStateSS{name: stMissingSS, d: d, insecure: insecure, mode: availability.ModeEnforced, problem: availability.ConfigProblemVisibilityConfigMissing},
		core.DeploymentConnector, true, false)
	d, insecure = resolve(testkit.ConnectorsInvalidUnknownKey(), statusVisibilitySS("status-config-error", true))
	add(statusStateSS{name: stConfigErrorSS, d: d, insecure: insecure, mode: availability.ModeUndetermined, problem: config.ConnectorsConfigUnknownKey.Code()},
		core.DeploymentConfigError, false, false)

	// Open mode cannot be resolved over this database (its instance data
	// needs its connectors.yaml), so it is resolved from an empty state
	// directory; its status reads nothing from the store it is given.
	openDir := t.TempDir()
	testkit.ConnectorsEmpty().Write(t, openDir)
	testkit.VisibilityEmpty().Write(t, openDir)
	d, insecure = load(openDir)
	add(statusStateSS{name: stOpenSS, d: d, insecure: insecure}, core.DeploymentOpen, false, false)

	conn.Write(t, fx.h.StateDir)
	statusVisibilitySS("status-enforced", true).Write(t, fx.h.StateDir)
	return states
}

// ---------------------------------------------------------------------------
// Caller classes
// ---------------------------------------------------------------------------

// statusClassSS is one caller class.
type statusClassSS struct {
	name    string
	declare func(sec statusSecretsSS) core.CallerDeclaration
	// insecure runs the class in the state's deployment whose admin
	// secret is insecure.
	insecure bool
	admin    bool
	// accepted is the accepted poster's roster entry; nil for any other
	// class.
	accepted *testkit.CallerRosterEntry
}

func declarePosterSS(id string) func(statusSecretsSS) core.CallerDeclaration {
	return func(statusSecretsSS) core.CallerDeclaration { return core.DeclareCaller(id) }
}

// statusClassesSS are the caller classes of the table.
func statusClassesSS() []statusClassSS {
	return []statusClassSS{
		{name: "nothing declared", declare: func(statusSecretsSS) core.CallerDeclaration { return core.CallerDeclaration{} }},
		{name: "unknown poster ID", declare: declarePosterSS(testkit.CallerUnknownPosterID)},
		{name: "wrong admin secret", declare: func(s statusSecretsSS) core.CallerDeclaration { return core.DeclareCaller(s.wrong.Reveal()) }},
		{name: "insecure admin secret declared", insecure: true,
			declare: func(s statusSecretsSS) core.CallerDeclaration { return core.DeclareCaller(s.weak.AdminSecret.Reveal()) }},
		{name: "gone bot", declare: declarePosterSS(testkit.JSONLPosterID(testkit.JSONLGoneBot))},
		{name: "accepted bot", declare: declarePosterSS(statusBotSS.Poster), accepted: &statusBotSS},
		{name: "accepted human in human_callers", declare: declarePosterSS(statusHumanSS.Poster), accepted: &statusHumanSS},
		{name: "member-of-nothing bot", declare: declarePosterSS(statusNothingSS.Poster), accepted: &statusNothingSS},
		{name: "admin", admin: true,
			declare: func(s statusSecretsSS) core.CallerDeclaration {
				return core.DeclareCaller(s.strong.AdminSecret.Reveal())
			}},
	}
}

// statusExpectSS is what one (state, class) row must see.
type statusExpectSS struct {
	// open: the provider's status exactly, nothing added.
	open bool
	// caller is the caller block's state; poster the accepted poster.
	caller availability.CallerState
	poster *testkit.CallerRosterEntry
	// rows are the refs of the rows shown, in order.
	rows []string
	// admin: rows carry lag, and the upgrade counts are kept.
	admin bool
}

// expectSS is the rule for class c in state st.
func (fx *statusFixtureSS) expectSS(st statusStateSS, c statusClassSS) statusExpectSS {
	if st.name == stOpenSS {
		return statusExpectSS{open: true}
	}
	if c.admin {
		return statusExpectSS{caller: availability.CallerAdmin, rows: fx.included, admin: true}
	}
	// The identity enforced mode gives: missing, not recognized, or the
	// accepted poster. Without visibility.yaml or under a config error no
	// declaration is accepted.
	e := statusExpectSS{caller: availability.CallerNotRecognized}
	switch {
	case c.name == "nothing declared":
		e.caller = availability.CallerMissing
	case c.accepted != nil && (st.name == stEnforcedSS || st.name == stDisabledSS):
		e.caller, e.poster = availability.CallerAccepted, c.accepted
	}
	switch {
	case st.name == stDisabledSS:
		e.rows = fx.included
	case e.poster != nil:
		for _, native := range e.poster.VisibleConversations() {
			e.rows = append(e.rows, testkit.JSONLConversationRef(native))
		}
		slices.Sort(e.rows)
	}
	return e
}

// posterNameSS is the poster's current name in the fixture.
func posterNameSS(t *testing.T, posterID string) string {
	t.Helper()
	for _, p := range testkit.JSONLExpectedPosters {
		if testkit.JSONLPosterID(p.ID) == posterID {
			return p.CurrentName
		}
	}
	t.Fatalf("premise: %s is no fixture poster", posterID)
	return ""
}

// rowRefsSS is the refs of st's rows, in order.
func rowRefsSS(st availability.Status) []string {
	var out []string
	for _, c := range st.Conversations {
		out = append(out, c.Ref)
	}
	return out
}

// ---------------------------------------------------------------------------
// The table
// ---------------------------------------------------------------------------

// TestStatusScoping_CallerByStateTable: deployment state x upgrade x
// caller class (see the file comment). Rows run in sequence: the states'
// deployments load the admin secret from the test's own secrets files.
func TestStatusScoping_CallerByStateTable(t *testing.T) {
	ctx := context.Background()
	fx := loadStatusFixtureSS(t)
	sec := newStatusSecretsSS(t)
	states := fx.statesSS(t, sec, fx.h.JSONL.Clock)

	// Premises: the accepted posters' visible sets differ from one
	// another and from every row, and one is empty, so a scoping that
	// ignored the caller would fail rows.
	for _, e := range []testkit.CallerRosterEntry{statusBotSS, statusHumanSS} {
		if n := len(e.VisibleConversations()); n == 0 || n >= len(fx.included) {
			t.Fatalf("premise: %s sees %d of %d conversations", e.Name, n, len(fx.included))
		}
	}
	if slices.Equal(statusBotSS.VisibleConversations(), statusHumanSS.VisibleConversations()) || len(statusNothingSS.VisibleConversations()) != 0 {
		t.Fatalf("premise: visible sets %v, %v and %v", statusBotSS.VisibleConversations(), statusHumanSS.VisibleConversations(), statusNothingSS.VisibleConversations())
	}

	// adminRows are the enforced admin's rows by ref: the accepted
	// columns every other audience's row must equal, less lag.
	enforced := states[0]
	adminStatus := core.Status(ctx, nil, enforced.d.StatusAudience(ctx, fx.h.Store, core.DeclareCaller(sec.strong.AdminSecret.Reveal())))
	adminRows := map[string]availability.ConversationStatus{}
	for _, c := range adminStatus.Conversations {
		adminRows[c.Ref] = c
	}
	if got := rowRefsSS(adminStatus); !slices.Equal(got, fx.included) {
		t.Fatalf("premise: the enforced admin's rows are %v, want every included conversation %v", got, fx.included)
	}

	upgrades := []struct {
		name string
		st   func() availability.Status
	}{
		{"no upgrade", func() availability.Status {
			return visStatusBlocksV(availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateOperational},
			})
		}},
		{"upgrade in progress", visUpgradeStatusV},
		{"catch-up in progress", func() availability.Status {
			st := visStatusBlocksV(availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateOperational},
			})
			st.CatchUp = &availability.CatchUpProgress{InProgress: true, Done: 5, Total: 12}
			return st
		}},
		// the outages around the embedder-only one.
		{"embedder down", modeStatusAggregatedSS(true, availability.ProbeResult{Reason: availability.ReasonEmbedderDown}, false)},
		{"embedder probe timeout", modeStatusAggregatedSS(true,
			availability.ProbeResult{Reason: availability.FormatTimeoutReason(availability.ReasonEmbedderDown, availability.DefaultProbeTimeout)}, false)},
		{"database down", modeStatusAggregatedSS(false, availability.ProbeResult{Up: true}, false)},
		{"database and embedder down", modeStatusAggregatedSS(false, availability.ProbeResult{Reason: availability.ReasonEmbedderDown}, false)},
		{"upgrade and embedder down", modeStatusAggregatedSS(true, availability.ProbeResult{Reason: availability.ReasonEmbedderDown}, true)},
		{"semantic search off", modeStatusAggregatedSS(true, availability.ProbeResult{}, false, true)},
		{"off database down", modeStatusAggregatedSS(false, availability.ProbeResult{}, false, true)},
		{"off upgrade", modeStatusAggregatedSS(true, availability.ProbeResult{}, true, true)},
	}
	// The zero audience retains metadata while withholding admin data.
	for _, up := range upgrades {
		prov := &visStatusProviderV{st: withConnectorHealthSS(up.st())}
		t.Run("zero audience/"+up.name, func(t *testing.T) {
			got := core.Status(ctx, prov, core.StatusAudience{})
			if !reflect.DeepEqual(got.SemanticSearch, prov.st.SemanticSearch) || !slices.Equal(got.QueryModesServed, modeStatusWantServedSS(stOpenSS, prov.st)) {
				t.Fatalf("zero audience lost off metadata: %+v", got)
			}
			assertUpgradeSS(t, got, prov.st, false)
			assertAdminOnlyConnectorFieldsSS(t, got, prov.st, false)
			admin := core.Status(ctx, prov, enforced.d.StatusAudience(ctx, fx.h.Store, core.DeclareCaller(sec.strong.AdminSecret.Reveal())))
			assertAdminOnlyConnectorFieldsSS(t, admin, withConnectorHealthSS(up.st()), true)
			if fresh := withConnectorHealthSS(up.st()); !reflect.DeepEqual(prov.st, fresh) {
				t.Fatal("zero-audience scoping changed the provider's status")
			}
		})
	}

	for _, st := range states {
		for _, up := range upgrades {
			for _, c := range statusClassesSS() {
				t.Run(st.name+"/"+up.name+"/"+c.name, func(t *testing.T) {
					d := st.d
					if c.insecure {
						d = st.insecure
					}
					prov := &visStatusProviderV{st: withConnectorHealthSS(up.st())}
					got := core.Status(ctx, prov, d.StatusAudience(ctx, fx.h.Store, c.declare(sec)))
					want := fx.expectSS(st, c)
					if !want.admin {
						// Reuse this exact provider after redaction, including in
						// config-problem states where admin classification wins.
						adminDeployment := st.d
						if want.open {
							adminDeployment = enforced.d
						}
						admin := core.Status(ctx, prov, adminDeployment.StatusAudience(ctx, fx.h.Store, core.DeclareCaller(sec.strong.AdminSecret.Reveal())))
						assertCatchUpSS(t, admin, prov.st, true)
						assertAdminOnlyConnectorFieldsSS(t, admin, prov.st, true)
					}
					if fresh := withConnectorHealthSS(up.st()); !reflect.DeepEqual(prov.st, fresh) {
						t.Fatalf("scoping changed the provider's status\n got: %s\nwant: %s", statusJSONV(t, prov.st), statusJSONV(t, fresh))
					}
					testkit.AssertNoSecrets(t, "status", []byte(statusJSONV(t, got)), sec.all()...)
					// the served-modes element, then the
					// provider's embedder-only fact, which Status consumes and
					// returns cleared; the comparisons below are against the
					// provider's status without it.
					if wantServed := modeStatusWantServedSS(st.name, prov.st); !slices.Equal(got.QueryModesServed, wantServed) {
						t.Errorf("served modes %q, want %q", got.QueryModesServed, wantServed)
					}
					if got.EmbedderOnlyOutage {
						t.Errorf("Status returned the embedder-only fact set, want it cleared")
					}
					if !reflect.DeepEqual(got.SemanticSearch, prov.st.SemanticSearch) {
						t.Errorf("semantic search %+v, want the provider's %+v", got.SemanticSearch, prov.st.SemanticSearch)
					}
					prov.st.EmbedderOnlyOutage = false
					if want.open {
						prov.st.QueryModesServed = modeStatusWantServedSS(st.name, prov.st)
						assertAdminOnlyConnectorFieldsSS(t, got, prov.st, false)
						expected := prov.st
						expected.Connectors = slices.Clone(prov.st.Connectors)
						for i := range expected.Connectors {
							expected.Connectors[i].Credentials = nil
							expected.Connectors[i].TenantID = ""
							expected.Connectors[i].CutoverPurge = nil
						}
						if !reflect.DeepEqual(got, expected) {
							t.Errorf("open-mode status differs beyond admin-only fields\n got: %s\nwant: %s", statusJSONV(t, got), statusJSONV(t, expected))
						}
						return
					}
					assertEveryCallerSS(t, got, prov.st, st, d)
					assertCallerBlockSS(t, got, want)
					assertRowsSS(t, got, want, adminRows)
					assertUpgradeSS(t, got, prov.st, want.admin)
					assertAdminOnlyConnectorFieldsSS(t, got, prov.st, want.admin)
				})
			}
		}
	}
}

// assertEveryCallerSS checks the elements every caller sees: the path
// states, the supervisor block, per-instance health and the upgrade
// in-progress flag as the provider reported them, and the state's mode,
// warnings, config problem and admin-secret state.
func assertEveryCallerSS(t *testing.T, got, prov availability.Status, st statusStateSS, d core.Deployment) {
	t.Helper()
	if got.Query.State != prov.Query.State || got.Ingest.State != prov.Ingest.State {
		t.Errorf("path states {%q, %q}, want the provider's {%q, %q}", got.Query.State, got.Ingest.State, prov.Query.State, prov.Ingest.State)
	}
	if !reflect.DeepEqual(got.Supervisor, prov.Supervisor) || !reflect.DeepEqual(withoutAdminOnlySS(got.Connectors), withoutAdminOnlySS(prov.Connectors)) {
		t.Errorf("supervisor %+v and connectors %+v, want the provider's %+v and %+v (Credentials, Tenant and purge aside)", got.Supervisor, got.Connectors, prov.Supervisor, prov.Connectors)
	}
	if (got.Upgrade == nil) != (prov.Upgrade == nil) || (got.Upgrade != nil && got.Upgrade.InProgress != prov.Upgrade.InProgress) {
		t.Errorf("upgrade %+v, want the provider's in-progress flag (%+v)", got.Upgrade, prov.Upgrade)
	}
	if got.Mode != st.mode || !slices.Equal(got.ModeWarnings, st.warnings) {
		t.Errorf("mode %q with warnings %q, want %q with %q", got.Mode, got.ModeWarnings, st.mode, st.warnings)
	}
	var problem string
	if got.ConfigProblem != nil {
		problem = got.ConfigProblem.Problem
	}
	if problem != st.problem || !reflect.DeepEqual(got.ConfigProblem, d.StatusConfigProblem()) {
		t.Errorf("config problem %+v, want code %q (%+v)", got.ConfigProblem, st.problem, d.StatusConfigProblem())
	}
	wantSecret := availability.AdminSecretPresent
	if d.AdminSecret.State() == config.AdminSecretInsecure {
		wantSecret = availability.AdminSecretInsecure
	}
	if got.AdminSecret == nil || got.AdminSecret.State != wantSecret {
		t.Errorf("admin secret %+v, want state %q", got.AdminSecret, wantSecret)
	}
}

// assertCallerBlockSS checks the caller block: its state, and for an
// accepted poster its ID, current name, the number of rows shown, and the
// warning exactly when that number is 0. No other state has a poster part.
func assertCallerBlockSS(t *testing.T, got availability.Status, want statusExpectSS) {
	t.Helper()
	if got.Caller == nil {
		t.Fatalf("no caller block, want %q", want.caller)
	}
	if got.Caller.State != want.caller {
		t.Errorf("caller state %q, want %q", got.Caller.State, want.caller)
	}
	if want.poster == nil {
		if got.Caller.CallerPoster != nil {
			t.Errorf("caller block of a %q caller carries a poster part %+v", want.caller, *got.Caller.CallerPoster)
		}
		return
	}
	name := posterNameSS(t, want.poster.Poster)
	wantPoster := availability.CallerPoster{PosterID: want.poster.Poster, Name: &name, VisibleConversations: len(want.rows)}
	if len(want.rows) == 0 {
		wantPoster.Warning = availability.ZeroVisibleConversationsWarning
	}
	if got.Caller.CallerPoster == nil || !reflect.DeepEqual(*got.Caller.CallerPoster, wantPoster) {
		t.Errorf("caller poster part %+v, want %+v", got.Caller.CallerPoster, wantPoster)
	}
	if got.Caller.CallerPoster != nil && got.Caller.CallerPoster.VisibleConversations != len(got.Conversations) {
		t.Errorf("visible-conversation count %d, but %d row(s) shown", got.Caller.CallerPoster.VisibleConversations, len(got.Conversations))
	}
}

// assertRowsSS checks that exactly the expected rows are shown, in ref
// order, each with the admin row's columns, and lag on admin's alone.
func assertRowsSS(t *testing.T, got availability.Status, want statusExpectSS, adminRows map[string]availability.ConversationStatus) {
	t.Helper()
	if refs := rowRefsSS(got); !slices.Equal(refs, want.rows) {
		t.Errorf("rows %v, want %v", refs, want.rows)
	}
	for _, c := range got.Conversations {
		if (c.Lag != nil) != want.admin {
			t.Errorf("row %s carries lag: %v, want %v", c.Ref, c.Lag != nil, want.admin)
		}
		wantRow := adminRows[c.Ref]
		if !want.admin {
			wantRow.Lag = nil
		}
		if !reflect.DeepEqual(c, wantRow) {
			t.Errorf("row %s\n got: %+v\nwant: %+v", c.Ref, c, wantRow)
		}
	}
}

// assertUpgradeSS checks the upgrade counts: with counts kept, the
// provider's block and reasons exactly; otherwise the block holds
// in_progress alone and an upgrade reason is the bare one, while any
// other reason is the provider's.
func assertUpgradeSS(t *testing.T, got, prov availability.Status, counts bool) {
	t.Helper()
	assertCatchUpSS(t, got, prov, counts)
	wantUp, wantQ, wantI := prov.Upgrade, prov.Query.Reason, prov.Ingest.Reason
	if !counts && prov.Upgrade != nil {
		wantUp = &availability.UpgradeProgress{InProgress: prov.Upgrade.InProgress, CountsWithheld: true}
		wantQ, wantI = availability.ReasonUpgradeInProgress, availability.ReasonUpgradeInProgress
	}
	if !reflect.DeepEqual(got.Upgrade, wantUp) {
		t.Errorf("upgrade %+v, want %+v", got.Upgrade, wantUp)
	}
	if got.Query.Reason != wantQ || got.Ingest.Reason != wantI {
		t.Errorf("reasons {%q, %q}, want {%q, %q}", got.Query.Reason, got.Ingest.Reason, wantQ, wantI)
	}
}

// Check in-memory withholding as well as keys: hidden numeric data must not
// survive even when the serializer would keep it off the wire.
func assertCatchUpSS(t *testing.T, got, prov availability.Status, counts bool) {
	t.Helper()
	want := prov.CatchUp
	keys := testkit.CatchUpProgressKeys
	if !counts && want != nil {
		want = &availability.CatchUpProgress{InProgress: want.InProgress, CountsWithheld: true}
		keys = testkit.CatchUpProgressKeysRedacted
	}
	if !reflect.DeepEqual(got.CatchUp, want) {
		t.Fatalf("Catch-Up = %+v, want %+v", got.CatchUp, want)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal([]byte(statusJSONV(t, got)), &top); err != nil {
		t.Fatal(err)
	}
	block, present := top[testkit.StatusFieldCatchUp]
	if present != (want != nil) {
		t.Fatalf("Catch-Up JSON present = %v, want %v", present, want != nil)
	}
	if !present {
		return
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(block, &fields); err != nil {
		t.Fatal(err)
	}
	var gotKeys []string
	for key := range fields {
		gotKeys = append(gotKeys, key)
	}
	slices.Sort(gotKeys)
	wantKeys := slices.Clone(keys)
	slices.Sort(wantKeys)
	if !slices.Equal(gotKeys, wantKeys) {
		t.Fatalf("Catch-Up keys = %v, want %v", gotKeys, wantKeys)
	}
}

// modeStatusAggregatedSS is a provider status Aggregate computes, with
// the supervisor and connector blocks: the database up or down as given,
// the embedder as given, the chunker and ingest source up, and an upgrade with
// counts in progress when upgrading.
func modeStatusAggregatedSS(dbUp bool, embedder availability.ProbeResult, upgrading bool, semanticOff ...bool) func() availability.Status {
	return func() availability.Status {
		db := availability.ProbeResult{Up: true}
		if !dbUp {
			db.Reason = availability.ReasonDatabaseUnavailable
			db.Up = false
		}
		var up availability.UpgradeProbeResult
		if upgrading {
			up.Row = availability.UpgradeStateRow{InProgress: true, Done: visUpgradeDoneV, Total: visUpgradeTotalV}
		}
		ok := availability.ProbeResult{Up: true}
		return visStatusBlocksV(availability.Aggregate(db, embedder, ok, ok, up, semanticOff...))
	}
}

// modeStatusWantServedSS is the served-modes element state stName must
// show over the provider's status prov: browse and lexical in a connector
// deployment (enforced, disabled, or without visibility.yaml) while the
// provider reports the embedder alone down, or in every deployment when
// operational and off; nil (absent) otherwise.
func modeStatusWantServedSS(stName string, prov availability.Status) []string {
	if prov.SemanticSearch != nil && prov.Query.State == availability.StateOperational {
		return testkit.StatusQueryModesServedOff
	}
	switch stName {
	case stEnforcedSS, stDisabledSS, stMissingSS:
		if prov.EmbedderOnlyOutage {
			return testkit.StatusQueryModesServedDegraded
		}
	}
	return nil
}

// withConnectorHealthSS returns st with its connector entries (a copy)
// carrying the request-accounting fields: the rate-limited flag, the
// thread windows and the rescan window and period every caller
// sees, and the Credentials with per-method request counts
// and purge refusal/completion details that only admin sees.
func withConnectorHealthSS(st availability.Status) availability.Status {
	conns := make([]availability.ConnectorStatus, len(st.Connectors))
	copy(conns, st.Connectors)
	for i := range conns {
		conns[i].RateLimited = true
		conns[i].ThreadHorizon, conns[i].ThreadRereadWindow = "2160h0m0s", "720h0m0s"
		conns[i].RescanWindow, conns[i].RescanPeriod = "168h0m0s", "15m0s"
		fixture := testkit.CredentialStatusFixtures()[0].Want
		conns[i].Credentials = fixture.Credentials
		if i == 0 {
			conns[i].TenantID = testkit.StatusTenantID
			conns[i].CutoverPurge = &availability.ConnectorCutoverPurgeStatus{
				State: testkit.CutoverPurgeStatePending,
				Note:  "would delete all 19 stored conversations; check the Readers' workspace",
			}
		} else {
			conns[i].CutoverPurge = &availability.ConnectorCutoverPurgeStatus{
				State: testkit.CutoverPurgeStateDone, Conversations: new(int64(19)),
				CompletedAt: new(time.Date(2026, 3, 4, 12, 1, 2, 0, time.UTC)),
			}
		}
		conns[i].CredentialCount, conns[i].CredentialsFailing = fixture.CredentialCount, fixture.CredentialsFailing
	}
	st.Connectors = conns
	return st
}

// withoutAdminOnlySS returns a copy of conns without Credentials, Tenant or purge.
func withoutAdminOnlySS(conns []availability.ConnectorStatus) []availability.ConnectorStatus {
	out := make([]availability.ConnectorStatus, len(conns))
	copy(out, conns)
	for i := range out {
		out[i].Credentials = nil
		out[i].TenantID = ""
		out[i].CutoverPurge = nil
	}
	return out
}

// assertAdminOnlyConnectorFieldsSS checks Credentials, Tenant and purge
// withholding and the exact connector key set on the serialized status, so no
// audience can receive a retired warning key that typed decoding would ignore.
func assertAdminOnlyConnectorFieldsSS(t *testing.T, got, prov availability.Status, admin bool) {
	t.Helper()
	if len(got.Connectors) != len(prov.Connectors) || len(prov.Connectors) == 0 {
		t.Fatalf("premise: %d connector entries, want the provider's %d (at least one)", len(got.Connectors), len(prov.Connectors))
	}
	whole := statusJSONV(t, got)
	var top map[string]json.RawMessage
	if err := json.Unmarshal([]byte(whole), &top); err != nil {
		t.Fatal(err)
	}
	var entries []json.RawMessage
	if err := json.Unmarshal(top[testkit.StatusFieldConnectors], &entries); err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(prov.Connectors) {
		t.Fatalf("serialized connector count = %d, want %d", len(entries), len(prov.Connectors))
	}
	for i, c := range got.Connectors {
		want := prov.Connectors[i].Credentials
		if !admin {
			want = nil
		}
		if !reflect.DeepEqual(c.Credentials, want) {
			t.Errorf("connector %s Credentials %+v, want %+v", c.Name, c.Credentials, want)
		}
		raw := entries[i]
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(raw, &fields); err != nil {
			t.Fatal(err)
		}
		for _, retired := range []string{testkit.ConnectorFieldRequestCounts, "dm_list_warning"} {
			if _, present := fields[retired]; present {
				t.Fatalf("connector %s has retired key %q", c.Name, retired)
			}
		}
		// withConnectorHealthSS supplies a succeeded, rate-limited entry
		// with Slack settings and Credential counts for every audience.
		keys := testkit.ConnectorKeysSlackRateLimited
		if admin {
			keys = testkit.ConnectorKeysSlackRateLimitedAdmin
			if prov.Connectors[i].TenantID != "" {
				keys = testkit.ConnectorKeysWithTenant(keys)
			}
		}
		wantKeys := slices.Clone(keys)
		var gotKeys []string
		for key := range fields {
			gotKeys = append(gotKeys, key)
		}
		slices.Sort(gotKeys)
		slices.Sort(wantKeys)
		if !slices.Equal(gotKeys, wantKeys) {
			t.Fatalf("connector %s keys = %v, want %v", c.Name, gotKeys, wantKeys)
		}
		if _, present := fields[testkit.ConnectorFieldCredentials]; present != admin {
			t.Fatalf("connector %s credentials present = %t, admin = %t", c.Name, present, admin)
		}
		wantPurge := prov.Connectors[i].CutoverPurge
		if !admin {
			wantPurge = nil
		}
		if _, present := fields[testkit.ConnectorFieldCutoverPurge]; present != (wantPurge != nil) || !reflect.DeepEqual(c.CutoverPurge, wantPurge) {
			t.Fatalf("connector %s purge = %+v, present = %t; want %+v", c.Name, c.CutoverPurge, present, wantPurge)
		}
		if !admin {
			for _, detail := range []string{testkit.ConnectorFieldCutoverPurge, testkit.CutoverPurgeFieldCompletedAt, prov.Connectors[i].CutoverPurge.Note} {
				if detail != "" && strings.Contains(whole, detail) {
					t.Fatal("non-admin status leaks a purge field or refusal note")
				}
			}
		}
		wantTenant := prov.Connectors[i].TenantID
		if !admin {
			wantTenant = ""
		}
		if _, present := fields[testkit.ConnectorFieldTenantID]; present != (wantTenant != "") || c.TenantID != wantTenant {
			t.Fatalf("connector %s Tenant = %q, present = %t; want %q", c.Name, c.TenantID, present, wantTenant)
		}
		if string(fields[testkit.ConnectorFieldCredentialCount]) != "3" || string(fields[testkit.ConnectorFieldCredentialsFailing]) != "1" {
			t.Fatalf("connector %s lost aggregate counts: %s", c.Name, raw)
		}
		if !admin {
			if bytes.Contains(raw, []byte(testkit.StatusTenantID)) {
				t.Fatal("non-admin connector leaks the Tenant")
			}
			for _, credential := range prov.Connectors[i].Credentials {
				for _, detail := range []string{credential.Key, credential.PosterID, credential.DuplicateOf, credential.NeededScope} {
					if detail != "" && bytes.Contains(raw, []byte(detail)) {
						t.Fatalf("non-admin connector %s leaks a Credential detail", c.Name)
					}
				}
			}
			if bytes.Contains(raw, []byte(testkit.CredentialFieldRequestCounts)) {
				t.Fatalf("non-admin connector %s leaks request counts", c.Name)
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Admin rows, lag and snapshot age
// ---------------------------------------------------------------------------

// TestStatusScoping_AdminRowsAndAges: admin's rows, column by column,
// equal the durable state read through the store's own primitives, and
// lag and snapshot age are measured on the deployment's clock in whole
// seconds, truncated: exact at an instant 1.5 s past a whole second, null
// lag for the conversation with no stored item, and, a century after the
// newest item, the full age, past any 32-bit cap. Channel two carries an
// ingest error and the DM a failed snapshot attempt after its successful
// one, so the error columns and a failed snapshot result are read too.
func TestStatusScoping_AdminRowsAndAges(t *testing.T) {
	ctx := context.Background()
	fx := loadStatusFixtureSS(t)
	sec := newStatusSecretsSS(t)
	s := fx.h.Store
	if err := s.RecordIngestError(ctx, testkit.JSONLConversationRef(testkit.JSONLChannelTwo), string(ingest.ClassRateLimited)); err != nil {
		t.Fatalf("RecordIngestError: %v", err)
	}
	if err := s.RecordMembershipFailure(ctx, testkit.JSONLConversationRef(testkit.JSONLDM), string(ingest.ClassConversationUnavailable), fx.h.JSONL.Clock.Now()); err != nil {
		t.Fatalf("RecordMembershipFailure: %v", err)
	}

	// newest is each conversation's newest stored item, from the store.
	newest := map[string]time.Time{}
	var latest time.Time
	for _, c := range testkit.JSONLExpectedConversations {
		ts := itemsOfSS(t, s, c.ID)
		if len(ts) == 0 {
			t.Fatalf("premise: conversation %s has no stored item", c.ID)
		}
		n := slices.MaxFunc(ts, func(a, b time.Time) int { return a.Compare(b) })
		newest[testkit.JSONLConversationRef(c.ID)] = n
		if n.After(latest) {
			latest = n
		}
	}

	base := latest.Add(time.Hour + 1500*time.Millisecond)
	century := latest.AddDate(100, 0, 0)
	for _, tc := range []struct {
		name string
		now  time.Time
		// lag is each conversation's expected lag at now; ages are
		// checked against the stored snapshot times the same way.
		lag func(ref string) int64
	}{
		{"an hour and 1.5 s after the newest item", base, func(ref string) int64 {
			// Stored timestamps are whole seconds: the 0.5 s past the
			// whole second is truncated.
			return int64(time.Hour/time.Second) + 1 + int64(latest.Sub(newest[ref])/time.Second)
		}},
		{"a century after the newest item", century, func(ref string) int64 {
			return int64(century.Sub(newest[ref]) / time.Second)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			states := fx.statesSS(t, sec, testkit.NewTestClock(tc.now))
			got := core.Status(ctx, nil, states[0].d.StatusAudience(ctx, s, core.DeclareCaller(sec.strong.AdminSecret.Reveal())))
			if refs := rowRefsSS(got); !slices.Equal(refs, fx.included) {
				t.Fatalf("admin rows %v, want %v", refs, fx.included)
			}
			for _, c := range got.Conversations {
				want := durableRowSS(t, s, c.Ref, tc.now)
				if c.Ref == fx.emptyRef {
					want.Lag = &availability.ConversationLag{}
				} else {
					lag := tc.lag(c.Ref)
					want.Lag = &availability.ConversationLag{Seconds: &lag}
					if tc.now.Equal(century) && lag <= math.MaxInt32 {
						t.Fatalf("premise: the century lag %d fits in 32 bits", lag)
					}
				}
				if !reflect.DeepEqual(c, want) {
					t.Errorf("row %s\n got: %s\nwant: %s", c.Ref, rowJSONSS(t, c), rowJSONSS(t, want))
				}
			}
		})
	}
}

// durableRowSS is ref's row as the store's own primitives hold it, with
// the snapshot age at now and no lag.
func durableRowSS(t *testing.T, s *store.Store, ref string, now time.Time) availability.ConversationStatus {
	t.Helper()
	ctx := context.Background()
	conv, err := s.GetConversation(ctx, ref)
	if err != nil {
		t.Fatalf("GetConversation(%s): %v", ref, err)
	}
	strp := func(v string) *string {
		if v == "" {
			return nil
		}
		return &v
	}
	timep := func(v time.Time) *time.Time {
		if v.IsZero() {
			return nil
		}
		return &v
	}
	row := availability.ConversationStatus{
		Ref:         ref,
		Name:        strp(conv.Name),
		Kind:        conv.Kind,
		Backfill:    availability.BackfillInProgress,
		StoredCount: int64(len(itemsOfSS(t, s, conv.NativeID))),
		Snapshot:    availability.ConversationSnapshot{Result: availability.SnapshotNever},
	}
	ing, err := s.GetIngestState(ctx, ref)
	switch {
	case err == nil:
		if ing.BackfillComplete {
			row.Backfill = availability.BackfillComplete
		}
		row.LastSyncAt, row.ErrorClass, row.FetchedCount = timep(ing.LastSuccessfulSyncAt), strp(ing.LastErrorClass), ing.FetchedCount
	case !errors.Is(err, store.ErrNotFound):
		t.Fatalf("GetIngestState(%s): %v", ref, err)
	}
	snap, err := s.GetMembershipSnapshot(ctx, ref)
	switch {
	case err == nil:
		row.Snapshot.Result = availability.SnapshotFailed
		if snap.LastAttemptOK {
			row.Snapshot.Result = availability.SnapshotOK
		}
		row.Snapshot.ErrorClass, row.Snapshot.LastAttemptAt = strp(snap.LastErrorClass), timep(snap.LastAttemptAt)
		if !snap.LastSuccessfulAt.IsZero() {
			complete, age := snap.Complete, int64(now.Sub(snap.LastSuccessfulAt)/time.Second)
			row.Snapshot.LastSuccessfulAt, row.Snapshot.Complete, row.Snapshot.AgeSeconds = timep(snap.LastSuccessfulAt), &complete, &age
		}
	case !errors.Is(err, store.ErrNotFound):
		t.Fatalf("GetMembershipSnapshot(%s): %v", ref, err)
	}
	return row
}

// rowJSONSS is a row as the surfaces encode it, for failure output.
func rowJSONSS(t *testing.T, c availability.ConversationStatus) string {
	t.Helper()
	return statusJSONV(t, availability.Status{Conversations: []availability.ConversationStatus{c}})
}

// ---------------------------------------------------------------------------
// Row read failure
// ---------------------------------------------------------------------------

// TestStatusScoping_RowReadFailure: when the row read fails, every
// audience that would see rows gets none, never more, and status still
// answers. With the ingest-state table unreadable, caller resolution
// still completes, so an accepted bot keeps its caller block, with the
// count of the rows shown (0) and the zero-count warning. With the store
// closed, resolution fails too, so a declared non-admin reads
// not_recognized (in disabled mode as in enforced mode) and only admin and
// the undeclared caller keep their own block. The Topic block follows: a
// closed store gives none, while a row-read failure alone keeps admin's and
// the accepted bot's (a caller that declares nothing has none).
func TestStatusScoping_RowReadFailure(t *testing.T) {
	ctx := context.Background()
	fx := loadStatusFixtureSS(t)
	sec := newStatusSecretsSS(t)
	states := fx.statesSS(t, sec, fx.h.JSONL.Clock)
	enforced, disabled := states[0], states[1]
	if enforced.name != stEnforcedSS || disabled.name != stDisabledSS {
		t.Fatalf("premise: states %q and %q", enforced.name, disabled.name)
	}
	admin := core.DeclareCaller(sec.strong.AdminSecret.Reveal())
	bot := core.DeclareCaller(statusBotSS.Poster)

	closed, err := store.Open(fx.h.StateDir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	if err := closed.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	type caseSS struct {
		name   string
		d      core.Deployment
		decl   core.CallerDeclaration
		caller availability.CallerState
		// topics is the block the caller keeps: "" for none, "admin", "owner".
		topics string
	}
	run := func(t *testing.T, s *store.Store, cases []caseSS) {
		t.Helper()
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				got := core.Status(ctx, &visStatusProviderV{st: visUpgradeStatusV()}, c.d.StatusAudience(ctx, s, c.decl))
				if len(got.Conversations) != 0 {
					t.Errorf("a failed row read shows %d row(s): %v", len(got.Conversations), rowRefsSS(got))
				}
				if got.Caller == nil || got.Caller.State != c.caller {
					t.Fatalf("caller block %+v, want state %q", got.Caller, c.caller)
				}
				if p := got.Caller.CallerPoster; p != nil && (p.VisibleConversations != 0 || p.Warning != availability.ZeroVisibleConversationsWarning) {
					t.Errorf("caller poster part %+v, want count 0 with the zero-count warning", *p)
				}
				switch {
				case c.topics == "" && got.Topics != nil:
					t.Errorf("topics block %+v, want none", got.Topics)
				case c.topics == "admin" && (got.Topics == nil || got.Topics.Admin == nil || got.Topics.Owner != nil):
					t.Errorf("topics block %+v, want admin's block", got.Topics)
				case c.topics == "owner" && (got.Topics == nil || got.Topics.Owner == nil || got.Topics.Admin != nil):
					t.Errorf("topics block %+v, want the owner block", got.Topics)
				}
				if c.caller != availability.CallerAdmin && (got.Upgrade == nil || !got.Upgrade.CountsWithheld) {
					t.Errorf("upgrade %+v, want the counts withheld", got.Upgrade)
				}
			})
		}
	}

	t.Run("closed store", func(t *testing.T) {
		run(t, closed, []caseSS{
			{"enforced/admin", enforced.d, admin, availability.CallerAdmin, ""},
			{"enforced/accepted bot", enforced.d, bot, availability.CallerNotRecognized, ""},
			{"disabled/nothing declared", disabled.d, core.CallerDeclaration{}, availability.CallerMissing, ""},
			{"disabled/accepted bot", disabled.d, bot, availability.CallerNotRecognized, ""},
		})
	})

	// Rename the ingest-state table out of the row read's way; caller
	// resolution never reads it.
	if _, err := fx.h.Store.DB().ExecContext(ctx, `ALTER TABLE conversation_ingest_state RENAME TO conversation_ingest_state_hidden`); err != nil {
		t.Fatalf("rename the ingest-state table: %v", err)
	}
	if _, err := fx.h.Store.ConversationStatusRows(ctx, store.Unrestricted()); err == nil {
		t.Fatal("premise: the row read succeeds without the ingest-state table")
	}
	t.Run("ingest-state table unreadable", func(t *testing.T) {
		run(t, fx.h.Store, []caseSS{
			{"enforced/admin", enforced.d, admin, availability.CallerAdmin, "admin"},
			{"enforced/accepted bot", enforced.d, bot, availability.CallerAccepted, "owner"},
			{"disabled/nothing declared", disabled.d, core.CallerDeclaration{}, availability.CallerMissing, ""},
			{"disabled/accepted bot", disabled.d, bot, availability.CallerAccepted, "owner"},
		})
	})
}

// ---------------------------------------------------------------------------
// The Topic block (status_topics.go)
// ---------------------------------------------------------------------------

// topicsWorldSS is a Topic fixture whose owners hold values through core's
// add: figures are each seeded owner's expected owner block, pending admin's
// expected total. No embedding model is recorded, so every live value is
// pending and not yet searchable, and none awaits a re-embed.
type topicsWorldSS struct {
	fx      *topicFixtureTI
	figures map[string]availability.TopicsOwnerStatus
	pending int64
}

// seedTopicsWorldSS seeds every named owner (seedReadsTI: each with its own
// number of Topics and values) and states its figures from the store's usage
// read, which the status block's usage figures must equal.
func seedTopicsWorldSS(t *testing.T, fx *topicFixtureTI) topicsWorldSS {
	t.Helper()
	w := topicsWorldSS{fx: fx, figures: map[string]availability.TopicsOwnerStatus{}}
	seen := map[availability.TopicsOwnerStatus]bool{}
	for _, rs := range seedReadsTI(t, fx, fx.enforcedTI(t)) {
		u, err := fx.h.Store.TopicUsage(context.Background(), rs.owner)
		if err != nil {
			t.Fatalf("TopicUsage(%s): %v", rs.owner, err)
		}
		var values int64
		for _, vs := range rs.values {
			values += int64(len(vs))
		}
		if u.TopicsUsed != int64(len(rs.keys)) || u.ValuesUsed != values {
			t.Fatalf("premise: owner %s holds %+v, seeded %d Topics and %d values", rs.owner, u, len(rs.keys), values)
		}
		f := availability.TopicsOwnerStatus{TopicsUsed: u.TopicsUsed, ValuesUsed: u.ValuesUsed, BytesUsed: u.BytesUsed, NotYetSearchable: u.ValuesUsed}
		if seen[f] {
			t.Fatalf("premise: two owners hold the figures %+v, so a block of another owner would pass", f)
		}
		seen[f] = true
		w.figures[rs.owner] = f
		w.pending += u.ValuesUsed
	}
	return w
}

// topicsProviderSS is a provider status with the blocks every caller sees.
func topicsProviderSS() *visStatusProviderV {
	return &visStatusProviderV{st: visStatusBlocksV(availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateOperational},
	})}
}

// wantTopicsSS is the Topic block exp earns in state s: an owner's own
// figures (zero for an owner with no record) or admin's totals, in a
// connector deployment, and admin's alone under a config error; nothing in
// open mode, for the unresolved deployment, or for a refused caller.
func (w topicsWorldSS) wantTopicsSS(s testkit.TopicDeploymentState, exp testkit.TopicExpectation) *availability.TopicsStatus {
	if s == testkit.TopicStateOpen || s == testkit.TopicStateUnresolved {
		return nil
	}
	switch exp.Outcome {
	case testkit.TopicOwner:
		f := w.figures[exp.Owner]
		return &availability.TopicsStatus{Owner: &f}
	case testkit.TopicAdmin:
		return &availability.TopicsStatus{Admin: &availability.TopicsAdminStatus{Pending: w.pending}}
	}
	return nil
}

// topicsStatusFailingSS is the status under aud's deployment with the Topic
// block's read made to fail: everything but the block.
func topicsStatusFailingSS(ctx context.Context, p *visStatusProviderV, d core.Deployment, s *store.Store, decl core.CallerDeclaration) availability.Status {
	restore := core.SetTopicsStatusHook(func(context.Context) error { return errors.New("injected Topic status failure") })
	defer restore()
	return core.Status(ctx, p, d.StatusAudience(ctx, s, decl))
}

// TestStatusScoping_TopicsBlockByStateAndRoster: every Topic deployment
// state x every caller of the read-path roster, over owners that hold values
// through core: an accepted owner's status carries its own figures (usage
// counters from the store's read; every value not yet searchable), admin's
// the totals (under a config error too), and open mode, the unresolved
// deployment and every refused or undeclared caller no block. An accepted
// owner with no record reads zeros and the status creates no owner. Beyond the
// block, the status equals the one with the block's read failed (the block
// is the only difference, so it never changes another element), no secret
// reaches it, and open mode's status is the provider's exactly.
func TestStatusScoping_TopicsBlockByStateAndRoster(t *testing.T) {
	ctx := context.Background()
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	open := loadOpenTopicFixtureTI(t, secrets)
	w := seedTopicsWorldSS(t, fx)
	ownersBefore := fx.h.Store.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM topic_owners`)
	var before int64
	if err := ownersBefore.Scan(&before); err != nil || before != int64(len(w.figures)) {
		t.Fatalf("premise: %d owner record(s) (%v), want the %d seeded", before, err, len(w.figures))
	}

	for _, s := range testkit.TopicDeploymentStates {
		for _, e := range slices.Concat(testkit.CallerRoster, testkit.CallerRosterNotRecognized) {
			t.Run(s.String()+"/"+e.Name, func(t *testing.T) {
				sfx, d := fx.stateTI(t, s, e, open)
				decl := secrets.declareCV(e)
				prov := topicsProviderSS()
				got := core.Status(ctx, prov, d.StatusAudience(ctx, sfx.h.Store, decl))
				want := w.wantTopicsSS(s, e.TopicExpectation(s))
				if !reflect.DeepEqual(got.Topics, want) {
					t.Errorf("topics block %s, want %s", statusJSONV(t, availability.Status{Topics: got.Topics}), statusJSONV(t, availability.Status{Topics: want}))
				}
				testkit.AssertNoSecrets(t, "status", []byte(statusJSONV(t, got)), secrets.admin, secrets.wrong)

				without := got
				without.Topics = nil
				if failed := topicsStatusFailingSS(ctx, topicsProviderSS(), d, sfx.h.Store, decl); !reflect.DeepEqual(without, failed) {
					t.Errorf("the status beyond the block\n got: %s\nwant: %s", statusJSONV(t, without), statusJSONV(t, failed))
				}
				if s == testkit.TopicStateOpen && !reflect.DeepEqual(got, topicsProviderSS().st) {
					t.Errorf("open-mode status differs from the provider's\n got: %s", statusJSONV(t, got))
				}
			})
		}
	}

	var after int64
	if err := fx.h.Store.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM topic_owners`).Scan(&after); err != nil || after != before {
		t.Errorf("owner records after every status: %d (%v), want the %d seeded: status creates none", after, err, before)
	}
}

// TestStatusScoping_TopicsBlockIndependentOfCallerBlock: the Topic block
// follows the Topic classification and the caller block the personas one,
// and neither changes the other. Without visibility.yaml the caller block
// says not_recognized for the accepted bot, which still reads its own
// figures; a bot whose snapshots went stale is accepted with no visible
// conversation (the zero-count warning) and still reads them; and under a
// config error admin reads the totals beside the config problem.
func TestStatusScoping_TopicsBlockIndependentOfCallerBlock(t *testing.T) {
	ctx := context.Background()
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	w := seedTopicsWorldSS(t, fx)
	bot := testkit.RosterBotFresh
	own := w.figures[bot.Poster]

	status := func(t *testing.T, s testkit.TopicDeploymentState, e testkit.CallerRosterEntry) availability.Status {
		t.Helper()
		sfx, d := fx.stateTI(t, s, e, nil)
		return core.Status(ctx, topicsProviderSS(), d.StatusAudience(ctx, sfx.h.Store, secrets.declareCV(e)))
	}
	wantOwner := &availability.TopicsStatus{Owner: &own}

	t.Run("visibility.yaml missing: not_recognized and its own figures", func(t *testing.T) {
		got := status(t, testkit.TopicStateVisibilityMissing, bot)
		if got.Caller == nil || got.Caller.State != availability.CallerNotRecognized {
			t.Fatalf("caller block %+v, want not_recognized", got.Caller)
		}
		if !reflect.DeepEqual(got.Topics, wantOwner) {
			t.Errorf("topics block %+v, want %+v", got.Topics, wantOwner)
		}
	})
	t.Run("stale snapshots: accepted with no visible conversation and its own figures", func(t *testing.T) {
		got := status(t, testkit.TopicStateEnforced, testkit.RosterBotStale)
		if got.Caller == nil || got.Caller.State != availability.CallerAccepted || got.Caller.CallerPoster == nil ||
			got.Caller.CallerPoster.VisibleConversations != 0 || got.Caller.CallerPoster.Warning != availability.ZeroVisibleConversationsWarning {
			t.Fatalf("caller block %+v, want accepted with the zero-count warning", got.Caller)
		}
		if !reflect.DeepEqual(got.Topics, wantOwner) {
			t.Errorf("topics block %+v, want %+v", got.Topics, wantOwner)
		}
	})
	t.Run("config error: admin's totals beside the config problem", func(t *testing.T) {
		got := status(t, testkit.TopicStateConfigError, testkit.RosterAdmin)
		if got.Caller == nil || got.Caller.State != availability.CallerAdmin || got.ConfigProblem == nil || got.Mode != availability.ModeUndetermined {
			t.Fatalf("status caller %+v, config problem %+v, mode %q, want admin under an undetermined config error", got.Caller, got.ConfigProblem, got.Mode)
		}
		if want := (&availability.TopicsStatus{Admin: &availability.TopicsAdminStatus{Pending: w.pending}}); !reflect.DeepEqual(got.Topics, want) {
			t.Errorf("topics block %+v, want %+v", got.Topics, want)
		}
	})
}

// TestStatusScoping_TopicsBlockReadFailure: a Topic block whose read fails
// (an error, a panic, a read that outlives the probe deadline whether it
// honours its context or not, a cancelled caller, and a Topic table that
// cannot be read) is omitted, for the owner and for admin alike: the status
// still answers, with every other element what it is when the read succeeds,
// and an overrunning read ends the call at the probe deadline.
func TestStatusScoping_TopicsBlockReadFailure(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	seedTopicsWorldSS(t, fx)
	timeout := availability.DefaultProbeTimeout

	audiences := []testkit.CallerRosterEntry{testkit.RosterBotFresh, testkit.RosterAdmin}
	type faultSS struct {
		name string
		// hook is the read hook; nil leaves the read alone.
		hook func(t *testing.T) func(ctx context.Context) error
		// overrun: the call ends at the probe deadline, not before it.
		overrun bool
		// cancelled: the caller's context is cancelled, so the rest of the
		// status (its rows) is not compared.
		cancelled bool
	}
	faults := []faultSS{
		{name: "error", hook: func(*testing.T) func(context.Context) error {
			return func(context.Context) error { return errors.New("injected Topic status failure") }
		}},
		{name: "panic", hook: func(*testing.T) func(context.Context) error {
			return func(context.Context) error { panic("injected Topic status panic") }
		}},
		{name: "overrun honouring its context", overrun: true, hook: func(*testing.T) func(context.Context) error {
			return func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		}},
		{name: "overrun ignoring its context", overrun: true, hook: func(t *testing.T) func(context.Context) error {
			release := make(chan struct{})
			t.Cleanup(func() { close(release) })
			return func(context.Context) error { <-release; return nil }
		}},
		{name: "caller cancelled", cancelled: true, hook: func(*testing.T) func(context.Context) error {
			return func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		}},
	}

	for _, e := range audiences {
		sfx, d := fx.stateTI(t, testkit.TopicStateEnforced, e, nil)
		decl := secrets.declareCV(e)
		base := core.Status(context.Background(), topicsProviderSS(), d.StatusAudience(context.Background(), sfx.h.Store, decl))
		if base.Topics == nil {
			t.Fatalf("premise: %s reads no Topic block with the read succeeding", e.Name)
		}
		wantRest := base
		wantRest.Topics = nil

		for _, f := range faults {
			t.Run(e.Name+"/"+f.name, func(t *testing.T) {
				hook := f.hook(t)
				var mu sync.Mutex
				var deadline, hookAt time.Time
				var hasDeadline bool
				defer core.SetTopicsStatusHook(func(c context.Context) error {
					mu.Lock()
					hookAt = time.Now()
					deadline, hasDeadline = c.Deadline()
					mu.Unlock()
					return hook(c)
				})()
				ctx := context.Background()
				if f.cancelled {
					var cancel context.CancelFunc
					ctx, cancel = context.WithCancel(ctx)
					cancel()
				}
				start := time.Now()
				got := core.Status(ctx, topicsProviderSS(), d.StatusAudience(ctx, sfx.h.Store, decl))
				elapsed := time.Since(start)
				mu.Lock()
				// The bound is taken where the read begins: the deadline is
				// set before the seam runs, so it is at most the probe
				// timeout after that, and after the call's start. (A
				// cancelled caller may end the call before the read runs.)
				if !f.cancelled && (!hasDeadline || deadline.After(hookAt.Add(timeout)) || !deadline.After(start)) {
					t.Errorf("the read's context deadline %v (set %v), want one in (%v, read start + %s]", deadline, hasDeadline, start, timeout)
				}
				mu.Unlock()
				if got.Topics != nil {
					t.Errorf("topics block %+v, want it omitted", got.Topics)
				}
				if f.cancelled {
					if got.Query.State != base.Query.State || got.Ingest.State != base.Ingest.State {
						t.Errorf("path states {%q, %q}, want the provider's", got.Query.State, got.Ingest.State)
					}
				} else if !reflect.DeepEqual(got, wantRest) {
					t.Errorf("the status beyond the block\n got: %s\nwant: %s", statusJSONV(t, got), statusJSONV(t, wantRest))
				}
				switch {
				case f.overrun && elapsed < timeout:
					t.Errorf("the status answered in %s, before the probe deadline %s", elapsed, timeout)
				case elapsed >= testkit.TopicPauseWaitDeadline:
					t.Errorf("the status took %s, want it bounded by the probe deadline %s", elapsed, timeout)
				}
			})
		}
	}

	// The last case breaks the fixture: a Topic table that cannot be read
	// fails the real read, with no hook.
	if _, err := fx.h.Store.DB().ExecContext(context.Background(), `ALTER TABLE topic_values RENAME TO topic_values_hidden`); err != nil {
		t.Fatalf("rename the Topic value table: %v", err)
	}
	for _, e := range audiences {
		t.Run(e.Name+"/unreadable Topic table", func(t *testing.T) {
			ctx := context.Background()
			sfx, d := fx.stateTI(t, testkit.TopicStateEnforced, e, nil)
			decl := secrets.declareCV(e)
			got := core.Status(ctx, topicsProviderSS(), d.StatusAudience(ctx, sfx.h.Store, decl))
			if got.Topics != nil {
				t.Errorf("topics block %+v, want it omitted", got.Topics)
			}
			if want := topicsStatusFailingSS(ctx, topicsProviderSS(), d, sfx.h.Store, decl); !reflect.DeepEqual(got, want) {
				t.Errorf("the status beyond the block\n got: %s\nwant: %s", statusJSONV(t, got), statusJSONV(t, want))
			}
		})
	}
}

// Backlog membership comes from the first outcome strictly before the
// upgrade start. Vector-table presence cannot change either status surface.
func TestStatusScoping_TopicsDerivedBacklog(t *testing.T) {
	for _, phase := range []string{store.TopicPhaseSteady, store.TopicPhaseMessageUpgrade, store.TopicPhaseReembed} {
		t.Run(phase, func(t *testing.T) {
			ctx := context.Background()
			secrets := topicSecretsTI(t)
			fx := loadTopicFixtureTI(t, secrets, false)
			s := fx.h.Store
			testkit.RecordTopicTx(t, s)
			a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
			if err := s.RecordTopicModelAtNormalStart(ctx, a); err != nil {
				t.Fatal(err)
			}
			if phase == store.TopicPhaseSteady {
				if err := s.RecordTopicModelAtNormalStart(ctx, b); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := s.RecordTopicModelAtUpgradeStart(ctx, b); err != nil {
					t.Fatal(err)
				}
			}
			state, err := s.ReadTopicEmbeddingState(ctx)
			if err != nil {
				t.Fatal(err)
			}
			start := state.PhaseNumber
			if state.UpgradeStartNumber != nil {
				start = *state.UpgradeStartNumber
			}
			before, at, after := max(0, start-1), start, start+1
			rows := []struct {
				name       string
				outcome    *int64
				model      string
				unrecorded bool
				owner      testkit.CallerRosterEntry
			}{
				{"old outcome before", &before, a, false, testkit.RosterBotFresh},
				{"old outcome at boundary", &at, a, false, testkit.RosterBotFresh},
				{"old outcome after", &after, a, false, testkit.RosterBotFresh},
				{"no outcome", nil, "", false, testkit.RosterBotFresh},
				{"new work without outcome", nil, "", false, testkit.RosterBotFresh},
				{"incoming recorded", &before, b, false, testkit.RosterBotFresh},
				{"incoming unrecorded", &before, a, true, testkit.RosterGrantStale},
			}
			vals := testkit.TopicStoreBulkValues(len(rows))
			type expected struct{ notYet, pending int64 }
			wants := map[string]expected{}
			var backlogNumber int64
			for i, row := range rows {
				owner := row.owner.TopicExpectation(testkit.TopicStateEnforced).Owner
				seed, err := s.TestOnlySeedTopicValues(ctx, store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{testkit.TopicStoreKeys[0]}, Values: []store.TopicSeedValue{{Bytes: vals[i]}}})
				if err != nil {
					t.Fatal(err)
				}
				in := store.TopicVectorSeed{Owner: owner, Model: row.model, ValueNumbers: seed.ValueNumbers, FirstOutcomePhase: row.outcome, Vector: func(n int64) []float32 { return testkit.TopicStoreVector(int(n)) }}
				if row.model != "" {
					if _, err := s.TestOnlySeedTopicVectors(ctx, in); err != nil {
						t.Fatal(err)
					}
				}
				if row.unrecorded {
					in.Model = b
					if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, in); err != nil {
						t.Fatal(err)
					}
				}
				w := wants[owner]
				if row.model != b {
					w.notYet++
					if phase == store.TopicPhaseSteady || row.outcome == nil || *row.outcome >= start {
						w.pending++
					}
				}
				wants[owner] = w
				if i == 0 {
					backlogNumber = seed.ValueNumbers[0]
				}
			}
			if phase == store.TopicPhaseReembed {
				if ok, err := s.StartTopicReembedPhase(ctx, b); err != nil || !ok {
					t.Fatalf("start phase %v %v", ok, err)
				}
			}
			check := func() {
				t.Helper()
				var pending int64
				for _, entry := range []testkit.CallerRosterEntry{testkit.RosterBotFresh, testkit.RosterGrantStale} {
					owner := entry.TopicExpectation(testkit.TopicStateEnforced).Owner
					w := wants[owner]
					pending += w.pending
					_, d := fx.stateTI(t, testkit.TopicStateEnforced, entry, nil)
					got := core.Status(ctx, topicsProviderSS(), d.StatusAudience(ctx, s, secrets.declareCV(entry)))
					if got.Topics == nil || got.Topics.Owner == nil || got.Topics.Owner.NotYetSearchable != w.notYet || got.Topics.Owner.AwaitingReembed != 0 {
						t.Fatalf("%s status=%+v want not yet %d", entry.Name, got.Topics, w.notYet)
					}
				}
				_, d := fx.stateTI(t, testkit.TopicStateEnforced, testkit.RosterAdmin, nil)
				got := core.Status(ctx, topicsProviderSS(), d.StatusAudience(ctx, s, secrets.declareCV(testkit.RosterAdmin)))
				if got.Topics == nil || got.Topics.Admin == nil || got.Topics.Admin.Pending != pending || got.Topics.Admin.Failed != 0 {
					t.Fatalf("admin=%+v want sum pending %d", got.Topics, pending)
				}
			}
			check()
			owner := testkit.RosterBotFresh.TopicExpectation(testkit.TopicStateEnforced).Owner
			if _, err := s.TestOnlySeedTopicVectors(ctx, store.TopicVectorSeed{Owner: owner, Model: b, ValueNumbers: []int64{backlogNumber}, Vector: func(n int64) []float32 { return testkit.TopicStoreVector(int(n)) }}); err != nil {
				t.Fatal(err)
			}
			w := wants[owner]
			w.notYet--
			if phase == store.TopicPhaseSteady {
				w.pending--
			}
			wants[owner] = w
			check()
		})
	}
}

func TestStatusScoping_TopicsFailedStatesAndOwnerIsolation(t *testing.T) {
	cases := []struct {
		name                                   string
		vector, failed, bump                   bool
		pending, fail, await, embedded, notYet int64
	}{
		{name: "pending belongs only to pending and visibility", pending: 1, notYet: 1},
		{name: "failed without vector belongs only to failed and visibility", failed: true, fail: 1, notYet: 1},
		{name: "failed current vector remains searchable", vector: true, failed: true, fail: 1},
		{name: "embedded belongs to no outstanding state", vector: true, embedded: 1},
		{name: "failed old key vector is failed not awaiting", vector: true, failed: true, bump: true, fail: 1},
		{name: "old key vector awaiting control", vector: true, bump: true, await: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			sec := topicSecretsTI(t)
			fx := loadTopicFixtureTI(t, sec, false)
			s := fx.h.Store
			testkit.RecordTopicTx(t, s)
			clock := &testkit.TopicOffsetClock{}
			s.SetClock(clock.Clock())
			model := testkit.UpgradeFakeModelIDAlpha
			if err := s.RecordTopicModelAtNormalStart(ctx, model); err != nil {
				t.Fatal(err)
			}
			owner := testkit.RosterBotFresh.TopicExpectation(testkit.TopicStateEnforced).Owner
			other := testkit.RosterGrantStale.TopicExpectation(testkit.TopicStateEnforced).Owner
			vals := testkit.TopicStoreBulkValues(testkit.TopicEmbedSingle)
			seed, err := s.TestOnlySeedTopicValues(ctx, store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{testkit.TopicStoreKeys[0]}, Values: []store.TopicSeedValue{{Bytes: vals[0]}}})
			if err != nil {
				t.Fatal(err)
			}
			work, err := s.SelectTopicEmbedWork(ctx, testkit.TopicEmbedSingle)
			if err != nil || len(work.Candidates) != 1 {
				t.Fatalf("work %+v %v", work, err)
			}
			c := work.Candidates[0]
			write := func(kind store.TopicEmbedOutcomeKind) {
				t.Helper()
				clock.Step(time.Second)
				if _, err := s.WriteTopicEmbedOutcomes(ctx, []store.TopicEmbedOutcome{{Owner: owner, ValueNumber: seed.ValueNumbers[0], KeyVersion: c.KeyVersion, Model: model, Kind: kind, Vector: testkit.TopicStoreVector(int(seed.ValueNumbers[0]))}}); err != nil {
					t.Fatal(err)
				}
			}
			if tc.vector {
				write(store.TopicEmbedSuccess)
			}
			if tc.failed {
				write(store.TopicEmbedRefused)
			}
			if tc.bump {
				_, d := fx.stateTI(t, testkit.TopicStateEnforced, testkit.RosterBotFresh, nil)
				if _, err := core.TopicAliasAdd(ctx, s, testkit.CoreTopicAliasAddRequest(core.DeclareCaller(owner), testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written), core.WithTopicDeployment(d)); err != nil {
					t.Fatal(err)
				}
			}
			read := func(entry testkit.CallerRosterEntry) availability.Status {
				t.Helper()
				_, d := fx.stateTI(t, testkit.TopicStateEnforced, entry, nil)
				return core.Status(ctx, topicsProviderSS(), d.StatusAudience(ctx, s, sec.declareCV(entry)))
			}
			assert := func(adminFailed int64) availability.TopicsOwnerStatus {
				t.Helper()
				a, o := read(testkit.RosterAdmin), read(testkit.RosterBotFresh)
				if a.Topics == nil || a.Topics.Admin == nil || a.Topics.Owner != nil {
					t.Fatalf("admin shape %+v", a.Topics)
				}
				if o.Topics == nil || o.Topics.Owner == nil || o.Topics.Admin != nil {
					t.Fatalf("owner shape %+v", o.Topics)
				}
				ad, own := a.Topics.Admin, o.Topics.Owner
				if ad.Pending != tc.pending || ad.Failed != adminFailed || ad.AwaitingReembed != tc.await || own.NotYetSearchable != tc.notYet || own.AwaitingReembed != tc.await || own.ValuesUsed != 1 {
					t.Fatalf("admin %+v owner %+v", ad, own)
				}
				// Visibility overlaps state. Only pending/failed/awaiting/embedded form
				// this steady-state partition; do not add NotYetSearchable to it.
				if ad.Pending+ad.Failed+ad.AwaitingReembed+tc.embedded != own.ValuesUsed+(adminFailed-tc.fail) {
					t.Fatal("state partition is not exclusive/complete")
				}
				var fields map[string]json.RawMessage
				blob, err := json.Marshal(own)
				if err != nil {
					t.Fatal(err)
				}
				if err = json.Unmarshal(blob, &fields); err != nil {
					t.Fatal(err)
				}
				keys := make([]string, 0, len(fields))
				for k := range fields {
					keys = append(keys, k)
				}
				slices.Sort(keys)
				want := slices.Clone(testkit.TopicsStatusKeysOwner)
				slices.Sort(want)
				if !slices.Equal(keys, want) {
					t.Fatalf("owner keys %v want %v", keys, want)
				}
				if _, ok := fields[testkit.TopicsFieldFailed]; ok {
					t.Fatal("failed leaked to owner")
				}
				blob, err = json.Marshal(ad)
				if err != nil {
					t.Fatal(err)
				}
				fields = nil
				if err = json.Unmarshal(blob, &fields); err != nil {
					t.Fatal(err)
				}
				keys = keys[:0]
				for k := range fields {
					keys = append(keys, k)
				}
				slices.Sort(keys)
				want = slices.Clone(testkit.TopicsStatusKeysAdmin)
				slices.Sort(want)
				if !slices.Equal(keys, want) {
					t.Fatalf("admin keys %v want %v", keys, want)
				}
				return *own
			}
			before := assert(tc.fail)
			seedB, err := s.TestOnlySeedTopicValues(ctx, store.TopicSeed{Owner: other, Keys: []store.TopicSeedKey{testkit.TopicStoreKeys[0]}, Values: []store.TopicSeedValue{{Bytes: vals[0]}}})
			if err != nil {
				t.Fatal(err)
			}
			work, err = s.SelectTopicEmbedWork(ctx, store.TopicValueReadBound)
			if err != nil {
				t.Fatal(err)
			}
			var cb store.TopicEmbedCandidate
			for _, candidate := range work.Candidates {
				if candidate.ValueNumber == seedB.ValueNumbers[0] {
					cb = candidate
				}
			}
			if cb.Owner != other {
				t.Fatal("other owner missing")
			}
			clock.Step(time.Second)
			if _, err := s.WriteTopicEmbedOutcomes(ctx, []store.TopicEmbedOutcome{{Owner: other, ValueNumber: cb.ValueNumber, KeyVersion: cb.KeyVersion, Model: model, Kind: store.TopicEmbedRefused}}); err != nil {
				t.Fatal(err)
			}
			if after := assert(tc.fail + 1); after != before {
				t.Fatal("another owner's failure changed owner figures")
			}
		})
	}
}

// The roster supplies audience expectations in every deployment state. Store
// tests own the count partition; here only presence and mapping are checked.
func TestStatusScoping_TopicsReembedPhaseAudienceAndPresence(t *testing.T) {
	ctx := context.Background()
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	open := loadOpenTopicFixtureTI(t, secrets)
	seedTopicsWorldSS(t, fx)
	s := fx.h.Store
	testkit.RecordTopicTx(t, s)
	a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	if err := s.RecordTopicModelAtNormalStart(ctx, a); err != nil {
		t.Fatal(err)
	}
	testkit.SeedTopicModelData(t, s)
	for _, phase := range []string{store.TopicPhaseSteady, store.TopicPhaseMessageUpgrade, store.TopicPhaseReembed, "ended"} {
		switch phase {
		case store.TopicPhaseMessageUpgrade:
			if err := s.RecordTopicModelAtUpgradeStart(ctx, b); err != nil {
				t.Fatal(err)
			}
		case store.TopicPhaseReembed:
			if ok, err := s.StartTopicReembedPhase(ctx, b); err != nil || !ok {
				t.Fatalf("start phase %t %v", ok, err)
			}
		case "ended":
			state, err := s.ReadTopicEmbeddingState(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if ok, err := s.EndTopicReembedPhase(ctx, state.PhaseNumber); err != nil || !ok {
				t.Fatalf("end phase %t %v", ok, err)
			}
		}
		totals, err := s.ReadTopicAdminStatus(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, state := range testkit.TopicDeploymentStates {
			for _, entry := range slices.Concat(testkit.CallerRoster, testkit.CallerRosterNotRecognized) {
				t.Run(phase+"/"+state.String()+"/"+entry.Name, func(t *testing.T) {
					sfx, d := fx.stateTI(t, state, entry, open)
					got := core.Status(ctx, topicsProviderSS(), d.StatusAudience(ctx, sfx.h.Store, secrets.declareCV(entry)))
					exp := entry.TopicExpectation(state)
					absent := state == testkit.TopicStateOpen || state == testkit.TopicStateUnresolved || exp.Outcome != testkit.TopicOwner && exp.Outcome != testkit.TopicAdmin
					if absent {
						if got.Topics != nil {
							t.Fatalf("refused/open caller got Topic block %+v", got.Topics)
						}
						return
					}
					if got.Topics == nil {
						t.Fatal("accepted Topic audience lost block")
					}
					if exp.Outcome == testkit.TopicOwner {
						if got.Topics.Admin != nil || got.Topics.Owner == nil {
							t.Fatal("owner received admin form")
						}
						own, err := sfx.h.Store.ReadTopicOwnerStatus(ctx, exp.Owner)
						if err != nil {
							t.Fatal(err)
						}
						want := availability.TopicsOwnerStatus{TopicsUsed: own.Usage.TopicsUsed, ValuesUsed: own.Usage.ValuesUsed, BytesUsed: own.Usage.BytesUsed, NotYetSearchable: own.NotYetSearchable, AwaitingReembed: own.AwaitingReembed}
						if *got.Topics.Owner != want {
							t.Fatalf("owner figures changed: %+v want %+v", got.Topics.Owner, want)
						}
						return
					}
					if got.Topics.Admin == nil || got.Topics.Owner != nil {
						t.Fatal("admin lost admin form")
					}
					admin := got.Topics.Admin
					if admin.Pending != totals.Pending || admin.Failed != totals.Failed || admin.AwaitingReembed != totals.AwaitingReembed {
						t.Fatalf("mapping changed base totals %+v / %+v", admin, totals)
					}
					if (admin.ReembedPhase != nil) != (phase == store.TopicPhaseReembed) {
						t.Fatalf("phase presence: %+v", admin)
					}
					if admin.ReembedPhase != nil && (admin.ReembedPhase.ReEmbedded != totals.ReembedPhase.ReEmbedded || admin.ReembedPhase.Awaiting != totals.ReembedPhase.Awaiting) {
						t.Fatalf("phase mapping %+v store %+v", admin.ReembedPhase, totals.ReembedPhase)
					}
				})
			}
		}
	}
}

// Backlog accounting is observable through core: current-vector backlog members
// can also await newer keys, while no-vector backlog and failures stay exclusive.
func TestStatusScoping_TopicsKeyChangePhaseMembership(t *testing.T) {
	for _, phase := range []string{store.TopicPhaseMessageUpgrade, store.TopicPhaseReembed} {
		for _, refused := range []bool{false, true} {
			t.Run(phase+fmt.Sprint(refused), func(t *testing.T) {
				ctx := context.Background()
				sec := topicSecretsTI(t)
				fx := loadTopicFixtureTI(t, sec, false)
				s := fx.h.Store
				testkit.RecordTopicTx(t, s)
				clock := &testkit.TopicOffsetClock{}
				s.SetClock(clock.Clock())
				s.SetTopicSleep(func(ctx context.Context, d time.Duration) error { clock.Step(d); return ctx.Err() })
				a, b := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
				if err := s.RecordTopicModelAtNormalStart(ctx, a); err != nil {
					t.Fatal(err)
				}
				entries := []testkit.CallerRosterEntry{testkit.RosterBotFresh, testkit.RosterGrantStale}
				values := testkit.TopicStoreBulkValues(testkit.TopicEmbedSmallPopulation / 2)
				seeds := map[string]store.TopicSeedResult{}
				for _, entry := range entries {
					owner := entry.TopicExpectation(testkit.TopicStateEnforced).Owner
					in := store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{testkit.TopicStoreKeys[0]}}
					for _, v := range values {
						in.Values = append(in.Values, store.TopicSeedValue{Bytes: v})
					}
					seed, err := s.TestOnlySeedTopicValues(ctx, in)
					if err != nil {
						t.Fatal(err)
					}
					seeds[owner] = seed
				}
				work, err := s.SelectTopicEmbedWork(ctx, store.TopicValueReadBound)
				if err != nil {
					t.Fatal(err)
				}
				for _, c := range work.Candidates {
					nums := seeds[c.Owner].ValueNumbers
					kind := store.TopicEmbedSuccess
					if c.ValueNumber == nums[3] {
						continue
					}
					if c.ValueNumber == nums[2] {
						kind = store.TopicEmbedRefused
					}
					clock.Step(time.Second)
					if _, err := s.WriteTopicEmbedOutcomes(ctx, []store.TopicEmbedOutcome{{Owner: c.Owner, ValueNumber: c.ValueNumber, Model: a, KeyVersion: c.KeyVersion, Kind: kind, Vector: testkit.TopicStoreVector(0)}}); err != nil {
						t.Fatal(err)
					}
				}
				if err := s.RecordTopicModelAtUpgradeStart(ctx, b); err != nil {
					t.Fatal(err)
				}
				for _, entry := range entries {
					owner := entry.TopicExpectation(testkit.TopicStateEnforced).Owner
					seed := seeds[owner]
					if _, err := s.TestOnlySeedTopicVectors(ctx, store.TopicVectorSeed{Owner: owner, Model: b, ValueNumbers: seed.ValueNumbers[:1], Vector: func(int64) []float32 { return testkit.TopicStoreVector(0) }}); err != nil {
						t.Fatal(err)
					}
					_, d := fx.stateTI(t, testkit.TopicStateEnforced, entry, nil)
					if _, err := core.TopicAliasAdd(ctx, s, testkit.CoreTopicAliasAddRequest(core.DeclareCaller(owner), testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written), core.WithTopicDeployment(d)); err != nil {
						t.Fatal(err)
					}
				}
				if phase == store.TopicPhaseReembed {
					if _, err := s.StartTopicReembedPhase(ctx, b); err != nil {
						t.Fatal(err)
					}
				}
				if refused {
					for _, entry := range entries {
						owner := entry.TopicExpectation(testkit.TopicStateEnforced).Owner
						page, err := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: owner, FoldedKey: testkit.TopicStoreKeys[0].Folded, AfterPosition: -1, Limit: 1})
						if err != nil {
							t.Fatal(err)
						}
						key := testkit.ReadTopicKeyState(t, s, owner, testkit.TopicStoreKeys[0].Folded)
						clock.Step(time.Second)
						if _, err := s.WriteTopicEmbedOutcomes(ctx, []store.TopicEmbedOutcome{{Owner: owner, ValueNumber: seeds[owner].ValueNumbers[0], KeyVersion: key.Version, Model: b, Kind: store.TopicEmbedRefused}}); err != nil {
							t.Fatal(err)
						}
						_ = page
					}
				}
				read := func(entry testkit.CallerRosterEntry) availability.Status {
					_, d := fx.stateTI(t, testkit.TopicStateEnforced, entry, nil)
					return core.Status(ctx, topicsProviderSS(), d.StatusAudience(ctx, s, sec.declareCV(entry)))
				}
				admin := read(testkit.RosterAdmin)
				if admin.Topics == nil || admin.Topics.Admin == nil {
					t.Fatal("admin block absent")
				}
				ad := admin.Topics.Admin
				await, failed := int64(2), int64(2)
				if refused {
					await = 0
					failed = 4
				}
				if ad.AwaitingReembed != await || ad.Failed != failed || ad.Pending != 2 {
					t.Fatalf("exclusive state totals %+v", ad)
				}
				var sum int64
				for _, entry := range entries {
					st := read(entry)
					if st.Topics == nil || st.Topics.Owner == nil || st.Topics.Admin != nil {
						t.Fatal("owner received another audience")
					}
					own := st.Topics.Owner
					if own.ValuesUsed != 4 || own.NotYetSearchable != 3 || own.AwaitingReembed != await/2 {
						t.Fatalf("owner membership %+v", own)
					}
					sum += own.AwaitingReembed
					raw, _ := json.Marshal(own)
					var fields map[string]json.RawMessage
					_ = json.Unmarshal(raw, &fields)
					keys := []string{}
					for k := range fields {
						keys = append(keys, k)
					}
					want := slices.Clone(testkit.TopicsStatusKeysOwner)
					slices.Sort(keys)
					slices.Sort(want)
					if !slices.Equal(keys, want) {
						t.Fatalf("private fields leaked %v", keys)
					}
				}
				if sum != ad.AwaitingReembed {
					t.Fatal("admin awaiting differs from owners sum")
				}
				if phase == store.TopicPhaseMessageUpgrade {
					if ad.ReembedPhase != nil {
						t.Fatal("message upgrade exposes Topic phase")
					}
				} else {
					p := ad.ReembedPhase
					embedded := int64(2)
					if refused {
						embedded = 0
					}
					if p == nil || p.ReEmbedded != embedded || p.Awaiting != 2 || p.ReEmbedded+p.Awaiting+ad.Failed != 6 {
						t.Fatalf("phase membership %+v admin %+v", p, ad)
					}
				}
			})
		}
	}
}

// A merge retains pending and failed states, removes collapsed membership,
// and turns only embedded values into awaiting, even before physical moves.
func TestStatusScoping_TopicsMergeStateMembership(t *testing.T) {
	for _, outstanding := range []bool{false, true} {
		t.Run(fmt.Sprint(outstanding), func(t *testing.T) {
			e := newAddEnvTO(t)
			s := e.fx.h.Store
			ctx := context.Background()
			model := testkit.UpgradeFakeModelIDAlpha
			clock := &testkit.TopicOffsetClock{}
			s.SetClock(clock.Clock())
			s.SetTopicSleep(func(ctx context.Context, d time.Duration) error { clock.Step(d); return ctx.Err() })
			if err := s.RecordTopicModelAtNormalStart(ctx, model); err != nil {
				t.Fatal(err)
			}
			count := testkit.TopicEmbedSmallPopulation / 2
			if outstanding {
				count = store.TopicInlineVectorLimit + testkit.TopicEmbedSmallPopulation
			}
			into, from, want := testkit.TopicMergeCollapseSet(count, 1)
			owners := []string{testkit.TopicUsageBotOne.Owner, testkit.TopicUsageBotTwo.Owner}
			for _, owner := range owners {
				if outstanding {
					testkit.SeedTopicOutstandingMerge(t, s, owner, into, from)
				} else {
					testkit.SeedTopicMergeValues(t, s, owner, into, from)
				}
			}
			work, err := s.SelectTopicEmbedWork(ctx, store.TopicValueReadBound)
			if err != nil {
				t.Fatal(err)
			}
			pending, failed := map[string]int64{}, map[string]int64{}
			for _, c := range work.Candidates {
				kind := store.TopicEmbedSuccess
				if bytes.Equal(c.Bytes, from[0]) {
					pending[c.Owner]++
					continue
				}
				if bytes.Equal(c.Bytes, from[1]) {
					kind = store.TopicEmbedRefused
					failed[c.Owner]++
				}
				clock.Step(time.Second)
				if _, err := s.WriteTopicEmbedOutcomes(ctx, []store.TopicEmbedOutcome{{Owner: c.Owner, ValueNumber: c.ValueNumber, KeyVersion: c.KeyVersion, Model: model, Kind: kind, Vector: testkit.TopicStoreVector(0)}}); err != nil {
					t.Fatal(err)
				}
			}
			for _, owner := range owners {
				req := testkit.CoreTopicMergeRequest(e.talAdmin(), testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written)
				req.Owner, req.OwnerSupplied = owner, true
				if outstanding {
					aliasReq := testkit.CoreTopicAliasAddRequest(e.talAdmin(), testkit.TopicStoreKeys[0].Written, testkit.TopicAliasWombat)
					aliasReq.Owner, aliasReq.OwnerSupplied = owner, true
					if _, err := core.TopicAliasAdd(ctx, s, aliasReq, core.WithTopicDeployment(e.d)); err != nil {
						t.Fatal(err)
					}
				} else {
					if _, err := core.TopicMerge(ctx, s, req, core.WithTopicDeployment(e.d)); err != nil {
						t.Fatal(err)
					}
				}
			}
			var sum int64
			for _, owner := range owners {
				st := core.Status(ctx, topicsProviderSS(), e.d.StatusAudience(ctx, s, core.DeclareCaller(owner)))
				if st.Topics == nil || st.Topics.Owner == nil || st.Topics.Admin != nil {
					t.Fatal("owner status audience changed")
				}
				own := st.Topics.Owner
				await := int64(len(want)) - pending[owner] - failed[owner]
				if own.ValuesUsed != int64(len(want)) || own.AwaitingReembed != await || own.NotYetSearchable != pending[owner]+failed[owner] {
					t.Fatalf("merge status %+v want awaiting %d", own, await)
				}
				sum += await
				if outstanding {
					if _, yes := testkit.TopicRowCleanupOutstandingForOwner(t, e.fx.h.StateDir, owner); !yes {
						t.Fatal("missing outstanding merge premise")
					}
				}
			}
			st := core.Status(ctx, topicsProviderSS(), e.d.StatusAudience(ctx, s, e.talAdmin()))
			ad := st.Topics.Admin
			if ad == nil || ad.AwaitingReembed != sum || ad.Pending != 2 || ad.Failed != 2 {
				t.Fatalf("admin merge partition %+v", ad)
			}
		})
	}
}
