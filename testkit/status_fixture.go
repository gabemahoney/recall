package testkit

// The connector-deployment status fixture:
// a prepared JSONL connector deployment whose included conversations sit
// in every state a status row shows, served by the real `recall serve`
// and read through the real CLI and MCP. It is a MatrixDeployment
// (visibility_matrix_harness.go), so every runner, caller and restart
// helper of the matrix applies to it unchanged.
// CredentialStatusFixtures supplies the separate in-process D-1 report,
// configured-name and expected scoped-status cases shared by provider,
// scoping and renderer tests. CutoverPurgeStatusFixtures adds purge forms
// beside the same Credential/Tenant and JSONL entries, scoped through core.
//
// # The prepared state
//
// StartStatusDeployment loads the JSONL main fixture as instance
// JSONLInstance by one in-process cycle on a test clock at
// ContractEpoch, adds the never-snapshotted admin-only population
// (AdminOnlyNeverSnapshotted), then moves the clock to StatusFixtureFreshAge
// before the wall clock and, through the instance's core handle (the
// cycle runner's own calls, never ad hoc SQL), leaves the included
// conversations in these states:
//
//   - fresh: channel one, the DM and StatusFixtureEmptyConversation,
//     snapshotted complete at the moved clock. Bot one is a member of
//     all three, so it sees exactly StatusFixtureBotOneRefs;
//   - stale: channel two and the no-bot conversation keep their
//     ContractEpoch snapshot, far older than any membership_max_age.
//     Bot two is a member of channel two only, so it sees nothing (the
//     zero-visible caller);
//   - never successfully snapshotted: JSONLNeverSnapshottedConversation,
//     included again with its stored messages and its one failed
//     attempt (snapshot result failed, no successful snapshot);
//   - no stored items: StatusFixtureEmptyConversation, declared and
//     snapshotted but holding no message (stored count 0, null lag).
//
// Every queue is then drained with the existing fakes. The deployment's
// connectors.yaml names the instance disabled (ConnectorsSingleDisabled),
// so serve runs no cycle and the state stays exactly as prepared for the
// deployment's life: two reads moments apart differ only in the
// now-relative lag and snapshot age (StatusAgeTolerance). The
// connector health block is therefore absent (it lists enabled
// instances only). To have serve write state instead, a test replaces
// connectors.yaml with an enabled instance over SourcePath
// (ConnectorsSingle, at the default cycle interval) and restarts: serve's
// first cycle then re-snapshots the main fixture's conversations at wall
// time and excludes the two the source does not declare.
//
// The fresh snapshots are stamped when the deployment is prepared. The
// fixture's default StatusFixtureMembershipMaxAge keeps them fresh through
// slow acceptance runs without refreshing the deliberately stale states.
//
// visibility.yaml defaults to enforced with StatusFixtureMembershipMaxAge:
// no grants, no human callers, so the human is a non-allowlisted caller.
// The secrets file holds a run-time admin secret (WriteSecretsFile); declare it only
// through MatrixDeployment.Admin. SeedUpgrade writes a durable
// upgrade-in-progress row; call it after serve started, as the
// open-mode upgrade tests do (a row present at serve's start, with the
// config naming the active model, reads as an upgrade whose config was
// reverted: serve cancels it and clears the row).
//
// The fixture's one new distinctive literal (the empty conversation's
// ID) is registered in the deny-set (AllStatusFixtureLiterals,
// see lint_test.go); its name carries the JSONL name stem.

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
)

// CredentialStatusFixture is the in-process three-Credential scenario. Its
// configured order deliberately differs from storage's name order. Reports
// and expected output are independent values; consumers must not infer the
// expected join from the reports. No production multi-reader config is needed.
type CredentialStatusFixture struct {
	Name       string
	Names      []string
	Reports    []ingest.CredentialReport
	Want       availability.ConnectorStatus
	DetailKeys [][]string
	Now        time.Time
}

// StatusTenantID and StatusTenantOther are distinct native Tenant identities
// shared by provider, scoping and surface tests. Neither is a credential.
const (
	StatusTenantID    = "T_STATUS_WORK"
	StatusTenantOther = "T_STATUS_HOME"
)

// BindStatusTenant seeds a status fixture through the same core API handed to
// a connector by the runner, including before the first recorded health.
func BindStatusTenant(tb testing.TB, s *store.Store, instance, tenant string) {
	tb.Helper()
	cc, err := core.NewConnectorCore(core.NewIngestSink(s), core.WithConnectorClock(NewTestClock(ContractEpoch)))
	if err != nil {
		tb.Fatal(err)
	}
	ci, err := cc.Instance(instance)
	if err != nil {
		tb.Fatal(err)
	}
	if got, err := ci.BindTenant(tb.Context(), tenant); err != nil || got != tenant {
		tb.Fatalf("bind status Tenant: got %q, want %q (err %v)", got, tenant, err)
	}
}

// PrepareStatusTenant persists a binding before a served fixture starts.
func PrepareStatusTenant(tb testing.TB, stateDir, instance, tenant string) {
	tb.Helper()
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			tb.Error(err)
		}
	}()
	BindStatusTenant(tb, s, instance, tenant)
}

// StatusDisabledVisibility keeps a roster group's human callers and grants
// unchanged while disabling enforcement, so the identity tiers stay the same.
func StatusDisabledVisibility(tb testing.TB, f VisibilityFixture) VisibilityFixture {
	tb.Helper()
	v, err := config.ParseVisibilityConfig("visibility.yaml", f.Data)
	if err != nil {
		tb.Fatal(err)
	}
	spec := VisibilitySpec{Enforce: JSONLBool(false), HumanCallers: v.HumanCallers,
		MembershipMaxAge: v.MembershipMaxAge.String()}
	for poster, refs := range v.Grants {
		spec.Grants = append(spec.Grants, VisibilityEntry{Poster: poster, Refs: refs})
	}
	for poster, refs := range v.Denies {
		spec.Denies = append(spec.Denies, VisibilityEntry{Poster: poster, Refs: refs})
	}
	byPoster := func(a, b VisibilityEntry) int { return strings.Compare(a.Poster, b.Poster) }
	slices.SortFunc(spec.Grants, byPoster)
	slices.SortFunc(spec.Denies, byPoster)
	return VisibilityPresent(f.Name+"-disabled", spec)
}

// CredentialStatusFixtures covers one failing Reader, an unrecorded Reader,
// a retired failing Reader, and recovery that clears identities and notes.
// Each call owns its slices, so tests can use the cases concurrently.
func CredentialStatusFixtures() []CredentialStatusFixture {
	last := ContractEpoch
	count, failing, zero, two := 3, 1, 0, 2
	names := []string{SecretsTokenKeyOther, SecretsUnusedKey, SecretsTokenKey}
	poster := ConnectorsInstanceWork + ":" + ContractPosterNative
	credentials := []availability.ConnectorCredentialStatus{
		{Key: names[0], State: CredentialStateOK, PosterID: poster,
			RequestCounts: []availability.ConnectorRequestCount{{Method: "test.history", Last60Minutes: 7, BusiestMinute: 7}}},
		{Key: names[1], State: CredentialStateDuplicate, PosterID: poster, DuplicateOf: names[0],
			RequestCounts: []availability.ConnectorRequestCount{}},
		{Key: names[2], State: CredentialStateMissingScope, NeededScope: "channels:history,groups:history",
			RequestCounts: []availability.ConnectorRequestCount{{Method: "test.members", Last60Minutes: 2, BusiestMinute: 2}}},
	}
	reports := []ingest.CredentialReport{
		{Credential: names[0], State: ingest.CredentialStateOK, NativePosterID: ContractPosterNative},
		{Credential: names[1], State: ingest.CredentialStateDuplicate, NativePosterID: ContractPosterNative, DuplicateOf: names[0]},
		{Credential: names[2], State: ingest.CredentialStateMissingScope, NeededScope: "channels:history,groups:history"},
	}
	want := availability.ConnectorStatus{Name: ConnectorsInstanceWork, State: ConnectorStateDegraded, TenantID: StatusTenantID,
		LastSuccessfulCycleAt: &last, CredentialCount: &count, CredentialsFailing: &failing, Credentials: credentials}
	keys := [][]string{CredentialKeysWithPoster, StatusKeysWith(CredentialKeysDuplicate, CredentialFieldPosterID), CredentialKeysMissingScope}
	makeCase := func(name string) CredentialStatusFixture {
		w := want
		w.Credentials = slices.Clone(credentials)
		for i := range w.Credentials {
			w.Credentials[i].RequestCounts = slices.Clone(credentials[i].RequestCounts)
		}
		return CredentialStatusFixture{Name: name, Names: slices.Clone(names), Reports: slices.Clone(reports),
			Want: w, DetailKeys: slices.Clone(keys), Now: last.Add(time.Minute)}
	}
	initial := makeCase("three_recorded_one_failing")
	unrecorded := makeCase("configured_unrecorded")
	unrecorded.Reports = unrecorded.Reports[:2]
	unrecorded.Want.State, unrecorded.Want.CredentialsFailing = ConnectorStateOK, &zero
	unrecorded.Want.Credentials[2] = availability.ConnectorCredentialStatus{Key: names[2], RequestCounts: unrecorded.Want.Credentials[2].RequestCounts}
	unrecorded.DetailKeys[2] = CredentialKeys
	retired := makeCase("retired_failing_report")
	retired.Names = retired.Names[:2]
	retired.Want.CredentialCount, retired.Want.CredentialsFailing = &two, &zero
	retired.Want.Credentials, retired.DetailKeys = retired.Want.Credentials[:2], retired.DetailKeys[:2]
	recovered := makeCase("recovered_optional_fields_cleared")
	recovered.Want.State, recovered.Want.CredentialsFailing = ConnectorStateOK, &zero
	for i := range recovered.Reports {
		// Retain old notes in the stored reports to prove status only emits
		// notes applicable to the current state, even on an older writer's row.
		recovered.Reports[i].State, recovered.Reports[i].NativePosterID = ingest.CredentialStateOK, ""
		recovered.Want.Credentials[i] = availability.ConnectorCredentialStatus{
			Key: names[i], State: CredentialStateOK, RequestCounts: recovered.Want.Credentials[i].RequestCounts}
		recovered.DetailKeys[i] = CredentialKeysRecorded
	}
	return []CredentialStatusFixture{initial, unrecorded, retired, recovered}
}

// Write records a cycle through core, plus representative per-key counts.
// Repeated writes replace the reports without incrementing the counts.
func (f CredentialStatusFixture) Write(tb testing.TB, s *store.Store, counts bool) {
	tb.Helper()
	BindStatusTenant(tb, s, f.Want.Name, StatusTenantID)
	cc, err := core.NewConnectorCore(core.NewIngestSink(s), core.WithConnectorClock(NewTestClock(ContractEpoch)))
	if err != nil {
		tb.Fatal(err)
	}
	ci, err := cc.Instance(f.Want.Name)
	if err != nil {
		tb.Fatal(err)
	}
	if err := ci.RecordHealth(tb.Context(), core.HealthReport{State: f.Want.State, CycleSucceeded: true,
		ReplaceCredentials: true, Credentials: f.Reports}); err != nil {
		tb.Fatal(err)
	}
	if counts {
		if err := s.AddRequestCounts(tb.Context(), f.Want.Name, []store.RequestCount{
			{Credential: SecretsTokenKeyOther, Method: "test.history", Minute: ContractEpoch, Count: 7},
			{Credential: SecretsTokenKey, Method: "test.members", Minute: ContractEpoch, Count: 2},
		}, time.Time{}); err != nil {
			tb.Fatal(err)
		}
	}
}

// Status is the expected shared status after core audience selection. The
// credential-free neighbour retains the pre-Credential JSONL shape. Caller
// classification itself is exercised by the core deployment/roster matrix.
func (f CredentialStatusFixture) Status(admin, disabled bool) availability.Status {
	work := f.Want
	if !admin {
		work.Credentials = nil
		work.TenantID = ""
	}
	mode := availability.ModeEnforced
	if disabled {
		mode = availability.ModeDisabled
	}
	up := availability.PathStatus{State: availability.StateOperational}
	st := availability.Status{Query: up, Ingest: up, Mode: mode,
		AdminSecret: &availability.AdminSecretStatus{State: availability.AdminSecretPresent},
		Caller:      &availability.CallerStatus{State: availability.CallerMissing},
		Connectors: []availability.ConnectorStatus{
			{Name: ConnectorsInstanceHome, State: ConnectorStateOK, LastSuccessfulCycleAt: work.LastSuccessfulCycleAt}, work,
		}}
	if admin {
		st.Caller.State = availability.CallerAdmin
		st.Topics = &availability.TopicsStatus{Admin: &availability.TopicsAdminStatus{}}
	}
	if disabled {
		st.ModeWarnings = []string{core.DisabledModeWarning}
	}
	return st
}

// CutoverPurgeStatusFixture is one purge wire form for in-process surface
// checks. Want and Keys describe the admin block on ConnectorsInstanceWork.
type CutoverPurgeStatusFixture struct {
	Name string
	Want *availability.ConnectorCutoverPurgeStatus
	Keys []string
}

// CutoverPurgeStatusFixtures covers each wire form, including explicit zero
// counts. Zero running exercises rendering only: the lifecycle completes an
// empty fixed set immediately. Cases and calls own their pointers and slices.
func CutoverPurgeStatusFixtures() []CutoverPurgeStatusFixture {
	makeCase := func(name, state, note string, count int64, keys []string) CutoverPurgeStatusFixture {
		purge := &availability.ConnectorCutoverPurgeStatus{State: state, Note: note}
		if state != CutoverPurgeStatePending {
			purge.Conversations = &count
		}
		if state == CutoverPurgeStateDone {
			completed := ContractEpoch
			purge.CompletedAt = &completed
		}
		return CutoverPurgeStatusFixture{Name: name, Want: purge, Keys: slices.Clone(keys)}
	}
	return []CutoverPurgeStatusFixture{
		makeCase("pending", CutoverPurgeStatePending, "", 0, CutoverPurgeKeysPending),
		makeCase("refused_pending", CutoverPurgeStatePending,
			"would delete all 7 stored conversations; check the Readers' workspace", 0, CutoverPurgeKeysRefusedPending),
		makeCase("running", CutoverPurgeStateRunning, "", 7, CutoverPurgeKeysRunning),
		makeCase("zero_running", CutoverPurgeStateRunning, "", 0, CutoverPurgeKeysRunning),
		makeCase("done", CutoverPurgeStateDone, "", 7, CutoverPurgeKeysDone),
		makeCase("zero_done", CutoverPurgeStateDone, "", 0, CutoverPurgeKeysDone),
	}
}

// Status scopes the fixture through core for admin or an undeclared caller,
// in enforced or disabled mode. The Credential/Tenant entry and JSONL neighbor
// come from the existing Credential fixture; no store or serve is started.
// The test handle supplies a per-call context and a runtime-generated secret.
func (f CutoverPurgeStatusFixture) Status(tb testing.TB, admin, disabled bool) availability.Status {
	tb.Helper()
	st := CredentialStatusFixtures()[0].Status(true, false)
	if f.Want != nil {
		purge := *f.Want
		if purge.Conversations != nil {
			count := *purge.Conversations
			purge.Conversations = &count
		}
		if purge.CompletedAt != nil {
			completed := *purge.CompletedAt
			purge.CompletedAt = &completed
		}
		st.Connectors[1].CutoverPurge = &purge
	}
	secret := NewAdminSecret(tb)
	d := core.Deployment{
		Kind:        core.DeploymentConnector,
		Config:      core.DeploymentConfig{Visibility: config.VisibilityConfig{Present: true, Enforce: !disabled}},
		AdminSecret: config.ClassifyAdminSecret(secret.Reveal()),
		Clock:       NewTestClock(ContractEpoch),
	}
	var caller core.CallerDeclaration
	if admin {
		caller = core.DeclareCaller(secret.Reveal())
	}
	ctx := tb.Context()
	return core.Status(ctx, statusFixtureProvider{st}, d.StatusAudience(ctx, nil, caller))
}

// statusFixtureProvider supplies a fixed input to the real core selection.
type statusFixtureProvider struct{ st availability.Status }

func (p statusFixtureProvider) Status(context.Context) availability.Status { return p.st }

func (p statusFixtureProvider) QueryVerdict(context.Context) availability.QueryVerdict {
	return availability.QueryVerdictOf(p.st)
}

func (p statusFixtureProvider) IngestRefusalReason(context.Context) (string, bool) {
	return availability.IngestRefusalReason(p.st)
}

// The status fixture's included conversation with no stored items.
const (
	// StatusFixtureEmptyConversation is its native ID, in the JSONL
	// instance.
	StatusFixtureEmptyConversation = "C0EXAMPLE21"
	// StatusFixtureEmptyConversationName is its name.
	StatusFixtureEmptyConversationName = "corvantine-hollow"
)

// StatusFixtureEmptyMembers are its current members: bot one and the
// human.
var StatusFixtureEmptyMembers = []string{JSONLBotOne, JSONLHuman}

// StatusFixtureFreshAge is how long before the wall clock, at
// preparation, the fresh snapshots are stamped: positive, so every fresh
// row has a snapshot age, and far below StatusFixtureMembershipMaxAge.
const StatusFixtureFreshAge = time.Minute

// StatusFixtureMembershipMaxAge is the default snapshot lifetime for this
// fixture's disabled connector, which never refreshes its memberships. It
// outlasts slow acceptance runs while leaving ContractEpoch snapshots stale.
// Explicit visibility options retain their own expiry settings.
const StatusFixtureMembershipMaxAge = 24 * time.Hour

// AllStatusFixtureLiterals enumerates the fixture's distinctive literals
// for the deny-set.
var AllStatusFixtureLiterals = []string{StatusFixtureEmptyConversation}

// Conversation references of the status fixture, each sorted bytewise as
// status rows are.
var (
	// StatusFixtureRefs are every included conversation: admin's rows,
	// and every disabled-mode caller's.
	StatusFixtureRefs = sortedRefs(JSONLChannelOne, JSONLChannelTwo, JSONLDM, JSONLNoBotConversation,
		JSONLNeverSnapshottedConversation, StatusFixtureEmptyConversation)

	// StatusFixtureBotOneRefs are bot one's visible conversations: its
	// fresh memberships.
	StatusFixtureBotOneRefs = sortedRefs(JSONLChannelOne, JSONLDM, StatusFixtureEmptyConversation)

	// StatusFixtureFreshRefs are the conversations snapshotted fresh.
	StatusFixtureFreshRefs = StatusFixtureBotOneRefs

	// StatusFixtureStaleRefs are the conversations whose only snapshot
	// is the stale ContractEpoch one.
	StatusFixtureStaleRefs = sortedRefs(JSONLChannelTwo, JSONLNoBotConversation)
)

// StatusFixtureConversationNames are the names of the fixture's named
// conversations (the DM and the group DM have none), for scans proving a
// refused caller's output names no conversation.
var StatusFixtureConversationNames = []string{
	JSONLChannelOneName,
	JSONLChannelTwoName,
	JSONLNeverSnapshottedConversationName,
	StatusFixtureEmptyConversationName,
}

// sortedRefs returns the JSONL conversation references of natives,
// sorted bytewise.
func sortedRefs(natives ...string) []string {
	out := make([]string, 0, len(natives))
	for _, n := range natives {
		out = append(out, JSONLConversationRef(n))
	}
	slices.Sort(out)
	return out
}

// StartStatusDeployment prepares the status fixture (see the file
// comment) in a new deployment owned by tb and, unless opts.NoStart,
// starts serve and waits for it to be ready. opts.Visibility replaces
// the default enforced visibility and StatusFixtureMembershipMaxAge;
// opts.QueryLog applies as for StartVisibilityMatrix;
// opts.TopicsConfig, when set, is written before the
// first start as for StartVisibilityMatrix; opts.Membership must be
// MatrixMembershipFresh (the fixture fixes its own freshness).
func StartStatusDeployment(tb testing.TB, opts MatrixOptions) *MatrixDeployment {
	tb.Helper()
	if opts.Membership != MatrixMembershipFresh {
		tb.Fatalf("testkit.StartStatusDeployment: the status fixture fixes its own membership freshness")
	}
	d := newMatrixDeployment(tb, prepareStatusTemplate(tb), opts.QueryLog, false)
	d.static = true
	d.Connectors().Write(tb, d.StateDir)
	vis := VisibilityPresent("status", VisibilitySpec{
		Enforce:          JSONLBool(true),
		MembershipMaxAge: StatusFixtureMembershipMaxAge.String(),
	})
	if opts.Visibility != nil {
		vis = *opts.Visibility
	}
	vis.Write(tb, d.StateDir)
	if opts.TopicsConfig != nil {
		opts.TopicsConfig.Write(tb, d.StateDir)
	}
	if !opts.NoStart {
		d.Start(tb)
	}
	return d
}

// SeedUpgrade writes the durable upgrade-in-progress row (done of total)
// into the deployment's database through SeedUpgradeState, with serve
// running or not: every later status, query and annotate reads it.
func (d *MatrixDeployment) SeedUpgrade(tb testing.TB, done, total int) {
	tb.Helper()
	s, err := store.Open(d.StateDir)
	if err != nil {
		tb.Fatalf("testkit: SeedUpgrade: open store: %v", err)
	}
	defer func() { _ = s.Close() }()
	SeedUpgradeState(tb, s.DB(), done, total)
}

// prepareStatusTemplate builds the status fixture's state directory (see
// the file comment) under tb and returns it as file bytes. It is built
// per deployment, never cached, so its fresh snapshots are always
// StatusFixtureFreshAge old when the deployment starts.
func prepareStatusTemplate(tb testing.TB) *matrixTemplate {
	tb.Helper()
	clock := NewTestClock(time.Time{})
	h := Load(tb, Options{
		StateDir:  tb.TempDir(),
		JSONL:     &JSONLOptions{Clock: clock},
		AdminOnly: []AdminOnlyPopulation{AdminOnlyNeverSnapshotted},
	})
	ctx, cancel := context.WithTimeout(context.Background(), loadIngestTimeout)
	defer cancel()

	freshAt := time.Now().UTC().Add(-StatusFixtureFreshAge).Truncate(time.Second)
	clock.Advance(freshAt.Sub(clock.Now()))

	ci := h.JSONL.Instance()
	included, err := ci.IncludedConversations(ctx)
	if err != nil {
		tb.Fatalf("testkit: status fixture: included conversations: %v", err)
	}
	convs := make([]ingest.Conversation, 0, len(included)+2)
	for _, c := range included {
		convs = append(convs, ingest.Conversation{ID: c.NativeID, Name: c.Name, Kind: ingest.ConversationKind(c.Kind)})
	}
	convs = append(convs,
		ingest.Conversation{ID: JSONLNeverSnapshottedConversation, Name: JSONLNeverSnapshottedConversationName, Kind: ingest.ConversationPublicChannel},
		ingest.Conversation{ID: StatusFixtureEmptyConversation, Name: StatusFixtureEmptyConversationName, Kind: ingest.ConversationPrivateChannel},
	)
	if err := ci.SyncConversations(ctx, convs); err != nil {
		tb.Fatalf("testkit: status fixture: include the conversations: %v", err)
	}
	for _, m := range []struct {
		id      string
		members []string
	}{
		{JSONLChannelOne, JSONLChannelOneMembers},
		{JSONLDM, JSONLDMMembers},
		{StatusFixtureEmptyConversation, StatusFixtureEmptyMembers},
	} {
		if _, err := ci.ApplyMembership(ctx, m.id, ingest.MembershipReport{Members: m.members, Complete: true}); err != nil {
			tb.Fatalf("testkit: status fixture: snapshot %s: %v", m.id, err)
		}
	}
	h.JSONL.DrainQueues(tb)

	items := h.JSONL.Items(tb)
	adminOnly := make(map[AdminOnlyPopulation][]coretype.Item, len(h.AdminOnly))
	for p, its := range h.AdminOnly {
		adminOnly[p] = append([]coretype.Item(nil), its...)
	}
	source, err := os.ReadFile(h.JSONL.Path)
	if err != nil {
		tb.Fatalf("testkit: status fixture: read prepared source: %v", err)
	}
	if err := h.Close(); err != nil {
		tb.Fatalf("testkit: status fixture: close prepared store: %v", err)
	}
	files, err := readTree(h.StateDir)
	if err != nil {
		tb.Fatalf("testkit: status fixture: read prepared state directory: %v", err)
	}
	return &matrixTemplate{files: files, source: source, items: items, adminOnly: adminOnly, preparedAt: freshAt}
}

// WaitIngestReasonPrefix polls serve's status (as admin) until the ingest
// path is not operational with a reason starting with prefix, up to
// MatrixWaitTimeout, and returns the status that satisfied it. Serve must
// be running.
func (d *MatrixDeployment) WaitIngestReasonPrefix(tb testing.TB, ctx context.Context, prefix string) availability.Status {
	tb.Helper()
	return d.waitStatus(tb, ctx, fmt.Sprintf("ingest not operational with reason %q", prefix), func(st availability.Status) bool {
		return st.Ingest.State == availability.StateNotOperational && strings.HasPrefix(st.Ingest.Reason, prefix)
	})
}
