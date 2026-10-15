package core_test

// Scope: the Topic caller classification (Topics SRD SR-1) across every
// deployment state and the whole caller roster, on both core forms of
// the usage operation: serve's open-store form (core.TopicUsage) and the
// CLI's state-directory form (core.TopicUsageStateDir). Covers SR-1.1,
// SR-1.2 (the refusal's byte identity across causes), SR-1.3 (part: a
// retired owner), SR-1.4 (the classification side: who is admin) and
// SR-2.3 (part: a caller reads exactly its own owner's record);
// Resolutions 1, 2 and 3; PRD II-1, II-2, II-3, II-5 (part) and AD-1
// (usage) at unit level.
//
// In process, as caller_visibility_test.go does: testkit.Load with
// Options.JSONL (the JSONL main fixture, one cycle), each deployment
// resolved the way a one-shot Topic CLI call resolves it
// (core.ResolveTopicDeploymentStateDir, then LoadAdminSecret) from the
// state directory's real connectors.yaml and the entry's own
// visibility.yaml for that state (testkit.CallerRosterEntry
// .TopicVisibility), with membership freshness on the deployment's
// clock. Open mode is testkit.Load with no connectors; a config error is
// testkit.ConnectorsInvalidUnknownKey; the unresolved kind is the zero
// core.Deployment (serve form only: the CLI always resolves). The same
// resolved deployment drives both forms.
//
// The usage operation is the probe. Every SR-17.2 fixture owner has its
// own seeded figure set (testkit.TopicUsageSeeds, distinct in every
// counter), so an owner that read another's record would show it:
//
//   - TestTopicsIdentity_DeploymentStateByRoster: every SR-1.1 state x
//     every entry of testkit.CallerRoster and
//     testkit.CallerRosterNotRecognized x both forms, against the
//     roster's computed expectation (TopicExpectation): an owner reads
//     its own seeded figures, admin with `owner` reads each seeded
//     owner's, anything else gets exactly the tier-3 refusal and no
//     result.
//   - TestTopicsIdentity_MessageVisibilitySettingsChangeNoOutcome: II-3,
//     for bot A and the human, with human_callers fixed.
//   - TestTopicsIdentity_AdminNeedsAPresentSecret: with the admin secret
//     absent, rejected or insecure, declaring a secret is refused.
//   - TestTopicsIdentity_NoCachingAndRetiredOwner: no caching between
//     calls, and admin still reads a retired owner's figures (SR-1.3).
//   - TestTopicsIdentity_ClassifiedCallerAndTarget: the classification's
//     and targeting's own values, no store, and the zero caller.
//   - TestTopicsIdentity_TargetThenCheckOwner: the two targeting steps
//     (Target: tiers 3 and 4; CheckOwner: the tier-5 owner check) each
//     return only their own tiers, and a refused or zero pending target
//     fails closed.
//   - TestTopicsIdentity_RefusalIsOneTextForEveryCause: SR-1.2.
//   - TestTopicsIdentity_AddByDeploymentStateAndRoster: Epic 6b, add joins
//     the matrix: the same states x roster x forms, over unseeded
//     fixtures, with an add as the probe (an owner writes its own record,
//     admin with `owner` each seed owner's, anything else is refused and
//     writes nothing, and no add changes a non-target owner's usage).
//   - TestTopicsIdentity_ReadByDeploymentStateAndRoster: Epic 7, get, list
//     and owners join the matrix, over fixtures seeded through core (an owner
//     reads its own Topics and is refused owners; admin reads each owner's and
//     lists the owners; anything else gets the tier-3 refusal on all three).
//   - TestTopicsIdentity_ReadSettingsChangeNoOutcome: II-3 for the reads.
//   - TestTopicsIdentity_SearchByDeploymentStateAndRoster: Epic 3, lexical
//     search joins the matrix (an owner searches its own Topics, admin needs
//     `owner`, anything else gets the one tier-3 refusal in every mode).
//   - TestTopicsIdentity_AliasSettingsChangeNoOutcome: II-3 for alias add and
//     alias remove.
//   - TestTopicsIdentity_AliasByDeploymentStateAndRoster: Epic 10, alias add
//     and alias remove join the matrix (an owner acts on its own Topic, admin
//     with `owner` on each seed owner's, anything else gets the tier-3 refusal;
//     usage moves by the aliases' own bytes and only for the target).
//
// The II-3 variants are shared (iiThreeVariantsTI), as is assertReadRefusedTE
// from topics_errors_test.go.
//
// Not here: the catalogue texts, the tier table and pairs, and no-echo
// of `owner` and `intent` (topics_errors_test.go); the usage result's
// shape and limits (topics_ops_test.go); the store's usage read
// (internal/store/topic_read_test.go); both surfaces end to end and the
// identity matrix (the acceptance identity tests).
//
// Helpers use the TI suffix; topics_errors_test.go and
// topics_ops_test.go reuse topicFixtureTI, topicFormsTI,
// topicSecretsTI, usageWantTI and assertTopicErrorTI. callerSecretsCV
// and its declareCV are caller_visibility_test.go's.

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// ---------------------------------------------------------------------------
// Shared fixture and forms (also used by topics_errors_test.go and
// topics_ops_test.go)
// ---------------------------------------------------------------------------

// topicFixtureTI is one loaded state directory and the test's secrets.
type topicFixtureTI struct {
	h       *testkit.Handle
	secrets callerSecretsCV
}

// topicSecretsTI writes the test's secrets file (a present admin
// secret), applies it to the process and returns the admin secret and a
// wrong one. The test cannot then run in parallel (t.Setenv).
func topicSecretsTI(t *testing.T) callerSecretsCV {
	t.Helper()
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	w.Setenv(t)
	return callerSecretsCV{admin: w.AdminSecret, wrong: testkit.NewWrongSecret(t, w.AdminSecret)}
}

// loadTopicFixtureTI loads the JSONL main fixture (one cycle) and, when
// seed is set, every named usage figure set. Its state directory has no
// connectors.yaml until resolveTI writes one.
func loadTopicFixtureTI(t *testing.T, secrets callerSecretsCV, seed bool) *topicFixtureTI {
	t.Helper()
	h := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
	if seed {
		testkit.SeedTopicUsageOwners(t, h.Store.DB())
	}
	return &topicFixtureTI{h: h, secrets: secrets}
}

// loadOpenTopicFixtureTI loads the corpus with no connectors (open mode)
// and seeds every named figure set, so a refusal there is never an
// owner with no record.
func loadOpenTopicFixtureTI(t *testing.T, secrets callerSecretsCV) *topicFixtureTI {
	t.Helper()
	h := testkit.Load(t)
	testkit.SeedTopicUsageOwners(t, h.Store.DB())
	return &topicFixtureTI{h: h, secrets: secrets}
}

// resolveTopicTI resolves dir as a one-shot Topic CLI call does and loads
// the admin secret.
func resolveTopicTI(t *testing.T, dir string) core.Deployment {
	t.Helper()
	d, err := core.ResolveTopicDeploymentStateDir(context.Background(), dir)
	if err != nil {
		t.Fatalf("ResolveTopicDeploymentStateDir: %v", err)
	}
	return d.LoadAdminSecret(dir)
}

// resolveTI writes conn and vis into fx's state directory, resolves it
// (resolveTopicTI) and sets clock.
func (fx *topicFixtureTI) resolveTI(t *testing.T, conn testkit.ConnectorsFixture, vis testkit.VisibilityFixture, clock core.Clock) core.Deployment {
	t.Helper()
	conn.Write(t, fx.h.StateDir)
	vis.Write(t, fx.h.StateDir)
	d := resolveTopicTI(t, fx.h.StateDir)
	d.Clock = clock
	return d
}

// enforcedTI resolves fx's state directory as an enforced connector
// deployment with an empty visibility.yaml (bots accepted, no human
// caller), at the harness clock.
func (fx *topicFixtureTI) enforcedTI(t *testing.T) core.Deployment {
	t.Helper()
	d := fx.resolveTI(t, testkit.ConnectorsSingle(fx.h.JSONL.Path), testkit.VisibilityEmpty(), fx.h.JSONL.Clock)
	if d.Kind != core.DeploymentConnector || d.VisibilityConfigMissing || d.EnforcementDisabled() || d.AdminSecret.State() != config.AdminSecretPresent {
		t.Fatalf("premise: resolved to %q (missing %v, disabled %v, admin secret %v), want an enforced connector deployment with a present admin secret",
			d.Kind, d.VisibilityConfigMissing, d.EnforcementDisabled(), d.AdminSecret.State())
	}
	return d
}

// topicFormTI is one core form of the usage operation.
type topicFormTI struct {
	name string
	// stateDir: the CLI's state-directory form.
	stateDir bool
	usage    func(ctx context.Context, fx *topicFixtureTI, d core.Deployment, req core.TopicRequest, opts ...core.TopicOption) (core.TopicUsageResult, error)
}

// topicFormsTI are both forms. Each passes d as the deployment, ahead of
// opts.
var topicFormsTI = []topicFormTI{
	{"open store", false, func(ctx context.Context, fx *topicFixtureTI, d core.Deployment, req core.TopicRequest, opts ...core.TopicOption) (core.TopicUsageResult, error) {
		return core.TopicUsage(ctx, fx.h.Store, req, append([]core.TopicOption{core.WithTopicDeployment(d)}, opts...)...)
	}},
	{"state directory", true, func(ctx context.Context, fx *topicFixtureTI, d core.Deployment, req core.TopicRequest, opts ...core.TopicOption) (core.TopicUsageResult, error) {
		return core.TopicUsageStateDir(ctx, fx.h.StateDir, req, append([]core.TopicOption{core.WithTopicDeployment(d)}, opts...)...)
	}},
}

// usageWantTI is the usage result for figures u under caps.
func usageWantTI(u store.TopicUsage, caps testkit.TopicsCaps) core.TopicUsageResult {
	return core.TopicUsageResult{
		TopicsUsed: u.TopicsUsed, TopicsLimit: caps.MaxTopics,
		ValuesUsed: u.ValuesUsed, ValuesLimit: caps.MaxValues,
		BytesUsed: u.BytesUsed, BytesLimit: caps.MaxStorageBytes,
	}
}

// seededWantTI is the result owner reads with the default caps: its
// named figure set, or zeros when it has none.
func seededWantTI(owner string) core.TopicUsageResult {
	seed, _ := testkit.TopicUsageSeedOf(owner)
	return usageWantTI(seed.Usage, testkit.TopicsConfigDefaults())
}

// assertTopicErrorTI checks a refused call: err is exactly want (the
// catalogue error, by errors.Is and byte for byte, with want's tier), the
// result is zero, and the error text holds none of submitted nor any of
// secrets.
func assertTopicErrorTI(t *testing.T, what string, res core.TopicUsageResult, err error, want *core.TopicError, submitted []string, secrets ...testkit.TestSecret) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: no error (result %+v), want %q", what, res, want.Error())
		return
	}
	if !errors.Is(err, want) || err.Error() != want.Error() {
		t.Errorf("%s: error %q, want exactly %q", what, err.Error(), want.Error())
	}
	if tier, ok := core.TopicErrorTier(err); !ok || tier != want.Tier() {
		t.Errorf("%s: tier (%d, %v), want %d", what, tier, ok, want.Tier())
	}
	if res != (core.TopicUsageResult{}) {
		t.Errorf("%s: a refused call returned %+v", what, res)
	}
	for _, s := range submitted {
		if s != "" && strings.Contains(err.Error(), s) {
			t.Errorf("%s: the error text echoes a submitted value", what)
		}
	}
	testkit.AssertNoSecrets(t, what+" error", []byte(err.Error()), secrets...)
}

// assertSeedsDistinctTI fails unless the named figure sets differ in
// every counter, so a read of another owner's record shows.
func assertSeedsDistinctTI(t *testing.T) {
	t.Helper()
	seeds := testkit.TopicUsageSeeds
	for i := range seeds {
		for j := i + 1; j < len(seeds); j++ {
			a, b := seeds[i].Usage, seeds[j].Usage
			if a.TopicsUsed == b.TopicsUsed || a.ValuesUsed == b.ValuesUsed || a.BytesUsed == b.BytesUsed {
				t.Fatalf("premise: %s's and %s's figures share a counter", seeds[i].Name, seeds[j].Name)
			}
		}
	}
}

// ---------------------------------------------------------------------------
// The table
// ---------------------------------------------------------------------------

// stateTI is the fixture and the deployment of state s for entry e: the
// entry's own visibility.yaml for s, its clock (stale entries read
// testkit.RosterStaleAfter after the cycle), and a premise check of the
// resolved kind.
func (fx *topicFixtureTI) stateTI(t *testing.T, s testkit.TopicDeploymentState, e testkit.CallerRosterEntry, open *topicFixtureTI) (*topicFixtureTI, core.Deployment) {
	t.Helper()
	clock := core.Clock(fx.h.JSONL.Clock)
	if e.Stale {
		clock = testkit.NewTestClock(fx.h.JSONL.Clock.Now().Add(testkit.RosterStaleAfter))
	}
	conn := testkit.ConnectorsSingle(fx.h.JSONL.Path)
	var d core.Deployment
	switch s {
	case testkit.TopicStateOpen:
		d = resolveTopicTI(t, open.h.StateDir)
		d.Clock = clock
		if d.Kind != core.DeploymentOpen {
			t.Fatalf("premise: open mode resolved to %q", d.Kind)
		}
		return open, d
	case testkit.TopicStateEnforced, testkit.TopicStateDisabled, testkit.TopicStateVisibilityMissing:
		d = fx.resolveTI(t, conn, e.TopicVisibility(s), clock)
		if d.Kind != core.DeploymentConnector || d.EnforcementDisabled() != (s == testkit.TopicStateDisabled) ||
			d.VisibilityConfigMissing != (s == testkit.TopicStateVisibilityMissing) {
			t.Fatalf("premise: %s/%s resolved to {%q, disabled %v, missing %v}", s, e.Name, d.Kind, d.EnforcementDisabled(), d.VisibilityConfigMissing)
		}
	case testkit.TopicStateConfigError:
		d = fx.resolveTI(t, testkit.ConnectorsInvalidUnknownKey(), e.TopicVisibility(s), clock)
		if d.Kind != core.DeploymentConfigError {
			t.Fatalf("premise: the config error resolved to %q", d.Kind)
		}
	case testkit.TopicStateUnresolved:
		d = core.Deployment{}
	default:
		t.Fatalf("unknown Topic deployment state %v", s)
	}
	if s != testkit.TopicStateUnresolved && s != testkit.TopicStateOpen && d.AdminSecret.State() != config.AdminSecretPresent {
		t.Fatalf("premise: %s admin secret %v, want present", s, d.AdminSecret.State())
	}
	return fx, d
}

// checkExpectationTI runs entry e's call on form f and checks it against
// exp.
func checkExpectationTI(t *testing.T, fx *topicFixtureTI, f topicFormTI, d core.Deployment, e testkit.CallerRosterEntry, exp testkit.TopicExpectation) {
	t.Helper()
	ctx := context.Background()
	decl := fx.secrets.declareCV(e)
	switch exp.Outcome {
	case testkit.TopicOwner:
		res, err := f.usage(ctx, fx, d, core.TopicRequest{Caller: decl})
		if want := seededWantTI(exp.Owner); err != nil || res != want {
			t.Errorf("owner usage = (%+v, %v), want its own (%+v, nil)", res, err, want)
		}
	case testkit.TopicAdmin:
		for _, seed := range testkit.TopicUsageSeeds {
			res, err := f.usage(ctx, fx, d, core.TopicRequest{Caller: decl, Owner: seed.Owner, OwnerSupplied: true})
			if want := seededWantTI(seed.Owner); err != nil || res != want {
				t.Errorf("admin usage of %s = (%+v, %v), want (%+v, nil)", seed.Name, res, err, want)
			}
		}
	case testkit.TopicRefused:
		if exp.Refusal != core.ErrTopicCallerIdentityRequired.Error() {
			t.Fatalf("premise: the roster's refusal text is not the core tier-3 constant")
		}
		var submitted []string
		if e.Declares == testkit.RosterDeclaresPoster {
			submitted = []string{e.Poster}
		}
		res, err := f.usage(ctx, fx, d, core.TopicRequest{Caller: decl})
		assertTopicErrorTI(t, "refused usage", res, err, core.ErrTopicCallerIdentityRequired, submitted, fx.secrets.admin, fx.secrets.wrong)
	default:
		t.Fatalf("unknown Topic outcome %v", exp.Outcome)
	}
}

// TestTopicsIdentity_DeploymentStateByRoster: every SR-1.1 deployment
// state x every roster entry x both forms matches the roster's computed
// Topic expectation (see the file comment). Rows run in sequence: the
// deployments load the admin secret from the test's own secrets file.
func TestTopicsIdentity_DeploymentStateByRoster(t *testing.T) {
	assertSeedsDistinctTI(t)
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, true)
	open := loadOpenTopicFixtureTI(t, secrets)
	entries := append(slices.Clone(testkit.CallerRoster), testkit.CallerRosterNotRecognized...)

	// Premise: in each connector state the roster holds an admin, an
	// owner and a refused entry, so a classification that ignored the
	// caller would fail rows; and the human's outcome depends on
	// visibility.yaml being present (Resolution 1).
	for _, s := range testkit.TopicDeploymentStates {
		seen := map[testkit.TopicOutcome]bool{}
		for _, e := range entries {
			seen[e.TopicExpectation(s).Outcome] = true
		}
		if s.Connector() && (!seen[testkit.TopicAdmin] || !seen[testkit.TopicOwner] || !seen[testkit.TopicRefused]) {
			t.Fatalf("premise: %s has outcomes %v, want admin, owner and refused", s, seen)
		}
	}
	human := testkit.RosterHumanAllowlisted
	if human.TopicExpectation(testkit.TopicStateEnforced).Outcome != testkit.TopicOwner ||
		human.TopicExpectation(testkit.TopicStateVisibilityMissing).Outcome != testkit.TopicRefused {
		t.Fatalf("premise: the allowlisted human is not an owner only where visibility.yaml lists it")
	}

	for _, s := range testkit.TopicDeploymentStates {
		for _, e := range entries {
			sfx, d := fx.stateTI(t, s, e, open)
			exp := e.TopicExpectation(s)
			for _, f := range topicFormsTI {
				if f.stateDir && s == testkit.TopicStateUnresolved {
					continue // the CLI always resolves its deployment
				}
				t.Run(s.String()+"/"+e.Name+"/"+f.name, func(t *testing.T) {
					checkExpectationTI(t, sfx, f, d, e, exp)
				})
			}
		}
	}
}

// ---------------------------------------------------------------------------
// II-3: message-visibility settings change no outcome
// ---------------------------------------------------------------------------

// iiThreeCallersTI are the callers of the II-3 rows: bot A and the human, each
// with its fixture owner.
var iiThreeCallersTI = []struct {
	name   string
	native string
	owner  string
}{
	{"bot A", testkit.JSONLBotOne, testkit.TopicUsageBotOne.Owner},
	{"human", testkit.JSONLHuman, testkit.TopicUsageHuman.Owner},
}

// iiThreeVariantTI is one message-visibility setting of the II-3 rows: a
// visibility.yaml with human_callers fixed, read at a fresh or stale clock.
type iiThreeVariantTI struct {
	name  string
	spec  func(native string) testkit.VisibilitySpec
	clock core.Clock
}

// iiThreeVariantsTI are the II-3 variants over fx (defaults, a grant, denies,
// membership_max_age, enforce, stale memberships) and the base spec they
// vary (only human_callers set).
func iiThreeVariantsTI(fx *topicFixtureTI) ([]iiThreeVariantTI, func(string) testkit.VisibilitySpec) {
	fresh := fx.h.JSONL.Clock
	stale := testkit.NewTestClock(fresh.Now().Add(testkit.RosterStaleAfter))
	humanID := testkit.JSONLPosterID(testkit.JSONLHuman)
	base := func(string) testkit.VisibilitySpec { return testkit.VisibilitySpec{HumanCallers: []string{humanID}} }
	with := func(mod func(native string, s *testkit.VisibilitySpec)) func(string) testkit.VisibilitySpec {
		return func(native string) testkit.VisibilitySpec {
			s := base(native)
			mod(native, &s)
			return s
		}
	}
	return []iiThreeVariantTI{
		{"defaults, fresh memberships", base, fresh},
		{"defaults, stale memberships", base, stale},
		{"a grant", with(func(n string, s *testkit.VisibilitySpec) {
			s.Grants = []testkit.VisibilityEntry{testkit.VisibilityGrant(n, testkit.JSONLChannelTwo)}
		}), fresh},
		{"denies on member conversations", with(func(n string, s *testkit.VisibilitySpec) {
			s.Denies = []testkit.VisibilityEntry{testkit.VisibilityGrant(n, testkit.JSONLChannelOne, testkit.JSONLDM)}
		}), fresh},
		{"a grant and a deny, stale memberships", with(func(n string, s *testkit.VisibilitySpec) {
			s.Grants = []testkit.VisibilityEntry{testkit.VisibilityGrant(n, testkit.JSONLChannelTwo)}
			s.Denies = []testkit.VisibilityEntry{testkit.VisibilityGrant(n, testkit.JSONLChannelOne)}
		}), stale},
		{"a longer membership_max_age, stale clock", with(func(_ string, s *testkit.VisibilitySpec) {
			s.MembershipMaxAge = (2 * testkit.RosterStaleAfter).String()
		}), stale},
		{"enforce: true", with(func(_ string, s *testkit.VisibilitySpec) { s.Enforce = testkit.JSONLBool(true) }), fresh},
		{"enforce: false", with(func(_ string, s *testkit.VisibilitySpec) { s.Enforce = testkit.JSONLBool(false) }), fresh},
	}, base
}

// TestTopicsIdentity_MessageVisibilitySettingsChangeNoOutcome: for bot A
// and the human, with human_callers fixed (listing the human), varying
// grants, denies, membership_max_age, enforce and the memberships
// themselves (fresh, stale, and changed by a cycle) leaves each caller
// reading exactly its own figures on both forms, byte for byte the same
// result under every variant (Resolution 1, PRD II-3).
func TestTopicsIdentity_MessageVisibilitySettingsChangeNoOutcome(t *testing.T) {
	assertSeedsDistinctTI(t)
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, true)
	conn := testkit.ConnectorsSingle(fx.h.JSONL.Path)
	callers := iiThreeCallersTI
	variants, base := iiThreeVariantsTI(fx)

	ctx := context.Background()
	for _, c := range callers {
		want := seededWantTI(c.owner)
		var first []byte
		check := func(t *testing.T, what string, d core.Deployment) {
			t.Helper()
			for _, f := range topicFormsTI {
				res, err := f.usage(ctx, fx, d, core.TopicRequest{Caller: core.DeclareCaller(c.owner)})
				if err != nil || res != want {
					t.Errorf("%s/%s: usage = (%+v, %v), want (%+v, nil)", what, f.name, res, err, want)
					continue
				}
				b, err := core.EncodeTopicResult(res)
				if err != nil {
					t.Fatalf("EncodeTopicResult: %v", err)
				}
				if first == nil {
					first = b
				} else if string(b) != string(first) {
					t.Errorf("%s/%s: result bytes differ from the first variant's", what, f.name)
				}
			}
		}
		for _, v := range variants {
			t.Run(c.name+"/"+v.name, func(t *testing.T) {
				d := fx.resolveTI(t, conn, testkit.VisibilityPresent("ii3-"+v.name, v.spec(c.native)), v.clock)
				if d.Kind != core.DeploymentConnector || d.VisibilityConfigMissing {
					t.Fatalf("premise: resolved to %q (missing %v)", d.Kind, d.VisibilityConfigMissing)
				}
				check(t, v.name, d)
			})
		}
	}

	// The memberships themselves change: bot A leaves channel one in a
	// new cycle. Last, since it changes the fixture.
	if len(testkit.JSONLScriptLeave.Records) == 0 {
		t.Fatalf("premise: the leave script is empty")
	}
	fx.h.JSONL.AppendScript(t, testkit.JSONLScriptLeave)
	fx.h.JSONL.Cycle(t)
	for _, c := range callers {
		t.Run(c.name+"/after a membership change", func(t *testing.T) {
			d := fx.resolveTI(t, conn, testkit.VisibilityPresent("ii3-after-leave", base(c.native)), fx.h.JSONL.Clock)
			for _, f := range topicFormsTI {
				res, err := f.usage(ctx, fx, d, core.TopicRequest{Caller: core.DeclareCaller(c.owner)})
				if want := seededWantTI(c.owner); err != nil || res != want {
					t.Errorf("%s: usage = (%+v, %v), want (%+v, nil)", f.name, res, err, want)
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Admin needs a present secret
// ---------------------------------------------------------------------------

// TestTopicsIdentity_AdminNeedsAPresentSecret: with the admin secret
// absent, rejected or insecure, admin is disabled in every state that
// offers it (a connector deployment and a config error): declaring the
// configured value, and declaring a fresh strong secret, are each the
// tier-3 refusal on both forms, with `owner` naming a seeded bot or not.
// Admin with a present secret, and its absence in open and unresolved
// states, are TestTopicsIdentity_DeploymentStateByRoster's rows.
func TestTopicsIdentity_AdminNeedsAPresentSecret(t *testing.T) {
	type secretCaseTI struct {
		name    string
		secrets testkit.SecretsFixture
		state   config.AdminSecretState
	}
	cases := []secretCaseTI{
		{"absent, no file", testkit.SecretsFixture{Variant: testkit.SecretsAbsent}, config.AdminSecretAbsent},
		{"absent, no admin key", testkit.SecretsFixture{Variant: testkit.SecretsNoAdminKey}, config.AdminSecretAbsent},
		{"rejected, group bits", testkit.SecretsFixture{Variant: testkit.SecretsGroupBits}, config.AdminSecretRejected},
		{"rejected, parse failure", testkit.SecretsFixture{Variant: testkit.SecretsParseFailure}, config.AdminSecretRejected},
	}
	for _, kind := range testkit.WeakSecretKinds {
		cases = append(cases, secretCaseTI{"insecure, " + kind.String(),
			testkit.SecretsFixture{AdminSecret: testkit.NewWeakSecret(t, kind)}, config.AdminSecretInsecure})
	}

	fx := loadTopicFixtureTI(t, callerSecretsCV{}, true)
	conn := testkit.ConnectorsSingle(fx.h.JSONL.Path)
	ctx := context.Background()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w := testkit.WriteSecretsFile(t, c.secrets)
			w.Setenv(t)
			strong := testkit.NewAdminSecret(t)
			states := []struct {
				name string
				d    core.Deployment
			}{
				{"enforced", fx.resolveTI(t, conn, testkit.VisibilityEmpty(), fx.h.JSONL.Clock)},
				{"visibility config missing", fx.resolveTI(t, conn, testkit.VisibilityAbsent(), fx.h.JSONL.Clock)},
				{"disabled", fx.resolveTI(t, conn, testkit.VisibilityDisabled(), fx.h.JSONL.Clock)},
				{"config error", fx.resolveTI(t, testkit.ConnectorsInvalidUnknownKey(), testkit.VisibilityEmpty(), fx.h.JSONL.Clock)},
			}
			for _, st := range states {
				if st.d.AdminSecret.State() != c.state {
					t.Fatalf("premise: %s admin secret state %v, want %v", st.name, st.d.AdminSecret.State(), c.state)
				}
				for _, decl := range []struct {
					name   string
					secret testkit.TestSecret
				}{{"the configured value", w.AdminSecret}, {"a fresh strong secret", strong}} {
					for _, owner := range []bool{false, true} {
						req := core.TopicRequest{Caller: core.DeclareCaller(decl.secret.Reveal())}
						if owner {
							req.Owner, req.OwnerSupplied = testkit.TopicUsageBotOne.Owner, true
						}
						for _, f := range topicFormsTI {
							res, err := f.usage(ctx, fx, st.d, req)
							what := st.name + "/" + decl.name + "/" + f.name
							if owner {
								what += "/with owner"
							}
							assertTopicErrorTI(t, what, res, err, core.ErrTopicCallerIdentityRequired, nil, w.AdminSecret, strong)
						}
					}
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// No caching; the retired owner
// ---------------------------------------------------------------------------

// TestTopicsIdentity_NoCachingAndRetiredOwner: bot B, accepted on one
// call, is refused on the next once a JSONL script reports it gone and
// the cycle runs, on the deployment already resolved (nothing is cached
// between calls) and on a fresh resolution alike. Admin naming it then
// still reads its seeded figures unchanged (SR-1.3: a retired owner's
// Topics stay, reachable by admin only).
func TestTopicsIdentity_NoCachingAndRetiredOwner(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, true)
	bot := testkit.TopicUsageBotTwo
	if script := testkit.JSONLScriptGoingGone.Records; len(script) != 1 || testkit.JSONLPosterID(script[0].ID) != bot.Owner {
		t.Fatalf("premise: the going-gone script does not report bot B alone")
	}
	d := fx.enforcedTI(t)
	ctx := context.Background()
	asBot := core.TopicRequest{Caller: core.DeclareCaller(bot.Owner)}
	asAdmin := core.TopicRequest{Caller: core.DeclareCaller(secrets.admin.Reveal()), Owner: bot.Owner, OwnerSupplied: true}
	want := seededWantTI(bot.Owner)

	for _, f := range topicFormsTI {
		if res, err := f.usage(ctx, fx, d, asBot); err != nil || res != want {
			t.Fatalf("%s: before: usage = (%+v, %v), want (%+v, nil)", f.name, res, err, want)
		}
	}

	fx.h.JSONL.AppendScript(t, testkit.JSONLScriptGoingGone)
	fx.h.JSONL.Cycle(t)

	fresh := fx.enforcedTI(t)
	for _, f := range topicFormsTI {
		for _, dd := range []struct {
			name string
			d    core.Deployment
		}{{"same deployment", d}, {"fresh resolution", fresh}} {
			res, err := f.usage(ctx, fx, dd.d, asBot)
			assertTopicErrorTI(t, f.name+"/"+dd.name+"/gone bot", res, err, core.ErrTopicCallerIdentityRequired, []string{bot.Owner}, secrets.admin)
			if res, err := f.usage(ctx, fx, dd.d, asAdmin); err != nil || res != want {
				t.Errorf("%s/%s: admin usage of the retired owner = (%+v, %v), want (%+v, nil)", f.name, dd.name, res, err, want)
			}
		}
	}
}

// ---------------------------------------------------------------------------
// The classification's values
// ---------------------------------------------------------------------------

// TestTopicsIdentity_ClassifiedCallerAndTarget: the classification's
// own values, on both its forms (over the open store and over the state
// directory): admin is admin and owns nothing; an accepted bot is an
// owner whose identity is its poster ID; with no store (an empty
// database) the bot is refused and admin is still admin. Targeting (both
// steps, targetTI) gives an owner its own identity and admin its
// well-formed target, flagged ByAdmin. The zero TopicCaller is refused at
// every step, and so is the pending target it gets.
func TestTopicsIdentity_ClassifiedCallerAndTarget(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	d := fx.enforcedTI(t)
	ctx := context.Background()
	bot := testkit.TopicUsageBotOne.Owner
	admin := core.DeclareCaller(secrets.admin.Reveal())
	forms := []struct {
		name     string
		classify func(core.CallerDeclaration) (core.TopicCaller, error)
	}{
		{"open store", func(c core.CallerDeclaration) (core.TopicCaller, error) {
			return d.ClassifyTopicCaller(ctx, fx.h.Store, c)
		}},
		{"state directory", func(c core.CallerDeclaration) (core.TopicCaller, error) {
			return d.ClassifyTopicCallerStateDir(ctx, fx.h.StateDir, c)
		}},
	}
	for _, f := range forms {
		t.Run(f.name, func(t *testing.T) {
			a, err := f.classify(admin)
			if err != nil || !a.IsAdmin() || a.IsOwner() || a.Owner() != "" {
				t.Errorf("admin = {admin %v, owner %v, %q} (%v), want admin owning nothing", a.IsAdmin(), a.IsOwner(), a.Owner(), err)
			}
			o, err := f.classify(core.DeclareCaller(bot))
			if err != nil || o.IsAdmin() || !o.IsOwner() || o.Owner() != bot {
				t.Errorf("bot = {admin %v, owner %v, %q} (%v), want the owner %q", o.IsAdmin(), o.IsOwner(), o.Owner(), err, bot)
			}
			if tg, err := targetTI(o, core.TopicTargeting{}); err != nil || tg.Owner() != bot || tg.ByAdmin() {
				t.Errorf("bot target = {%q, by admin %v} (%v), want its own identity", tg.Owner(), tg.ByAdmin(), err)
			}
			if tg, err := targetTI(a, core.TopicTargeting{Owner: bot, OwnerSupplied: true}); err != nil || tg.Owner() != bot || !tg.ByAdmin() {
				t.Errorf("admin target = {%q, by admin %v} (%v), want the named owner by admin", tg.Owner(), tg.ByAdmin(), err)
			}
		})
	}

	t.Run("no store", func(t *testing.T) {
		c, err := d.ClassifyTopicCaller(ctx, nil, core.DeclareCaller(bot))
		assertTopicErrorTI(t, "bot over no store", core.TopicUsageResult{}, err, core.ErrTopicCallerIdentityRequired, []string{bot})
		if c.IsAdmin() || c.IsOwner() {
			t.Errorf("a refused classification is admin %v, owner %v", c.IsAdmin(), c.IsOwner())
		}
		if a, err := d.ClassifyTopicCaller(ctx, nil, admin); err != nil || !a.IsAdmin() {
			t.Errorf("admin over no store = admin %v (%v), want admin", a.IsAdmin(), err)
		}
	})

	t.Run("zero caller", func(t *testing.T) {
		var zero core.TopicCaller
		if zero.IsAdmin() || zero.IsOwner() || zero.Owner() != "" {
			t.Errorf("zero caller = {admin %v, owner %v, %q}, want refused", zero.IsAdmin(), zero.IsOwner(), zero.Owner())
		}
		for _, in := range []core.TopicTargeting{{}, {Owner: bot, OwnerSupplied: true}, {OwnerSupplied: true}} {
			p, err := zero.Target(in)
			assertTopicErrorTI(t, "zero caller target", core.TopicUsageResult{}, err, core.ErrTopicCallerIdentityRequired, []string{in.Owner})
			// The pending target it returns fails closed too: no owner.
			tg, err := p.CheckOwner()
			assertTopicErrorTI(t, "zero caller's pending target", core.TopicUsageResult{}, err, core.ErrTopicCallerIdentityRequired, []string{in.Owner})
			if tg.Owner() != "" || tg.ByAdmin() {
				t.Errorf("zero caller target = {%q, by admin %v}, want none", tg.Owner(), tg.ByAdmin())
			}
		}
	})
}

// targetTI runs both targeting steps, as an operation with no other
// tier-5 check does: Target, then CheckOwner on its result. The first
// error is returned.
func targetTI(c core.TopicCaller, in core.TopicTargeting) (core.TopicTarget, error) {
	p, err := c.Target(in)
	if err != nil {
		return core.TopicTarget{}, err
	}
	return p.CheckOwner()
}

// TestTopicsIdentity_TargetThenCheckOwner: the two targeting steps each
// return only their own tiers (SR-7.2). Target, over a classified admin
// and bot, is tiers 3 and 4 only: it passes every supplied admin
// `owner`, malformed, empty or the admin secret included, and never
// returns the tier-5 error; a non-admin supplying `owner` (empty, its own
// identity, another bot's, malformed) is tier 4
// ErrTopicAdminCallerRequired, and admin with no `owner` tier 4
// ErrTopicOwnerRequired. CheckOwner on a passed pending target is the
// tier-5 step: ErrTopicOwnerMalformed and no target for admin's
// malformed, empty, admin-secret or other-secret `owner`; the named owner
// by admin for a well-formed one, known to recall or not; the bot's own
// identity for the bot. The pending target returned with a Target error,
// and the zero PendingTopicTarget, fail closed at CheckOwner with tier
// 3. The usage operation's end-to-end tier rows are
// topics_errors_test.go's.
func TestTopicsIdentity_TargetThenCheckOwner(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	d := fx.enforcedTI(t)
	ctx := context.Background()
	bot := testkit.TopicUsageBotOne.Owner
	other := testkit.TopicUsageBotTwo.Owner
	admin, err := d.ClassifyTopicCaller(ctx, fx.h.Store, core.DeclareCaller(secrets.admin.Reveal()))
	if err != nil || !admin.IsAdmin() {
		t.Fatalf("premise: admin classified as admin %v (%v)", admin.IsAdmin(), err)
	}
	owner, err := d.ClassifyTopicCaller(ctx, fx.h.Store, core.DeclareCaller(bot))
	if err != nil || owner.Owner() != bot {
		t.Fatalf("premise: the bot classified as owner %q (%v), want %q", owner.Owner(), err, bot)
	}
	supplied := func(v string) core.TopicTargeting { return core.TopicTargeting{Owner: v, OwnerSupplied: true} }

	rows := []struct {
		name   string
		caller core.TopicCaller
		in     core.TopicTargeting
		// targetErr is Target's error; nil means it passes.
		targetErr *core.TopicError
		// checkErr is CheckOwner's error on Target's result; nil means
		// the target is wantOwner, by admin when byAdmin.
		checkErr  *core.TopicError
		wantOwner string
		byAdmin   bool
	}{
		{"admin, malformed owner", admin, supplied(testkit.CallerMalformedPosterID), nil, core.ErrTopicOwnerMalformed, "", false},
		{"admin, empty owner", admin, supplied(""), nil, core.ErrTopicOwnerMalformed, "", false},
		{"admin, the admin secret as owner", admin, supplied(secrets.admin.Reveal()), nil, core.ErrTopicOwnerMalformed, "", false},
		{"admin, another strong secret as owner", admin, supplied(secrets.wrong.Reveal()), nil, core.ErrTopicOwnerMalformed, "", false},
		{"admin, a known owner", admin, supplied(bot), nil, nil, bot, true},
		{"admin, a well-formed unknown owner", admin, supplied(testkit.CallerUnknownPosterID), nil, nil, testkit.CallerUnknownPosterID, true},
		{"admin, an unconfigured instance's owner", admin, supplied(testkit.CallerUnconfiguredInstancePosterID), nil, nil, testkit.CallerUnconfiguredInstancePosterID, true},
		{"admin, no owner", admin, core.TopicTargeting{}, core.ErrTopicOwnerRequired, core.ErrTopicCallerIdentityRequired, "", false},
		{"admin, owner value but not supplied", admin, core.TopicTargeting{Owner: bot}, core.ErrTopicOwnerRequired, core.ErrTopicCallerIdentityRequired, "", false},
		{"bot, no owner", owner, core.TopicTargeting{}, nil, nil, bot, false},
		{"bot, empty owner", owner, supplied(""), core.ErrTopicAdminCallerRequired, core.ErrTopicCallerIdentityRequired, "", false},
		{"bot, its own identity", owner, supplied(bot), core.ErrTopicAdminCallerRequired, core.ErrTopicCallerIdentityRequired, "", false},
		{"bot, another bot", owner, supplied(other), core.ErrTopicAdminCallerRequired, core.ErrTopicCallerIdentityRequired, "", false},
		{"bot, a malformed owner", owner, supplied(testkit.CallerMalformedPosterID), core.ErrTopicAdminCallerRequired, core.ErrTopicCallerIdentityRequired, "", false},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			submitted := []string{r.in.Owner}
			p, err := r.caller.Target(r.in)
			if errors.Is(err, core.ErrTopicOwnerMalformed) {
				t.Fatalf("Target returned the tier-5 error %q", err.Error())
			}
			if r.targetErr == nil {
				if err != nil {
					t.Fatalf("Target = %v, want it to pass", err)
				}
			} else {
				assertTopicErrorTI(t, "Target", core.TopicUsageResult{}, err, r.targetErr, submitted, secrets.admin, secrets.wrong)
			}
			tg, err := p.CheckOwner()
			if r.checkErr != nil {
				assertTopicErrorTI(t, "CheckOwner", core.TopicUsageResult{}, err, r.checkErr, submitted, secrets.admin, secrets.wrong)
				if tg != (core.TopicTarget{}) {
					t.Errorf("CheckOwner refused but returned {%q, by admin %v}", tg.Owner(), tg.ByAdmin())
				}
				return
			}
			if err != nil || tg.Owner() != r.wantOwner || tg.ByAdmin() != r.byAdmin {
				t.Errorf("CheckOwner = {%q, by admin %v} (%v), want {%q, by admin %v}", tg.Owner(), tg.ByAdmin(), err, r.wantOwner, r.byAdmin)
			}
		})
	}

	t.Run("zero pending target", func(t *testing.T) {
		var zero core.PendingTopicTarget
		tg, err := zero.CheckOwner()
		assertTopicErrorTI(t, "zero pending target", core.TopicUsageResult{}, err, core.ErrTopicCallerIdentityRequired, nil)
		if tg != (core.TopicTarget{}) {
			t.Errorf("zero pending target = {%q, by admin %v}, want none", tg.Owner(), tg.ByAdmin())
		}
	})
}

// ---------------------------------------------------------------------------
// SR-1.2: one text for every cause
// ---------------------------------------------------------------------------

// TestTopicsIdentity_RefusalIsOneTextForEveryCause: the refusal is
// byte-identical for nothing declared, an unknown poster, a malformed
// ID, an unconfigured instance, a wrong secret, open mode, a config
// error and the unresolved kind, on every form each cause reaches; it is
// tier 3, names no cause and mentions neither admin nor any owner.
func TestTopicsIdentity_RefusalIsOneTextForEveryCause(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, true)
	open := loadOpenTopicFixtureTI(t, secrets)
	enforced := fx.enforcedTI(t)
	configError := fx.resolveTI(t, testkit.ConnectorsInvalidUnknownKey(), testkit.VisibilityEmpty(), fx.h.JSONL.Clock)
	if configError.Kind != core.DeploymentConfigError {
		t.Fatalf("premise: the config error resolved to %q", configError.Kind)
	}
	openD := resolveTopicTI(t, open.h.StateDir)
	if openD.Kind != core.DeploymentOpen {
		t.Fatalf("premise: open mode resolved to %q", openD.Kind)
	}
	bot := testkit.TopicUsageBotOne.Owner

	causes := []struct {
		name     string
		fx       *topicFixtureTI
		d        core.Deployment
		decl     core.CallerDeclaration
		declared string
		serve    bool // serve form only
	}{
		{"nothing declared", fx, enforced, core.CallerDeclaration{}, "", false},
		{"an unknown poster", fx, enforced, core.DeclareCaller(testkit.CallerUnknownPosterID), testkit.CallerUnknownPosterID, false},
		{"a malformed ID", fx, enforced, core.DeclareCaller(testkit.CallerMalformedPosterID), testkit.CallerMalformedPosterID, false},
		{"an unconfigured instance", fx, enforced, core.DeclareCaller(testkit.CallerUnconfiguredInstancePosterID), testkit.CallerUnconfiguredInstancePosterID, false},
		{"a wrong secret", fx, enforced, core.DeclareCaller(secrets.wrong.Reveal()), "", false},
		{"open mode", open, openD, core.DeclareCaller(bot), bot, false},
		{"a config error", fx, configError, core.DeclareCaller(bot), bot, false},
		{"the unresolved kind", fx, core.Deployment{}, core.DeclareCaller(bot), bot, true},
	}
	texts := map[string][]string{}
	for _, c := range causes {
		for _, f := range topicFormsTI {
			if c.serve && f.stateDir {
				continue
			}
			what := c.name + "/" + f.name
			res, err := f.usage(context.Background(), c.fx, c.d, core.TopicRequest{Caller: c.decl})
			assertTopicErrorTI(t, what, res, err, core.ErrTopicCallerIdentityRequired, []string{c.declared}, secrets.admin, secrets.wrong)
			if err != nil {
				texts[err.Error()] = append(texts[err.Error()], what)
			}
		}
	}
	if len(texts) != 1 {
		t.Errorf("the refusal has %d distinct texts across causes, want 1: %v", len(texts), texts)
	}
	for text := range texts {
		lower := strings.ToLower(text)
		if strings.Contains(lower, "admin") || strings.Contains(lower, "owner") {
			t.Errorf("the refusal %q mentions admin or an owner", text)
		}
	}
}

// ---------------------------------------------------------------------------
// Add joins the matrix (Epic 6b)
// ---------------------------------------------------------------------------

// addIdentityTI is the add matrix's state: the next fresh value index, so no
// call ever meets a value an earlier call stored.
type addIdentityTI struct {
	next int
}

// freshTI is the next distinct value.
func (m *addIdentityTI) freshTI() []byte {
	v := addValueTO(m.next)
	m.next++
	return v
}

// usageSnapshotTI is the usage of every seed owner and extra, on fx's store.
func usageSnapshotTI(t *testing.T, fx *topicFixtureTI, extra ...string) map[string]store.TopicUsage {
	t.Helper()
	out := map[string]store.TopicUsage{}
	owners := extra
	for _, s := range testkit.TopicUsageSeeds {
		owners = append(owners, s.Owner)
	}
	for _, o := range owners {
		u, err := fx.h.Store.TopicUsage(context.Background(), o)
		if err != nil {
			t.Fatalf("TopicUsage: %v", err)
		}
		out[o] = u
	}
	return out
}

// topicRowCountsTI is how many owner records and Topic rows fx's database
// holds, of any state.
type topicRowCountsTI struct{ owners, topics int }

func readTopicRowCountsTI(t *testing.T, fx *topicFixtureTI) topicRowCountsTI {
	t.Helper()
	var c topicRowCountsTI
	db := fx.h.Store.DB()
	if err := db.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM topic_owners`).Scan(&c.owners); err != nil {
		t.Fatalf("count owner records: %v", err)
	}
	if err := db.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM topics`).Scan(&c.topics); err != nil {
		t.Fatalf("count Topic rows: %v", err)
	}
	return c
}

// checkAddExpectationTI runs entry e's add on form f and checks it against
// exp, the way checkExpectationTI checks usage: an owner adds to its own
// record, admin with `owner` to each seed owner's, anything else gets
// exactly the tier-3 refusal; and in every case no other owner's usage
// changes (an add that reached another owner's record would show).
func (m *addIdentityTI) checkAddExpectationTI(t *testing.T, fx *topicFixtureTI, f addFormTO, d core.Deployment, e testkit.CallerRosterEntry, exp testkit.TopicExpectation) {
	t.Helper()
	ctx := context.Background()
	decl := fx.secrets.declareCV(e)
	before := usageSnapshotTI(t, fx, exp.Owner)
	// assertOnly checks that the owners named grew by exactly one value and
	// every other owner's usage is as it was.
	assertOnly := func(what string, grew ...string) {
		t.Helper()
		after := usageSnapshotTI(t, fx, exp.Owner)
		for o, b := range before {
			if slices.Contains(grew, o) {
				if after[o].ValuesUsed != b.ValuesUsed+1 || after[o].BytesUsed <= b.BytesUsed {
					t.Errorf("%s: usage of the target %+v -> %+v, want one more value", what, b, after[o])
				}
			} else if after[o] != b {
				t.Errorf("%s: usage of a non-target owner %+v -> %+v, want unchanged", what, b, after[o])
			}
		}
		before = after
	}
	addAs := func(owner string, supplied bool) {
		t.Helper()
		req := testkit.CoreTopicAddRequest(decl, testkit.TopicKeyPlaceholder, m.freshTI())
		req.Owner, req.OwnerSupplied = owner, supplied
		res, err := f.add(ctx, fx, d, req)
		if err != nil {
			t.Errorf("add as %s: %v, want it accepted", e.Name, err)
			return
		}
		if !slices.Equal(res.Outcomes, []string{core.TopicOutcomeAdded}) {
			t.Errorf("add as %s: outcomes %v, want one %s", e.Name, res.Outcomes, core.TopicOutcomeAdded)
		}
		target := owner
		if !supplied {
			target = exp.Owner
		}
		assertOnly("add as "+e.Name, target)
	}
	switch exp.Outcome {
	case testkit.TopicOwner:
		addAs("", false)
	case testkit.TopicAdmin:
		for _, seed := range testkit.TopicUsageSeeds {
			addAs(seed.Owner, true)
		}
	case testkit.TopicRefused:
		if exp.Refusal != core.ErrTopicCallerIdentityRequired.Error() {
			t.Fatalf("premise: the roster's refusal text is not the core tier-3 constant")
		}
		var submitted []string
		if e.Declares == testkit.RosterDeclaresPoster {
			submitted = []string{e.Poster}
		}
		req := testkit.CoreTopicAddRequest(decl, testkit.TopicKeyPlaceholder, m.freshTI())
		rowsBefore := readTopicRowCountsTI(t, fx)
		res, err := f.add(ctx, fx, d, req)
		assertAddErrorTO(t, "refused add", res, err, core.ErrTopicCallerIdentityRequired, submitted, fx.secrets.admin, fx.secrets.wrong)
		assertOnly("refused add")
		// Refused means nothing written for anyone: no owner record and no
		// Topic row appears (usage alone would read an unwritten owner as zeros).
		if after := readTopicRowCountsTI(t, fx); after != rowsBefore {
			t.Errorf("refused add: owner records and Topic rows %+v -> %+v, want unchanged", rowsBefore, after)
		}
	default:
		t.Fatalf("unknown Topic outcome %v", exp.Outcome)
	}
}

// TestTopicsIdentity_AddByDeploymentStateAndRoster: add joins the identity
// matrix. Every SR-1.1 deployment state x every roster entry x both forms
// matches the roster's computed Topic expectation, as usage does: an owner
// adds to its own record, admin with `owner` to each seed owner's, anything
// else gets exactly the tier-3 refusal and writes nothing; and no add changes
// any owner's usage but its target's. The fixtures are unseeded (an owner
// with seeded usage has no value indexes, which an add needs). Rows run in
// sequence, as the usage matrix's do.
func TestTopicsIdentity_AddByDeploymentStateAndRoster(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	open := &topicFixtureTI{h: testkit.Load(t), secrets: secrets}
	testkit.RecordTopicTx(t, fx.h.Store)
	testkit.RecordTopicTx(t, open.h.Store)
	// The state-directory form's handles are its own: their transactions come
	// from the log file.
	testkit.LogTopicTxToFile(t)
	entries := append(slices.Clone(testkit.CallerRoster), testkit.CallerRosterNotRecognized...)
	m := &addIdentityTI{}

	for _, s := range testkit.TopicDeploymentStates {
		for _, e := range entries {
			sfx, d := fx.stateTI(t, s, e, open)
			exp := e.TopicExpectation(s)
			for _, f := range addFormsTO {
				if f.name == addFormsTO[1].name && s == testkit.TopicStateUnresolved {
					continue // the CLI always resolves its deployment
				}
				t.Run(s.String()+"/"+e.Name+"/"+f.name, func(t *testing.T) {
					m.checkAddExpectationTI(t, sfx, f, d, e, exp)
				})
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Epic 7: get, list and owners join the matrix
// ---------------------------------------------------------------------------

// readSeedTI is what one seed owner holds in the read matrix: its Topics'
// keys in read order and each Topic's values in call order. Every owner's
// keys and values differ from every other's, so a read of another owner's
// data shows.
type readSeedTI struct {
	owner  string
	keys   []string
	values [][][]byte
}

// seedReadsTI seeds every seed owner's Topics through core, as admin on d,
// and returns what each holds, in bytewise owner order.
func seedReadsTI(t *testing.T, fx *topicFixtureTI, d core.Deployment) []readSeedTI {
	t.Helper()
	next := 0
	var out []readSeedTI
	for i, sd := range testkit.TopicUsageSeeds {
		rs := readSeedTI{owner: sd.Owner, keys: testkit.TopicAddKeys(i + 1)}
		var seeds []testkit.TopicCoreSeed
		for j, key := range rs.keys {
			var vals [][]byte
			for range j + 1 {
				vals = append(vals, testkit.TopicAddValueOfSize(next, testkit.TopicStoreValueMinSize))
				next++
			}
			rs.values = append(rs.values, vals)
			seeds = append(seeds, testkit.TopicCoreSeed{Key: key, Values: vals})
		}
		testkit.SeedTopicsThroughCore(t, fx.h.Store, d, fx.secrets.admin.Reveal(), sd.Owner, seeds)
		out = append(out, rs)
	}
	slices.SortFunc(out, func(a, b readSeedTI) int { return strings.Compare(a.owner, b.owner) })
	return out
}

// readSeedOfTI is the seed of owner.
func readSeedOfTI(t *testing.T, seeds []readSeedTI, owner string) readSeedTI {
	t.Helper()
	for _, s := range seeds {
		if s.owner == owner {
			return s
		}
	}
	t.Fatalf("premise: no seed for the owner %q", owner)
	return readSeedTI{}
}

// readTI makes the read op ("get", "list" or "owners") on form f as decl,
// with `owner` when supplied and `key` for get.
func readTI(f topicFormTI, fx *topicFixtureTI, d core.Deployment, op string, decl core.CallerDeclaration, owner string, supplied bool, key string) (core.TopicResult, error) {
	ctx := context.Background()
	common := core.TopicRequest{Caller: decl, Owner: owner, OwnerSupplied: supplied}
	opt := core.WithTopicDeployment(d)
	switch op {
	case "get":
		req := core.TopicGetRequest{TopicRequest: common, Key: key, KeySupplied: true}
		if f.stateDir {
			return core.TopicGetStateDir(ctx, fx.h.StateDir, req, opt)
		}
		return core.TopicGet(ctx, fx.h.Store, req, opt)
	case "list":
		req := core.TopicListRequest{TopicRequest: common}
		if f.stateDir {
			return core.TopicListStateDir(ctx, fx.h.StateDir, req, opt)
		}
		return core.TopicList(ctx, fx.h.Store, req, opt)
	default:
		req := core.TopicOwnersRequest{TopicRequest: common}
		if f.stateDir {
			return core.TopicOwnersStateDir(ctx, fx.h.StateDir, req, opt)
		}
		return core.TopicOwners(ctx, fx.h.Store, req, opt)
	}
}

// checkOwnReadsTI: get of each of s's keys returns exactly that Topic's
// values, list returns exactly s's Topics with their value counts and the
// usage read of the same caller, each as one final page.
func checkOwnReadsTI(t *testing.T, fx *topicFixtureTI, f topicFormTI, d core.Deployment, decl core.CallerDeclaration, s readSeedTI, owner string, supplied bool) {
	t.Helper()
	for j, key := range s.keys {
		res, err := readTI(f, fx, d, "get", decl, owner, supplied, key)
		g, _ := res.(core.TopicGetResult)
		var got, want []string
		for _, v := range g.Results {
			got = append(got, v.Value)
		}
		for _, v := range s.values[j] {
			want = append(want, string(v))
		}
		if err != nil || !g.Found || g.DisplayKey != key || !slices.Equal(got, want) || g.HasMore || g.MoreBeyondBudget || g.Cursor != "" {
			t.Errorf("get of %s's Topic %d = (%+v, %v), want its %d values as one final page", s.owner, j, g, err, len(want))
		}
	}
	res, err := readTI(f, fx, d, "list", decl, owner, supplied, "")
	l, _ := res.(core.TopicListResult)
	usage, uerr := f.usage(context.Background(), fx, d, core.TopicRequest{Caller: decl, Owner: owner, OwnerSupplied: supplied})
	if err != nil || uerr != nil || len(l.Results) != len(s.keys) || l.HasMore || l.MoreBeyondBudget || l.Cursor != "" || l.Usage != usage {
		t.Errorf("list of %s = (%+v, %v), want %d Topics as one final page with usage %+v (%v)", s.owner, l, err, len(s.keys), usage, uerr)
		return
	}
	for j, r := range l.Results {
		if r.DisplayKey != s.keys[j] || r.Values != int64(len(s.values[j])) {
			t.Errorf("list of %s: row %d = %+v, want key %q with %d values", s.owner, j, r, s.keys[j], len(s.values[j]))
		}
	}
}

// checkNothingReadsTI: an owner holding no Topic reads nothing: a key other
// owners hold is not found, and its list is empty.
func checkNothingReadsTI(t *testing.T, fx *topicFixtureTI, f topicFormTI, d core.Deployment, decl core.CallerDeclaration, othersKey string) {
	t.Helper()
	res, err := readTI(f, fx, d, "get", decl, "", false, othersKey)
	if g, _ := res.(core.TopicGetResult); err != nil || g.Found || len(g.Results) != 0 || g.HasMore || g.Cursor != "" {
		t.Errorf("get of a key only others hold = (%+v, %v), want not found", g, err)
	}
	res, err = readTI(f, fx, d, "list", decl, "", false, "")
	if l, _ := res.(core.TopicListResult); err != nil || len(l.Results) != 0 || l.HasMore || l.Cursor != "" || l.Usage.TopicsUsed != 0 {
		t.Errorf("list of an owner holding nothing = (%+v, %v), want empty", l, err)
	}
}

// checkOwnersTI: owners, as admin, returns every seed owner once in bytewise
// order, each with the figures of its own usage read.
func checkOwnersTI(t *testing.T, fx *topicFixtureTI, f topicFormTI, d core.Deployment, decl core.CallerDeclaration, seeds []readSeedTI) {
	t.Helper()
	res, err := readTI(f, fx, d, "owners", decl, "", false, "")
	o, _ := res.(core.TopicOwnersResult)
	if err != nil || len(o.Results) != len(seeds) || o.HasMore || o.MoreBeyondBudget || o.Cursor != "" {
		t.Errorf("owners = (%+v, %v), want %d owners as one final page", o, err, len(seeds))
		return
	}
	for i, s := range seeds {
		u, uerr := f.usage(context.Background(), fx, d, core.TopicRequest{Caller: decl, Owner: s.owner, OwnerSupplied: true})
		want := core.TopicOwnerRow{Owner: s.owner, Topics: u.TopicsUsed, ValuesUsed: u.ValuesUsed, BytesUsed: u.BytesUsed}
		if uerr != nil || o.Results[i] != want || want.Topics != int64(len(s.keys)) {
			t.Errorf("owners row %d = %+v, want %+v (usage err %v, %d Topics seeded)", i, o.Results[i], want, uerr, len(s.keys))
		}
	}
}

// checkReadExpectationTI runs entry e's three reads on form f and checks
// them against exp, the way checkExpectationTI checks usage: an owner reads
// its own Topics and is refused owners as a non-admin; admin reads each seed
// owner's with `owner` and lists the owners; anything else gets exactly the
// tier-3 refusal on all three.
func checkReadExpectationTI(t *testing.T, fx *topicFixtureTI, seeds []readSeedTI, f topicFormTI, d core.Deployment, e testkit.CallerRosterEntry, exp testkit.TopicExpectation) {
	t.Helper()
	decl := fx.secrets.declareCV(e)
	switch exp.Outcome {
	case testkit.TopicOwner:
		if i := slices.IndexFunc(seeds, func(s readSeedTI) bool { return s.owner == exp.Owner }); i >= 0 {
			checkOwnReadsTI(t, fx, f, d, decl, seeds[i], "", false)
		} else {
			checkNothingReadsTI(t, fx, f, d, decl, seeds[0].keys[0])
		}
		res, err := readTI(f, fx, d, "owners", decl, "", false, "")
		assertReadRefusedTE(t, "owners as an owner", res, err, core.ErrTopicAdminCallerRequired, nil, fx.secrets.admin, fx.secrets.wrong)
	case testkit.TopicAdmin:
		for _, s := range seeds {
			checkOwnReadsTI(t, fx, f, d, decl, s, s.owner, true)
		}
		checkOwnersTI(t, fx, f, d, decl, seeds)
	case testkit.TopicRefused:
		if exp.Refusal != core.ErrTopicCallerIdentityRequired.Error() {
			t.Fatalf("premise: the roster's refusal text is not the core tier-3 constant")
		}
		var submitted []string
		if e.Declares == testkit.RosterDeclaresPoster {
			submitted = []string{e.Poster}
		}
		for _, op := range []string{"get", "list", "owners"} {
			res, err := readTI(f, fx, d, op, decl, "", false, seeds[0].keys[0])
			assertReadRefusedTE(t, "refused "+op, res, err, core.ErrTopicCallerIdentityRequired, submitted, fx.secrets.admin, fx.secrets.wrong)
		}
	default:
		t.Fatalf("unknown Topic outcome %v", exp.Outcome)
	}
}

// TestTopicsIdentity_ReadByDeploymentStateAndRoster: get, list and owners
// join the identity matrix. Every SR-1.1 deployment state x every roster
// entry x both forms matches the roster's computed Topic expectation: an
// owner reads its own Topics through get and list (never another owner's) and
// gets `admin caller required` on owners; admin with `owner` reads each seed
// owner's and lists every owner; anything else gets exactly the tier-3
// refusal on all three operations, byte for byte the same text in every
// state and for every cause. Rows run in sequence, as the usage matrix's do.
func TestTopicsIdentity_ReadByDeploymentStateAndRoster(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	open := &topicFixtureTI{h: testkit.Load(t), secrets: secrets}
	seeds := seedReadsTI(t, fx, fx.enforcedTI(t))
	entries := append(slices.Clone(testkit.CallerRoster), testkit.CallerRosterNotRecognized...)

	for _, s := range testkit.TopicDeploymentStates {
		for _, e := range entries {
			sfx, d := fx.stateTI(t, s, e, open)
			exp := e.TopicExpectation(s)
			for _, f := range topicFormsTI {
				if f.stateDir && s == testkit.TopicStateUnresolved {
					continue // the CLI always resolves its deployment
				}
				t.Run(s.String()+"/"+e.Name+"/"+f.name, func(t *testing.T) {
					checkReadExpectationTI(t, sfx, seeds, f, d, e, exp)
				})
			}
		}
	}
}

// readSnapshotTI is the bytes of every read caller decl (holding s) makes: its
// Topics' get results and its list result as the encoder writes them, and the
// text its owners call is refused with.
func readSnapshotTI(t *testing.T, fx *topicFixtureTI, f topicFormTI, d core.Deployment, decl core.CallerDeclaration, s readSeedTI) string {
	t.Helper()
	var b strings.Builder
	write := func(op, key string) {
		res, err := readTI(f, fx, d, op, decl, "", false, key)
		if err != nil {
			b.WriteString(err.Error() + "\n")
			return
		}
		enc, encErr := core.EncodeTopicResult(res)
		if encErr != nil {
			t.Fatalf("EncodeTopicResult: %v", encErr)
		}
		b.Write(enc)
	}
	for _, key := range s.keys {
		write("get", key)
	}
	write("list", "")
	write("owners", "")
	return b.String()
}

// TestTopicsIdentity_ReadSettingsChangeNoOutcome: II-3 for the reads. For bot A
// and the human, with human_callers fixed (listing the human), varying
// grants, denies, membership_max_age, enforce and the memberships themselves
// (fresh, stale, and changed by a cycle) changes no get, list or owners
// result or refusal: each caller reads exactly its own Topics and is refused
// owners, on both forms, and the bytes of every result and refusal equal the
// first variant's.
func TestTopicsIdentity_ReadSettingsChangeNoOutcome(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	conn := testkit.ConnectorsSingle(fx.h.JSONL.Path)
	seeds := seedReadsTI(t, fx, fx.enforcedTI(t))
	variants, base := iiThreeVariantsTI(fx)

	for _, c := range iiThreeCallersTI {
		seed := readSeedOfTI(t, seeds, c.owner)
		decl := core.DeclareCaller(c.owner)
		var first string
		check := func(t *testing.T, what string, d core.Deployment) {
			t.Helper()
			for _, f := range topicFormsTI {
				checkOwnReadsTI(t, fx, f, d, decl, seed, "", false)
				res, err := readTI(f, fx, d, "owners", decl, "", false, "")
				assertReadRefusedTE(t, what+"/"+f.name+" owners", res, err, core.ErrTopicAdminCallerRequired, nil, fx.secrets.admin, fx.secrets.wrong)
				got := readSnapshotTI(t, fx, f, d, decl, seed)
				if first == "" {
					first = got
				} else if got != first {
					t.Errorf("%s/%s: the reads' bytes differ from the first variant's", what, f.name)
				}
			}
		}
		for _, v := range variants {
			t.Run(c.name+"/"+v.name, func(t *testing.T) {
				d := fx.resolveTI(t, conn, testkit.VisibilityPresent("ii3-read-"+v.name, v.spec(c.native)), v.clock)
				if d.Kind != core.DeploymentConnector || d.VisibilityConfigMissing {
					t.Fatalf("premise: resolved to %q (missing %v)", d.Kind, d.VisibilityConfigMissing)
				}
				check(t, v.name, d)
			})
		}
	}

	// The memberships themselves change: bot A leaves channel one in a new
	// cycle. Last, since it changes the fixture.
	if len(testkit.JSONLScriptLeave.Records) == 0 {
		t.Fatalf("premise: the leave script is empty")
	}
	fx.h.JSONL.AppendScript(t, testkit.JSONLScriptLeave)
	fx.h.JSONL.Cycle(t)
	for _, c := range iiThreeCallersTI {
		t.Run(c.name+"/after a membership change", func(t *testing.T) {
			d := fx.resolveTI(t, conn, testkit.VisibilityPresent("ii3-read-after-leave", base(c.native)), fx.h.JSONL.Clock)
			for _, f := range topicFormsTI {
				checkOwnReadsTI(t, fx, f, d, core.DeclareCaller(c.owner), readSeedOfTI(t, seeds, c.owner), "", false)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Epic 3: search joins the matrix
// ---------------------------------------------------------------------------

// searchTI makes a lexical search of text on form f as decl, with `owner` when
// supplied. A mode argument supplies `mode` instead (an empty list of modes
// supplies none, so the default mode applies).
func searchTI(f topicFormTI, fx *topicFixtureTI, d core.Deployment, decl core.CallerDeclaration, owner string, supplied bool, text string, mode ...string) (core.TopicSearchResult, error) {
	ctx := context.Background()
	req := core.TopicSearchRequest{
		TopicRequest: core.TopicRequest{Caller: decl, Owner: owner, OwnerSupplied: supplied},
		Text:         text, TextSupplied: true,
		Mode: core.TopicSearchModeLexical, ModeSupplied: true,
	}
	if len(mode) > 0 {
		req.Mode = mode[0]
	}
	opt := core.WithTopicDeployment(d)
	if f.stateDir {
		return core.TopicSearchStateDir(ctx, fx.h.StateDir, req, opt)
	}
	return core.TopicSearch(ctx, fx.h.Store, req, opt)
}

// seedSearchTI gives every seed owner its one searchable Topic through core.
func seedSearchTI(t *testing.T, fx *topicFixtureTI, d core.Deployment) {
	t.Helper()
	for i, sd := range testkit.TopicUsageSeeds {
		testkit.SeedTopicsThroughCore(t, fx.h.Store, d, fx.secrets.admin.Reveal(), sd.Owner, testkit.TopicSearchOwnerSeeds(i))
	}
}

// checkSearchOfTI: owner i's data is exactly what a search of the query word
// finds when acting for it (owner and supplied as for the call), and a search
// of every other owner's marker finds nothing.
func checkSearchOfTI(t *testing.T, fx *topicFixtureTI, f topicFormTI, d core.Deployment, decl core.CallerDeclaration, owner string, supplied bool, i int) {
	t.Helper()
	res, err := searchTI(f, fx, d, decl, owner, supplied, testkit.TopicSearchWordA)
	if err != nil || res.Found != nil || len(res.Results) != 1 || res.HasMore || res.MoreBeyondBudget || res.Cursor != "" ||
		res.Results[0].Value != testkit.TopicSearchOwnerValue(i) || res.Results[0].DisplayKey != testkit.TopicSearchOwnerKey(i) {
		t.Errorf("search of owner %d's data = (%+v, %v), want its one value and key", i, res, err)
	}
	for j := range testkit.TopicUsageSeeds {
		if j == i {
			continue
		}
		res, err = searchTI(f, fx, d, decl, owner, supplied, testkit.TopicSearchOwnerMarker(j))
		if err != nil || len(res.Results) != 0 || res.HasMore || res.Cursor != "" {
			t.Errorf("search of owner %d's data for owner %d's marker = (%+v, %v), want an empty page", i, j, res, err)
		}
	}
}

// checkSearchExpectationTI runs entry e's searches on form f and checks them
// against exp: an owner searches its own Topics (never another's, and `owner`
// is refused as a non-admin), admin needs `owner` and searches each seed
// owner's, anything else gets exactly the tier-3 refusal, in every mode.
func checkSearchExpectationTI(t *testing.T, fx *topicFixtureTI, f topicFormTI, d core.Deployment, e testkit.CallerRosterEntry, exp testkit.TopicExpectation) {
	t.Helper()
	decl := fx.secrets.declareCV(e)
	secrets := []testkit.TestSecret{fx.secrets.admin, fx.secrets.wrong}
	switch exp.Outcome {
	case testkit.TopicOwner:
		if i := slices.IndexFunc(testkit.TopicUsageSeeds, func(s testkit.TopicUsageSeed) bool { return s.Owner == exp.Owner }); i >= 0 {
			checkSearchOfTI(t, fx, f, d, decl, "", false, i)
		} else if res, err := searchTI(f, fx, d, decl, "", false, testkit.TopicSearchWordA); err != nil || len(res.Results) != 0 || res.HasMore || res.Cursor != "" {
			t.Errorf("search by an owner holding nothing = (%+v, %v), want an empty page", res, err)
		}
		owner := testkit.TopicUsageSeeds[0].Owner
		res, err := searchTI(f, fx, d, decl, owner, true, testkit.TopicSearchWordA)
		assertReadRefusedTE(t, "search with owner as an owner", res, err, core.ErrTopicAdminCallerRequired, []string{owner}, secrets...)
	case testkit.TopicAdmin:
		for i, sd := range testkit.TopicUsageSeeds {
			checkSearchOfTI(t, fx, f, d, decl, sd.Owner, true, i)
		}
		res, err := searchTI(f, fx, d, decl, "", false, testkit.TopicSearchWordA)
		assertReadRefusedTE(t, "admin search naming no owner", res, err, core.ErrTopicOwnerRequired, nil, secrets...)
	case testkit.TopicRefused:
		if exp.Refusal != core.ErrTopicCallerIdentityRequired.Error() {
			t.Fatalf("premise: the roster's refusal text is not the core tier-3 constant")
		}
		var submitted []string
		if e.Declares == testkit.RosterDeclaresPoster {
			submitted = []string{e.Poster}
		}
		owner := testkit.TopicUsageSeeds[0].Owner
		for _, c := range []struct {
			name      string
			owner     string
			supplied  bool
			mode      []string
			submitted []string
		}{
			{"no owner", "", false, nil, submitted},
			{"owner supplied", owner, true, nil, append([]string{owner}, submitted...)},
			{"semantic", "", false, []string{core.TopicSearchModeSemantic}, submitted},
			{"a bad mode", "", false, []string{testkit.TopicSearchBadModes[0].Mode}, submitted},
		} {
			res, err := searchTI(f, fx, d, decl, c.owner, c.supplied, testkit.TopicSearchWordA, c.mode...)
			assertReadRefusedTE(t, "refused search, "+c.name, res, err, core.ErrTopicCallerIdentityRequired, c.submitted, secrets...)
		}
	default:
		t.Fatalf("unknown Topic outcome %v", exp.Outcome)
	}
}

// TestTopicsIdentity_SearchByDeploymentStateAndRoster: search joins the
// identity matrix. Every SR-1.1 deployment state x every roster entry x both
// forms matches the roster's Topic expectation: an owner searches its own
// Topics and never another's, admin needs `owner` and searches each seed
// owner's, and every other declaration gets the one byte-identical tier-3
// refusal, before any mode, text or paging check. Rows run in sequence.
func TestTopicsIdentity_SearchByDeploymentStateAndRoster(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	open := &topicFixtureTI{h: testkit.Load(t), secrets: secrets}
	seedSearchTI(t, fx, fx.enforcedTI(t))
	entries := append(slices.Clone(testkit.CallerRoster), testkit.CallerRosterNotRecognized...)

	for _, s := range testkit.TopicDeploymentStates {
		for _, e := range entries {
			sfx, d := fx.stateTI(t, s, e, open)
			exp := e.TopicExpectation(s)
			for _, f := range topicFormsTI {
				if f.stateDir && s == testkit.TopicStateUnresolved {
					continue // the CLI always resolves its deployment
				}
				t.Run(s.String()+"/"+e.Name+"/"+f.name, func(t *testing.T) {
					checkSearchExpectationTI(t, sfx, f, d, e, exp)
				})
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Epic 8: remove and delete join the matrix
// ---------------------------------------------------------------------------

// checkRemoveDeleteExpectationTI runs entry e's remove and delete on form
// index form and checks them against exp, as the add matrix checks add: an
// owner acts on its own record, admin with `owner` on each seed owner's,
// anything else gets exactly the tier-3 refusal from both and writes nothing.
// A target's cycle is a Topic created through core add with two values, one
// value removed, then the Topic deleted; usage is checked after each step and
// every other owner's usage never changes.
func (m *addIdentityTI) checkRemoveDeleteExpectationTI(t *testing.T, fx *topicFixtureTI, form int, d core.Deployment, e testkit.CallerRosterEntry, exp testkit.TopicExpectation) {
	t.Helper()
	ctx := context.Background()
	decl := fx.secrets.declareCV(e)
	f, af := rmFormsTO[form], addFormsTO[form]
	key := testkit.TopicKeyPlaceholder
	before := usageSnapshotTI(t, fx, exp.Owner)
	// assertTarget checks the target's usage is want and every other owner's
	// is as it was before the cycle.
	assertTarget := func(what, target string, want store.TopicUsage) {
		t.Helper()
		for o, u := range usageSnapshotTI(t, fx, exp.Owner) {
			if o == target {
				if u != want {
					t.Errorf("%s: usage of the target %+v, want %+v", what, u, want)
				}
			} else if u != before[o] {
				t.Errorf("%s: usage of a non-target owner %+v -> %+v, want unchanged", what, before[o], u)
			}
		}
	}
	cycle := func(owner string, supplied bool) {
		t.Helper()
		target := owner
		if !supplied {
			target = exp.Owner
		}
		v1, v2 := m.freshTI(), m.freshTI()
		base := before[target]
		areq := testkit.CoreTopicAddRequest(decl, key, v1, v2)
		areq.Owner, areq.OwnerSupplied = owner, supplied
		if res, err := af.add(ctx, fx, d, areq); err != nil || !res.Created {
			t.Errorf("seed add as %s: (%+v, %v), want a created Topic", e.Name, res, err)
			return
		}
		full := store.TopicUsage{TopicsUsed: base.TopicsUsed + 1, ValuesUsed: base.ValuesUsed + 2,
			BytesUsed: base.BytesUsed + int64(len(key)+len(v1)+len(v2))}
		assertTarget("after the seed add", target, full)

		rreq := testkit.CoreTopicRemoveRequest(decl, key, v1)
		rreq.Owner, rreq.OwnerSupplied = owner, supplied
		res, err := f.remove(ctx, fx, d, rreq)
		rmWantRemoveTO(t, "remove as "+e.Name, res, err, true, false, core.TopicOutcomeRemoved)
		assertTarget("after the remove", target, store.TopicUsage{TopicsUsed: full.TopicsUsed, ValuesUsed: full.ValuesUsed - 1, BytesUsed: full.BytesUsed - int64(len(v1))})

		dreq := testkit.CoreTopicDeleteRequest(decl, key)
		dreq.Owner, dreq.OwnerSupplied = owner, supplied
		if dres, err := f.del(ctx, fx, d, dreq); err != nil || dres != (core.TopicDeleteResult{Found: true, ValuesRemoved: 1}) {
			t.Errorf("delete as %s: (%+v, %v), want found with 1 value", e.Name, dres, err)
		}
		assertTarget("after the delete", target, base)
	}
	switch exp.Outcome {
	case testkit.TopicOwner:
		cycle("", false)
	case testkit.TopicAdmin:
		for _, seed := range testkit.TopicUsageSeeds {
			cycle(seed.Owner, true)
		}
	case testkit.TopicRefused:
		if exp.Refusal != core.ErrTopicCallerIdentityRequired.Error() {
			t.Fatalf("premise: the roster's refusal text is not the core tier-3 constant")
		}
		var submitted []string
		if e.Declares == testkit.RosterDeclaresPoster {
			submitted = []string{e.Poster}
		}
		rowsBefore := readTopicRowCountsTI(t, fx)
		res, err := f.remove(ctx, fx, d, testkit.CoreTopicRemoveRequest(decl, key, m.freshTI()))
		assertRmRefusedTE(t, "refused remove", res, err, core.ErrTopicCallerIdentityRequired, submitted, fx.secrets.admin, fx.secrets.wrong)
		dres, err := f.del(ctx, fx, d, testkit.CoreTopicDeleteRequest(decl, key))
		assertRmRefusedTE(t, "refused delete", dres, err, core.ErrTopicCallerIdentityRequired, submitted, fx.secrets.admin, fx.secrets.wrong)
		assertTarget("refused calls", "", store.TopicUsage{})
		if after := readTopicRowCountsTI(t, fx); after != rowsBefore {
			t.Errorf("refused calls: owner records and Topic rows %+v -> %+v, want unchanged", rowsBefore, after)
		}
	default:
		t.Fatalf("unknown Topic outcome %v", exp.Outcome)
	}
}

// TestTopicsIdentity_RemoveDeleteByDeploymentStateAndRoster: remove and
// delete join the identity matrix. Every SR-1.1 deployment state x every
// roster entry x both forms matches the roster's Topic expectation: an owner
// acts on its own Topic, admin with `owner` on each seed owner's, anything
// else gets exactly the tier-3 refusal and writes nothing; and no call
// changes any usage but its target's.
func TestTopicsIdentity_RemoveDeleteByDeploymentStateAndRoster(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	open := &topicFixtureTI{h: testkit.Load(t), secrets: secrets}
	testkit.RecordTopicTx(t, fx.h.Store)
	testkit.RecordTopicTx(t, open.h.Store)
	testkit.LogTopicTxToFile(t)
	entries := append(slices.Clone(testkit.CallerRoster), testkit.CallerRosterNotRecognized...)
	m := &addIdentityTI{}

	for _, s := range testkit.TopicDeploymentStates {
		for _, e := range entries {
			sfx, d := fx.stateTI(t, s, e, open)
			exp := e.TopicExpectation(s)
			for i, f := range rmFormsTO {
				if i == 1 && s == testkit.TopicStateUnresolved {
					continue // the CLI always resolves its deployment
				}
				t.Run(s.String()+"/"+e.Name+"/"+f.name, func(t *testing.T) {
					m.checkRemoveDeleteExpectationTI(t, sfx, i, d, e, exp)
				})
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Epic 10: alias add and alias remove join the matrix
// ---------------------------------------------------------------------------

// aliasCallTI runs alias add (op "add") or alias remove (op "remove") of key by
// decl on form index form over fx's store or state directory, acting for owner
// when supplied.
func aliasCallTI(form int, fx *topicFixtureTI, d core.Deployment, op string, decl core.CallerDeclaration, owner string, supplied bool, key string, aliases ...string) (any, error) {
	ctx := context.Background()
	opt := core.WithTopicDeployment(d)
	if op == "add" {
		req := testkit.CoreTopicAliasAddRequest(decl, key, aliases...)
		req.Owner, req.OwnerSupplied = owner, supplied
		if form == 1 {
			return core.TopicAliasAddStateDir(ctx, fx.h.StateDir, req, opt)
		}
		return core.TopicAliasAdd(ctx, fx.h.Store, req, opt)
	}
	req := testkit.CoreTopicAliasRemoveRequest(decl, key, aliases...)
	req.Owner, req.OwnerSupplied = owner, supplied
	if form == 1 {
		return core.TopicAliasRemoveStateDir(ctx, fx.h.StateDir, req, opt)
	}
	return core.TopicAliasRemove(ctx, fx.h.Store, req, opt)
}

// checkAliasExpectationTI runs entry e's alias add and alias remove on form
// index form and checks them against exp, as the remove and delete matrix
// does: an owner acts on its own record, admin with `owner` on each seed
// owner's, anything else gets exactly the tier-3 refusal from both and writes
// nothing. A target's cycle is a Topic created through core add, two aliases
// added, the display key removed through an alias (which then promotes the
// first alias), and the Topic deleted through the other; usage is checked after
// each step (an alias adds and frees exactly its own bytes) and every other
// owner's usage never changes.
func (m *addIdentityTI) checkAliasExpectationTI(t *testing.T, fx *topicFixtureTI, form int, d core.Deployment, e testkit.CallerRosterEntry, exp testkit.TopicExpectation) {
	t.Helper()
	ctx := context.Background()
	decl := fx.secrets.declareCV(e)
	f, af := rmFormsTO[form], addFormsTO[form]
	key, a1, a2 := testkit.TopicKeyPlaceholder, testkit.TopicAliasPlatypus, testkit.TopicAliasCapybara
	before := usageSnapshotTI(t, fx, exp.Owner)
	assertTarget := func(what, target string, want store.TopicUsage) {
		t.Helper()
		for o, u := range usageSnapshotTI(t, fx, exp.Owner) {
			if o == target {
				if u != want {
					t.Errorf("%s: usage of the target %+v, want %+v", what, u, want)
				}
			} else if u != before[o] {
				t.Errorf("%s: usage of a non-target owner %+v -> %+v, want unchanged", what, before[o], u)
			}
		}
	}
	wantOutcomes := func(what string, res any, err error, want ...string) {
		t.Helper()
		var found bool
		var got []string
		switch r := res.(type) {
		case core.TopicAliasAddResult:
			found, got = r.Found, r.Outcomes
		case core.TopicAliasRemoveResult:
			found, got = r.Found, r.Outcomes
		}
		if err != nil || !found || !slices.Equal(got, want) {
			t.Errorf("%s: (%+v, %v), want found with outcomes %v", what, res, err, want)
		}
	}
	cycle := func(owner string, supplied bool) {
		t.Helper()
		target := owner
		if !supplied {
			target = exp.Owner
		}
		v := m.freshTI()
		base := before[target]
		areq := testkit.CoreTopicAddRequest(decl, key, v)
		areq.Owner, areq.OwnerSupplied = owner, supplied
		if res, err := af.add(ctx, fx, d, areq); err != nil || !res.Created {
			t.Errorf("seed add as %s: (%+v, %v), want a created Topic", e.Name, res, err)
			return
		}
		full := store.TopicUsage{TopicsUsed: base.TopicsUsed + 1, ValuesUsed: base.ValuesUsed + 1,
			BytesUsed: base.BytesUsed + int64(len(key)+len(v))}
		assertTarget("after the seed add", target, full)

		res, err := aliasCallTI(form, fx, d, "add", decl, owner, supplied, key, a1, a2)
		wantOutcomes("alias add as "+e.Name, res, err, core.TopicOutcomeAdded, core.TopicOutcomeAdded)
		grown := full
		grown.BytesUsed += int64(len(a1) + len(a2))
		assertTarget("after the alias add", target, grown)

		res, err = aliasCallTI(form, fx, d, "remove", decl, owner, supplied, a1, key)
		wantOutcomes("alias remove as "+e.Name, res, err, core.TopicOutcomeRemoved)
		shrunk := grown
		shrunk.BytesUsed -= int64(len(key))
		assertTarget("after the alias remove", target, shrunk)

		dreq := testkit.CoreTopicDeleteRequest(decl, a2)
		dreq.Owner, dreq.OwnerSupplied = owner, supplied
		if dres, err := f.del(ctx, fx, d, dreq); err != nil || dres != (core.TopicDeleteResult{Found: true, ValuesRemoved: 1}) {
			t.Errorf("delete by an alias as %s: (%+v, %v), want found with 1 value", e.Name, dres, err)
		}
		assertTarget("after the delete", target, base)
	}
	switch exp.Outcome {
	case testkit.TopicOwner:
		cycle("", false)
	case testkit.TopicAdmin:
		for _, seed := range testkit.TopicUsageSeeds {
			cycle(seed.Owner, true)
		}
	case testkit.TopicRefused:
		if exp.Refusal != core.ErrTopicCallerIdentityRequired.Error() {
			t.Fatalf("premise: the roster's refusal text is not the core tier-3 constant")
		}
		var submitted []string
		if e.Declares == testkit.RosterDeclaresPoster {
			submitted = []string{e.Poster}
		}
		rowsBefore := readTopicRowCountsTI(t, fx)
		for _, op := range []string{"add", "remove"} {
			res, err := aliasCallTI(form, fx, d, op, decl, "", false, key, a1)
			assertRmRefusedTE(t, "refused alias "+op, res, err, core.ErrTopicCallerIdentityRequired, submitted, fx.secrets.admin, fx.secrets.wrong)
		}
		assertTarget("refused calls", "", store.TopicUsage{})
		if after := readTopicRowCountsTI(t, fx); after != rowsBefore {
			t.Errorf("refused calls: owner records and Topic rows %+v -> %+v, want unchanged", rowsBefore, after)
		}
	default:
		t.Fatalf("unknown Topic outcome %v", exp.Outcome)
	}
}

// TestTopicsIdentity_AliasByDeploymentStateAndRoster: alias add and alias
// remove join the identity matrix. Every SR-1.1 deployment state x every
// roster entry x both forms matches the roster's Topic expectation: an owner
// acts on its own Topic, admin with `owner` on each seed owner's, anything
// else gets exactly the tier-3 refusal and writes nothing; and no call changes
// any usage but its target's.
func TestTopicsIdentity_AliasByDeploymentStateAndRoster(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	open := &topicFixtureTI{h: testkit.Load(t), secrets: secrets}
	testkit.RecordTopicTx(t, fx.h.Store)
	testkit.RecordTopicTx(t, open.h.Store)
	testkit.LogTopicTxToFile(t)
	entries := append(slices.Clone(testkit.CallerRoster), testkit.CallerRosterNotRecognized...)
	m := &addIdentityTI{}

	for _, s := range testkit.TopicDeploymentStates {
		for _, e := range entries {
			sfx, d := fx.stateTI(t, s, e, open)
			exp := e.TopicExpectation(s)
			for i, f := range rmFormsTO {
				if i == 1 && s == testkit.TopicStateUnresolved {
					continue // the CLI always resolves its deployment
				}
				t.Run(s.String()+"/"+e.Name+"/"+f.name, func(t *testing.T) {
					m.checkAliasExpectationTI(t, sfx, i, d, e, exp)
				})
			}
		}
	}
}

// TestTopicsIdentity_AliasSettingsChangeNoOutcome: II-3 for alias add and alias
// remove. For bot A and the human, with human_callers fixed (listing the
// human), varying grants, denies, membership_max_age, enforce and the
// memberships themselves (fresh, stale, and changed by a cycle) changes no
// alias add or alias remove result: each caller adds and removes aliases on its
// own Topic on both forms, and the bytes of every result equal the first
// variant's.
func TestTopicsIdentity_AliasSettingsChangeNoOutcome(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	conn := testkit.ConnectorsSingle(fx.h.JSONL.Path)
	variants, base := iiThreeVariantsTI(fx)
	key, a1, a2 := testkit.TopicKeyPlaceholder, testkit.TopicAliasPlatypus, testkit.TopicAliasCapybara
	enforced := fx.enforcedTI(t)
	for _, c := range iiThreeCallersTI {
		testkit.SeedTopicsThroughCore(t, fx.h.Store, enforced, fx.secrets.admin.Reveal(), c.owner,
			[]testkit.TopicCoreSeed{{Key: key, Values: [][]byte{[]byte(testkit.TopicAliasValue)}}})
	}
	// cycle adds both aliases and removes them again, on every form, and returns
	// the bytes of the four results.
	cycle := func(t *testing.T, what string, d core.Deployment, c struct {
		name, native, owner string
	}) string {
		t.Helper()
		decl := core.DeclareCaller(c.owner)
		var b strings.Builder
		for i, f := range rmFormsTO {
			for _, op := range []string{"add", "remove"} {
				res, err := aliasCallTI(i, fx, d, op, decl, "", false, key, a1, a2)
				tr, ok := res.(core.TopicResult)
				if err != nil || !ok {
					t.Fatalf("%s/%s alias %s: (%+v, %v)", what, f.name, op, res, err)
				}
				want := core.TopicOutcomeAdded
				if op == "remove" {
					want = core.TopicOutcomeRemoved
				}
				if out := aliasOutcomesTI(res); !slices.Equal(out, []string{want, want}) {
					t.Errorf("%s/%s alias %s: outcomes %v, want two %s", what, f.name, op, out, want)
				}
				raw, encErr := core.EncodeTopicResult(tr)
				if encErr != nil {
					t.Fatalf("EncodeTopicResult: %v", encErr)
				}
				b.Write(raw)
			}
		}
		return b.String()
	}
	firsts := map[string]string{}
	check := func(t *testing.T, what string, d core.Deployment, c struct {
		name, native, owner string
	}) {
		t.Helper()
		got := cycle(t, what, d, c)
		if first, ok := firsts[c.name]; !ok {
			firsts[c.name] = got
		} else if got != first {
			t.Errorf("%s: the alias results' bytes differ from the first variant's", what)
		}
	}
	for _, c := range iiThreeCallersTI {
		for _, v := range variants {
			t.Run(c.name+"/"+v.name, func(t *testing.T) {
				d := fx.resolveTI(t, conn, testkit.VisibilityPresent("ii3-alias-"+v.name, v.spec(c.native)), v.clock)
				if d.Kind != core.DeploymentConnector || d.VisibilityConfigMissing {
					t.Fatalf("premise: resolved to %q (missing %v)", d.Kind, d.VisibilityConfigMissing)
				}
				check(t, v.name, d, c)
			})
		}
	}

	// The memberships themselves change: bot A leaves channel one in a new
	// cycle. Last, since it changes the fixture.
	fx.h.JSONL.AppendScript(t, testkit.JSONLScriptLeave)
	fx.h.JSONL.Cycle(t)
	for _, c := range iiThreeCallersTI {
		t.Run(c.name+"/after a membership change", func(t *testing.T) {
			d := fx.resolveTI(t, conn, testkit.VisibilityPresent("ii3-alias-after-leave", base(c.native)), fx.h.JSONL.Clock)
			check(t, "after a membership change", d, c)
		})
	}
}

// aliasOutcomesTI is the outcomes of an alias add or alias remove result.
func aliasOutcomesTI(res any) []string {
	switch r := res.(type) {
	case core.TopicAliasAddResult:
		return r.Outcomes
	case core.TopicAliasRemoveResult:
		return r.Outcomes
	}
	return nil
}

// Merge joins every deployment/roster row. Successful callers target an
// unknown pair (no write), while admin's mutation is proven separately below.
func TestTopicsIdentity_MergeByDeploymentStateAndRoster(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	open := loadOpenTopicFixtureTI(t, secrets)
	entries := append(slices.Clone(testkit.CallerRoster), testkit.CallerRosterNotRecognized...)
	for _, state := range testkit.TopicDeploymentStates {
		for _, entry := range entries {
			sfx, d := fx.stateTI(t, state, entry, open)
			exp := entry.TopicExpectation(state)
			for form, f := range topicFormsTI {
				if f.stateDir && state == testkit.TopicStateUnresolved {
					continue
				}
				t.Run(state.String()+"/"+entry.Name+"/"+f.name, func(t *testing.T) {
					e := &addEnvTO{fx: sfx, d: d}
					req := testkit.CoreTopicMergeRequest(sfx.secrets.declareCV(entry), testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written)
					if exp.Outcome == testkit.TopicAdmin {
						req.Owner, req.OwnerSupplied = testkit.TopicUsageBotOne.Owner, true
					}
					res, err := mergeCallTO(t, e, form, req)
					if exp.Outcome == testkit.TopicRefused {
						if !errorsIsTopicTIS(err, core.ErrTopicCallerIdentityRequired) || res != (core.TopicMergeResult{}) {
							t.Fatalf("refused merge %+v %v", res, err)
						}
					} else if err != nil || res != (core.TopicMergeResult{Outcome: core.TopicOutcomeNotFound, Missing: core.TopicMissingBoth}) {
						t.Fatalf("accepted merge %+v %v", res, err)
					}
				})
			}
		}
	}
}

func TestTopicsIdentity_MergeTargetingAndAdminOwnerIsolation(t *testing.T) {
	for form, f := range addFormsTO {
		t.Run(f.name, func(t *testing.T) {
			e := newAddEnvTO(t)
			a, b := testkit.TopicUsageBotOne.Owner, testkit.TopicUsageBotTwo.Owner
			into, from, _ := testkit.TopicMergeCollapseSet(1, 1)
			mergeSeedTO(t, e, a, into, from)
			mergeSeedTO(t, e, b, into, from)
			base := usageSnapshotTI(t, e.fx)
			for _, tc := range []struct {
				name, caller, owner string
				supplied            bool
				want                *core.TopicError
			}{
				{"admin owner required", e.fx.secrets.admin.Reveal(), "", false, core.ErrTopicOwnerRequired},
				{"non-admin empty owner", a, "", true, core.ErrTopicAdminCallerRequired},
				{"non-admin own owner", a, a, true, core.ErrTopicAdminCallerRequired},
				{"admin malformed owner", e.fx.secrets.admin.Reveal(), testkit.CallerMalformedPosterID, true, core.ErrTopicOwnerMalformed},
			} {
				t.Run(tc.name, func(t *testing.T) {
					r := testkit.CoreTopicMergeRequest(core.DeclareCaller(tc.caller), testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written)
					r.Owner, r.OwnerSupplied = tc.owner, tc.supplied
					res, err := mergeCallTO(t, e, form, r)
					if res != (core.TopicMergeResult{}) || !errorsIsTopicTIS(err, tc.want) {
						t.Fatalf("targeting %+v %v", res, err)
					}
				})
			}
			r := testkit.CoreTopicMergeRequest(core.DeclareCaller(e.fx.secrets.admin.Reveal()), testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written)
			r.Owner, r.OwnerSupplied = a, true
			if res, err := mergeCallTO(t, e, form, r); err != nil || res.Outcome != core.TopicOutcomeMerged {
				t.Fatalf("admin merge %+v %v", res, err)
			}
			if got := e.usageTO(t, b); got != base[b] {
				t.Fatal("admin merge changed other owner")
			}
			if got := mergeGetTO(t, e, b, testkit.TopicStoreKeys[1].Written); got.DisplayKey != testkit.TopicStoreKeys[1].Written {
				t.Fatal("other owner source was merged")
			}
		})
	}
}

// Every roster/deployment row also reaches the embedding modes. A refused
// caller is classified before the counting fake sees any submitted text.
func TestTopicsIdentity_EmbeddingModesByDeploymentStateAndRoster(t *testing.T) {
	secrets := topicSecretsTI(t)
	fx := loadTopicFixtureTI(t, secrets, false)
	open := &topicFixtureTI{h: testkit.Load(t), secrets: secrets}
	seedSearchTI(t, fx, fx.enforcedTI(t))
	fake := testkit.TopicSemanticEmbedder(t)
	probe, _ := fake.Probe(context.Background())
	if err := fx.h.Store.RecordTopicModelAtNormalStart(context.Background(), probe.ModelID); err != nil {
		t.Fatal(err)
	}
	for _, seed := range testkit.TopicUsageSeeds {
		testkit.SeedTopicVectors(t, fx.h.Store, seed.Owner, fake, nil)
	}
	embed := &topicQueryEmbedderTQ{Embedder: fake, t: t}
	entries := append(slices.Clone(testkit.CallerRoster), testkit.CallerRosterNotRecognized...)
	for _, state := range testkit.TopicDeploymentStates {
		for _, entry := range entries {
			sfx, d := fx.stateTI(t, state, entry, open)
			exp := entry.TopicExpectation(state)
			for _, form := range topicFormsTI {
				if form.stateDir && state == testkit.TopicStateUnresolved {
					continue
				}
				for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
					t.Run(state.String()+"/"+entry.Name+"/"+form.name+"/"+mode, func(t *testing.T) {
						decl := secrets.declareCV(entry)
						call := func(owner string, supplied bool) (core.TopicSearchResult, error) {
							r := reqTQ("", testkit.TopicSearchWordA, modeTQ(mode))
							r.Caller, r.Owner, r.OwnerSupplied = decl, owner, supplied
							opts := []core.TopicOption{core.WithTopicDeployment(d), core.WithTopicSearchEmbedder(embed, nil)}
							if form.stateDir {
								return core.TopicSearchStateDir(context.Background(), sfx.h.StateDir, r, opts...)
							}
							return core.TopicSearch(context.Background(), sfx.h.Store, r, opts...)
						}
						before := embed.calls
						switch exp.Outcome {
						case testkit.TopicRefused:
							for _, supplied := range []bool{false, true} {
								res, err := call(testkit.TopicUsageBotOne.Owner, supplied)
								assertReadRefusedTE(t, "embedding identity", res, err, core.ErrTopicCallerIdentityRequired, nil, secrets.admin, secrets.wrong)
							}
							if embed.calls != before {
								t.Fatal("refused identity embedded text")
							}
						case testkit.TopicOwner:
							res, err := call("", false)
							if err != nil {
								t.Fatal(err)
							}
							i := slices.IndexFunc(testkit.TopicUsageSeeds, func(s testkit.TopicUsageSeed) bool { return s.Owner == exp.Owner })
							if i >= 0 {
								if len(res.Results) != 1 || res.Results[0].Value != testkit.TopicSearchOwnerValue(i) || res.NotYetSearchable == nil || *res.NotYetSearchable != 0 {
									t.Fatalf("wrong owner embedding result %+v", res)
								}
							} else if len(res.Results) != 0 {
								t.Fatal("empty owner read another owner's results")
							}
							before = embed.calls
							res, err = call(testkit.TopicUsageBotOne.Owner, true)
							assertReadRefusedTE(t, "non-admin owner", res, err, core.ErrTopicAdminCallerRequired, nil, secrets.admin, secrets.wrong)
							if embed.calls != before {
								t.Fatal("target refusal embedded")
							}
						case testkit.TopicAdmin:
							res, err := call("", false)
							assertReadRefusedTE(t, "admin owner required", res, err, core.ErrTopicOwnerRequired, nil, secrets.admin, secrets.wrong)
							if embed.calls != before {
								t.Fatal("admin missing owner embedded")
							}
							for i, seed := range testkit.TopicUsageSeeds {
								res, err = call(seed.Owner, true)
								if err != nil || len(res.Results) != 1 || res.Results[0].Value != testkit.TopicSearchOwnerValue(i) {
									t.Fatalf("admin target result %+v error %v", res, err)
								}
							}
						}
					})
				}
			}
		}
	}
}
