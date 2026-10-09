package core_test

// Scope: the caller gate's precedence (access.go; SR-11.3 steps 1 to 6,
// SR-11.2, SR-13.1) at the unit level, on deployments resolved from
// real state directories with their admin secret loaded from a
// test-owned secrets file (Deployment.LoadAdminSecret), run through
// Deployment.CallerVisibilityStateDir against the directory's database.
//
//   - TestCallerGate_PrecedenceTable: deployment (open; enforced with
//     visibility.yaml present, over the JSONL main fixture's posters;
//     enforced with it missing; disabled; a config error from
//     connectors.yaml, with visibility.yaml missing too over the latch,
//     from visibility.yaml saying enforce: false, and from an invalid
//     pair) x admin-secret state (present; absent, rejected and
//     insecure, each declaring the value the file holds or would hold)
//     x declaration (the admin secret, near misses of it, another strong
//     secret, nothing, the empty string, an unknown poster ID, the
//     literal word `admin`, malformed IDs). Each row pins the outcome:
//     proceed under the open decision (open or disabled mode, or admin),
//     the config error (kind core.AccessRefusalConfig), "visibility
//     config missing" (kind core.AccessRefusalVisibilityConfigMissing),
//     "caller identity missing" or "caller not recognized" (kind
//     core.AccessRefusalCaller). A refusal is exactly its text and kind,
//     so a wrong secret and an unknown ID give the same value. Step 3
//     comes after admin and before steps 4 and 5; in disabled mode only
//     step 1 applies. Then every SR-11.2 resolution sub-cause, one named
//     row each, over the JSONL fixture's posters: accepted (proceeds
//     under a restricted decision) or the one "caller not recognized"
//     value.
//   - TestCallerGate_EveryEntryPointPassesTheDeclaration: Query,
//     QueryPage, QueryPageStateDir, Annotate, AnnotateStateDir and the
//     membership reads (PosterConversations, ConversationMembers and
//     their state-dir forms, under the gated decision) hand
//     the request's declaration and deployment to the gate: admin
//     proceeds, a wrong secret is not recognized, and without
//     visibility.yaml a wrong secret is refused at step 3. Annotate is
//     admin only (b.hat), so there a wrong secret gets the admin-only
//     refusal in both deployments.
//   - TestCallerGate_NotRecognizedBeforeAvailability: with the embedder
//     down and the ingest gate closed, a declaration resolution does not
//     accept still gets "caller not recognized" from every read entry
//     point under the gated decision, before the availability gate is
//     consulted; an accepted bot gets the availability refusal. Annotate
//     is admin only (b.hat), so no other declaration reaches its caller
//     gate: its one row is the control, admin passing the admin-only
//     check and the caller gate to the closed ingest gate's refusal.
//
// Every secret is generated at run time by the testkit generators and
// handed to the gate only through core.DeclareCaller; subtest names and
// failure text never carry one. The comparison's own contract (equal,
// unequal, different lengths, unset values) is access_compare_test.go's.
//
// Not here: the no-declaration refusal table over every read kind and
// the refused query_log row (access_test.go), what an accepted caller
// sees on each read path (caller_visibility_test.go), the admin secret's
// classification and load checks (internal/config), and the surfaces'
// rendering (test/acceptance).

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"unicode"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// gateOutcomeP is what the gate decides for one row.
type gateOutcomeP int

const (
	proceedsP gateOutcomeP = iota
	acceptedP
	configErrorP
	identityMissingP
	notRecognizedP
	visibilityMissingP
)

// declareP builds a row's declaration from the admin value the row's
// secrets file holds (or would hold).
type declareP func(t *testing.T, configured testkit.TestSecret) core.CallerDeclaration

// declareSecretP declares the configured value itself.
func declareSecretP(_ *testing.T, configured testkit.TestSecret) core.CallerDeclaration {
	return core.DeclareCaller(configured.Reveal())
}

// declareNothingP declares nothing.
func declareNothingP(*testing.T, testkit.TestSecret) core.CallerDeclaration {
	return core.CallerDeclaration{}
}

// declareLiteralP declares a fixed non-secret value.
func declareLiteralP(value string) declareP {
	return func(*testing.T, testkit.TestSecret) core.CallerDeclaration { return core.DeclareCaller(value) }
}

// declareNearMissP declares near(configured), after checking that it
// differs from the configured value.
func declareNearMissP(near func(t *testing.T, s testkit.TestSecret) string) declareP {
	return func(t *testing.T, configured testkit.TestSecret) core.CallerDeclaration {
		t.Helper()
		v := near(t, configured)
		if v == configured.Reveal() {
			t.Fatal("premise: the near miss equals the admin secret")
		}
		return core.DeclareCaller(v)
	}
}

// changedAtP replaces the character at index pos(n) of an n-character
// secret with another URL-safe character, keeping the length.
func changedAtP(pos func(n int) int) func(*testing.T, testkit.TestSecret) string {
	return func(t *testing.T, s testkit.TestSecret) string {
		i := pos(len(s.Reveal()))
		other := "-"
		if s.Reveal()[i] == '-' {
			other = "_"
		}
		return testkit.SecretWithAt(t, s, i, other).Reveal()
	}
}

// prefixP drops the secret's last character.
func prefixP(t *testing.T, s testkit.TestSecret) string {
	return testkit.SecretWithAt(t, s, len(s.Reveal())-1, "").Reveal()
}

// extraCharP appends one character to the secret.
func extraCharP(t *testing.T, s testkit.TestSecret) string {
	last := len(s.Reveal()) - 1
	return testkit.SecretWithAt(t, s, last, s.Reveal()[last:]+"-").Reveal()
}

// swappedCaseP swaps the case of every letter of the secret.
func swappedCaseP(_ *testing.T, s testkit.TestSecret) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsUpper(r) {
			return unicode.ToLower(r)
		}
		return unicode.ToUpper(r)
	}, s.Reveal())
}

// precedenceStateP is a resolved deployment of the precedence table.
type precedenceStateP struct {
	dir string
	d   core.Deployment
}

// Deployment states of the precedence table.
const (
	stOpenP              = "open"
	stConnectorP         = "connector"
	stMissingP           = "connector, visibility.yaml missing"
	stDisabledP          = "disabled"
	stConfigErrorP       = "config error"
	stMissingConfigErrP  = "config error over the latch, visibility.yaml missing"
	stVisibilityInvalidP = "config error, enforce: false in an invalid visibility.yaml"
	stPairInvalidP       = "config error, invalid pair"
	// The resolution states share stConnectorP's state directory and its
	// JSONL posters.
	stHumanGrantsP      = "connector, the human listed and grants to the unknown poster and the gone bot"
	stInstanceDisabledP = "connector, the instance disabled"
	stUnconfiguredP     = "connector, the posters' instance unconfigured (hand-built)"
)

// precedenceStatesP resolves one state directory per deployment state
// of the table and checks each resolved as its name says.
func precedenceStatesP(t *testing.T) map[string]precedenceStateP {
	t.Helper()
	write := func(conn testkit.ConnectorsFixture, vis testkit.VisibilityFixture) string {
		dir := t.TempDir()
		conn.Write(t, dir)
		vis.Write(t, dir)
		return dir
	}
	instance := testkit.ConnectorsSingle(jsonlSourcePathD(t))

	// The enforced state's directory holds the JSONL main fixture, so
	// declarations resolve against real poster records.
	jsonl := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
	posters := jsonl.StateDir
	testkit.ConnectorsSingle(jsonl.JSONL.Path).Write(t, posters)
	testkit.VisibilityEmpty().Write(t, posters)

	// A latched state directory whose connectors.yaml is then invalid,
	// with no visibility.yaml: were connectors.yaml valid, step 3 would
	// apply.
	latchedInvalid := migratedStateDirD(t)
	setLatchD(t, latchedInvalid)
	testkit.ConnectorsInvalidUnknownKey().Write(t, latchedInvalid)

	pair := t.TempDir()
	testkit.ConfigPairCycleOverMaxAge().Write(t, pair)

	type premise struct {
		dir      string
		kind     core.DeploymentKind
		missing  bool
		disabled bool
	}
	states := map[string]precedenceStateP{}
	for name, want := range map[string]premise{
		stOpenP:              {dir: write(testkit.ConnectorsEmpty(), testkit.VisibilityEmpty()), kind: core.DeploymentOpen},
		stConnectorP:         {dir: posters, kind: core.DeploymentConnector},
		stMissingP:           {dir: write(instance, testkit.VisibilityAbsent()), kind: core.DeploymentConnector, missing: true},
		stDisabledP:          {dir: write(instance, testkit.VisibilityDisabled()), kind: core.DeploymentConnector, disabled: true},
		stConfigErrorP:       {dir: write(testkit.ConnectorsInvalidUnknownKey(), testkit.VisibilityAbsent()), kind: core.DeploymentConfigError},
		stMissingConfigErrP:  {dir: latchedInvalid, kind: core.DeploymentConfigError},
		stVisibilityInvalidP: {dir: write(instance, testkit.VisibilityInvalidDisabled()), kind: core.DeploymentConfigError},
		stPairInvalidP:       {dir: pair, kind: core.DeploymentConfigError},
	} {
		d := resolveCLID(t, want.dir)
		if d.Kind != want.kind || d.VisibilityConfigMissing != want.missing || d.EnforcementDisabled() != want.disabled {
			t.Fatalf("premise: state %q resolved to {%q, missing %v, disabled %v}, want {%q, %v, %v}",
				name, d.Kind, d.VisibilityConfigMissing, d.EnforcementDisabled(), want.kind, want.missing, want.disabled)
		}
		states[name] = precedenceStateP{dir: want.dir, d: d}
	}

	// The resolution states, one after another in the shared directory.
	for _, r := range []struct {
		name string
		conn testkit.ConnectorsFixture
		vis  testkit.VisibilityFixture
	}{
		{stHumanGrantsP, testkit.ConnectorsSingle(jsonl.JSONL.Path), testkit.VisibilityPresent("human-and-grants", testkit.VisibilitySpec{
			HumanCallers: []string{testkit.JSONLPosterID(testkit.JSONLHuman)},
			Grants: []testkit.VisibilityEntry{
				{Poster: testkit.CallerUnknownPosterID, Refs: []string{testkit.JSONLConversationRef(testkit.JSONLChannelOne)}},
				testkit.VisibilityGrant(testkit.JSONLGoneBot, testkit.JSONLChannelOne),
			},
		})},
		{stInstanceDisabledP, testkit.ConnectorsSingleDisabled(jsonl.JSONL.Path), testkit.VisibilityEmpty()},
	} {
		r.conn.Write(t, posters)
		r.vis.Write(t, posters)
		d := resolveCLID(t, posters)
		if d.Kind != core.DeploymentConnector || d.VisibilityConfigMissing || d.EnforcementDisabled() {
			t.Fatalf("premise: state %q resolved to %q (missing %v, disabled %v), want an enforced connector deployment",
				r.name, d.Kind, d.VisibilityConfigMissing, d.EnforcementDisabled())
		}
		states[r.name] = precedenceStateP{dir: posters, d: d}
	}
	testkit.ConnectorsSingle(jsonl.JSONL.Path).Write(t, posters)
	testkit.VisibilityEmpty().Write(t, posters)

	// No valid configuration leaves an instance with poster records
	// unconfigured (that is a name-permanence config error), so this one
	// is the enforced deployment with its instance renamed by hand.
	unconfigured := states[stConnectorP].d
	unconfigured.Config.Connectors.Instances = slices.Clone(unconfigured.Config.Connectors.Instances)
	for i := range unconfigured.Config.Connectors.Instances {
		unconfigured.Config.Connectors.Instances[i].Name = testkit.ContractInstanceOther
	}
	states[stUnconfiguredP] = precedenceStateP{dir: posters, d: unconfigured}
	return states
}

// TestCallerGate_PrecedenceTable: SR-11.3 steps 1 to 6 and open and
// disabled modes, then SR-11.2's resolution, row by row. Rows run in
// sequence: each points the process at its own secrets file.
func TestCallerGate_PrecedenceTable(t *testing.T) {
	ctx := context.Background()
	states := precedenceStatesP(t)

	malformedIDs := []string{testkit.ContractInstance + ":", testkit.ContractPosterNative}
	for _, id := range malformedIDs {
		if _, err := ident.ParsePosterID(id); err == nil {
			t.Fatalf("premise: %q parses as a poster ID", id)
		}
	}

	type rowP struct {
		name    string
		state   string
		secrets testkit.SecretsFixture
		// admin is the admin-secret state the deployment must load.
		admin   config.AdminSecretState
		declare declareP
		want    gateOutcomeP
	}
	present := testkit.SecretsFixture{}
	var rows []rowP

	wrongSecret := declareNearMissP(func(t *testing.T, s testkit.TestSecret) string {
		return testkit.NewWrongSecret(t, s).Reveal()
	})

	// Step 1: a config error refuses every caller, admin included,
	// whichever file or pair it is in, and before step 3 or disabled
	// mode could apply.
	for _, st := range []string{stConfigErrorP, stMissingConfigErrP, stVisibilityInvalidP, stPairInvalidP} {
		for _, decl := range []struct {
			name    string
			declare declareP
		}{
			{"admin declared", declareSecretP},
			{"nothing declared", declareNothingP},
			{"unknown poster ID", declareLiteralP(testkit.CallerUnknownPosterID)},
			{"another strong secret", wrongSecret},
		} {
			rows = append(rows, rowP{st + "/" + decl.name, st, present, config.AdminSecretPresent, decl.declare, configErrorP})
		}
	}

	// Steps 2, 4 and 5 with admin enabled.
	connector := []struct {
		name    string
		declare declareP
		want    gateOutcomeP
	}{
		{"declaration equals the secret", declareSecretP, proceedsP},
		{"first character changed", declareNearMissP(changedAtP(func(int) int { return 0 })), notRecognizedP},
		{"middle character changed", declareNearMissP(changedAtP(func(n int) int { return n / 2 })), notRecognizedP},
		{"last character changed", declareNearMissP(changedAtP(func(n int) int { return n - 1 })), notRecognizedP},
		{"prefix", declareNearMissP(prefixP), notRecognizedP},
		{"one extra character", declareNearMissP(extraCharP), notRecognizedP},
		{"different case", declareNearMissP(swappedCaseP), notRecognizedP},
		{"another strong secret", wrongSecret, notRecognizedP},
		{"nothing declared", declareNothingP, identityMissingP},
		{"empty string declared", declareLiteralP(""), identityMissingP},
		{"unknown poster ID", declareLiteralP(testkit.CallerUnknownPosterID), notRecognizedP},
		{"literal admin", declareLiteralP("admin"), notRecognizedP},
		{"malformed ID, empty native part", declareLiteralP(malformedIDs[0]), notRecognizedP},
		{"malformed ID, no instance", declareLiteralP(malformedIDs[1]), notRecognizedP},
	}
	for _, c := range connector {
		rows = append(rows, rowP{"connector/admin present/" + c.name, stConnectorP, present, config.AdminSecretPresent, c.declare, c.want})
	}

	// Step 3: without visibility.yaml, admin proceeds (step 2 comes
	// first) and every other declaration, and none, is refused with
	// "visibility config missing" before steps 4 and 5.
	for _, c := range connector {
		want := visibilityMissingP
		if c.want == proceedsP {
			want = proceedsP
		}
		rows = append(rows, rowP{stMissingP + "/admin present/" + c.name, stMissingP, present, config.AdminSecretPresent, c.declare, want})
	}

	// Disabled mode: only step 1 applies, so every declaration, and
	// none, proceeds.
	for _, c := range connector {
		rows = append(rows, rowP{stDisabledP + "/admin present/" + c.name, stDisabledP, present, config.AdminSecretPresent, c.declare, proceedsP})
	}

	// Admin disabled: the configured value is just another declaration.
	disabled := []struct {
		name    string
		secrets testkit.SecretsFixture
		state   config.AdminSecretState
	}{
		{"absent, no file", testkit.SecretsFixture{Variant: testkit.SecretsAbsent}, config.AdminSecretAbsent},
		{"absent, no admin key", testkit.SecretsFixture{Variant: testkit.SecretsNoAdminKey}, config.AdminSecretAbsent},
		{"rejected, group bits", testkit.SecretsFixture{Variant: testkit.SecretsGroupBits}, config.AdminSecretRejected},
		{"rejected, other bits", testkit.SecretsFixture{Variant: testkit.SecretsOtherBits}, config.AdminSecretRejected},
		{"rejected, symlink", testkit.SecretsFixture{Variant: testkit.SecretsSymlink}, config.AdminSecretRejected},
		{"rejected, parse failure", testkit.SecretsFixture{Variant: testkit.SecretsParseFailure}, config.AdminSecretRejected},
		{"rejected, duplicate key", testkit.SecretsFixture{Variant: testkit.SecretsDuplicateKey}, config.AdminSecretRejected},
	}
	for _, kind := range testkit.WeakSecretKinds {
		disabled = append(disabled, struct {
			name    string
			secrets testkit.SecretsFixture
			state   config.AdminSecretState
		}{"insecure, " + kind.String(), testkit.SecretsFixture{AdminSecret: testkit.NewWeakSecret(t, kind)}, config.AdminSecretInsecure})
	}
	for _, c := range disabled {
		rows = append(rows,
			rowP{"connector/admin " + c.name + "/declaration equals the configured value", stConnectorP, c.secrets, c.state, declareSecretP, notRecognizedP},
			rowP{stMissingP + "/admin " + c.name + "/declaration equals the configured value", stMissingP, c.secrets, c.state, declareSecretP, visibilityMissingP},
			rowP{stDisabledP + "/admin " + c.name + "/declaration equals the configured value", stDisabledP, c.secrets, c.state, declareSecretP, proceedsP},
		)
	}

	// Open mode: every declaration, and none, proceeds.
	for _, decl := range []struct {
		name    string
		declare declareP
	}{
		{"nothing declared", declareNothingP},
		{"admin secret declared", declareSecretP},
		{"another strong secret", func(t *testing.T, s testkit.TestSecret) core.CallerDeclaration {
			return core.DeclareCaller(testkit.NewWrongSecret(t, s).Reveal())
		}},
		{"unknown poster ID", declareLiteralP(testkit.CallerUnknownPosterID)},
		{"literal admin", declareLiteralP("admin")},
		{"malformed ID", declareLiteralP(malformedIDs[0])},
	} {
		rows = append(rows, rowP{"open/" + decl.name, stOpenP, present, config.AdminSecretAbsent, decl.declare, proceedsP})
	}

	// SR-11.2: every resolution sub-cause, over the JSONL fixture's
	// posters (whose flags the premise below pins from the fixture's
	// constants), with admin enabled. Grants never accept; disabled
	// instances still count as configured.
	flags := map[string]testkit.JSONLPosterExpectation{}
	for _, p := range testkit.JSONLExpectedPosters {
		flags[p.ID] = p
	}
	for _, c := range []struct {
		native      string
		isBot, gone *bool
	}{
		{testkit.JSONLBotOne, testkit.JSONLBool(true), nil},
		{testkit.JSONLBotTwo, testkit.JSONLBool(true), nil},
		{testkit.JSONLGoneBot, testkit.JSONLBool(true), testkit.JSONLBool(true)},
		{testkit.JSONLUnknownFlagPoster, nil, nil},
		{testkit.JSONLHuman, testkit.JSONLBool(false), nil},
	} {
		p, ok := flags[c.native]
		if !ok || !reflect.DeepEqual(p.IsBot, c.isBot) || !reflect.DeepEqual(p.Gone, c.gone) {
			t.Fatalf("premise: fixture poster %s has flags {bot %v, gone %v}, want {%v, %v}", c.native, p.IsBot, p.Gone, c.isBot, c.gone)
		}
	}
	if _, ok := flags[testkit.CallerUnknownPosterNative]; ok {
		t.Fatal("premise: the unknown poster is a fixture poster")
	}
	poster := func(native string) declareP { return declareLiteralP(testkit.JSONLPosterID(native)) }
	for _, r := range []struct {
		name    string
		state   string
		declare declareP
		want    gateOutcomeP
	}{
		{"well-formed ID of an unconfigured instance, poster known", stUnconfiguredP, poster(testkit.JSONLBotOne), notRecognizedP},
		{"well-formed ID of an unconfigured instance, poster unknown", stConnectorP, declareLiteralP(testkit.CallerUnconfiguredInstancePosterID), notRecognizedP},
		{"poster of a configured but disabled instance", stInstanceDisabledP, poster(testkit.JSONLBotOne), acceptedP},
		{"unknown poster", stConnectorP, declareLiteralP(testkit.CallerUnknownPosterID), notRecognizedP},
		{"gone true", stConnectorP, poster(testkit.JSONLGoneBot), notRecognizedP},
		{"gone unknown", stConnectorP, poster(testkit.JSONLBotOne), acceptedP},
		{"bot true", stConnectorP, poster(testkit.JSONLBotTwo), acceptedP},
		{"bot unknown", stConnectorP, poster(testkit.JSONLUnknownFlagPoster), notRecognizedP},
		{"bot false, in human_callers", stHumanGrantsP, poster(testkit.JSONLHuman), acceptedP},
		{"bot false, not in human_callers", stConnectorP, poster(testkit.JSONLHuman), notRecognizedP},
		{"granted but unknown", stHumanGrantsP, declareLiteralP(testkit.CallerUnknownPosterID), notRecognizedP},
		{"granted but gone", stHumanGrantsP, poster(testkit.JSONLGoneBot), notRecognizedP},
	} {
		rows = append(rows, rowP{"resolution/" + r.name, r.state, present, config.AdminSecretPresent, r.declare, r.want})
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			st, ok := states[row.state]
			if !ok {
				t.Fatalf("no state %q", row.state)
			}
			w := testkit.WriteSecretsFile(t, row.secrets)
			w.Setenv(t)
			d := st.d.LoadAdminSecret(st.dir)
			if got := d.AdminSecret.State(); got != row.admin {
				t.Fatalf("premise: admin secret state %q, want %q", got, row.admin)
			}

			vis, err := d.CallerVisibilityStateDir(ctx, st.dir, row.declare(t, w.AdminSecret))

			var want *core.AccessRefusalError
			switch row.want {
			case proceedsP:
				if err != nil || !vis.IsOpen() {
					t.Fatalf("CallerVisibilityStateDir = (open %v, %v), want the call to proceed under the open decision", vis.IsOpen(), err)
				}
				return
			case acceptedP:
				if err != nil || !vis.IsRestricted() {
					t.Fatalf("CallerVisibilityStateDir = (restricted %v, %v), want an accepted caller's restricted decision", vis.IsRestricted(), err)
				}
				return
			case configErrorP:
				want = &core.AccessRefusalError{Text: configErrorTextA(t, st.dir), Kind: core.AccessRefusalConfig}
			case identityMissingP:
				want = &core.AccessRefusalError{Text: core.RefusalCallerIdentityMissing, Kind: core.AccessRefusalCaller}
			case notRecognizedP:
				want = &core.AccessRefusalError{Text: core.RefusalCallerNotRecognized, Kind: core.AccessRefusalCaller}
			case visibilityMissingP:
				want = &core.AccessRefusalError{Text: core.RefusalVisibilityConfigMissing, Kind: core.AccessRefusalVisibilityConfigMissing}
			}
			var got *core.AccessRefusalError
			if !errors.As(err, &got) {
				t.Fatalf("err = %T (%v), want *core.AccessRefusalError", err, err)
			}
			// The whole value: a wrong secret and an unknown ID differ in
			// nothing.
			if *got != *want {
				t.Errorf("refusal = {Text: %q, Kind: %q}, want {Text: %q, Kind: %q}", got.Text, got.Kind, want.Text, want.Kind)
			}
			testkit.AssertNoSecrets(t, "refusal text", []byte(err.Error()), w.AdminSecret)
		})
	}
}

// TestCallerGate_EveryEntryPointPassesTheDeclaration: every core entry
// point gives the gate the request's own declaration and the
// deployment as given. With admin enabled the admin secret proceeds and
// another strong value is not recognized; an entry point that dropped
// the declaration would refuse admin with "caller identity missing".
// Without visibility.yaml admin still proceeds and the other value is
// refused at step 3; an entry point that dropped the condition would
// answer "caller not recognized".
func TestCallerGate_EveryEntryPointPassesTheDeclaration(t *testing.T) {
	ctx := context.Background()
	h := testkit.Load(t)
	admin := testkit.NewAdminSecret(t)
	enabled := config.ClassifyAdminSecret(admin.Reveal())
	if !enabled.Enabled() {
		t.Fatalf("premise: a generated admin secret classifies %q, want present", enabled.State())
	}
	enforced := core.Deployment{Kind: core.DeploymentConnector, AdminSecret: enabled}
	missing := enforced
	missing.VisibilityConfigMissing = true
	target := h.Item(testkit.ItemInfraOncallBoot)

	browse := func(caller core.CallerDeclaration) core.PageRequest {
		req := browseCaptureRequest(t, accessRefusalKA, 100)
		req.Caller = caller
		return req
	}
	annotate := func(caller core.CallerDeclaration, tag string) core.AnnotateRequest {
		return core.AnnotateRequest{Ref: core.ItemRefByID(target.ID), Tags: []string{tag}, Caller: caller}
	}
	// Well-formed positionals: admin's read proceeds to an empty page.
	posterConvs := func(caller core.CallerDeclaration) core.PosterConversationsRequest {
		poster := testkit.CallerUnknownPosterID
		return core.PosterConversationsRequest{PosterID: &poster, Caller: caller}
	}
	convMembers := func(caller core.CallerDeclaration) core.ConversationMembersRequest {
		ref := testkit.MembershipNonexistentConversationRef
		return core.ConversationMembersRequest{Conversation: &ref, Caller: caller}
	}
	entries := []struct {
		name string
		// annotate: admin only (b.hat), so any other declaration gets the
		// admin-only refusal ahead of the gate.
		annotate bool
		run      func(d core.Deployment, caller core.CallerDeclaration, tag string) error
	}{
		{"Query", false, func(d core.Deployment, caller core.CallerDeclaration, _ string) error {
			_, err := core.Query(ctx, h.Store, core.QueryRequest{K: accessRefusalKA, Mode: coretype.RetrievalModeBrowse, Caller: caller}, testkit.OpenVisibility, core.WithDeployment(d))
			return err
		}},
		{"QueryPage", false, func(d core.Deployment, caller core.CallerDeclaration, _ string) error {
			_, err := core.QueryPage(ctx, h.Store, browse(caller), testkit.OpenVisibility, core.WithDeployment(d))
			return err
		}},
		{"QueryPageStateDir", false, func(d core.Deployment, caller core.CallerDeclaration, _ string) error {
			_, err := core.QueryPageStateDir(ctx, h.StateDir, browse(caller), testkit.OpenVisibility, core.WithDeployment(d))
			return err
		}},
		{"Annotate", true, func(d core.Deployment, caller core.CallerDeclaration, tag string) error {
			_, err := core.Annotate(ctx, h.Store, annotate(caller, tag), testkit.OpenVisibility, core.WithWriteDeployment(d))
			return err
		}},
		{"AnnotateStateDir", true, func(d core.Deployment, caller core.CallerDeclaration, tag string) error {
			_, err := core.AnnotateStateDir(ctx, h.StateDir, annotate(caller, tag), testkit.OpenVisibility, core.WithWriteDeployment(d))
			return err
		}},
		// The membership reads take the deployment as the gated decision,
		// as every surface passes it.
		{"PosterConversations", false, func(d core.Deployment, caller core.CallerDeclaration, _ string) error {
			_, err := core.PosterConversations(ctx, h.Store, posterConvs(caller), core.GatedVisibility(d))
			return err
		}},
		{"PosterConversationsStateDir", false, func(d core.Deployment, caller core.CallerDeclaration, _ string) error {
			_, err := core.PosterConversationsStateDir(ctx, h.StateDir, posterConvs(caller), core.GatedVisibility(d))
			return err
		}},
		{"ConversationMembers", false, func(d core.Deployment, caller core.CallerDeclaration, _ string) error {
			_, err := core.ConversationMembers(ctx, h.Store, convMembers(caller), core.GatedVisibility(d))
			return err
		}},
		{"ConversationMembersStateDir", false, func(d core.Deployment, caller core.CallerDeclaration, _ string) error {
			_, err := core.ConversationMembersStateDir(ctx, h.StateDir, convMembers(caller), core.GatedVisibility(d))
			return err
		}},
	}
	deployments := []struct {
		name      string
		d         core.Deployment
		wrongText string
		wrongKind core.AccessRefusalKind
	}{
		{"enforced", enforced, core.RefusalCallerNotRecognized, core.AccessRefusalCaller},
		{"visibility config missing", missing, core.RefusalVisibilityConfigMissing, core.AccessRefusalVisibilityConfigMissing},
	}
	for _, dep := range deployments {
		for _, e := range entries {
			tag := strings.ToLower(e.name + "-" + strings.ReplaceAll(dep.name, " ", "-"))
			t.Run(dep.name+"/"+e.name+"/admin proceeds", func(t *testing.T) {
				if err := e.run(dep.d, core.DeclareCaller(admin.Reveal()), "caller-gate-admin-"+tag); err != nil {
					t.Fatalf("admin call: %v, want it to proceed", err)
				}
			})
			t.Run(dep.name+"/"+e.name+"/another strong secret is refused", func(t *testing.T) {
				wrong := testkit.NewWrongSecret(t, admin)
				err := e.run(dep.d, core.DeclareCaller(wrong.Reveal()), "caller-gate-wrong-"+tag)
				if e.annotate {
					assertOperatorRefusalOA(t, err, "", admin, wrong)
					return
				}
				assertAccessRefusalA(t, err, dep.wrongText, dep.wrongKind, nil)
			})
		}
	}
}

// TestCallerGate_NotRecognizedBeforeAvailability: the caller gate,
// resolution included, decides before the availability gates (SR-11.3).
// With the embedder down (the query availability gate refusing) and the
// ingest gate closed, a declaration resolution does not accept still gets
// exactly "caller not recognized" from every read entry point, through
// the gated decision every surface passes, and the availability gate is
// never consulted; nothing is delivered. An accepted bot, the control,
// passes the gate and gets the availability refusal, so the gate is
// really down. Annotate is admin only (b.hat): every other declaration
// gets the admin-only refusal ahead of its caller gate, so none reaches
// "caller not recognized" there (that refusal ahead of a closed ingest
// gate is access_test.go's TestAccessGate_RefusalTable). Its one row is
// the control: admin, declaring the deployment's generated admin secret,
// passes the admin-only check and the caller gate and gets the closed
// ingest gate's refusal, so that gate is really down, and nothing is
// written.
func TestCallerGate_NotRecognizedBeforeAvailability(t *testing.T) {
	ctx := context.Background()
	h := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
	testkit.ConnectorsSingle(h.JSONL.Path).Write(t, h.StateDir)
	testkit.VisibilityEmpty().Write(t, h.StateDir)
	d := resolveCLID(t, h.StateDir)
	if d.Kind != core.DeploymentConnector || d.VisibilityConfigMissing || d.EnforcementDisabled() {
		t.Fatalf("premise: resolved to %q (missing %v, disabled %v), want an enforced connector deployment",
			d.Kind, d.VisibilityConfigMissing, d.EnforcementDisabled())
	}
	admin := testkit.NewAdminSecret(t)
	d.AdminSecret = config.ClassifyAdminSecret(admin.Reveal())
	if !d.AdminSecret.Enabled() {
		t.Fatalf("premise: a generated admin secret classifies %q, want present", d.AdminSecret.State())
	}
	d.Clock = h.JSONL.Clock
	vis := core.GatedVisibility(d)

	items, err := h.Store.ListItems(ctx, store.ListFilter{})
	if err != nil || len(items) == 0 {
		t.Fatalf("premise: ListItems = %d item(s), %v; want the fixture's items", len(items), err)
	}
	target := items[0]

	// run calls one entry point with both gates down and reports whether
	// anything was delivered and how often the query availability gate
	// was consulted.
	type entryNA struct {
		name     string
		annotate bool
		run      func(caller core.CallerDeclaration, tag string) (delivered bool, availCalls int, err error)
	}
	down := func() *stubAvailability {
		return &stubAvailability{reason: availability.ReasonEmbedderDown, refuse: true}
	}
	closed := func() core.AnnotateOption {
		g := &testkit.FakeIngestGate{}
		g.Close()
		return core.WithIngestAvailability(g)
	}
	page := func(caller core.CallerDeclaration) core.PageRequest {
		req := browseCaptureRequest(t, accessRefusalKA, 100)
		req.Text, req.Mode, req.Caller = testkit.JSONLTokenChannelOne, coretype.RetrievalModeSemantic, caller
		return req
	}
	annotate := func(caller core.CallerDeclaration, tag string) core.AnnotateRequest {
		return core.AnnotateRequest{Ref: core.ItemRefByID(target.ID), Tags: []string{tag}, Caller: caller}
	}
	entries := []entryNA{
		{name: "Query", run: func(caller core.CallerDeclaration, _ string) (bool, int, error) {
			a := down()
			envs, err := core.Query(ctx, h.Store, core.QueryRequest{K: accessRefusalKA, Text: testkit.JSONLTokenChannelOne, Mode: coretype.RetrievalModeSemantic, Caller: caller},
				vis, core.WithEmbedder(h.Embedder), core.WithAvailability(a))
			return envs != nil, a.calls, err
		}},
		{name: "QueryPage", run: func(caller core.CallerDeclaration, _ string) (bool, int, error) {
			a := down()
			p, err := core.QueryPage(ctx, h.Store, page(caller), vis, core.WithEmbedder(h.Embedder), core.WithAvailability(a))
			return p != nil, a.calls, err
		}},
		{name: "QueryPageStateDir", run: func(caller core.CallerDeclaration, _ string) (bool, int, error) {
			a := down()
			p, err := core.QueryPageStateDir(ctx, h.StateDir, page(caller), vis, core.WithEmbedder(h.Embedder), core.WithAvailability(a))
			return p != nil, a.calls, err
		}},
		{name: "Annotate", annotate: true, run: func(caller core.CallerDeclaration, tag string) (bool, int, error) {
			res, err := core.Annotate(ctx, h.Store, annotate(caller, tag), vis, closed())
			return !reflect.DeepEqual(res, core.AnnotateResult{}), 0, err
		}},
		{name: "AnnotateStateDir", annotate: true, run: func(caller core.CallerDeclaration, tag string) (bool, int, error) {
			res, err := core.AnnotateStateDir(ctx, h.StateDir, annotate(caller, tag), vis, closed())
			return !reflect.DeepEqual(res, core.AnnotateResult{}), 0, err
		}},
	}

	poster := testkit.JSONLPosterID
	notRecognized := []struct{ name, declared string }{
		{"unknown poster", testkit.CallerUnknownPosterID},
		{"gone bot", poster(testkit.JSONLGoneBot)},
		{"bot flag unknown", poster(testkit.JSONLUnknownFlagPoster)},
		{"human not in human_callers", poster(testkit.JSONLHuman)},
		{"malformed poster ID", testkit.CallerMalformedPosterID},
	}
	for _, e := range entries {
		// Annotate is admin only (b.hat): no other declaration reaches its
		// caller gate, so it runs the admin control alone.
		rows := notRecognized
		if e.annotate {
			rows = nil
		}
		for _, c := range rows {
			t.Run(e.name+"/"+c.name, func(t *testing.T) {
				logsBefore, annBefore := len(readQueryLog(t, h.Store)), countAnnotations2b(t, h.Store.DB())
				delivered, availCalls, err := e.run(core.DeclareCaller(c.declared), "caller-gate-down-"+strings.ToLower(e.name)+"-"+strings.ReplaceAll(c.name, " ", "-"))
				assertAccessRefusalA(t, err, core.RefusalCallerNotRecognized, core.AccessRefusalCaller, []string{c.declared})
				if delivered {
					t.Error("a refused call delivered a page")
				}
				if availCalls != 0 {
					t.Errorf("the query availability gate was consulted %d time(s) before the caller refusal", availCalls)
				}
				if n := countAnnotations2b(t, h.Store.DB()); n != annBefore {
					t.Errorf("a refused call wrote annotations: %d -> %d", annBefore, n)
				}
				// A refused fresh page query logs its one refused row
				// (logging is on); Query logs nothing.
				wantLogs := logsBefore
				if strings.HasPrefix(e.name, "QueryPage") {
					wantLogs++
				}
				if n := len(readQueryLog(t, h.Store)); n != wantLogs {
					t.Errorf("query_log went from %d to %d row(s), want %d", logsBefore, n, wantLogs)
				}
			})
		}
		control, caller := "control: accepted bot gets the availability refusal", core.DeclareCaller(poster(testkit.JSONLBotOne))
		if e.annotate {
			control, caller = "control: admin gets the ingest refusal", core.DeclareCaller(admin.Reveal())
		}
		t.Run(e.name+"/"+control, func(t *testing.T) {
			annBefore := countAnnotations2b(t, h.Store.DB())
			delivered, availCalls, err := e.run(caller, "caller-gate-down-"+strings.ToLower(e.name)+"-control")
			if delivered {
				t.Error("a refused call delivered a page or an annotate result")
			}
			if e.annotate {
				// Admin passes the admin-only check and the caller gate.
				var refusal *core.IngestRefusalError
				if !errors.As(err, &refusal) || refusal.Reason != testkit.FakeIngestGateReason {
					t.Fatalf("err = %v, want the ingest refusal %q", err, testkit.FakeIngestGateReason)
				}
			} else {
				if refusal := asRefusal(t, err); refusal.Reason != availability.ReasonEmbedderDown {
					t.Fatalf("refusal reason = %q, want %q", refusal.Reason, availability.ReasonEmbedderDown)
				}
				if availCalls == 0 {
					t.Error("the query availability gate was never consulted")
				}
			}
			if n := countAnnotations2b(t, h.Store.DB()); n != annBefore {
				t.Errorf("a refused call wrote annotations: %d -> %d", annBefore, n)
			}
		})
	}
}
