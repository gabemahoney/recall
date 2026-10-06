package core_test

// Scope: the caller gate's precedence (access.go; SR-11.3 steps 1 to 5,
// SR-11.2, SR-13.1) at the unit level, on deployments resolved from
// real state directories with their admin secret loaded from a
// test-owned secrets file (Deployment.LoadAdminSecret).
//
//   - TestCallerGate_PrecedenceTable: deployment (open; enforced with
//     visibility.yaml present; enforced with it missing; disabled; a
//     config error from connectors.yaml, with visibility.yaml missing
//     too over the latch, from visibility.yaml saying enforce: false,
//     and from an invalid pair) x admin-secret state (present; absent,
//     rejected and insecure, each declaring the value the file holds or
//     would hold) x declaration (the admin secret, near misses of it,
//     another strong secret, nothing, the empty string, a placeholder
//     poster ID, the literal word `admin`, malformed IDs). Each row pins
//     the outcome: proceed (open or disabled mode, or admin), the
//     config error (kind core.AccessRefusalConfig), "visibility config
//     missing" (kind core.AccessRefusalVisibilityConfigMissing), "caller
//     identity missing" or "caller not recognized" (kind
//     core.AccessRefusalCaller). A refusal is exactly its text and kind,
//     so a wrong secret and an unknown ID give the same value. Step 3
//     comes after admin and before steps 4 and 5; in disabled mode only
//     step 1 applies.
//   - TestCallerGate_EveryEntryPointPassesTheDeclaration: Query,
//     QueryPage, QueryPageStateDir, Annotate and AnnotateStateDir hand
//     the request's declaration and deployment to the gate: admin
//     proceeds, a wrong secret is not recognized, and without
//     visibility.yaml a wrong secret is refused at step 3.
//
// Epic 13's later work extends the precedence table with accepted
// callers.
//
// Every secret is generated at run time by the testkit generators and
// handed to the gate only through core.DeclareCaller; subtest names and
// failure text never carry one. The comparison's own contract (equal,
// unequal, different lengths, unset values) is access_compare_test.go's.
//
// Not here: the no-declaration refusal table over every read kind and
// the refused query_log row (access_test.go), the admin secret's
// classification and load checks (internal/config), and the surfaces'
// rendering (test/acceptance).

import (
	"context"
	"errors"
	"strings"
	"testing"
	"unicode"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/testkit"
)

// gateOutcomeP is what the gate decides for one row.
type gateOutcomeP int

const (
	proceedsP gateOutcomeP = iota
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
		stConnectorP:         {dir: write(instance, testkit.VisibilityEmpty()), kind: core.DeploymentConnector},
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
	return states
}

// TestCallerGate_PrecedenceTable: SR-11.3 steps 1 to 5 and open and
// disabled modes, row by row. Rows run in sequence: each points the
// process at its own secrets file.
func TestCallerGate_PrecedenceTable(t *testing.T) {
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
			{"placeholder poster ID", declareLiteralP(testkit.ContractPosterID)},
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
		{"placeholder poster ID", declareLiteralP(testkit.ContractPosterID), notRecognizedP},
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
		{"placeholder poster ID", declareLiteralP(testkit.ContractPosterID)},
		{"literal admin", declareLiteralP("admin")},
		{"malformed ID", declareLiteralP(malformedIDs[0])},
	} {
		rows = append(rows, rowP{"open/" + decl.name, stOpenP, present, config.AdminSecretAbsent, decl.declare, proceedsP})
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

			err := d.CheckMessageAccess(row.declare(t, w.AdminSecret))

			var want *core.AccessRefusalError
			switch row.want {
			case proceedsP:
				if err != nil {
					t.Fatalf("CheckMessageAccess = %v, want the call to proceed", err)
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
	entries := []struct {
		name string
		run  func(d core.Deployment, caller core.CallerDeclaration, tag string) error
	}{
		{"Query", func(d core.Deployment, caller core.CallerDeclaration, _ string) error {
			_, err := core.Query(ctx, h.Store, core.QueryRequest{K: accessRefusalKA, Mode: coretype.RetrievalModeBrowse, Caller: caller}, testkit.OpenVisibility, core.WithDeployment(d))
			return err
		}},
		{"QueryPage", func(d core.Deployment, caller core.CallerDeclaration, _ string) error {
			_, err := core.QueryPage(ctx, h.Store, browse(caller), testkit.OpenVisibility, core.WithDeployment(d))
			return err
		}},
		{"QueryPageStateDir", func(d core.Deployment, caller core.CallerDeclaration, _ string) error {
			_, err := core.QueryPageStateDir(ctx, h.StateDir, browse(caller), testkit.OpenVisibility, core.WithDeployment(d))
			return err
		}},
		{"Annotate", func(d core.Deployment, caller core.CallerDeclaration, tag string) error {
			_, err := core.Annotate(ctx, h.Store, annotate(caller, tag), testkit.OpenVisibility, core.WithWriteDeployment(d))
			return err
		}},
		{"AnnotateStateDir", func(d core.Deployment, caller core.CallerDeclaration, tag string) error {
			_, err := core.AnnotateStateDir(ctx, h.StateDir, annotate(caller, tag), testkit.OpenVisibility, core.WithWriteDeployment(d))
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
				err := e.run(dep.d, core.DeclareCaller(testkit.NewWrongSecret(t, admin).Reveal()), "caller-gate-wrong-"+tag)
				assertAccessRefusalA(t, err, dep.wrongText, dep.wrongKind, nil)
			})
		}
	}
}
