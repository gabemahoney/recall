package core_test

// Scope: the operator-command check, core.Deployment.AuthorizeOperator
// (operator.go; SR-12.6, SR-3.4, SR-13.1), as a pure function of a
// hand-built deployment value and a declaration.
//
//   - Every deployment kind (open, connector enforced, connector
//     disabled, connector with visibility.yaml missing, config error
//     with each of its three problems, the zero kind and an unknown
//     kind) by every admin-secret state the binding can load (enabled,
//     never loaded, insecure) by every declaration (nothing, a wrong
//     strong value, a poster ID, the admin secret, the insecure value
//     itself). Open
//     proceeds for everyone; a connector deployment or a config error
//     proceeds only for the declared admin secret when admin is
//     enabled; the zero and unknown kinds refuse everyone, admin
//     included.
//   - A refusal is *core.OperatorRefusalError, unwraps to
//     core.ErrAdminCallerRequired, is exactly
//     core.RefusalAdminCallerRequired, and its every rendering is free
//     of the declared value.
//   - Annotate's admin-only check (annotate.go, b.hat: bots are
//     read-only on messages), through Annotate and AnnotateStateDir on
//     the corpus store, by mode and by the way the call carries its
//     deployment (the gated decision, the WithWriteDeployment option,
//     both, or neither): with no deployment and in open mode every
//     declaration annotates; in a connector deployment, enforced,
//     disabled or without visibility.yaml, only admin does and every
//     other declaration, a declared bot poster included, gets the
//     operator refusal and writes nothing; under a config error admin
//     passes the check and gets the caller gate's config refusal; the
//     zero kind refuses everyone.
//
// Not here: resolving a deployment from a state directory and loading
// its secret (deployment_test.go), and the CLI's gate over the `ingest`
// subtree (cmd/recall/ingest_admin_gate_test.go,
// cmd/recall/admingate_test.go).

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// TestAuthorizeOperator_KindBySecretByCaller: only admin passes in a
// connector deployment or under a config error, everyone passes in open
// mode, and a zero or unknown kind fails closed.
func TestAuthorizeOperator_KindBySecretByCaller(t *testing.T) {
	t.Parallel()
	admin := testkit.NewAdminSecret(t)
	wrong := testkit.NewWrongSecret(t, admin)
	weak := testkit.NewWeakSecret(t, testkit.WeakSecretShort)

	enabled := config.ClassifyAdminSecret(admin.Reveal())
	insecure := config.ClassifyAdminSecret(weak.Reveal())
	if !enabled.Enabled() || insecure.Enabled() || insecure.State() != config.AdminSecretInsecure {
		t.Fatalf("premise: admin secret states %q / %q, want present and insecure", enabled.State(), insecure.State())
	}

	type kindOA struct {
		name string
		d    core.Deployment
		// gated: only an enabled admin secret proceeds. open: everyone
		// proceeds. Neither: everyone is refused.
		gated, open bool
	}
	kinds := []kindOA{
		{name: "open", d: core.Deployment{Kind: core.DeploymentOpen}, open: true},
		{name: "open with enforce: false", d: core.Deployment{Kind: core.DeploymentOpen,
			Config: core.DeploymentConfig{Visibility: config.VisibilityConfig{Present: true, Enforce: false}}}, open: true},
		{name: "connector enforced", d: core.Deployment{Kind: core.DeploymentConnector,
			Config: core.DeploymentConfig{Visibility: config.VisibilityConfig{Present: true, Enforce: true}}}, gated: true},
		{name: "connector disabled", d: core.Deployment{Kind: core.DeploymentConnector,
			Config: core.DeploymentConfig{Visibility: config.VisibilityConfig{Present: true, Enforce: false}}}, gated: true},
		{name: "connector, visibility config missing", d: core.Deployment{Kind: core.DeploymentConnector,
			VisibilityConfigMissing: true}, gated: true},
		{name: "config error, connectors.yaml", d: core.Deployment{Kind: core.DeploymentConfigError,
			ConfigError: &config.ConnectorsConfigError{}}, gated: true},
		{name: "config error, visibility.yaml", d: core.Deployment{Kind: core.DeploymentConfigError,
			VisibilityConfigError: &config.VisibilityConfigError{}}, gated: true},
		{name: "config error, invalid pair", d: core.Deployment{Kind: core.DeploymentConfigError,
			ConfigPairError: &config.ConfigPairError{}}, gated: true},
		{name: "config error without its problem", d: core.Deployment{Kind: core.DeploymentConfigError}, gated: true},
		{name: "zero kind fails closed", d: core.Deployment{}},
		{name: "unknown kind fails closed", d: core.Deployment{Kind: core.DeploymentKind("unknown")}},
	}
	secrets := []struct {
		name   string
		secret config.AdminSecret
	}{
		{"admin enabled", enabled},
		{"secret not loaded", config.AdminSecret{}},
		{"secret insecure", insecure},
	}
	callers := []struct {
		name    string
		decl    core.CallerDeclaration
		value   string
		isAdmin bool // the declaration is the enabled admin secret
	}{
		{"undeclared", core.CallerDeclaration{}, "", false},
		{"wrong admin secret", core.DeclareCaller(wrong.Reveal()), wrong.Reveal(), false},
		{"accepted bot", core.DeclareCaller(testkit.ContractPosterID), testkit.ContractPosterID, false},
		{"insecure value", core.DeclareCaller(weak.Reveal()), weak.Reveal(), false},
		{"admin", core.DeclareCaller(admin.Reveal()), admin.Reveal(), true},
	}

	for _, k := range kinds {
		for _, s := range secrets {
			d := k.d
			d.AdminSecret = s.secret
			for _, c := range callers {
				t.Run(k.name+"/"+s.name+"/"+c.name, func(t *testing.T) {
					t.Parallel()
					proceeds := k.open || (k.gated && s.secret.Enabled() && c.isAdmin)
					err := d.AuthorizeOperator(c.decl)
					if proceeds {
						if err != nil {
							t.Fatalf("AuthorizeOperator = %q, want nil", err.Error())
						}
						return
					}
					assertOperatorRefusalOA(t, err, c.value, admin, wrong, weak)
				})
			}
		}
	}
}

// assertOperatorRefusalOA fails t unless err is the operator refusal,
// with no rendering holding declared or any test secret. Annotate's
// admin-only refusal is the same value (annotate.go), so the annotate
// tables check it here too.
func assertOperatorRefusalOA(t *testing.T, err error, declared string, secrets ...testkit.TestSecret) {
	t.Helper()
	if err == nil {
		t.Fatalf("err = nil, want %q", core.RefusalAdminCallerRequired)
	}
	var refusal *core.OperatorRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("err = %T, want *core.OperatorRefusalError", err)
	}
	if !errors.Is(err, core.ErrAdminCallerRequired) {
		t.Errorf("errors.Is(err, core.ErrAdminCallerRequired) = false")
	}
	if got := err.Error(); got != core.RefusalAdminCallerRequired {
		t.Errorf("Error() = %q, want %q", got, core.RefusalAdminCallerRequired)
	}
	rendered := fmt.Sprintf("%v|%+v|%#v|%s", err, err, err, err)
	testkit.AssertNoSecrets(t, "refusal", []byte(rendered), secrets...)
	if declared != "" && strings.Contains(rendered, declared) {
		t.Errorf("a refusal rendering echoes the declared value")
	}
}

// annotateOutcomeOA is what one annotate of TestAnnotateAdminOnly_ByMode
// must get.
type annotateOutcomeOA int

const (
	// annotatesOA: the annotate proceeds and writes its tag.
	annotatesOA annotateOutcomeOA = iota
	// adminOnlyOA: the admin-only refusal, nothing written.
	adminOnlyOA
	// configRefusalOA: past the admin-only check, the caller gate's config
	// refusal (kind core.AccessRefusalConfig), nothing written.
	configRefusalOA
)

// TestAnnotateAdminOnly_ByMode: annotate is admin only in a connector
// deployment (b.hat). Every mode x carrier x declaration runs through
// both annotate entry points against the corpus store; a call that
// proceeds attaches a fresh tag (one annotations row), and a refused one
// returns no result and writes nothing. Before the fix a disabled-mode
// declaration annotated and an enforced-mode one got the caller gate's
// refusal, so both fail here.
func TestAnnotateAdminOnly_ByMode(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h := testkit.Load(t)
	target := h.Item(testkit.ItemInfraOncallBoot)
	admin := testkit.NewAdminSecret(t)
	wrong := testkit.NewWrongSecret(t, admin)
	enabled := config.ClassifyAdminSecret(admin.Reveal())
	if !enabled.Enabled() {
		t.Fatalf("premise: a generated admin secret classifies %q, want present", enabled.State())
	}

	enforced := core.Deployment{Kind: core.DeploymentConnector, AdminSecret: enabled,
		Config: core.DeploymentConfig{Visibility: config.VisibilityConfig{Present: true, Enforce: true}}}
	disabled := core.Deployment{Kind: core.DeploymentConnector, AdminSecret: enabled,
		Config: core.DeploymentConfig{Visibility: config.VisibilityConfig{Present: true, Enforce: false}}}
	if !disabled.EnforcementDisabled() || enforced.EnforcementDisabled() {
		t.Fatal("premise: the disabled deployment is not disabled, or the enforced one is")
	}
	missing := enforced
	missing.VisibilityConfigMissing = true
	open := core.Deployment{Kind: core.DeploymentOpen, AdminSecret: enabled}
	configErr := core.Deployment{Kind: core.DeploymentConfigError, AdminSecret: enabled, ConfigError: &config.ConnectorsConfigError{}}

	// A mode is the decision and options one call carries, and what each
	// non-admin and the admin declaration get.
	type modeOA struct {
		name     string
		vis      core.Visibility
		opts     []core.AnnotateOption
		nonAdmin annotateOutcomeOA
		admin    annotateOutcomeOA
	}
	gated := func(name string, d core.Deployment, nonAdmin, asAdmin annotateOutcomeOA) []modeOA {
		return []modeOA{
			{name + "/gated decision", core.GatedVisibility(d), nil, nonAdmin, asAdmin},
			{name + "/write deployment option", testkit.OpenVisibility, []core.AnnotateOption{core.WithWriteDeployment(d)}, nonAdmin, asAdmin},
		}
	}
	modes := []modeOA{{"no deployment (explicit open decision)", testkit.OpenVisibility, nil, annotatesOA, annotatesOA}}
	modes = append(modes, gated("open", open, annotatesOA, annotatesOA)...)
	modes = append(modes, gated("connector enforced", enforced, adminOnlyOA, annotatesOA)...)
	modes = append(modes, gated("connector disabled", disabled, adminOnlyOA, annotatesOA)...)
	modes = append(modes, gated("connector, visibility config missing", missing, adminOnlyOA, annotatesOA)...)
	modes = append(modes, gated("config error", configErr, adminOnlyOA, configRefusalOA)...)
	modes = append(modes,
		modeOA{"open gated decision, disabled option", core.GatedVisibility(open), []core.AnnotateOption{core.WithWriteDeployment(disabled)}, adminOnlyOA, annotatesOA},
		modeOA{"disabled gated decision, open option", core.GatedVisibility(disabled), []core.AnnotateOption{core.WithWriteDeployment(open)}, adminOnlyOA, annotatesOA},
		modeOA{"zero kind fails closed", core.GatedVisibility(core.Deployment{AdminSecret: enabled}), nil, adminOnlyOA, adminOnlyOA},
	)

	callers := []struct {
		name    string
		decl    core.CallerDeclaration
		value   string
		isAdmin bool
	}{
		{"nothing declared", core.CallerDeclaration{}, "", false},
		{"declared bot poster", core.DeclareCaller(testkit.ContractPosterID), testkit.ContractPosterID, false},
		{"wrong admin secret", core.DeclareCaller(wrong.Reveal()), wrong.Reveal(), false},
		{"admin", core.DeclareCaller(admin.Reveal()), admin.Reveal(), true},
	}
	entries := []struct {
		name string
		run  func(req core.AnnotateRequest, vis core.Visibility, opts ...core.AnnotateOption) (core.AnnotateResult, error)
	}{
		{"Annotate", func(req core.AnnotateRequest, vis core.Visibility, opts ...core.AnnotateOption) (core.AnnotateResult, error) {
			return core.Annotate(ctx, h.Store, req, vis, opts...)
		}},
		{"AnnotateStateDir", func(req core.AnnotateRequest, vis core.Visibility, opts ...core.AnnotateOption) (core.AnnotateResult, error) {
			return core.AnnotateStateDir(ctx, h.StateDir, req, vis, opts...)
		}},
	}

	seq := 0
	for _, m := range modes {
		for _, c := range callers {
			want := m.nonAdmin
			if c.isAdmin {
				want = m.admin
			}
			for _, e := range entries {
				t.Run(m.name+"/"+c.name+"/"+e.name, func(t *testing.T) {
					seq++
					tag := fmt.Sprintf("admin-only-%d", seq)
					before := countAnnotations2b(t, h.Store.DB())
					res, err := e.run(core.AnnotateRequest{Ref: core.ItemRefByID(target.ID), Tags: []string{tag}, Caller: c.decl}, m.vis, m.opts...)
					after := countAnnotations2b(t, h.Store.DB())
					switch want {
					case annotatesOA:
						if err != nil {
							t.Fatalf("err = %T, want the annotate to proceed", err)
						}
						if res.ItemID != target.ID || len(res.NewTags) != 1 || res.NewTags[0] != tag {
							t.Errorf("result %+v, want item %d with the new tag %q", res, target.ID, tag)
						}
						if after != before+1 {
							t.Errorf("annotations went from %d to %d row(s), want one added", before, after)
						}
						return
					case adminOnlyOA:
						assertOperatorRefusalOA(t, err, c.value, admin, wrong)
					case configRefusalOA:
						var refusal *core.AccessRefusalError
						if !errors.As(err, &refusal) || refusal.Kind != core.AccessRefusalConfig {
							t.Fatalf("err = %T, want the caller gate's config refusal (kind %q)", err, core.AccessRefusalConfig)
						}
						if errors.Is(err, core.ErrAdminCallerRequired) {
							t.Error("admin's config refusal reads as the admin-only refusal")
						}
						testkit.AssertNoSecrets(t, "config refusal", []byte(err.Error()), admin, wrong)
					}
					if res.ItemID != 0 || len(res.NewTags) != 0 {
						t.Errorf("a refused annotate returned %+v", res)
					}
					if after != before {
						t.Errorf("a refused annotate wrote annotations: %d -> %d", before, after)
					}
				})
			}
		}
	}
}
