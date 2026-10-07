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
//
// Not here: resolving a deployment from a state directory and loading
// its secret (deployment_test.go), and the CLI's gate over the `ingest`
// subtree (cmd/recall/ingest_admin_gate_test.go,
// cmd/recall/admingate_test.go).

import (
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
// with no rendering holding declared or any test secret.
func assertOperatorRefusalOA(t *testing.T, err error, declared string, secrets ...testkit.TestSecret) {
	t.Helper()
	if err == nil {
		t.Fatalf("AuthorizeOperator = nil, want %q", core.RefusalAdminCallerRequired)
	}
	var refusal *core.OperatorRefusalError
	if !errors.As(err, &refusal) {
		t.Fatalf("AuthorizeOperator = %T, want *core.OperatorRefusalError", err)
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
