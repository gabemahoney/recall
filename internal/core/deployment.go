package core

// The deployment resolver (SR-13, SR-3.4, SR-3.2).
//
// One evaluation decides what a state directory is: open, a connector
// deployment (enforced or disabled), or under a config error (the mode
// is then undetermined). `recall serve` evaluates once, at start
// (LoadDeploymentConfig, then ResolveDeployment over its store handle),
// and keeps the result for its lifetime: nothing re-reads the config
// files afterwards. One-shot CLI commands evaluate on every invocation
// (ResolveDeploymentStateDir, or ResolveDeploymentStateDirReadOnly where
// nothing may be written). All three resolvers go through
// LoadDeploymentConfig and resolvedDeployment, so they always agree.
// They combine four inputs:
//
//   - connectors.yaml, loaded and validated (config.ReadConnectorsConfig);
//   - the instance-data set its name-permanence check takes, probed
//     read-only (store.InstanceDataNames);
//   - visibility.yaml, loaded and validated (config.ReadVisibilityConfig),
//     and the cross-file rule between the two files
//     (config.CheckConfigPair);
//   - the enforcement latch (store, migration 009).
//
// # Outcomes
//
//   - Open: no instance configured and the latch unset. Nothing beyond
//     today's behaviour happens: no output and no write (SR-17). An
//     absent visibility.yaml is no condition, and enforce: false
//     changes nothing.
//   - Connector deployment: an instance is configured (enabled or not)
//     or the latch is set. A valid file declaring an instance sets the
//     latch durably, so removing the file later never yields open. Its
//     mode is disabled when a valid visibility.yaml says enforce: false
//     and enforced otherwise (SR-13.1). With visibility.yaml absent it
//     carries the "visibility config missing" condition
//     (VisibilityConfigMissing): non-admin reads are refused (SR-3.4).
//   - Config error: connectors.yaml or visibility.yaml is invalid, the
//     pair breaks the cross-file rule, or connectors.yaml is missing
//     while the database holds instance data. Exactly one of ConfigError,
//     VisibilityConfigError and ConfigPairError says which. The latch is
//     not touched, and the outcome is never treated as open or
//     disabled.
//
// visibility.yaml never sets or affects the latch, and no environment
// variable is read.
//
// # Extension
//
// Later work adds inputs as fields of DeploymentConfig and Deployment
// and outcomes as DeploymentKind values, so the callers here keep their
// shape. The admin secret is the one input the resolvers do not read: it
// comes from the secrets file, which only that file's readers load
// (LoadAdminSecret).

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/store"
)

// DeploymentKind is the resolver's outcome.
type DeploymentKind string

// Deployment outcomes.
const (
	// DeploymentOpen: no connector instance configured and the latch
	// unset (SR-13.1 open mode).
	DeploymentOpen DeploymentKind = "open"

	// DeploymentConnector: a connector deployment. An instance is
	// configured, enabled or not, or the latch is set.
	DeploymentConnector DeploymentKind = "connector"

	// DeploymentConfigError: a recall config file is invalid, the
	// connectors.yaml and visibility.yaml pair breaks the cross-file
	// rule, or connectors.yaml is missing while the database holds
	// instance data (SR-3.4). The mode is undetermined.
	DeploymentConfigError DeploymentKind = "config_error"
)

// DeploymentConfig is the set of recall config files the deployment
// depends on, loaded and validated.
type DeploymentConfig struct {
	// Connectors is the loaded connectors.yaml, every default filled
	// in. An absent file (with no instance data) is valid: Present
	// false, no instances.
	Connectors config.ConnectorsConfig

	// Visibility is the loaded visibility.yaml, every default filled
	// in: the effective enforce, grants, denies, human_callers and
	// membership_max_age. An absent file is valid here (Present false);
	// in a connector deployment its absence is the "visibility config
	// missing" condition (Deployment.VisibilityConfigMissing).
	Visibility config.VisibilityConfig
}

// EnforcementLatch is the enforcement latch's state (SR-13.2).
type EnforcementLatch struct {
	// Set reports whether the latch is set.
	Set bool

	// SetAt is when the latch was first set, UTC, to the second. Zero
	// when Set is false.
	SetAt time.Time
}

// Deployment is a resolved deployment state.
type Deployment struct {
	// Kind is the outcome.
	Kind DeploymentKind

	// Config is the loaded configuration. Zero under
	// DeploymentConfigError.
	Config DeploymentConfig

	// ConfigError is the connectors.yaml problem under
	// DeploymentConfigError, when that file is the problem; nil
	// otherwise. Under DeploymentConfigError exactly one of ConfigError,
	// VisibilityConfigError and ConfigPairError is set.
	ConfigError *config.ConnectorsConfigError

	// VisibilityConfigError is the visibility.yaml problem under
	// DeploymentConfigError, when that file is the problem; nil
	// otherwise. It is reported only when connectors.yaml is valid.
	VisibilityConfigError *config.VisibilityConfigError

	// ConfigPairError is the cross-file rule's problem under
	// DeploymentConfigError, when each file is valid on its own but the
	// pair is not; nil otherwise.
	ConfigPairError *config.ConfigPairError

	// VisibilityConfigMissing is the "visibility config missing"
	// condition (SR-3.4): a connector deployment whose visibility.yaml
	// is absent. Step 3 of the caller gate refuses every non-admin read
	// on it, and status reports it. Only the resolvers set it, and only
	// with Kind DeploymentConnector.
	VisibilityConfigMissing bool

	// Latch is the enforcement latch after resolution. Under
	// DeploymentConfigError it is not read and stays zero.
	Latch EnforcementLatch

	// AdminSecret is the classified admin secret (SR-15.1, SR-11.2).
	// The resolvers never set it: a binding that reads the secrets file
	// calls LoadAdminSecret, which loads it in a connector deployment or
	// under a config error (readsSecretsFile). Everywhere else it is the
	// zero value: absent, admin disabled. Its value never renders
	// (config.Secret), and core's caller gate is the one reader of the
	// value.
	AdminSecret config.AdminSecret

	// Clock is the clock the caller gate measures membership freshness
	// on (membership_max_age, SR-12.3) when it builds an accepted
	// caller's visible set, and the clock status measures a conversation
	// row's lag and snapshot age on (SR-14.2). Nil is WallClock; the
	// resolvers never set it, and tests inject one.
	Clock Clock
}

// now is the gate's current time on d's clock.
func (d Deployment) now() time.Time {
	if d.Clock != nil {
		return d.Clock.Now()
	}
	return WallClock{}.Now()
}

// IsConnectorDeployment reports whether d is a connector deployment,
// enforced or disabled (SR-13.1).
func (d Deployment) IsConnectorDeployment() bool { return d.Kind == DeploymentConnector }

// EnforcementDisabled reports whether d is a connector deployment in
// disabled mode: a valid, present visibility.yaml says enforce: false
// (SR-13.1). Everyone then sees everything, and only the config-error
// step of the caller gate applies. A deployment with no visibility.yaml
// loaded (Present false) is never disabled.
func (d Deployment) EnforcementDisabled() bool {
	v := d.Config.Visibility
	return d.Kind == DeploymentConnector && v.Present && !v.Enforce
}

// configProblem is the config problem under DeploymentConfigError,
// whichever file or pair it is in, or nil when there is none.
func (d Deployment) configProblem() error {
	if d.Kind != DeploymentConfigError {
		return nil
	}
	switch {
	case d.ConfigError != nil:
		return d.ConfigError
	case d.VisibilityConfigError != nil:
		return d.VisibilityConfigError
	case d.ConfigPairError != nil:
		return d.ConfigPairError
	}
	return nil
}

// readsSecretsFile reports whether d is a state in which the secrets
// file is read and its admin-secret state reported: a connector
// deployment or a config error (SR-15.1 excludes open mode only; the
// SR-14.2 status block covers the invalid-config states). It names the
// two kinds rather than excluding open, so an unresolved (zero) Kind
// never reads the file. LoadAdminSecret and StatusAdminSecret share it,
// so the file is read exactly where its state is reported.
func (d Deployment) readsSecretsFile() bool {
	return d.Kind == DeploymentConnector || d.Kind == DeploymentConfigError
}

// LoadAdminSecret returns d with its admin secret loaded from the
// secrets file (config.LoadAdminSecret, checked against stateDir) when d
// is a connector deployment or a config error, and d unchanged
// otherwise: in open mode nothing touches the file (SR-15.1, SR-17).
//
// Only the secrets file's readers call it: `recall serve` once at start
// (always a connector or open deployment: serve refuses to start under
// a config error), and the CLI commands that resolve a caller (query,
// annotate, status, poster conversations, conversation members, the
// Topic commands under `recall topic`, and every command behind the
// admin gate, admingate.go) on every invocation. The Topic commands load
// it after ResolveTopicDeploymentStateDir and before classifying the
// caller, write no disabled-mode warning, and, as every reader, read
// nothing in open mode. The binding writes AdminSecret.Message, when
// non-empty, to its stderr; a rejected or insecure secret leaves admin
// disabled and is never an error.
func (d Deployment) LoadAdminSecret(stateDir string) Deployment {
	if !d.readsSecretsFile() {
		return d
	}
	d.AdminSecret = config.LoadAdminSecret(config.SecretsLoadOptions{StateDir: stateDir})
	return d
}

// StatusAdminSecret is the admin-secret state as status reports it in a
// connector deployment or under a config error, and nil otherwise, so
// open-mode status is unchanged (SR-14.1). It carries the state only,
// never the value or a message.
func (d Deployment) StatusAdminSecret() *availability.AdminSecretStatus {
	if !d.readsSecretsFile() {
		return nil
	}
	return &availability.AdminSecretStatus{State: statusAdminSecretState(d.AdminSecret.State())}
}

// statusAdminSecretState maps a config.AdminSecretState onto its wire
// value. An unknown state reads as absent: admin is disabled in it.
func statusAdminSecretState(s config.AdminSecretState) availability.AdminSecretState {
	switch s {
	case config.AdminSecretRejected:
		return availability.AdminSecretRejected
	case config.AdminSecretInsecure:
		return availability.AdminSecretInsecure
	case config.AdminSecretPresent:
		return availability.AdminSecretPresent
	default:
		return availability.AdminSecretAbsent
	}
}

// Mode is the mode status reports: availability.ModeEnforced or
// availability.ModeDisabled in a connector deployment,
// availability.ModeUndetermined under a config error, and "" (omitted)
// in open mode.
func (d Deployment) Mode() availability.DeploymentMode {
	switch d.Kind {
	case DeploymentConnector:
		if d.EnforcementDisabled() {
			return availability.ModeDisabled
		}
		return availability.ModeEnforced
	case DeploymentConfigError:
		return availability.ModeUndetermined
	default:
		return ""
	}
}

// StatusConfigProblem is the config problem as status reports it, or
// nil when there is none. It names the file (for the cross-file rule,
// both files), the problem kind and where, never a value from a file.
//
// In a connector deployment without visibility.yaml it is the
// "visibility config missing" condition (SR-3.4, SR-14.2): the mode
// stays enforced, and the problem names the missing file, with code
// availability.ConfigProblemVisibilityConfigMissing and the step-3
// refusal text as its message.
func (d Deployment) StatusConfigProblem() *availability.ConfigProblem {
	if d.Kind == DeploymentConnector && d.VisibilityConfigMissing {
		return &availability.ConfigProblem{
			File:    d.Config.Visibility.File,
			Problem: availability.ConfigProblemVisibilityConfigMissing,
			Message: RefusalVisibilityConfigMissing,
		}
	}
	if d.Kind != DeploymentConfigError {
		return nil
	}
	switch {
	case d.ConfigError != nil:
		e := d.ConfigError
		return &availability.ConfigProblem{
			File:     e.Path,
			Problem:  e.Problem.Code(),
			Key:      e.Key,
			Line:     e.Line,
			Instance: e.Instance,
			Message:  config.FormatConnectorsConfigError(e),
		}
	case d.VisibilityConfigError != nil:
		e := d.VisibilityConfigError
		return &availability.ConfigProblem{
			File:    e.Path,
			Problem: e.Problem.Code(),
			Key:     e.Key,
			Line:    e.Line,
			Message: config.FormatVisibilityConfigError(e),
		}
	case d.ConfigPairError != nil:
		e := d.ConfigPairError
		return &availability.ConfigProblem{
			File:     e.ConnectorsPath,
			Problem:  config.ConfigPairProblemCode,
			Key:      config.ConfigPairConnectorsKey,
			Line:     e.ConnectorsLine,
			PairFile: e.VisibilityPath,
			PairKey:  config.ConfigPairVisibilityKey,
			PairLine: e.VisibilityLine,
			Message:  config.FormatConfigPairError(e),
		}
	}
	return nil
}

// StatusModeWarnings are the mode's warnings as status reports them
// (SR-13.1, SR-14.2): the disabled-mode warning in disabled mode, and
// none otherwise, so open and enforced status are unchanged.
func (d Deployment) StatusModeWarnings() []string {
	if d.EnforcementDisabled() {
		return []string{DisabledModeWarning}
	}
	return nil
}

// DisabledModeWarning is the fixed disabled-mode warning (SR-13.1, PRD
// Q8): written to stderr at every serve start and on every CLI read in
// disabled mode, and reported by status. It names no value from any
// file.
const DisabledModeWarning = "visibility enforcement is disabled (enforce: false in visibility.yaml): every caller sees everything"

// LoadDeploymentConfig loads and validates the recall config files of
// stateDir that the deployment depends on: connectors.yaml, with its
// name-permanence check against the instance-data set probed read-only,
// then visibility.yaml, then the cross-file rule between the two. It
// writes nothing: no database is created, opened for writing or
// migrated, so serve can refuse an invalid config before anything is
// written (SR-3.4). It is the one place the files are read for a
// deployment: serve calls it once, at start, and every CLI resolver on
// every invocation.
//
// A config problem is returned as a *config.ConnectorsConfigError, a
// *config.VisibilityConfigError or a *config.ConfigPairError, the first
// that applies in that order. Any other error
// is a failure to probe the database.
func LoadDeploymentConfig(ctx context.Context, stateDir string) (DeploymentConfig, error) {
	// Parse first: a file that does not parse is a problem whatever the
	// database holds, and needs no probe.
	cfg, err := config.ReadConnectorsConfig(stateDir)
	if err != nil {
		return DeploymentConfig{}, err
	}
	instanceData, err := store.InstanceDataNames(ctx, stateDir)
	if err != nil {
		return DeploymentConfig{}, fmt.Errorf("core.LoadDeploymentConfig: %w", err)
	}
	if err := config.CheckConnectorNamePermanence(cfg, instanceData); err != nil {
		return DeploymentConfig{}, err
	}
	vis, err := config.ReadVisibilityConfig(stateDir)
	if err != nil {
		return DeploymentConfig{}, err
	}
	if err := config.CheckConfigPair(cfg, vis); err != nil {
		return DeploymentConfig{}, err
	}
	return DeploymentConfig{Connectors: cfg, Visibility: vis}, nil
}

// configErrorDeployment returns the DeploymentConfigError deployment
// for a config problem from LoadDeploymentConfig, and false for any
// other error. The state-directory resolvers share it, so each carries
// the problem in the same field.
func configErrorDeployment(err error) (Deployment, bool) {
	var (
		cerr *config.ConnectorsConfigError
		verr *config.VisibilityConfigError
		perr *config.ConfigPairError
	)
	switch {
	case errors.As(err, &cerr):
		return Deployment{Kind: DeploymentConfigError, ConfigError: cerr}, true
	case errors.As(err, &verr):
		return Deployment{Kind: DeploymentConfigError, VisibilityConfigError: verr}, true
	case errors.As(err, &perr):
		return Deployment{Kind: DeploymentConfigError, ConfigPairError: perr}, true
	}
	return Deployment{}, false
}

// ResolveDeployment is the store-handle form, for `recall serve`: it
// resolves once, at start, from cfg, which the caller loaded with
// LoadDeploymentConfig before opening the store. When cfg declares an
// instance (enabled or not), the latch is set durably first. The result
// is DeploymentConnector or DeploymentOpen; a config error never reaches
// this form, because serve refuses to start on one.
func ResolveDeployment(ctx context.Context, s *store.Store, cfg DeploymentConfig) (Deployment, error) {
	var (
		latch store.EnforcementLatch
		err   error
	)
	if cfg.Connectors.Configured() {
		latch, err = s.SetEnforcementLatch(ctx)
	} else {
		latch, err = s.EnforcementLatch(ctx)
	}
	if err != nil {
		return Deployment{}, fmt.Errorf("core.ResolveDeployment: %w", err)
	}
	return resolvedDeployment(cfg, latch), nil
}

// ResolveDeploymentStateDir is the state-directory form, for one-shot
// CLI commands, which resolve on every invocation (SR-3.2).
//
//   - Under a config problem it returns DeploymentConfigError with the
//     problem and a nil error, touching neither the database nor the
//     latch.
//   - It reads the latch read-only first (no migration, nothing
//     created), so open mode writes nothing beyond today's.
//   - When the file declares an instance and that read shows the latch
//     unset, it opens the store (creating and migrating it like any
//     command that opens it) and sets the latch. A latch already set
//     needs no read-write open, so the common connector-deployment
//     invocation takes no write lock and cannot wait on serve's.
//
// A non-nil error is a failure to probe or open the database; callers
// fail closed on it.
func ResolveDeploymentStateDir(ctx context.Context, stateDir string) (Deployment, error) {
	cfg, err := LoadDeploymentConfig(ctx, stateDir)
	if err != nil {
		if d, ok := configErrorDeployment(err); ok {
			return d, nil
		}
		return Deployment{}, err
	}
	latch, err := store.ReadEnforcementLatch(ctx, stateDir)
	if err != nil {
		return Deployment{}, fmt.Errorf("core.ResolveDeploymentStateDir: %w", err)
	}
	if cfg.Connectors.Configured() && !latch.Set {
		s, err := store.Open(stateDir)
		if err != nil {
			return Deployment{}, fmt.Errorf("core.ResolveDeploymentStateDir: %w", err)
		}
		defer func() { _ = s.Close() }()
		return ResolveDeployment(ctx, s, cfg)
	}
	return resolvedDeployment(cfg, latch), nil
}

// EnforcementLatchStateDir reads the enforcement latch of the database
// in stateDir read-only: no migration runs and nothing is created. A
// missing database, or one that predates the latch, reads as unset. It
// is the seam for callers outside core that may not import the store.
func EnforcementLatchStateDir(ctx context.Context, stateDir string) (EnforcementLatch, error) {
	latch, err := store.ReadEnforcementLatch(ctx, stateDir)
	if err != nil {
		return EnforcementLatch{}, err
	}
	return EnforcementLatch(latch), nil
}

// resolvedDeployment combines a valid configuration and the latch. A
// multi-poster source (a configured instance, enabled or not, or the
// latch) makes a connector deployment. visibility.yaml decides only
// what a connector deployment's mode and conditions are, never whether
// it is one.
func resolvedDeployment(cfg DeploymentConfig, latch store.EnforcementLatch) Deployment {
	d := Deployment{Kind: DeploymentOpen, Config: cfg, Latch: EnforcementLatch(latch)}
	if cfg.Connectors.Configured() || latch.Set {
		d.Kind = DeploymentConnector
		d.VisibilityConfigMissing = !cfg.Visibility.Present
	}
	return d
}
