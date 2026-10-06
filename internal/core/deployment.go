package core

// The deployment resolver (SR-13, SR-3.4, SR-3.2).
//
// One resolver decides what a state directory is: open, a connector
// deployment, or under a config error (the mode is then undetermined).
// `recall serve` resolves once, at start (ResolveDeployment, over its
// store handle); one-shot CLI commands resolve on every invocation
// (ResolveDeploymentStateDir). Both combine the same three inputs:
//
//   - connectors.yaml, loaded and validated (config.LoadConnectorsConfig);
//   - the instance-data set its name-permanence check takes, probed
//     read-only (store.InstanceDataNames);
//   - the enforcement latch (store, migration 009).
//
// # Outcomes
//
//   - Open: no instance configured and the latch unset. Nothing beyond
//     today's behaviour happens: no output and no write (SR-17).
//   - Connector deployment: an instance is configured (enabled or not)
//     or the latch is set. A valid file declaring an instance sets the
//     latch durably, so removing the file later never yields open.
//   - Config error: connectors.yaml is invalid, or missing while the
//     database holds instance data. The latch is not touched, and the
//     outcome is never treated as open.
//
// The legacy Slack tail never counts, and no environment variable (the
// Slack credentials included) is read.
//
// # Extension
//
// Later work adds inputs (visibility.yaml) as fields of
// DeploymentConfig and Deployment and outcomes as DeploymentKind values,
// so the callers here keep their shape. The admin secret is the one
// input the resolvers do not read: it comes from the secrets file, which
// only that file's readers load (LoadAdminSecret).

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

	// DeploymentConfigError: a recall config file is invalid, or
	// connectors.yaml is missing while the database holds instance data
	// (SR-3.4). The mode is undetermined.
	DeploymentConfigError DeploymentKind = "config_error"
)

// DeploymentConfig is the set of recall config files the deployment
// depends on, loaded and validated.
type DeploymentConfig struct {
	// Connectors is the loaded connectors.yaml, every default filled
	// in. An absent file (with no instance data) is valid: Present
	// false, no instances.
	Connectors config.ConnectorsConfig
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

	// ConfigError is the config problem under DeploymentConfigError;
	// nil otherwise.
	ConfigError *config.ConnectorsConfigError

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
}

// IsConnectorDeployment reports whether d is a connector deployment.
func (d Deployment) IsConnectorDeployment() bool { return d.Kind == DeploymentConnector }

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
// annotate, status) on every invocation. The binding writes
// AdminSecret.Message, when non-empty, to its stderr; a rejected or
// insecure secret leaves admin disabled and is never an error.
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

// Mode is the mode status reports: availability.ModeEnforced in a
// connector deployment, availability.ModeUndetermined under a config
// error, and "" (omitted) in open mode.
func (d Deployment) Mode() availability.DeploymentMode {
	switch d.Kind {
	case DeploymentConnector:
		return availability.ModeEnforced
	case DeploymentConfigError:
		return availability.ModeUndetermined
	default:
		return ""
	}
}

// StatusConfigProblem is the config problem as status reports it, or
// nil when there is none. It names the file, the problem kind and
// where, never a value from the file.
func (d Deployment) StatusConfigProblem() *availability.ConfigProblem {
	e := d.ConfigError
	if d.Kind != DeploymentConfigError || e == nil {
		return nil
	}
	return &availability.ConfigProblem{
		File:     e.Path,
		Problem:  e.Problem.Code(),
		Key:      e.Key,
		Line:     e.Line,
		Instance: e.Instance,
		Message:  config.FormatConnectorsConfigError(e),
	}
}

// LoadDeploymentConfig loads and validates the recall config files of
// stateDir that the deployment depends on: connectors.yaml, with its
// name-permanence check against the instance-data set probed read-only.
// It writes nothing: no database is created, opened for writing or
// migrated, so serve can refuse an invalid config before anything is
// written (SR-3.4).
//
// A config problem is returned as a *config.ConnectorsConfigError.
// Any other error is a failure to probe the database.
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
	return DeploymentConfig{Connectors: cfg}, nil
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
		var cerr *config.ConnectorsConfigError
		if errors.As(err, &cerr) {
			return Deployment{Kind: DeploymentConfigError, ConfigError: cerr}, nil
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

// resolvedDeployment combines a valid configuration and the latch.
func resolvedDeployment(cfg DeploymentConfig, latch store.EnforcementLatch) Deployment {
	kind := DeploymentOpen
	if cfg.Connectors.Configured() || latch.Set {
		kind = DeploymentConnector
	}
	return Deployment{Kind: kind, Config: cfg, Latch: EnforcementLatch(latch)}
}
