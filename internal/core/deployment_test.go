package core_test

// Scope: the deployment resolver (deployment.go; SR-13, SR-3.4, SR-3.2).
// One mode table runs every state-directory input through both forms of
// the resolver: ResolveDeploymentStateDir (one-shot CLI commands) and
// LoadDeploymentConfig + ResolveDeployment (serve at start). Each row
// pins the outcome (open, connector deployment or config error), the
// mode status reports for it, and the enforcement latch's state after
// resolution: set only from a valid file declaring an instance, never
// by an invalid file, never cleared and never re-stamped. Open-mode CLI
// resolution creates no database, a declared instance over a missing
// or pre-latch database creates or migrates it and sets the latch, CLI
// resolution of an already-latched connector deployment does not wait
// on another connection's write lock, and a database the resolver
// cannot probe fails closed.
//
// One table pins which deployments read the secrets file
// (LoadAdminSecret) and report its state (StatusAdminSecret): a
// connector deployment and a config error do; open mode and an
// unresolved (zero) Kind read nothing and report nothing, even with a
// valid file in place.
//
// Not here: the access gate a resolved deployment drives (access_test.go),
// the latch's store accessors and migration (internal/store), the
// config problems themselves (internal/config), and the surfaces
// (cmd/recall, test/acceptance).
//
// connectors.yaml states come only from the testkit Connectors*
// builders and testkit.PrepareConnectorInstanceData.

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// jsonlSourcePathD is a test-owned absolute path for a connectors.yaml
// entry. The resolver never reads the source, so it need not exist.
func jsonlSourcePathD(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "source.jsonl")
}

// migratedStateDirD is a fresh state directory holding a migrated,
// empty database, so a latch read there is a real read.
func migratedStateDirD(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("store close: %v", err)
	}
	return dir
}

// preLatchStateDirD is a fresh state directory holding a database whose
// schema predates the latch: migrated, then 009's one table dropped and
// user_version set back to 8. 009 adds only that table, so this is a
// version-8 schema.
func preLatchStateDirD(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = s.Close() }()
	for _, stmt := range []string{`DROP TABLE enforcement_latch`, `PRAGMA user_version = 8`} {
		if _, err := s.DB().ExecContext(context.Background(), stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	return dir
}

// legacyStateDirD is a state directory holding the legacy fixture corpus
// (no connector instance data) and no connectors.yaml.
func legacyStateDirD(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	h := testkit.Load(t, testkit.Options{StateDir: dir})
	if err := h.Close(); err != nil {
		t.Fatalf("close legacy store: %v", err)
	}
	testkit.ConnectorsAbsent().Write(t, dir)
	return dir
}

// setLatchD sets the enforcement latch in dir's database directly, the
// state a process that saw an instance earlier leaves behind.
func setLatchD(t *testing.T, dir string) {
	t.Helper()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = s.Close() }()
	if _, err := s.SetEnforcementLatch(context.Background()); err != nil {
		t.Fatalf("SetEnforcementLatch: %v", err)
	}
}

// readLatchD reads dir's latch read-only.
func readLatchD(t *testing.T, dir string) core.EnforcementLatch {
	t.Helper()
	latch, err := core.EnforcementLatchStateDir(context.Background(), dir)
	if err != nil {
		t.Fatalf("EnforcementLatchStateDir: %v", err)
	}
	return latch
}

// dbExistsD reports whether dir has a database file.
func dbExistsD(t *testing.T, dir string) bool {
	t.Helper()
	_, err := os.Stat(config.DBPath(dir))
	if errors.Is(err, fs.ErrNotExist) {
		return false
	}
	if err != nil {
		t.Fatalf("stat database: %v", err)
	}
	return true
}

// resolveServeD resolves dir the way serve does at start: load and
// validate before opening the store, then resolve over the handle. A
// config problem is returned as LoadDeploymentConfig's error, folded
// into a DeploymentConfigError value so both forms compare alike.
func resolveServeD(t *testing.T, dir string) core.Deployment {
	t.Helper()
	ctx := context.Background()
	cfg, err := core.LoadDeploymentConfig(ctx, dir)
	if err != nil {
		var cerr *config.ConnectorsConfigError
		if !errors.As(err, &cerr) {
			t.Fatalf("LoadDeploymentConfig: %v (want nil or a config problem)", err)
		}
		return core.Deployment{Kind: core.DeploymentConfigError, ConfigError: cerr}
	}
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = s.Close() }()
	d, err := core.ResolveDeployment(ctx, s, cfg)
	if err != nil {
		t.Fatalf("ResolveDeployment: %v", err)
	}
	return d
}

// resolveCLID resolves dir the way a one-shot CLI command does.
func resolveCLID(t *testing.T, dir string) core.Deployment {
	t.Helper()
	d, err := core.ResolveDeploymentStateDir(context.Background(), dir)
	if err != nil {
		t.Fatalf("ResolveDeploymentStateDir: %v", err)
	}
	return d
}

// modeCaseD is one row of the mode table.
type modeCaseD struct {
	name string
	// setup returns a prepared state directory.
	setup    func(t *testing.T) string
	wantKind core.DeploymentKind
	// wantProblem is the config problem under DeploymentConfigError.
	wantProblem config.ConnectorsConfigProblem
	// wantLatch is the latch's state after resolution.
	wantLatch bool
	// cliCreatesNoDB: the CLI form must leave the (database-less) state
	// directory without a database.
	cliCreatesNoDB bool
}

// modeCasesD is the mode table: every SR-13 input, plus each
// file-level invalid variant over a database (so the latch is really
// read and must stay unset).
func modeCasesD() []modeCaseD {
	cases := []modeCaseD{
		{
			name:           "no file, no database: open",
			setup:          func(t *testing.T) string { return t.TempDir() },
			wantKind:       core.DeploymentOpen,
			cliCreatesNoDB: true,
		},
		{
			name: "empty file: open",
			setup: func(t *testing.T) string {
				dir := t.TempDir()
				testkit.ConnectorsEmpty().Write(t, dir)
				return dir
			},
			wantKind:       core.DeploymentOpen,
			cliCreatesNoDB: true,
		},
		{
			name: "enabled instance: connector deployment, sets the latch",
			setup: func(t *testing.T) string {
				dir := t.TempDir()
				testkit.ConnectorsSingle(jsonlSourcePathD(t)).Write(t, dir)
				return dir
			},
			wantKind:  core.DeploymentConnector,
			wantLatch: true,
		},
		{
			name: "disabled-only instance: connector deployment, sets the latch",
			setup: func(t *testing.T) string {
				dir := t.TempDir()
				testkit.ConnectorsSingleDisabled(jsonlSourcePathD(t)).Write(t, dir)
				return dir
			},
			wantKind:  core.DeploymentConnector,
			wantLatch: true,
		},
		{
			name: "pre-latch database plus instance: connector deployment, migrates and sets the latch",
			setup: func(t *testing.T) string {
				dir := preLatchStateDirD(t)
				testkit.ConnectorsSingle(jsonlSourcePathD(t)).Write(t, dir)
				return dir
			},
			wantKind:  core.DeploymentConnector,
			wantLatch: true,
		},
		{
			name: "latch only, file removed: connector deployment, never open again",
			setup: func(t *testing.T) string {
				dir := migratedStateDirD(t)
				setLatchD(t, dir)
				return dir
			},
			wantKind:  core.DeploymentConnector,
			wantLatch: true,
		},
		{
			name: "latch plus instance: connector deployment, latch kept",
			setup: func(t *testing.T) string {
				dir := migratedStateDirD(t)
				setLatchD(t, dir)
				testkit.ConnectorsSingle(jsonlSourcePathD(t)).Write(t, dir)
				return dir
			},
			wantKind:  core.DeploymentConnector,
			wantLatch: true,
		},
		{
			name:     "legacy items and no file: open",
			setup:    legacyStateDirD,
			wantKind: core.DeploymentOpen,
		},
		{
			name: "missing file over instance data: config error",
			setup: func(t *testing.T) string {
				return testkit.PrepareConnectorInstanceData(t).StateDir
			},
			wantKind:    core.DeploymentConfigError,
			wantProblem: config.ConnectorsConfigMissingWithInstanceData,
		},
		{
			name: "file omitting an instance with data: config error",
			setup: func(t *testing.T) string {
				state := testkit.PrepareConnectorInstanceData(t)
				testkit.ConnectorsRenamed(state.JSONLPath).Write(t, state.StateDir)
				return state.StateDir
			},
			wantKind:    core.DeploymentConfigError,
			wantProblem: config.ConnectorsConfigInstanceOmitted,
		},
		{
			name: "file listing the instance with data: connector deployment",
			setup: func(t *testing.T) string {
				state := testkit.PrepareConnectorInstanceData(t)
				testkit.ConnectorsSingle(state.JSONLPath).Write(t, state.StateDir)
				return state.StateDir
			},
			wantKind:  core.DeploymentConnector,
			wantLatch: true,
		},
		{
			name: "invalid file over the latch: config error, latch kept",
			setup: func(t *testing.T) string {
				dir := migratedStateDirD(t)
				setLatchD(t, dir)
				testkit.ConnectorsInvalidUnknownKey().Write(t, dir)
				return dir
			},
			wantKind:    core.DeploymentConfigError,
			wantProblem: config.ConnectorsConfigUnknownKey,
			wantLatch:   true,
		},
	}
	for _, f := range testkit.AllConnectorsInvalidFixtures() {
		f := f
		cases = append(cases, modeCaseD{
			name: "invalid file " + f.Name + ": config error, latch unset",
			setup: func(t *testing.T) string {
				dir := migratedStateDirD(t)
				f.Write(t, dir)
				return dir
			},
			wantKind:    core.DeploymentConfigError,
			wantProblem: f.Problem,
		})
	}
	return cases
}

// TestResolveDeployment_ModeTable runs every row through both resolver
// forms and checks the outcome, the reported mode, the config problem
// and the latch after resolution.
func TestResolveDeployment_ModeTable(t *testing.T) {
	forms := []struct {
		name    string
		resolve func(t *testing.T, dir string) core.Deployment
	}{
		{"cli", resolveCLID},
		{"serve", resolveServeD},
	}
	for _, tc := range modeCasesD() {
		tc := tc
		for _, form := range forms {
			form := form
			t.Run(tc.name+"/"+form.name, func(t *testing.T) {
				t.Parallel()
				dir := tc.setup(t)
				before := readLatchD(t, dir)
				hadDB := dbExistsD(t, dir)

				d := form.resolve(t, dir)

				if d.Kind != tc.wantKind {
					t.Fatalf("Kind = %q, want %q (ConfigError %v)", d.Kind, tc.wantKind, d.ConfigError)
				}
				wantMode := map[core.DeploymentKind]availability.DeploymentMode{
					core.DeploymentOpen:        "",
					core.DeploymentConnector:   availability.ModeEnforced,
					core.DeploymentConfigError: availability.ModeUndetermined,
				}[tc.wantKind]
				if got := d.Mode(); got != wantMode {
					t.Errorf("Mode() = %q, want %q", got, wantMode)
				}
				if got := d.IsConnectorDeployment(); got != (tc.wantKind == core.DeploymentConnector) {
					t.Errorf("IsConnectorDeployment() = %v, want %v", got, !got)
				}

				if tc.wantKind == core.DeploymentConfigError {
					if d.ConfigError == nil {
						t.Fatal("ConfigError = nil under DeploymentConfigError")
					}
					if d.ConfigError.Problem != tc.wantProblem {
						t.Errorf("ConfigError.Problem = %v, want %v", d.ConfigError.Problem, tc.wantProblem)
					}
					if want := config.ConnectorsConfigPath(dir); d.ConfigError.Path != want {
						t.Errorf("ConfigError.Path = %q, want %q", d.ConfigError.Path, want)
					}
				} else {
					if d.ConfigError != nil {
						t.Errorf("ConfigError = %v, want nil outside DeploymentConfigError", d.ConfigError)
					}
					if d.Latch.Set != tc.wantLatch {
						t.Errorf("Deployment.Latch.Set = %v, want %v", d.Latch.Set, tc.wantLatch)
					}
				}

				after := readLatchD(t, dir)
				if after.Set != tc.wantLatch {
					t.Errorf("latch after resolution: Set = %v, want %v", after.Set, tc.wantLatch)
				}
				if before.Set && after != before {
					t.Errorf("latch re-stamped or cleared: before %+v, after %+v", before, after)
				}
				if tc.wantLatch && !before.Set && after.SetAt.IsZero() {
					t.Error("latch set with a zero SetAt")
				}
				if form.name == "cli" && tc.cliCreatesNoDB && !hadDB && dbExistsD(t, dir) {
					t.Error("open-mode CLI resolution created a database")
				}
			})
		}
	}
}

// TestResolveDeploymentStateDir_LatchSurvivesFileRemoval walks the
// SR-13.2 sequence one state directory goes through: an instance is
// configured (the latch is set), then connectors.yaml is removed, then
// it comes back empty. Neither later state is ever open again.
func TestResolveDeploymentStateDir_LatchSurvivesFileRemoval(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	testkit.ConnectorsSingle(jsonlSourcePathD(t)).Write(t, dir)
	first := resolveCLID(t, dir)
	if first.Kind != core.DeploymentConnector || !first.Latch.Set {
		t.Fatalf("with an instance: Kind %q, latch %+v; want connector with the latch set", first.Kind, first.Latch)
	}

	for _, f := range []testkit.ConnectorsFixture{testkit.ConnectorsAbsent(), testkit.ConnectorsEmpty()} {
		f.Write(t, dir)
		d := resolveCLID(t, dir)
		if d.Kind != core.DeploymentConnector {
			t.Errorf("after the file becomes %s: Kind = %q, want %q", f.Name, d.Kind, core.DeploymentConnector)
		}
		if d.Latch != first.Latch {
			t.Errorf("after the file becomes %s: latch %+v, want the first-set latch %+v", f.Name, d.Latch, first.Latch)
		}
	}
}

// TestResolveDeploymentStateDir_LatchedTakesNoWriteLock: with an
// instance declared and the latch already set, a one-shot command's
// resolution needs no write, so it returns the connector deployment
// with the first-set latch at once while another connection holds the
// write lock (as a running serve's writer can). A resolution that
// wrote would wait out store.BusyTimeout and fail.
func TestResolveDeploymentStateDir_LatchedTakesNoWriteLock(t *testing.T) {
	t.Parallel()
	dir := migratedStateDirD(t)
	setLatchD(t, dir)
	before := readLatchD(t, dir)
	testkit.ConnectorsSingle(jsonlSourcePathD(t)).Write(t, dir)
	testkit.HoldStoreWriteLock(t, dir)

	d := resolveCLID(t, dir)
	if d.Kind != core.DeploymentConnector {
		t.Fatalf("Kind = %q, want %q", d.Kind, core.DeploymentConnector)
	}
	if !d.Latch.Set || d.Latch != before {
		t.Fatalf("Deployment.Latch = %+v, want the first-set latch %+v", d.Latch, before)
	}
}

// TestResolveDeploymentStateDir_ProbeFailureFailsClosed: a database the
// resolver cannot probe is an error, never an open deployment.
func TestResolveDeploymentStateDir_ProbeFailureFailsClosed(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.WriteFile(config.DBPath(dir), []byte("not a database"), 0o600); err != nil {
		t.Fatalf("write corrupt database: %v", err)
	}

	d, err := core.ResolveDeploymentStateDir(context.Background(), dir)
	if err == nil {
		t.Fatalf("ResolveDeploymentStateDir over an unreadable database = %+v, nil; want an error", d)
	}
	var cerr *config.ConnectorsConfigError
	if errors.As(err, &cerr) {
		t.Fatalf("probe failure reported as a config problem: %v", err)
	}
}

// TestDeployment_LoadAdminSecretReadsOnlyConnectorAndConfigError: with a
// secrets file in place, LoadAdminSecret loads it, and StatusAdminSecret
// reports its state, in a connector deployment and under a config error
// only. In open mode and with a zero Kind the deployment comes back with
// the zero (absent) admin secret, no message and no status block.
func TestDeployment_LoadAdminSecretReadsOnlyConnectorAndConfigError(t *testing.T) {
	files := []struct {
		name    string
		fixture testkit.SecretsFixture
		// state and status are what a reading deployment loads and reports.
		state       config.AdminSecretState
		status      availability.AdminSecretState
		wantMessage bool
	}{
		{"valid", testkit.SecretsFixture{}, config.AdminSecretPresent, availability.AdminSecretPresent, false},
		{"group bits", testkit.SecretsFixture{Variant: testkit.SecretsGroupBits}, config.AdminSecretRejected, availability.AdminSecretRejected, true},
	}
	deployments := []struct {
		kind  core.DeploymentKind
		reads bool
	}{
		{core.DeploymentConnector, true},
		{core.DeploymentConfigError, true},
		{core.DeploymentOpen, false},
		{"", false},
	}
	for _, f := range files {
		t.Run(f.name, func(t *testing.T) {
			w := testkit.WriteSecretsFile(t, f.fixture)
			w.Setenv(t)
			stateDir := t.TempDir()
			for _, dep := range deployments {
				got := core.Deployment{Kind: dep.kind}.LoadAdminSecret(stateDir)
				if got.Kind != dep.kind {
					t.Errorf("kind %q: LoadAdminSecret changed the kind to %q", dep.kind, got.Kind)
				}
				status := got.StatusAdminSecret()
				if !dep.reads {
					if s := got.AdminSecret.State(); s != config.AdminSecretAbsent || got.AdminSecret.Message() != "" || got.AdminSecret.Enabled() {
						t.Errorf("kind %q: read the secrets file: state %v, message %q, enabled %v; want the zero admin secret", dep.kind, s, got.AdminSecret.Message(), got.AdminSecret.Enabled())
					}
					if status != nil {
						t.Errorf("kind %q: StatusAdminSecret = %+v, want nil", dep.kind, *status)
					}
					continue
				}
				if s := got.AdminSecret.State(); s != f.state {
					t.Errorf("kind %q: admin secret state %v, want %v", dep.kind, s, f.state)
				}
				if hasMsg := got.AdminSecret.Message() != ""; hasMsg != f.wantMessage {
					t.Errorf("kind %q: message present = %v, want %v", dep.kind, hasMsg, f.wantMessage)
				}
				if status == nil || status.State != f.status {
					t.Errorf("kind %q: StatusAdminSecret = %+v, want state %q", dep.kind, status, f.status)
				}
			}
		})
	}
}
