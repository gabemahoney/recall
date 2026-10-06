package core_test

// Scope: the install-time connector-deployment classification
// (installvisibility.go; SR-16.1). One table runs every state-directory
// state of the install fixture (testkit.SeedInstallStateDir) through
// ClassifyInstallStateDir and pins its verdict: no instance in
// connectors.yaml and the latch unset is not a connector deployment (a
// missing state directory or database, and a database whose schema
// predates the latch, read as latch unset); an instance, enabled or
// not, or the latch set is a connector deployment; an invalid
// connectors.yaml, instance data with no connectors.yaml, or a database
// that cannot be read cannot be established. After every row the state
// directory is unchanged (testkit.SnapshotInstallStateDir: content
// hashes and inodes, the database's -wal and -shm companions aside), so
// no database appears where none was and an existing one, pre-latch
// included, stays byte-identical. A second table pins which verdicts
// install treats as a connector deployment.
//
// Not here: the resolver the classification maps (deployment_test.go),
// the read-only latch read (internal/store), and the install helper that
// acts on the verdict (cmd/recall/installvisibility_test.go).

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

func TestClassifyInstallStateDir_Table(t *testing.T) {
	cases := []struct {
		name  string
		seeds []testkit.InstallStateDirSeed
		want  core.InstallDeploymentVerdict
	}{
		{"no state directory", []testkit.InstallStateDirSeed{testkit.InstallSeedAbsent}, core.InstallNotConnectorDeployment},
		{"empty state directory, no database", []testkit.InstallStateDirSeed{testkit.InstallSeedEmpty}, core.InstallNotConnectorDeployment},
		{"connectors.yaml with no instance, no database", []testkit.InstallStateDirSeed{testkit.InstallSeedConnectorsNoInstance}, core.InstallNotConnectorDeployment},
		{"latest database, latch unset", []testkit.InstallStateDirSeed{testkit.InstallSeedDatabaseLatchUnset}, core.InstallNotConnectorDeployment},
		{"pre-latch database reads as latch unset", []testkit.InstallStateDirSeed{testkit.InstallSeedDatabasePreLatch}, core.InstallNotConnectorDeployment},
		{"237ea59 database reads as latch unset", []testkit.InstallStateDirSeed{testkit.InstallSeedDatabase237ea59}, core.InstallNotConnectorDeployment},
		{"operator-edited visibility.yaml, no instance", []testkit.InstallStateDirSeed{testkit.InstallSeedVisibilityEdited}, core.InstallNotConnectorDeployment},
		{"connectors.yaml with an instance, no database", []testkit.InstallStateDirSeed{testkit.InstallSeedConnectorsInstance}, core.InstallConnectorDeployment},
		{"connectors.yaml with a disabled instance", []testkit.InstallStateDirSeed{testkit.InstallSeedConnectorsDisabledInstance}, core.InstallConnectorDeployment},
		{"an instance over a pre-latch database", []testkit.InstallStateDirSeed{
			testkit.InstallSeedConnectorsInstance, testkit.InstallSeedDatabasePreLatch}, core.InstallConnectorDeployment},
		{"latch set, connectors.yaml gone", []testkit.InstallStateDirSeed{testkit.InstallSeedDatabaseLatchSet}, core.InstallConnectorDeployment},
		{"latch set, connectors.yaml with no instance", []testkit.InstallStateDirSeed{
			testkit.InstallSeedDatabaseLatchSet, testkit.InstallSeedConnectorsNoInstance}, core.InstallConnectorDeployment},
		{"invalid connectors.yaml", []testkit.InstallStateDirSeed{testkit.InstallSeedConnectorsInvalid}, core.InstallCannotEstablish},
		{"instance data with no connectors.yaml", []testkit.InstallStateDirSeed{testkit.InstallSeedInstanceDataNoConnectors}, core.InstallCannotEstablish},
		{"corrupt database", []testkit.InstallStateDirSeed{testkit.InstallSeedDatabaseCorrupt}, core.InstallCannotEstablish},
		{"unreadable database", []testkit.InstallStateDirSeed{testkit.InstallSeedDatabaseUnreadable}, core.InstallCannotEstablish},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := filepath.Join(t.TempDir(), "state")
			testkit.SeedInstallStateDir(t, dir, tc.seeds...)
			before := testkit.SnapshotInstallStateDir(t, dir)

			if got := core.ClassifyInstallStateDir(context.Background(), dir); got != tc.want {
				t.Errorf("ClassifyInstallStateDir(%v) = %q, want %q", tc.seeds, got, tc.want)
			}
			if diffs := before.Diff(testkit.SnapshotInstallStateDir(t, dir)); len(diffs) > 0 {
				t.Errorf("classification changed the state directory:\n  %s", strings.Join(diffs, "\n  "))
			}
		})
	}
}

func TestInstallDeploymentVerdict_TreatAsConnectorDeployment(t *testing.T) {
	cases := []struct {
		verdict core.InstallDeploymentVerdict
		want    bool
	}{
		{core.InstallNotConnectorDeployment, false},
		{core.InstallConnectorDeployment, true},
		{core.InstallCannotEstablish, true},
		{"", true},
		{"some_future_verdict", true},
	}
	for _, tc := range cases {
		if got := tc.verdict.TreatAsConnectorDeployment(); got != tc.want {
			t.Errorf("InstallDeploymentVerdict(%q).TreatAsConnectorDeployment() = %t, want %t", tc.verdict, got, tc.want)
		}
	}
}
