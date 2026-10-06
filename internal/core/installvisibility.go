package core

// Install-time connector-deployment classification (SR-16.1).
//
// `make install` writes an empty visibility.yaml only into a state
// directory that is not a connector deployment: no instance in
// connectors.yaml and the enforcement latch unset. The decision is
// ResolveDeploymentStateDirReadOnly's, mapped onto three verdicts; there
// is no second combination of the inputs and no second latch read. Like
// that resolver it writes nothing: no database is created, opened for
// writing or migrated, and nothing is written into the state directory
// (a missing database, or one whose schema predates the latch, reads as
// latch unset). SQLite's -wal and -shm companions of an existing
// database are the one exception the read-only open already documents
// (internal/store/readonly.go).

import "context"

// InstallDeploymentVerdict is what install may assume about a state
// directory before it writes the empty visibility.yaml.
type InstallDeploymentVerdict string

// Install verdicts.
const (
	// InstallNotConnectorDeployment: no connector instance configured
	// and the latch unset (DeploymentOpen). The only verdict under which
	// install writes the empty file.
	InstallNotConnectorDeployment InstallDeploymentVerdict = "not_connector_deployment"

	// InstallConnectorDeployment: an instance is configured, enabled or
	// not, or the latch is set (DeploymentConnector).
	InstallConnectorDeployment InstallDeploymentVerdict = "connector_deployment"

	// InstallCannotEstablish: the state could not be established: a
	// recall config file is invalid, connectors.yaml is missing while
	// the database holds instance data (DeploymentConfigError), or the
	// database could not be read (unreadable, locked or corrupt).
	// Install treats it as a connector deployment.
	InstallCannotEstablish InstallDeploymentVerdict = "cannot_establish"
)

// TreatAsConnectorDeployment reports whether install must treat the
// state directory as a connector deployment: every verdict but
// InstallNotConnectorDeployment, so an unknown verdict never writes.
func (v InstallDeploymentVerdict) TreatAsConnectorDeployment() bool {
	return v != InstallNotConnectorDeployment
}

// ClassifyInstallStateDir classifies stateDir for install, read-only,
// through ResolveDeploymentStateDirReadOnly: DeploymentOpen is not a
// connector deployment, DeploymentConnector is one, and
// DeploymentConfigError or a resolution error (the database could not be
// probed or its latch read) cannot be established. stateDir is used as
// given and need not exist; a missing directory reads as not a connector
// deployment.
func ClassifyInstallStateDir(ctx context.Context, stateDir string) InstallDeploymentVerdict {
	d, err := ResolveDeploymentStateDirReadOnly(ctx, stateDir)
	if err != nil {
		return InstallCannotEstablish
	}
	switch d.Kind {
	case DeploymentOpen:
		return InstallNotConnectorDeployment
	case DeploymentConnector:
		return InstallConnectorDeployment
	default:
		return InstallCannotEstablish
	}
}
