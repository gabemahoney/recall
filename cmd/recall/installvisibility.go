package main

// `recall install visibility-config --state-dir <dir>` (SR-16.1): the
// hidden, CLI-only operator helper `make install` runs with the binary
// it just installed, to write the empty visibility.yaml before any
// connector exists.
//
// The hidden `install` group exists so the helper's long name stays out
// of the root command's name padding: cobra pads the root's command list
// to the longest child name, hidden children included, and the pinned
// root usage block (rejection_byte_identity_test.go) must not change.
// The group only prints its help; it carries the same annotations, so
// every rejection under it is handled like the helper's.
//
// # Why a recall command
//
// The decision needs recall's config loaders and the latch schema, which
// a Makefile recipe cannot read, so install hands it to recall. The
// command is a documented CLI-only exception (docs/reference/surfaces.md):
// it is an install step, not an agent capability, so it is hidden from
// `--help` and no MCP tool reaches it.
//
// # Behaviour
//
// The state directory is the global --state-dir, required and taken as
// given: neither RECALL_STATE_DIR nor the default applies, and nothing is
// created while it is resolved. Absent, the helper refuses
// (errInstallVisibilityStateDir); given empty or whitespace-only, it is
// refused before the helper runs, like on every command
// (errStateDirFlagEmpty, statedirflag.go). Then, in order:
//
//   - visibility.yaml present (any file type, a symlink included,
//     whatever its content): nothing is touched; one status line on
//     stdout (installVisibilityKeptFormat).
//   - absent, and the state directory is not a connector deployment
//     (core.ClassifyInstallStateDir, read-only): the state directory is
//     created when missing with recall's usual permissions
//     (config.ResolveStateDir), then the empty file is created with an
//     exclusive create, so a file that appeared meanwhile is never
//     overwritten (it is then reported as kept); one line on stdout
//     naming the path (installVisibilityCreatedFormat).
//   - absent, and a connector deployment or a state that cannot be
//     established: nothing is written; the fixed warning on stderr
//     (installVisibilityNotCreatedFormat). Non-admin reads stay refused
//     with "visibility config missing" until the operator writes the
//     file (SR-3.4).
//
// Each of these exits 0. Only an I/O failure (the file's presence cannot
// be checked, the directory cannot be created, the file cannot be
// created or synced) exits non-zero, with nothing partially written: an
// empty file has no content to be partly written, and a file this
// command created but could not sync is removed.
//
// # What it never does
//
//   - Create, open for writing or migrate the database, on any path,
//     its argument rejections included: the command and its group carry
//     invocationLogExemptAnnotation, so the rejection funnel
//     (recordCLIRejection, main.go), whose write opens the state
//     database, records none of their rejections.
//   - Read the secrets file or the supervisor config.
//   - Accept --principal or --principal-env: it acts for no caller and
//     refuses them with the same fixed cli_validation error as `recall
//     serve` and `recall supervise` (rejectsCallerFlagsAnnotation,
//     principal.go).

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
)

// The hidden group's and the helper's command names.
const (
	installGroupCmdName      = "install"
	installVisibilityCmdName = "visibility-config"
)

// installVisibilityCmdPath is the helper's path below the root, the
// prefix of its error messages.
const installVisibilityCmdPath = installGroupCmdName + " " + installVisibilityCmdName

// The helper's output. Each takes the visibility.yaml path.
const (
	// installVisibilityKeptFormat (stdout): the file was present and
	// nothing was touched.
	installVisibilityKeptFormat = "install: kept the existing %s (never overwritten)"

	// installVisibilityCreatedFormat (stdout): the empty file was
	// written.
	installVisibilityCreatedFormat = "install: created %s (empty: visibility defaults)"

	// installVisibilityNotCreatedFormat (stderr): the fixed warning in a
	// connector deployment, or when install cannot establish that the
	// state directory is not one.
	installVisibilityNotCreatedFormat = "install: warning: %s not created: the state directory is a connector deployment, " +
		"or install cannot establish that it is not one; non-admin reads stay refused (visibility config missing) " +
		"until the operator writes the file"
)

// visibilityConfigFilePerm is the mode of the empty visibility.yaml
// (before the umask), the usual mode of an operator-edited config file.
const visibilityConfigFilePerm os.FileMode = 0o644

// errInstallVisibilityStateDir is the cli_validation refusal of an
// invocation without --state-dir. One given empty never reaches the
// helper: the check every command runs first refuses it
// (statedirflag.go).
var errInstallVisibilityStateDir = errors.New(installVisibilityCmdPath + ": --state-dir is required")

// installHelperAnnotations are the annotations of the hidden group and
// the helper: the helper acts for no caller (principal.go), and none of
// their rejections reaches the invocation-log funnel, so no path of them
// opens the database (main.go).
func installHelperAnnotations() map[string]string {
	return map[string]string{
		rejectsCallerFlagsAnnotation:  "",
		invocationLogExemptAnnotation: "",
	}
}

// newInstallCmd registers the hidden `install` group.
func newInstallCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   installGroupCmdName,
		Short: "Install steps run by `make install` (CLI-only)",
		Long: "Steps `make install` runs with the recall binary it has just installed. " +
			"CLI-only: there is no MCP tool for these commands.",
		Hidden: true,
		// NoArgs makes an unknown step a parse rejection with usage; the
		// bare group prints its help.
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		Annotations:   installHelperAnnotations(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	cmd.AddCommand(newInstallVisibilityCmd(flags, stdout, stderr))
	return cmd
}

// newInstallVisibilityCmd registers the helper.
func newInstallVisibilityCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   installVisibilityCmdName,
		Short: "Write the empty visibility.yaml before any connector exists (install step; CLI-only)",
		Long: "Install step run by `make install`. Writes an empty visibility.yaml into --state-dir only when the file " +
			"is absent and the state directory is not a connector deployment (no instance in connectors.yaml and the " +
			"enforcement latch unset, read without creating or migrating the database). An existing file is never " +
			"touched. In a connector deployment, or when that cannot be established, nothing is written and a warning " +
			"says non-admin reads stay refused until the operator writes the file. CLI-only: there is no MCP tool.",
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		Annotations:   installHelperAnnotations(),
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runInstallVisibility(cmd.Context(), flags.stateDir, stdout, stderr)
		},
	}
}

// runInstallVisibility is the helper's behaviour (see the file comment).
func runInstallVisibility(ctx context.Context, stateDirFlag string, stdout, stderr io.Writer) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if stateDirFlag == "" {
		// The flag is absent: through the command, a value given empty or
		// whitespace-only was already refused (statedirflag.go).
		return &rejectionError{class: core.RejectionCLIValidation, err: errInstallVisibilityStateDir}
	}
	// The flag is non-empty, so StateDirPath takes it as given (made
	// absolute) and touches nothing.
	stateDir, err := config.StateDirPath(stateDirFlag)
	if err != nil {
		return fmt.Errorf("%s: %w", installVisibilityCmdPath, err)
	}
	path := config.VisibilityConfigPath(stateDir)

	present, err := pathPresent(path)
	if err != nil {
		return fmt.Errorf("%s: %w", installVisibilityCmdPath, err)
	}
	if present {
		fmt.Fprintf(stdout, installVisibilityKeptFormat+"\n", path)
		return nil
	}

	if core.ClassifyInstallStateDir(ctx, stateDir).TreatAsConnectorDeployment() {
		fmt.Fprintf(stderr, installVisibilityNotCreatedFormat+"\n", path)
		return nil
	}

	if _, err := config.ResolveStateDir(stateDir); err != nil {
		return fmt.Errorf("%s: %w", installVisibilityCmdPath, err)
	}
	created, err := createEmptyFileExclusive(path)
	if err != nil {
		return fmt.Errorf("%s: %w", installVisibilityCmdPath, err)
	}
	if !created {
		fmt.Fprintf(stdout, installVisibilityKeptFormat+"\n", path)
		return nil
	}
	fmt.Fprintf(stdout, installVisibilityCreatedFormat+"\n", path)
	return nil
}

// pathPresent reports whether anything (a symlink included, dangling or
// not) is at path. A missing path or parent is absent; any other failure
// to look is an error.
func pathPresent(path string) (bool, error) {
	_, err := os.Lstat(path)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	default:
		return false, err
	}
}

// createEmptyFileExclusive creates path as an empty file with an
// exclusive create (O_EXCL: never a file that exists, never through a
// symlink) and syncs it. It reports false, with no error, when something
// appeared at path first. The creation is atomic: an empty file has no
// content to be partly written. A file it created but could not sync or
// close is removed, so a failure leaves nothing behind.
func createEmptyFileExclusive(path string) (bool, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, visibilityConfigFilePerm)
	if err != nil {
		if errors.Is(err, fs.ErrExist) {
			return false, nil
		}
		return false, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return false, err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return false, err
	}
	return true, nil
}
