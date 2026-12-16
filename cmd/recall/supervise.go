package main

// `recall supervise run | stop | restart <child>`.
//
// # Scope of this file
//
// Wiring and rendering only: every behaviour lives in internal/supervise
// (supervision, the control protocol) and internal/config (the config
// loader and the path helpers). The command is CLI-only, a documented
// parity exception: the supervisor manages the processes that serve MCP,
// and it is an operator command, not an agent capability. No MCP tool
// reaches this code.
//
// # State directory
//
// The supervised serve's state directory is serve.state_dir in
// supervisor.yaml; when that key is absent the config loader applies
// recall's state-directory rules without a flag (RECALL_STATE_DIR, else
// the XDG data default). The global --state-dir flag does not apply to
// `recall supervise`: passing it is refused, so an operator never
// believes a flag moved the supervised state directory. The refusal is
// the same whatever the value, an empty one included: the group carries
// stateDirFlagNotAppliedAnnotation, so the empty-value check every other
// command runs first (statedirflag.go) leaves it alone. Serve receives
// the effective directory as an explicit --state-dir argument, never
// through its environment.
//
// # Refusals
//
// A missing or invalid supervisor.yaml makes `run` write exactly the
// loader's one-line refusal to stderr (no "recall:" prefix, no usage),
// start nothing, create no state directory and exit 1. The refusal is
// not stamped with a rejection class, so it opens no store.
//
// --principal and --principal-env are refused by the group and every
// subcommand with one fixed cli_validation error (principal.go).

import (
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/supervise"
)

// errSuperviseStateDir is the refusal for a --state-dir passed to
// `recall supervise`.
var errSuperviseStateDir = errors.New("supervise: --state-dir does not apply; the supervised state directory is serve.state_dir in supervisor.yaml")

// newSuperviseCmd registers the `supervise` group.
func newSuperviseCmd(stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "supervise",
		Short: "Keep recall serve and its sidecars running under recall's supervisor (CLI-only)",
		Long: "Operator commands for recall's supervisor, which keeps recall serve and its two sidecars (the embedder " +
			"and the chunker) running: " +
			"`run` supervises them in the foreground, `stop` stops the supervisor and every process it started " +
			"and keeps them stopped until the next start or boot, and `restart <child>` restarts one supervised process. " +
			"Launch parameters come from the supervisor config file (supervisor.yaml in recall's config directory). " +
			"CLI-only: there is no MCP tool for these commands.",
		// NoArgs makes an unknown action a parse rejection with usage;
		// the bare group prints its help.
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		// The supervisor acts for no caller: the group and every
		// subcommand refuse --principal and --principal-env before doing
		// anything (principal.go). The actions refuse --state-dir
		// themselves, whatever its value (see the file comment).
		Annotations: map[string]string{
			rejectsCallerFlagsAnnotation:     "",
			stateDirFlagNotAppliedAnnotation: "",
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	cmd.AddCommand(newSuperviseRunCmd(stderr))
	cmd.AddCommand(newSuperviseStopCmd(stdout))
	cmd.AddCommand(newSuperviseRestartCmd(stdout, stderr))
	return cmd
}

// newSuperviseRunCmd registers `supervise run`.
func newSuperviseRunCmd(stderr io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "run",
		Short: "Run the supervisor in the foreground until stopped",
		Long: "Load the supervisor config, take the single-instance lock, adopt or launch the supervised processes " +
			"and keep them running, writing a heartbeat and each child's state to the state directory, until " +
			"`recall supervise stop`, SIGTERM or SIGINT. A missing or invalid config writes one line naming the " +
			"file and the problem and starts nothing. Normally launched by recall's respawn loop.",
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if cmd.Flag(stateDirFlagName).Changed {
				return errSuperviseStateDir
			}
			path, err := config.SupervisorConfigPath()
			if err != nil {
				return reportLine(stderr, err)
			}
			cfg, err := config.LoadSupervisorConfig(path)
			if err != nil {
				return reportLine(stderr, err)
			}
			controlDir, err := config.SupervisorControlDir()
			if err != nil {
				return fmt.Errorf("supervise run: %w", err)
			}
			err = supervise.Run(cmd.Context(), supervise.Options{
				Config:     cfg,
				ControlDir: controlDir,
				Stderr:     stderr,
				// The embedder's device, and the chunker's in a GPU
				// chunker.device_mode: `nvidia-smi -L` at every launch (a
				// test build's stand-in under NvidiaSMILinkSymbol).
				DeviceResolver:        supervise.NvidiaSMIDeviceResolver(),
				ChunkerDeviceResolver: supervise.NvidiaSMIChunkerDeviceResolver(),
			})
			switch {
			case err == nil:
				return nil
			case errors.Is(err, supervise.ErrSupervisorRunning):
				return fmt.Errorf("supervise run: %w; nothing started", err)
			case errors.Is(err, supervise.ErrStopMarkerSet):
				return fmt.Errorf("supervise run: %w by `recall supervise stop`; nothing started until the start command clears the stop marker %s",
					err, supervise.StopMarkerPath(controlDir))
			default:
				return fmt.Errorf("supervise run: %w", err)
			}
		},
	}
}

// newSuperviseStopCmd registers `supervise stop`.
func newSuperviseStopCmd(stdout io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "stop",
		Short: "Stop the supervisor and every process it started until the next start or boot",
		Long: "Set the explicit-stop marker, stop the running supervisor (which stops its children) and stop any " +
			"recorded child it left running, waiting until they are down. Direct PID/process-group signals target only " +
			"the supervisor and its recorded children after checking their identities. Also requests a stop of the one " +
			"installed recall-supervise.service unit when the user manager is reachable and the unit is loaded, " +
			"cancelling a pending restart. Systemd may signal the loop after ExecStop. Works without a valid supervisor config.",
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if cmd.Flag(stateDirFlagName).Changed {
				return errSuperviseStateDir
			}
			controlDir, err := config.SupervisorControlDir()
			if err != nil {
				return fmt.Errorf("supervise stop: %w", err)
			}
			out, err := supervise.Stop(cmd.Context(), controlDir, nil)
			renderStopOutcome(stdout, out)
			if err != nil {
				return fmt.Errorf("supervise stop: %w", err)
			}
			fmt.Fprintln(stdout, "stop marker set; nothing is relaunched until the next start")
			return nil
		},
	}
}

// renderStopOutcome prints what stop did.
func renderStopOutcome(w io.Writer, out supervise.StopOutcome) {
	if out.SupervisorPID > 0 {
		fmt.Fprintf(w, "supervisor (pid %d) stopped\n", out.SupervisorPID)
	} else {
		fmt.Fprintln(w, "no supervisor was running")
	}
	for _, c := range out.Children {
		if c.Killed {
			fmt.Fprintf(w, "%s (pid %d) killed after the stop grace\n", c.Name, c.PID)
		} else {
			fmt.Fprintf(w, "%s (pid %d) stopped\n", c.Name, c.PID)
		}
	}
}

// newSuperviseRestartCmd registers `supervise restart <child>`.
func newSuperviseRestartCmd(stdout, stderr io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "restart <child>",
		Short: "Restart one supervised process (serve, embedder or chunker)",
		Long: "Ask the running supervisor to stop one child and launch it again at once, and wait until it has " +
			"a new process. Only the named child is restarted; the others keep running. " +
			"The supervised children are: serve, embedder, chunker.",
		Args:          cobra.ExactArgs(1),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if cmd.Flag(stateDirFlagName).Changed {
				return errSuperviseStateDir
			}
			name := args[0]
			if err := supervise.CheckChild(name); err != nil {
				// Pre-core input validation: the child name is checked
				// against the supervised set (stamping rule).
				return &rejectionError{
					class: core.RejectionCLIValidation,
					err:   fmt.Errorf("supervise restart: %w; restartable: %s", err, strings.Join(supervise.SupervisedChildren(), ", ")),
				}
			}
			controlDir, err := config.SupervisorControlDir()
			if err != nil {
				return fmt.Errorf("supervise restart: %w", err)
			}
			oldPID, newPID, err := supervise.Restart(cmd.Context(), controlDir, name, nil)
			if err != nil {
				var off *supervise.ChildOffError
				if errors.As(err, &off) {
					return reportLine(stderr, err)
				}
				return fmt.Errorf("supervise restart: %w", err)
			}
			if oldPID > 0 {
				fmt.Fprintf(stdout, "%s restarted: pid %d -> pid %d\n", name, oldPID, newPID)
			} else {
				fmt.Fprintf(stdout, "%s restarted: pid %d\n", name, newPID)
			}
			return nil
		},
	}
}

// reportLine writes err's text as one line to stderr and returns an
// error Execute does not print again.
func reportLine(stderr io.Writer, err error) error {
	fmt.Fprintln(stderr, err.Error())
	return &reportedError{err: err}
}
