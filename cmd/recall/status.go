package main

// `recall status` binding (SR-7.2 + SR-7.1, E14 t3.o7w.kh.33.1w). This
// file is pure wiring + rendering: resolve the state directory, open
// the one-shot availability provider (whose store open + probe seams
// live in internal/serve — SR-7.1 keeps cmd/ free of internal/store),
// call the shared core.Status entry point, and render.
//
// # Two render modes, one logical shape
//
// The table mode is the operator affordance: one row per path plus an
// optional upgrade progress line, then, only in a connector deployment
// or under a config problem, the mode line, one line per mode warning
// (disabled mode) and any config-problem line,
// then, in a connector deployment or under a config problem, the
// admin-secret line, then,
// only in a connector deployment with an enabled instance, the
// connector health table, then, only when a supervisor has written
// state to the state directory, the supervisor block (verdict line and
// one row per child). The --json mode emits the shared
// availability.Status struct verbatim (SR-5.5 single serialization
// source). Both carry byte-identical logical content — reasons and
// state names come from availability.Reason* / availability.PathState
// constants; no wording lives here.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/serve"
)

// newStatusCmd registers the `status` subcommand.
//
// Flag surface:
//
//	--json   emit availability.Status as JSON instead of the human table.
//
// The global --state-dir flag is inherited from the root command.
func newStatusCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var asJSON bool

	cmd := &cobra.Command{
		Use:   "status",
		Short: "Report the query and ingest path availability",
		Long: "Report the SR-8 availability of the query and ingest paths as observed from a one-shot CLI process. " +
			"Two paths are reported independently: query (database + embedder) and ingest (chunker + tail). " +
			"When an upgrade is in progress the reason includes the re-embed progress fraction. " +
			"A one-shot CLI has no ingest tail — the ingest row reports down with the tail-unavailable reason when the process runs alone; " +
			"a resident `recall serve` against the same state directory serves live tail signals via its own status surface. " +
			"The tail signal does not apply when only connector instances are configured (no legacy Slack tail).",
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			stateDir, err := resolveStateDir(flags)
			if err != nil {
				return err
			}
			status, err := buildStatus(cmd.Context(), stateDir, false, stderr)
			if err != nil {
				return err
			}
			if asJSON {
				return renderStatusJSON(stdout, status)
			}
			return renderStatusTable(stdout, status)
		},
	}

	cmd.SetContext(context.Background())
	cmd.Flags().BoolVar(&asJSON, "json", false, "emit availability.Status as JSON instead of a table")
	return cmd
}

// buildStatus produces the CLI status for stateDir: the one pipeline
// behind `recall status` and the secrets-exposure check's CLI status.
// Its stderr lines (the admin secret's fixed message, probe warnings)
// go to stderr.
//
// readOnly is the exposure check's mode, which must write nothing: the
// deployment is resolved without setting the latch
// (core.ResolveDeploymentStateDirReadOnly) and the database is opened
// read-only (serve.WithOneshotReadOnly), so a state directory with no
// database is an error wrapping core.ErrNoDatabase. The status is the
// same either way.
func buildStatus(ctx context.Context, stateDir string, readOnly bool, stderr io.Writer) (availability.Status, error) {
	// SR-13 deployment, resolved on every invocation like any one-shot
	// command (outside readOnly it may set the latch). Status never
	// refuses on it (SR-14.1): a config problem is reported, with the
	// mode undetermined. Open mode adds nothing.
	resolve := core.ResolveDeploymentStateDir
	var opts []serve.OneshotOption
	if readOnly {
		resolve = core.ResolveDeploymentStateDirReadOnly
		opts = append(opts, serve.WithOneshotReadOnly())
	}
	deployment, err := resolve(ctx, stateDir)
	if err != nil {
		return availability.Status{}, err
	}
	// SR-15.1: in a connector deployment or under a config problem,
	// status reads the admin secret on every invocation and reports its
	// state; a rejected or insecure secret also writes its fixed message
	// to stderr. Open mode reads nothing and adds nothing.
	deployment = loadAdminSecret(deployment, stateDir, stderr, "recall:")

	av, err := serve.OpenOneshotAvailability(stateDir, stderr, append(opts, serve.WithOneshotDeployment(deployment))...)
	if err != nil {
		return availability.Status{}, err
	}
	defer func() { _ = av.Close() }()

	// SR-12.1 visibility decision: the CLI status's one seam for it. It
	// stays the explicit open decision, under which status is unchanged:
	// status takes no caller declaration, and caller-scoped status is
	// later work (Epic 14). Message reads and annotate pass the gate's
	// outcome instead (GatedVisibility).
	vis := core.OpenVisibility()
	return core.Status(ctx, av.Provider, vis, core.WithStatusDeployment(deployment)), nil
}

// renderStatusJSON emits the shared availability.Status struct
// verbatim. The tags on the core struct are the single serialization
// source (SR-5.5); nothing in this file spells a field name.
func renderStatusJSON(w io.Writer, s availability.Status) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	if err := enc.Encode(s); err != nil {
		return fmt.Errorf("render status json: %w", err)
	}
	return nil
}

// renderStatusTable writes a two-column tab-aligned table with one
// row per path (query, ingest) plus a trailing line when an upgrade
// is in progress. Empty reasons render as "-" so the columns stay
// aligned — the JSON path carries the empty string faithfully for
// programmatic consumers.
func renderStatusTable(w io.Writer, s availability.Status) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "PATH\tSTATE\tREASON"); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(tw, "query\t%s\t%s\n", s.Query.State, dashIfEmpty(s.Query.Reason)); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(tw, "ingest\t%s\t%s\n", s.Ingest.State, dashIfEmpty(s.Ingest.Reason)); err != nil {
		return err
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if s.Upgrade != nil && s.Upgrade.InProgress {
		if s.Upgrade.Total > 0 {
			if _, err := fmt.Fprintf(w, "upgrade: re-embedded %d of %d\n", s.Upgrade.Done, s.Upgrade.Total); err != nil {
				return err
			}
		} else {
			if _, err := fmt.Fprintln(w, "upgrade: in progress"); err != nil {
				return err
			}
		}
	}
	if err := renderDeploymentTable(w, s); err != nil {
		return err
	}
	if err := renderConnectorTable(w, s.Connectors); err != nil {
		return err
	}
	return renderSupervisorTable(w, s.Supervisor)
}

// renderConnectorTable appends the connector health block (SR-14.3)
// after the deployment lines and before the supervisor block: a
// tab-aligned table with one row per enabled instance, in the block's
// (name) order. Absent values (no recorded state, no line, no
// successful cycle) render as "-". An empty block writes nothing, so
// open mode's table is unchanged.
func renderConnectorTable(w io.Writer, conns []availability.ConnectorStatus) error {
	if len(conns) == 0 {
		return nil
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "CONNECTOR\tSTATE\tLINE\tLAST_SUCCESSFUL_CYCLE"); err != nil {
		return err
	}
	for _, c := range conns {
		line := "-"
		if c.Line > 0 {
			line = fmt.Sprint(c.Line)
		}
		last := "-"
		if c.LastSuccessfulCycleAt != nil {
			last = c.LastSuccessfulCycleAt.Format(time.RFC3339)
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", c.Name, dashIfEmpty(c.State), line, last); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// renderDeploymentTable appends the deployment lines (SR-14.2) after
// the path table and any upgrade line: "mode: <mode>" in a connector
// deployment or under a config problem, then one "mode warning:
// <warning>" line per mode warning (disabled mode), then, under a config
// problem or with visibility.yaml missing, "config problem: <message>",
// the same one-line text the read refusals show, then, in a connector
// deployment or under a config problem, "admin secret: <state>"
// (SR-15.1). Open mode writes nothing, so its table is unchanged.
func renderDeploymentTable(w io.Writer, s availability.Status) error {
	if s.Mode != "" {
		if _, err := fmt.Fprintln(w, "mode: "+s.Mode.String()); err != nil {
			return err
		}
	}
	for _, warning := range s.ModeWarnings {
		if _, err := fmt.Fprintln(w, "mode warning: "+warning); err != nil {
			return err
		}
	}
	if s.ConfigProblem != nil {
		if _, err := fmt.Fprintln(w, "config problem: "+s.ConfigProblem.Message); err != nil {
			return err
		}
	}
	if s.AdminSecret != nil {
		if _, err := fmt.Fprintln(w, "admin secret: "+s.AdminSecret.State.String()); err != nil {
			return err
		}
	}
	return nil
}

// renderSupervisorTable appends the supervisor block (SR-16.4) after the
// path table: one verdict line, then, when children are recorded, a
// tab-aligned table with one row per child in the block's (name) order.
// A nil block writes nothing, so a state directory with no supervisor
// state renders exactly the pre-supervisor table. Times are printed as
// recorded (RFC 3339); nothing here computes an age.
func renderSupervisorTable(w io.Writer, sup *availability.SupervisorStatus) error {
	if sup == nil {
		return nil
	}
	line := "supervisor: " + sup.Heartbeat.String()
	if sup.LastHeartbeatAt != nil {
		line += ", last heartbeat " + sup.LastHeartbeatAt.Format(time.RFC3339)
	}
	if sup.StoppedAt != nil {
		line += ", stopped at " + sup.StoppedAt.Format(time.RFC3339)
	}
	if _, err := fmt.Fprintln(w, line); err != nil {
		return err
	}
	if len(sup.Children) == 0 {
		return nil
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "CHILD\tSTATE\tRESTARTS_LAST_HOUR\tLAST_EXIT\tDETAIL"); err != nil {
		return err
	}
	for _, c := range sup.Children {
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%s\n",
			c.Name, c.State, c.RestartsLastHour, supervisorLastExit(c.LastExit), supervisorChildDetail(c)); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// supervisorLastExit renders a child's last exit as its recorded
// description plus, when recorded, " at <time>"; "-" when the child has
// not exited.
func supervisorLastExit(e *availability.SupervisorChildExit) string {
	if e == nil {
		return "-"
	}
	out := dashIfEmpty(e.Description)
	if !e.At.IsZero() {
		out += " at " + e.At.Format(time.RFC3339)
	}
	return out
}

// supervisorChildDetail renders a child's reason, serve's degraded start
// ("started degraded, not ready: <sidecar>[, <sidecar>]"), the embedder's
// device ("device <uuid> (GPU <i>[, MIG device <j>])") and pending
// backoff ("backoff <delay>, next attempt at <time>"), joined by "; ", or
// "-" when it has none of them.
func supervisorChildDetail(c availability.SupervisorChild) string {
	var parts []string
	if c.Reason != "" {
		parts = append(parts, c.Reason)
	}
	if c.StartedDegraded {
		degraded := "started degraded"
		if len(c.MissingSidecars) > 0 {
			degraded += ", not ready: " + strings.Join(c.MissingSidecars, ", ")
		}
		parts = append(parts, degraded)
	}
	if d := c.Device; d != nil {
		where := fmt.Sprintf("GPU %d", d.GPUIndex)
		if d.MIGDeviceIndex != nil {
			where += fmt.Sprintf(", MIG device %d", *d.MIGDeviceIndex)
		}
		parts = append(parts, "device "+d.UUID+" ("+where+")")
	}
	if c.Backoff != nil {
		parts = append(parts, "backoff "+c.Backoff.Delay+", next attempt at "+c.Backoff.NextAttempt.Format(time.RFC3339))
	}
	return dashIfEmpty(strings.Join(parts, "; "))
}

// dashIfEmpty renders an empty reason as "-" so the human table
// stays visually aligned. The JSON path never sees this — it emits
// the empty string verbatim (which serializes as omitempty).
func dashIfEmpty(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
