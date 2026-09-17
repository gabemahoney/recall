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
// optional upgrade progress line. The --json mode emits the shared
// availability.Status struct verbatim (SR-5.5 single serialization
// source). Both carry byte-identical logical content — reasons and
// state names come from availability.Reason* / availability.PathState
// constants; no wording lives here.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"text/tabwriter"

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
			"a resident `recall serve` against the same state directory serves live tail signals via its own status surface.",
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			stateDir, err := resolveStateDir(flags)
			if err != nil {
				return err
			}
			av, err := serve.OpenOneshotAvailability(stateDir, stderr)
			if err != nil {
				return err
			}
			defer func() { _ = av.Close() }()

			status := core.Status(cmd.Context(), av.Provider)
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
	return nil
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
