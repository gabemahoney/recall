package main

// `recall ingest` command tree (t3.o7w.ve.7z.cq).
//
// # Scope of this file
//
// Today the tree hosts exactly one leaf: `recall ingest slack forget
// <channel-id>`. It is registered here (not in serve.go) so future
// ingest-side operator commands (e.g. `ingest slack rebackfill`) slot
// into the same subtree without restructuring.
//
// # Cmd-layer rule compliance
//
// main.go's file-header rule bans direct internal/store, internal/worker,
// and internal/propagate imports from anything under cmd/. The forget
// leaf's whole body is one call into internal/serve.ForgetSlackChannel:
// the store list, cascade drive, and HWM clear all happen behind that
// facade so this file stays pure wiring — same posture as buildQueryClosure
// / MaybeColdStartBackfill on the serve side.
//
// # Admin only in connector deployments (SR-12.6)
//
// The `ingest` command carries requiresAdminAnnotation, so installAdminGate
// (admingate.go) puts every runnable command of the subtree, including
// any leaf added later, behind the admin gate at registration: in a
// connector deployment (enforced or disabled) or under a config error,
// only admin proceeds and everyone else gets "admin caller required". No
// leaf carries gate code of its own. Open mode is unchanged.
//
// # Surface containment
//
// Forget is CLI-only. There is no MCP tool that reaches this code —
// internal/mcp holds query + annotate closures only (see buildMCPDeps
// in serve.go). Anyone extending a binding surface to expose forget
// breaks the ticket's acceptance criterion.

import (
	"errors"
	"fmt"
	"io"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/serve"
)

// ingestAdminHelpNote is the help note on `ingest` and its leaves: the
// admin requirement installAdminGate enforces.
const ingestAdminHelpNote = "In a connector deployment (enforcement on or off), or while a recall " +
	"config file is invalid, every ingest command requires admin: declare the admin secret with " +
	"--principal-env naming the variable that holds it. Any other caller gets \"admin caller " +
	"required\". In open mode caller flags are accepted and ignored."

// newIngestCmd registers the `ingest` subtree on the root command. Its
// requiresAdminAnnotation puts the whole subtree behind the admin gate
// (admingate.go).
func newIngestCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "ingest",
		Short: "Operator commands for ingestion pipelines",
		Long: "Operator commands that drive the ingestion pipelines — retroactive prunes, " +
			"HWM maintenance, and other maintenance-mode actions. Each source (slack, ...) " +
			"exposes its own subtree.\n\n" + ingestAdminHelpNote,
		Annotations: map[string]string{requiresAdminAnnotation: ""},
	}
	cmd.AddCommand(newIngestSlackCmd(flags, stdout, stderr))
	return cmd
}

// newIngestSlackCmd registers the `ingest slack` subtree.
func newIngestSlackCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "slack",
		Short: "Slack ingestion operator commands",
		Long:  "Slack-source operator commands (forget, ...).",
	}
	cmd.AddCommand(newIngestSlackForgetCmd(flags, stdout, stderr))
	return cmd
}

// newIngestSlackForgetCmd registers the `ingest slack forget <channel-id>`
// leaf. Behavior pins (from the ticket):
//
//   - No interactive confirmation. Operator-maintenance posture.
//   - Print channel ID + item count on success.
//   - Non-zero exit with a clear message when the channel yields zero
//     items (unknown/empty channel).
//   - Drives the existing E11 delete cascade (chunks, chunk FTS,
//     chunk embeddings, item FTS, item embedding, annotations, item
//     row) for every matching item — no reimplemented deletion logic
//     lives in cmd/.
//   - Clears the channel's Slack backfill high-water mark so a
//     subsequent re-add re-ingests from origin (PM decision verbatim).
//   - The propagation must complete before the command exits.
func newIngestSlackForgetCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "forget <channel-id>",
		Short: "Retroactively prune every item for a Slack channel and reset its HWM",
		Long: "Delete every item with source=slack and scope=<channel-id> through the " +
			"E11 delete cascade (chunks, FTS, embeddings, annotations), then clear the " +
			"channel's backfill high-water mark so a subsequent re-add re-ingests from " +
			"origin. Runs synchronously — the prompt returns only after the propagation " +
			"is complete. No interactive confirmation. Exits non-zero when the channel " +
			"yields zero items. Acts on legacy Slack items only.\n\n" + ingestAdminHelpNote,
		Args:          cobra.ExactArgs(1),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			channelID := args[0]
			if channelID == "" {
				// Pre-core input validation: ExactArgs(1) admits an empty
				// string, so this is a genuine cli_validation rejection.
				// Stamped at the RunE raise site (placement rule in
				// query.go/annotate.go per t2.d9w.4i.7z). The ErrForgetNoItems
				// reshape below is execution-time (from serve.ForgetSlackChannel)
				// and resolveStateDir is environment resolution — both UNWRAPPED.
				return &rejectionError{class: core.RejectionCLIValidation, err: errors.New("channel ID is required")}
			}
			stateDir, err := resolveStateDir(flags)
			if err != nil {
				return err
			}
			// SR-12.4 item 12: the forget enumeration takes an explicit
			// visibility decision; the operator command passes open. It
			// stays open on purpose: the admin gate (admingate.go) has
			// already let only admin through in a connector deployment or
			// under a config error, and forget acts on legacy Slack items
			// only (source "slack", the reserved instance name no
			// connector item can carry), which no connector caller owns.
			count, err := serve.ForgetSlackChannel(cmd.Context(), stateDir, channelID, core.OpenVisibility(), stderr)
			if err != nil {
				if errors.Is(err, serve.ErrForgetNoItems) {
					return fmt.Errorf("channel %s: no items to forget", channelID)
				}
				return err
			}
			fmt.Fprintf(stdout, "channel %s: forgot %d item(s)\n", channelID, count)
			return nil
		},
	}
	return cmd
}
