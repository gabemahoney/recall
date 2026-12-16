package main

// `recall status` binding. This
// file is pure wiring + rendering: resolve the state directory, open
// the one-shot availability provider (whose store open + probe seams
// live in internal/serve to keep cmd/ free of internal/store),
// call the shared core.Status entry point, and render.
//
// # Two render modes, one logical shape
//
// The table mode is the operator affordance: one row per path, then,
// while semantic search is off or a connector deployment is degraded (its
// embedder alone down), the "query modes served: browse, lexical" line, then
// the semantic-off reason when present, plus an optional Catch-Up or
// upgrade progress line (without counts when they are withheld
// from the caller), then, only in a connector deployment
// or under a config problem, the mode line, one line per mode warning
// (disabled mode) and any config-problem line,
// then, in a connector deployment or under a config problem, the
// admin-secret line, then,
// only in a connector deployment with an enabled instance, the
// connector health table, then, in a connector deployment or under a
// config problem, the caller line (and its zero-count warning) and the
// conversation rows the caller may see, then, only when the status carries
// a Topic block (an owner's figures or admin's totals), the topics line,
// directly followed by admin's Topic re-embed phase progress line when the
// block carries it (only during that phase),
// then, only when a supervisor has
// written state to the state directory, the supervisor block (verdict
// line and one row per child). The --json mode emits the shared
// availability.Status struct verbatim (single serialization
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
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/serve"
)

// statusClock lets serial in-process tests hold caller freshness and status
// ages fixed across invocations. Production leaves it nil, which keeps
// core.Deployment's wall clock. Tests that set it must restore it at cleanup.
var statusClock core.Clock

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
		Long: "Report the availability of the query and ingest paths as observed from a one-shot CLI process. " +
			"Two paths are reported independently: query (database + embedder) and ingest (chunker, plus the enabled connector instances' health in a connector deployment). " +
			"When an upgrade is in progress the reason includes the re-embed progress fraction in open mode and for admin; " +
			"any other caller in a connector deployment, or while a recall config file is invalid, sees the bare \"upgrade in progress\" reason. " +
			"When no connector instance is configured, or a recall config file is invalid, the ingest row reports not_operational " +
			"with the reason \"" + availability.ReasonNoIngestSource + "\". " +
			"In a connector deployment, and whenever a recall config file is invalid, what status shows depends on the caller " +
			"(--principal or --principal-env): every caller sees service-level health and a caller block; an accepted caller also sees " +
			"one row per conversation it can see (in disabled mode, every row); admin sees every row with its lag, and the upgrade progress counts. " +
			"Status always exits 0, whoever the caller is. " +
			"For a connector instance that tracks thread replies within a horizon, every caller sees that thread-reply horizon, its per-cycle re-read window " +
			"and whether it is being rate limited; admin also sees each configured credential key and, per key and source method, the requests in the last 60 minutes and the busiest single minute. " +
			"When a configured DM list leaves out bots whose DM would otherwise be included, every caller sees that instance's DM-list warning " +
			"with the number of bots; only admin sees their poster IDs. " +
			"For a connector instance that runs a trailing rescan, every caller also sees its rescan window and period. " +
			"An accepted Topic owner, or admin, also sees a topics line: an owner sees its own Topic figures (Topics, values and bytes used, not yet searchable, awaiting re-embedding), and admin sees the pending, failed and awaiting re-embedding totals across every owner, with no limits shown. During a Topic re-embed phase, admin also sees its progress (re-embedded and awaiting). Open mode and a refused caller see none. " +
			"While semantic Catch-Up has outstanding work and the database and embedder are available, with semantic search on and no upgrade in progress, status shows Catch-Up progress. " +
			"Admin and open mode see its done and total counts; every other caller in a connector deployment, or under a config problem, sees only that Catch-Up is in progress. " +
			"Every caller sees the configured and failing credential counts for instances with credentials; a successful cycle with partial credential failure shows degraded. " +
			"Admin also sees a Reader table with each configured credential key, recorded state, poster ID and duplicate or needed-scope note, before the request table. " +
			"An instance table follows the request table for admin, with each bound instance's recorded Tenant ID and each applicable instance's Cutover Purge state, fixed conversation count, completion time and refusal note. Every other caller receives none of those details.",
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			stateDir, readOnly, err := resolveReadStateDir(cmd.Context(), flags)
			if err != nil {
				return err
			}
			// The caller's declaration (--principal / --principal-env),
			// resolved once before RunE; core's caller classification is
			// its only reader. It scopes what status shows, never whether
			// status answers.
			status, err := buildStatus(cmd.Context(), stateDir, bool(readOnly), flags.callerDeclaration(), stderr)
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

// buildStatus produces the CLI status for stateDir, scoped to caller:
// the one pipeline behind `recall status` and the secrets-exposure
// check's CLI status. Its stderr lines (the admin secret's fixed message,
// probe warnings) go to stderr.
//
// readOnly serves the exposure check and the CLI's read-only fallback: the
// deployment is resolved without setting the latch
// (core.ResolveDeploymentStateDirReadOnly) and the database is opened
// read-only (serve.WithOneshotReadOnly), so a state directory with no
// database is an error wrapping core.ErrNoDatabase. The status is the
// same either way.
func buildStatus(ctx context.Context, stateDir string, readOnly bool, caller core.CallerDeclaration, stderr io.Writer) (availability.Status, error) {
	// deployment, resolved on every invocation like any one-shot
	// command (outside readOnly it may set the latch). Status never
	// refuses on it: a config problem is reported, with the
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
	deployment.Clock = statusClock
	// in a connector deployment or under a config problem,
	// status reads the admin secret on every invocation and reports its
	// state; a rejected or insecure secret also writes its fixed message
	// to stderr. Open mode reads nothing and adds nothing.
	deployment = loadAdminSecret(deployment, stateDir, stderr, "recall:")

	av, err := openOneshotAvailability(stateDir, stderr, append(opts, serve.WithOneshotDeployment(deployment))...)
	if err != nil {
		return availability.Status{}, err
	}
	defer func() { _ = av.Close() }()

	// caller scoping: the CLI status's one seam for it. Core
	// classifies the declaration in this invocation's deployment (admin
	// first, under a config error too), resolves it against the database
	// as it is now and reads the conversation rows it may see, all from
	// the one-shot store. The binding computes no scoping; status never
	// refuses.
	aud := av.StatusAudience(ctx, deployment, caller)
	return core.Status(ctx, av.Provider, aud), nil
}

// renderStatusJSON emits the shared availability.Status struct
// verbatim. The tags on the core struct are the single serialization
// source; nothing in this file spells a field name.
func renderStatusJSON(w io.Writer, s availability.Status) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	if err := enc.Encode(s); err != nil {
		return fmt.Errorf("render status json: %w", err)
	}
	return nil
}

// renderStatusTable writes a two-column tab-aligned table with one
// row per path (query, ingest), then the served-modes line when the
// status carries the element (off or a degraded connector deployment), the
// semantic-off reason when present, plus a
// trailing line for Catch-Up or an upgrade in progress. Empty reasons render as "-" so the columns stay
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
	// Both optional elements leave the on-state table unchanged.
	if len(s.QueryModesServed) > 0 {
		if _, err := fmt.Fprintln(w, "query modes served: "+strings.Join(s.QueryModesServed, ", ")); err != nil {
			return err
		}
	}
	if s.SemanticSearch != nil {
		if _, err := fmt.Fprintln(w, s.SemanticSearch.Reason); err != nil {
			return err
		}
	}
	if s.CatchUp != nil && s.CatchUp.InProgress {
		if s.CatchUp.CountsWithheld {
			if _, err := fmt.Fprintln(w, "catch-up: in progress"); err != nil {
				return err
			}
		} else {
			if _, err := fmt.Fprintf(w, "catch-up: %d of %d\n", s.CatchUp.Done, s.CatchUp.Total); err != nil {
				return err
			}
		}
	}
	if s.Upgrade != nil && s.Upgrade.InProgress {
		if s.Upgrade.Total > 0 && !s.Upgrade.CountsWithheld {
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
	if err := renderCallerLines(w, s.Caller); err != nil {
		return err
	}
	if err := renderConversationTable(w, s.Conversations); err != nil {
		return err
	}
	if err := renderTopicsLine(w, s.Topics); err != nil {
		return err
	}
	return renderSupervisorTable(w, s.Supervisor)
}

// renderTopicsLine appends the Topic block after the conversation
// rows: one line, owner "topics: <n> Topics, <n> values, <n> bytes; not yet
// searchable <n>; awaiting re-embedding <n>" or admin "topics: pending <n>,
// failed <n>, awaiting re-embedding <n>", in plain decimals. A nil
// block (open mode, a refused caller, a failed read) writes nothing, so
// those tables are unchanged. Only admin's block can carry phase progress;
// when present, its line follows the topics line directly.
func renderTopicsLine(w io.Writer, t *availability.TopicsStatus) error {
	var line string
	switch {
	case t == nil:
		return nil
	case t.Owner != nil:
		o := t.Owner
		line = fmt.Sprintf("topics: %d Topics, %d values, %d bytes; not yet searchable %d; awaiting re-embedding %d",
			o.TopicsUsed, o.ValuesUsed, o.BytesUsed, o.NotYetSearchable, o.AwaitingReembed)
	case t.Admin != nil:
		a := t.Admin
		line = fmt.Sprintf("topics: pending %d, failed %d, awaiting re-embedding %d", a.Pending, a.Failed, a.AwaitingReembed)
	default:
		return nil
	}
	if _, err := fmt.Fprintln(w, line); err != nil {
		return err
	}
	if t.Owner == nil && t.Admin != nil && t.Admin.ReembedPhase != nil {
		p := t.Admin.ReembedPhase
		_, err := fmt.Fprintf(w, "topic re-embed phase: re-embedded %d, awaiting %d\n", p.ReEmbedded, p.Awaiting)
		return err
	}
	return nil
}

// renderCallerLines appends the caller block after the
// connector table: "caller: <state>", and for an accepted caller its
// poster ID, current name ("-" when it has none) and visible-conversation
// count, then "caller warning: <warning>" when the block carries the
// zero-count warning. A nil block (open mode) writes nothing.
func renderCallerLines(w io.Writer, c *availability.CallerStatus) error {
	if c == nil {
		return nil
	}
	line := "caller: " + c.State.String()
	if p := c.CallerPoster; p != nil {
		line += fmt.Sprintf(", poster %s, name %s, visible conversations %d", p.PosterID, dashIfNil(p.Name), p.VisibleConversations)
	}
	if _, err := fmt.Fprintln(w, line); err != nil {
		return err
	}
	if p := c.CallerPoster; p != nil && p.Warning != "" {
		if _, err := fmt.Fprintln(w, "caller warning: "+p.Warning); err != nil {
			return err
		}
	}
	return nil
}

// renderConversationTable appends the conversation rows after
// the caller lines: a tab-aligned table with one row per conversation in
// the block's (reference) order. The LAG column is present only when the
// rows carry lag (admin). Absent values render as "-", times as RFC 3339
// and ages as whole seconds ("42s"). No rows write nothing, so open
// mode's table is unchanged.
func renderConversationTable(w io.Writer, rows []availability.ConversationStatus) error {
	if len(rows) == 0 {
		return nil
	}
	withLag := false
	for _, r := range rows {
		if r.Lag != nil {
			withLag = true
			break
		}
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	header := "CONVERSATION\tNAME\tKIND\tSNAPSHOT\tSNAPSHOT_ERROR\tCOMPLETE\tLAST_SNAPSHOT\tSNAPSHOT_AGE\tBACKFILL\tLAST_SYNC\tERROR\tFETCHED\tSTORED"
	if withLag {
		header += "\tLAG"
	}
	if _, err := fmt.Fprintln(tw, header); err != nil {
		return err
	}
	for _, r := range rows {
		snap := r.Snapshot
		complete := "-"
		if snap.Complete != nil {
			complete = fmt.Sprint(*snap.Complete)
		}
		line := fmt.Sprintf("%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%d\t%d",
			r.Ref, dashIfNil(r.Name), r.Kind,
			snap.Result, dashIfNil(snap.ErrorClass), complete, timeOrDash(snap.LastSuccessfulAt), secondsOrDash(snap.AgeSeconds),
			r.Backfill, timeOrDash(r.LastSyncAt), dashIfNil(r.ErrorClass), r.FetchedCount, r.StoredCount)
		if withLag {
			lag := "-"
			if r.Lag != nil {
				lag = secondsOrDash(r.Lag.Seconds)
			}
			line += "\t" + lag
		}
		if _, err := fmt.Fprintln(tw, line); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// dashIfNil renders a nil string as "-" and any other as itself.
func dashIfNil(s *string) string {
	if s == nil {
		return "-"
	}
	return dashIfEmpty(*s)
}

// timeOrDash renders a time as RFC 3339, or "-" when nil.
func timeOrDash(t *time.Time) string {
	if t == nil {
		return "-"
	}
	return t.Format(time.RFC3339)
}

// secondsOrDash renders a number of seconds as "<n>s", or "-" when nil.
func secondsOrDash(n *int64) string {
	if n == nil {
		return "-"
	}
	return fmt.Sprintf("%ds", *n)
}

// renderConnectorTable appends the connector health block
// after the deployment lines and before the supervisor block: a
// tab-aligned table with one row per enabled instance, in the block's
// (name) order. Absent values (no recorded state, no line, no
// successful cycle) render as "-". When any entry carries thread
// windows, rescan settings or the rate-limited flag (an instance whose
// kind tracks threads or rescans, or one being rate limited), columns
// follow: THREAD_HORIZON and REREAD_WINDOW (the durations as status
// carries them, "-" when absent), then, only when some entry carries a
// rescan window or period, RESCAN_WINDOW and RESCAN_PERIOD (likewise),
// then RATE_LIMITED ("true" or "false"); a block with none of them keeps
// the four columns, so a JSONL-only table is unchanged. When any entry carries a DM-list warning, a last column
// follows: DM_LIST_WARNING_BOTS, the warning's bot count ("-" for an
// entry with none); a block with no warning keeps its columns. Then, when
// some instance has Credentials, CREDENTIALS and FAILING follow, including
// zero ("-" for an instance with none). Admin's Reader table immediately
// follows the health table; when any entry carries request counts, the request table
// (renderConnectorRequestTable), then the per-instance Tenant and purge table
// (renderConnectorInstanceTable), and, when any warning carries poster
// IDs (admin), the DM-list table (renderConnectorDMListTable). An empty
// block writes nothing, so open mode's table is unchanged.
func renderConnectorTable(w io.Writer, conns []availability.ConnectorStatus) error {
	if len(conns) == 0 {
		return nil
	}
	extended, rescans, warned, credentials := false, false, false, false
	for _, c := range conns {
		if c.ThreadHorizon != "" || c.ThreadRereadWindow != "" || c.RateLimited {
			extended = true
		}
		if c.RescanWindow != "" || c.RescanPeriod != "" {
			extended, rescans = true, true
		}
		if c.DMListWarning != nil {
			warned = true
		}
		if c.CredentialCount != nil {
			credentials = true
		}
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	header := "CONNECTOR\tSTATE\tLINE\tLAST_SUCCESSFUL_CYCLE"
	if extended {
		header += "\tTHREAD_HORIZON\tREREAD_WINDOW"
		if rescans {
			header += "\tRESCAN_WINDOW\tRESCAN_PERIOD"
		}
		header += "\tRATE_LIMITED"
	}
	if warned {
		header += "\tDM_LIST_WARNING_BOTS"
	}
	if credentials {
		header += "\tCREDENTIALS\tFAILING"
	}
	if _, err := fmt.Fprintln(tw, header); err != nil {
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
		row := fmt.Sprintf("%s\t%s\t%s\t%s", c.Name, dashIfEmpty(c.State), line, last)
		if extended {
			row += fmt.Sprintf("\t%s\t%s", dashIfEmpty(c.ThreadHorizon), dashIfEmpty(c.ThreadRereadWindow))
			if rescans {
				row += fmt.Sprintf("\t%s\t%s", dashIfEmpty(c.RescanWindow), dashIfEmpty(c.RescanPeriod))
			}
			row += fmt.Sprintf("\t%t", c.RateLimited)
		}
		if warned {
			bots := "-"
			if c.DMListWarning != nil {
				bots = fmt.Sprint(c.DMListWarning.BotCount)
			}
			row += "\t" + bots
		}
		if credentials {
			count, failing := "-", "-"
			if c.CredentialCount != nil {
				count = fmt.Sprint(*c.CredentialCount)
			}
			if c.CredentialsFailing != nil {
				failing = fmt.Sprint(*c.CredentialsFailing)
			}
			row += "\t" + count + "\t" + failing
		}
		if _, err := fmt.Fprintln(tw, row); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if err := renderConnectorReaderTable(w, conns); err != nil {
		return err
	}
	if err := renderConnectorRequestTable(w, conns); err != nil {
		return err
	}
	if err := renderConnectorInstanceTable(w, conns); err != nil {
		return err
	}
	return renderConnectorDMListTable(w, conns)
}

// renderConnectorInstanceTable appends admin's per-instance details after the
// request table. Rows retain the shared status's connector order and include
// instances with a Tenant or Cutover Purge. Core has already scoped the data.
func renderConnectorInstanceTable(w io.Writer, conns []availability.ConnectorStatus) error {
	hasRows := false
	for _, c := range conns {
		if c.TenantID != "" || c.CutoverPurge != nil {
			hasRows = true
			break
		}
	}
	if !hasRows {
		return nil
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "CONNECTOR\tTENANT\tPURGE\tPURGE_CONVERSATIONS\tPURGE_COMPLETED\tPURGE_NOTE"); err != nil {
		return err
	}
	for _, c := range conns {
		if c.TenantID == "" && c.CutoverPurge == nil {
			continue
		}
		tenant, state, conversations, completed, note := "-", "-", "-", "-", "-"
		if c.TenantID != "" {
			tenant = c.TenantID
		}
		if purge := c.CutoverPurge; purge != nil {
			state = purge.State
			if purge.Conversations != nil {
				conversations = fmt.Sprint(*purge.Conversations)
			}
			if purge.CompletedAt != nil {
				completed = purge.CompletedAt.Format(time.RFC3339)
			}
			if purge.Note != "" {
				note = purge.Note
			}
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", c.Name, tenant, state, conversations, completed, note); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// renderConnectorReaderTable renders the admin-only configured Credentials,
// in configuration order within each instance, immediately after its health
// table. The shared status has already applied all audience selection.
func renderConnectorReaderTable(w io.Writer, conns []availability.ConnectorStatus) error {
	hasCredentials := false
	for _, c := range conns {
		if len(c.Credentials) > 0 {
			hasCredentials = true
			break
		}
	}
	if !hasCredentials {
		return nil
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "CONNECTOR\tKEY\tSTATE\tPOSTER\tNOTE"); err != nil {
		return err
	}
	for _, c := range conns {
		for _, credential := range c.Credentials {
			note := credential.DuplicateOf
			if note == "" {
				note = credential.NeededScope
			}
			if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", c.Name, credential.Key,
				dashIfEmpty(credential.State), dashIfEmpty(credential.PosterID), dashIfEmpty(note)); err != nil {
				return err
			}
		}
	}
	return tw.Flush()
}

// renderConnectorDMListTable appends the poster IDs behind each DM-list
// warning, which only admin's status carries, after the per-instance
// table: a tab-aligned table with one row per instance and excluded bot,
// in the block's (instance name, then poster ID) order. No poster IDs
// write nothing, so every other audience's table carries the warning's
// count alone.
func renderConnectorDMListTable(w io.Writer, conns []availability.ConnectorStatus) error {
	hasIDs := false
	for _, c := range conns {
		if c.DMListWarning != nil && len(c.DMListWarning.PosterIDs) > 0 {
			hasIDs = true
			break
		}
	}
	if !hasIDs {
		return nil
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "CONNECTOR\tDM_LIST_EXCLUDED_POSTER"); err != nil {
		return err
	}
	for _, c := range conns {
		if c.DMListWarning == nil {
			continue
		}
		for _, id := range c.DMListWarning.PosterIDs {
			if _, err := fmt.Fprintf(tw, "%s\t%s\n", c.Name, id); err != nil {
				return err
			}
		}
	}
	return tw.Flush()
}

// renderConnectorRequestTable appends the per-method request counts,
// which only admin's status carries, after the Reader
// table: a tab-aligned table with one row per instance, Credential and method,
// in the block's order (instance name, configured Credential, then method),
// giving the requests in the last 60 minutes and the busiest single minute. No
// counts write nothing.
func renderConnectorRequestTable(w io.Writer, conns []availability.ConnectorStatus) error {
	hasCounts := false
	for _, c := range conns {
		for _, credential := range c.Credentials {
			if len(credential.RequestCounts) > 0 {
				hasCounts = true
				break
			}
		}
	}
	if !hasCounts {
		return nil
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "CONNECTOR\tKEY\tMETHOD\tREQUESTS_LAST_60_MINUTES\tBUSIEST_MINUTE"); err != nil {
		return err
	}
	for _, c := range conns {
		for _, credential := range c.Credentials {
			for _, rc := range credential.RequestCounts {
				if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%d\n", c.Name, credential.Key, rc.Method, rc.Last60Minutes, rc.BusiestMinute); err != nil {
					return err
				}
			}
		}
	}
	return tw.Flush()
}

// renderDeploymentTable appends the deployment lines after
// the path table and any upgrade line: "mode: <mode>" in a connector
// deployment or under a config problem, then one "mode warning:
// <warning>" line per mode warning (disabled mode), then, under a config
// problem or with visibility.yaml missing, "config problem: <message>",
// the same one-line text the read refusals show, then, in a connector
// deployment or under a config problem, "admin secret: <state>". Open
// mode writes nothing, so its table is unchanged.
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

// renderSupervisorTable appends the supervisor block after the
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
// ("started degraded, not ready: <sidecar>[, <sidecar>]"), where a
// sidecar's current process runs (the chunker's "cpu" when its device
// mode is cpu; a selected device as "device <uuid> (GPU <i>[, MIG device
// <j>])") and pending backoff ("backoff <delay>, next attempt at
// <time>"), joined by "; ", or "-" when it has none of them.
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
	if c.DeviceMode == string(config.ChunkerDeviceModeCPU) {
		parts = append(parts, string(config.ChunkerDeviceModeCPU))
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
