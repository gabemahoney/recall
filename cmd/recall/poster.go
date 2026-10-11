package main

// `recall poster list|get|lookup|conversations` bindings (SR-8.1,
// SR-8.4, SR-8.5, SR-8.6, SR-8.7). This file wires the flag surface
// only: parse, validate through the core's exposed poster validation,
// hand off to core.PosterListStateDir / core.PosterGetStateDir /
// core.PosterLookupStateDir / core.PosterConversationsStateDir, delegate
// to the renderer. No filter logic, no name normalization or matching,
// no visibility, no pagination arithmetic and no internal/store or
// internal/namematch import (SR-17: `cmd/` never imports
// internal/store).
//
// # Open records (SR-8.3)
//
// Poster records are not private, so list, get and lookup take no caller
// input and pass through none of the message-read gates `recall query`
// and `recall annotate` run: no access gate, no availability provider,
// no query-log write and no request_id, and no config state ever fails
// them. They are served whenever the database is readable. The one
// deployment evaluation they make is read-only and only for the
// disabled-mode warning (warnDisabledModeStateDir, SR-13.1): it never
// sets the latch, never writes, and never changes the exit code or
// stdout. They never read the secrets file.
//
// # Membership is protected (SR-8.7)
//
// `poster conversations` is a membership read (membership.go in this
// package wires it with `conversation members`): it resolves the
// deployment, reads the admin secret where the secrets file is read, and
// runs the SR-11.3 caller gate in core, as `recall annotate` does.
//
// # Error texts
//
// The core names a rejected parameter canonically (core.PosterParam, the
// MCP spelling); this binding restates it in CLI spelling with
// `recall query`'s conventions: "<flag>: <reason>" for one parameter
// ("--k: must be >= 1 (got 0)"), the query's cursor-exclusivity wording
// naming each offending flag, and "--cursor: <codec text>" for a cursor
// the core cannot decode. Pre-core rejections are stamped cli_validation
// at their raise site; core results (cursor decode, not found, lookup's
// empty-after-normalization name) stay unstamped, as the matching query
// and annotate cases are.
//
// # Cursor offenders
//
// Epic 12's global caller-declaration flags are never cursor offenders:
// the offenders are exactly each command's fresh flags, derived from
// core.PosterListFreshParams / core.PosterLookupFreshParams /
// core.PosterConversationsFreshParams /
// core.ConversationMembersFreshParams.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/core"
)

// posterCLINames maps each canonical poster parameter to its CLI
// spelling: kebab-case flags, and the positional <poster-id> for
// poster_id (SR-8.1 naming conventions).
var posterCLINames = map[core.PosterParam]string{
	core.PosterParamPosterID:     "<poster-id>",
	core.PosterParamConversation: "<conversation-ref>",
	core.PosterParamName:         "<name>",
	core.PosterParamExact:        "--exact",
	core.PosterParamBot:          "--bot",
	core.PosterParamSource:       "--source",
	core.PosterParamIncludeGone:  "--include-gone",
	core.PosterParamK:            "--k",
	core.PosterParamMaxTotal:     "--max-total",
	core.PosterParamCursor:       "--cursor",
}

// posterCLIName returns the CLI spelling of a canonical poster
// parameter.
func posterCLIName(p core.PosterParam) string {
	if name, ok := posterCLINames[p]; ok {
		return name
	}
	return "--" + strings.ReplaceAll(string(p), "_", "-")
}

// posterCLIValidationError restates a core poster validation failure in
// CLI spelling, stamped cli_validation (the caller raises it before any
// core read). Any other error is returned unchanged.
func posterCLIValidationError(err error) error {
	var conflict *core.PosterCursorConflictError
	if errors.As(err, &conflict) {
		names := make([]string, len(conflict.Offenders))
		for i, p := range conflict.Offenders {
			names[i] = posterCLIName(p)
		}
		return &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf(
			"--cursor is exclusive with fresh-query parameters; remove: %s",
			strings.Join(names, ", "))}
	}
	var verr *core.PosterValidationError
	if errors.As(err, &verr) {
		return &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf(
			"%s: %s", posterCLIName(verr.Param), verr.Reason)}
	}
	return err
}

// posterCLICoreError restates an error returned FROM a core poster call
// in CLI spelling, unstamped (SR-2.2 default-deny, as annotate's
// reshapeAnnotateError): a cursor the core cannot decode becomes
// "--cursor: <codec text>", and a core validation failure — lookup's
// empty-after-normalization name — "<param>: <reason>" in CLI spelling.
// Any other error is returned unchanged.
func posterCLICoreError(err error) error {
	var cerr *core.CursorError
	if errors.As(err, &cerr) {
		return fmt.Errorf("--cursor: %s", cerr.Error())
	}
	var verr *core.PosterValidationError
	if errors.As(err, &verr) {
		return fmt.Errorf("%s: %s", posterCLIName(verr.Param), verr.Reason)
	}
	return err
}

// posterPrivacyClause is the one wording of the privacy clause every
// poster help text carries (SR-8.3, SR-15.2): what visibility protects,
// and that Topics are private to their owner. The poster tool
// descriptions (internal/mcp) carry the same words.
const posterPrivacyClause = "visibility protects only message content and conversation membership, " +
	"and Topics are private to their owner"

// posterNotPrivateSentence is the closing sentence of the poster list,
// get and lookup help texts.
const posterNotPrivateSentence = "Poster records are not private: " + posterPrivacyClause + "."

// newPosterCmd registers the non-runnable `poster` parent. It defines
// no hook of its own: only the root has a persistent pre-run hook
// (SR-17, persistentprerun_guard_test.go).
func newPosterCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "poster",
		Short: "List and read poster records",
		Long: "Read poster records: who has posted, under which names, and their bot and gone flags.\n" +
			"\n" +
			"Poster records are not private. Poster existence, IDs, names, name history and flags " +
			"are returned to every caller alike; " + posterPrivacyClause + ". " +
			"recall knows a past name only if it observed the name in use, " +
			"and name times are recall's observation times.\n" +
			"\n" +
			"poster conversations reads conversation membership, which is protected: it answers only " +
			"within the conversations the caller can see.",
	}
	cmd.AddCommand(newPosterListCmd(flags, stdout, stderr))
	cmd.AddCommand(newPosterGetCmd(flags, stdout, stderr))
	cmd.AddCommand(newPosterLookupCmd(flags, stdout, stderr))
	cmd.AddCommand(newPosterConversationsCmd(flags, stdout, stderr))
	return cmd
}

// newPosterListCmd registers `recall poster list` (SR-8.4).
//
// Flag surface (CLI → MCP recall_poster_list):
//
//	--bot           bot (presence-tracked: absent is no filter,
//	                --bot keeps bots, --bot=false keeps non-bots)
//	--source        source (connector instance name; must not be empty)
//	--include-gone  include_gone (default true)
//	--k             k (default core.DefaultK, 1..core.MaxK)
//	--max-total     max_total (default core.DefaultMaxTotal, >= 1)
//	--cursor        cursor (exclusive with every flag above)
//	--json          CLI rendering only
//
// The global --state-dir flag is inherited from the root command.
func newPosterListCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		bot         bool
		source      string
		includeGone bool
		k           int
		maxTotal    int
		cursor      string
		asJSON      bool
	)

	cmd := &cobra.Command{
		Use:   "list",
		Short: "List poster records, sorted by poster ID",
		Long: "List poster records, sorted by poster ID ascending (bytewise).\n" +
			"\n" +
			"Filters combine with AND:\n" +
			"  --bot             --bot keeps posters flagged as bots, --bot=false keeps posters flagged as\n" +
			"                    non-bots; a poster whose flag is unknown matches neither. Absent: no bot filter.\n" +
			"  --source <name>   keeps posters of one connector instance (an instance name, never a kind).\n" +
			"                    A name that matches no instance gives an empty page. Must not be empty.\n" +
			"  --include-gone    default true; --include-gone=false drops posters known to be gone.\n" +
			"\n" +
			fmt.Sprintf("Pages follow the shared pagination contract: --k is the page size (default %d, max %d) and ", core.DefaultK, core.MaxK) +
			fmt.Sprintf("--max-total the delivery budget across the cursor chain (default %d). ", core.DefaultMaxTotal) +
			"A page with more results prints a resume --cursor. A continuation carries only --cursor: " +
			"every other flag above is rejected alongside it, naming the offenders, because the cursor " +
			"carries the filters, --k and --max-total of the chain (--json and --state-dir stay allowed). " +
			"A cursor resumes only a poster list.\n" +
			"\n" +
			posterNotPrivateSentence,
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			stateDir, err := resolveStateDir(flags)
			if err != nil {
				return err
			}

			// Presence-tracked fresh parameters: a pointer only for a
			// flag the operator set, so an explicit value (--bot=false,
			// --k 0, --source "") is distinct from absence. Global flags
			// never enter the request, so they can never be cursor
			// offenders.
			f := cmd.Flags()
			req := core.PosterListRequest{Cursor: cursor}
			if f.Changed("bot") {
				req.Bot = &bot
			}
			if f.Changed("source") {
				req.Source = &source
			}
			if f.Changed("include-gone") {
				req.IncludeGone = &includeGone
			}
			if f.Changed("k") {
				req.K = &k
			}
			if f.Changed("max-total") {
				req.MaxTotal = &maxTotal
			}

			// Pre-core validation through the core's exposed rules
			// (cursor exclusivity first, then k, max-total, source),
			// restated in CLI spelling and stamped cli_validation.
			if err := core.ValidatePosterListRequest(req); err != nil {
				return posterCLIValidationError(err)
			}

			warnDisabledModeStateDir(cmd.Context(), stateDir, stderr)
			page, err := core.PosterListStateDir(cmd.Context(), stateDir, req)
			if err != nil {
				// BOUNDARY: everything below arrives FROM the core call
				// and stays unstamped (SR-2.2 default-deny), as on
				// `recall query`. A cursor the core cannot decode —
				// another operation's included (SR-8.8) — surfaces the
				// codec's re-issue guidance under the flag name.
				return posterCLICoreError(err)
			}

			if asJSON {
				return renderPosterJSON(stdout, page)
			}
			return renderPosterListTable(stdout, page)
		},
	}

	cmd.SetContext(context.Background())

	f := cmd.Flags()
	f.BoolVar(&bot, "bot", false,
		"keep only posters whose bot flag is this value (--bot or --bot=false); absent means no bot filter")
	f.StringVar(&source, "source", "",
		"keep only posters of this connector instance (an instance name, never a kind)")
	f.BoolVar(&includeGone, "include-gone", true,
		"include posters known to be gone")
	f.IntVar(&k, "k", core.DefaultK, fmt.Sprintf("page size (max %d)", core.MaxK))
	f.IntVar(&maxTotal, "max-total", core.DefaultMaxTotal,
		"delivery budget across the cursor chain")
	f.StringVar(&cursor, "cursor", "",
		"resume token from a prior poster-list page (exclusive with every other flag of this command)")
	f.BoolVar(&asJSON, "json", false, "emit the page as JSON instead of a table")
	return cmd
}

// newPosterGetCmd registers `recall poster get <poster-id>` (SR-8.5).
// The positional argument is the CLI form of recall_poster_get's
// poster_id.
func newPosterGetCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var asJSON bool

	cmd := &cobra.Command{
		Use:   "get <poster-id>",
		Short: "Show one poster's record, including its name history",
		Long: "Show one poster's record: its ID, current name, every known name with the first- and " +
			"last-seen times recall observed it in use (RFC 3339 UTC), its bot and gone flags, and its " +
			"linked source identities.\n" +
			"\n" +
			"<poster-id> is <instance>:<native-id>, for example work:U0EXAMPLE01. A malformed ID is " +
			"rejected; an ID that names no poster exits non-zero with a not-found error naming it.\n" +
			"\n" +
			posterNotPrivateSentence,
		Args:          cobra.ExactArgs(1),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			stateDir, err := resolveStateDir(flags)
			if err != nil {
				return err
			}
			posterID := args[0]
			if err := core.ValidatePosterID(posterID); err != nil {
				return posterCLIValidationError(err)
			}

			warnDisabledModeStateDir(cmd.Context(), stateDir, stderr)
			rec, err := core.PosterGetStateDir(cmd.Context(), stateDir, posterID)
			if err != nil {
				// A core result, unstamped: an unknown ID surfaces the
				// core's "poster not found: <id>" verbatim under the
				// usual "recall: " prefix, as `recall annotate`'s unknown
				// item does.
				return err
			}

			if asJSON {
				return renderPosterJSON(stdout, rec)
			}
			return renderPosterRecordText(stdout, rec)
		},
	}

	cmd.SetContext(context.Background())

	cmd.Flags().BoolVar(&asJSON, "json", false, "emit the record as JSON instead of text")
	return cmd
}

// newPosterLookupCmd registers `recall poster lookup <name>` (SR-8.6).
// The positional argument is the CLI form of recall_poster_lookup's
// name.
//
// Flag surface (CLI → MCP recall_poster_lookup):
//
//	<name>          name (required without --cursor; passed raw, the
//	                core normalizes it)
//	--exact         exact (default false)
//	--k             k (default core.DefaultK, 1..core.MaxK)
//	--max-total     max_total (default core.DefaultMaxTotal, >= 1)
//	--cursor        cursor (exclusive with <name> and every flag above)
//	--json          CLI rendering only
//
// The global --state-dir flag is inherited from the root command.
func newPosterLookupCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		exact    bool
		k        int
		maxTotal int
		cursor   string
		asJSON   bool
	)

	cmd := &cobra.Command{
		Use:   "lookup <name>",
		Short: "Look up posters by name, ranked by match score",
		Long: "Look up posters by name. <name> is matched against every name each poster has ever been observed " +
			"using, after normalization: case, accents, extra whitespace and one leading @ are ignored.\n" +
			"\n" +
			"Match kinds, best first: exact (the whole name equals <name>; the only kind that scores 1), prefix, " +
			"substring, typo (1 or 2 edits, by length), phonetic (sounds alike, by Double Metaphone) and ngram " +
			"(shared character trigrams). Each poster appears once, under its best-matching name, and every poster " +
			"scoring at least 0.30 is listed, ranked by score descending, then poster ID ascending. Nothing is " +
			"picked for you: when several posters match, all of them are listed.\n" +
			"\n" +
			"--exact lists only posters with a name equal to <name> after normalization (score 1, kind exact).\n" +
			"\n" +
			fmt.Sprintf("Pages follow the shared pagination contract: --k is the page size (default %d, max %d) and ", core.DefaultK, core.MaxK) +
			fmt.Sprintf("--max-total the delivery budget across the cursor chain (default %d). ", core.DefaultMaxTotal) +
			"A page with more results prints a resume --cursor. A continuation carries only --cursor: " +
			"<name>, --exact, --k and --max-total are rejected alongside it, naming the offenders, because the " +
			"cursor carries the name, the mode, --k and --max-total of the chain (--json and --state-dir stay " +
			"allowed). A cursor resumes only a poster lookup. Each page re-ranks the current data, so a lookup " +
			"chain may skip or repeat a poster whose names change while the chain is being paged.\n" +
			"\n" +
			posterNotPrivateSentence,
		Args:          cobra.MaximumNArgs(1),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			stateDir, err := resolveStateDir(flags)
			if err != nil {
				return err
			}

			// Presence-tracked fresh parameters: a pointer only for an
			// input the operator gave, so an explicit value (--exact=false,
			// --k 0, an empty <name>) is distinct from absence. The name
			// is passed raw: the core normalizes it. Global flags never
			// enter the request, so they can never be cursor offenders.
			f := cmd.Flags()
			req := core.PosterLookupRequest{Cursor: cursor}
			if len(args) == 1 {
				name := args[0]
				req.Name = &name
			}
			if f.Changed("exact") {
				req.Exact = &exact
			}
			if f.Changed("k") {
				req.K = &k
			}
			if f.Changed("max-total") {
				req.MaxTotal = &maxTotal
			}

			// Pre-core validation through the core's exposed rules
			// (cursor exclusivity first, then <name> presence, k,
			// max-total), restated in CLI spelling and stamped
			// cli_validation.
			if err := core.ValidatePosterLookupRequest(req); err != nil {
				return posterCLIValidationError(err)
			}

			warnDisabledModeStateDir(cmd.Context(), stateDir, stderr)
			page, err := core.PosterLookupStateDir(cmd.Context(), stateDir, req)
			if err != nil {
				// BOUNDARY: everything below arrives FROM the core call
				// and stays unstamped (SR-2.2 default-deny): the
				// empty-after-normalization name, and a cursor the core
				// cannot decode — another operation's included (SR-8.8).
				return posterCLICoreError(err)
			}

			if asJSON {
				return renderPosterJSON(stdout, page)
			}
			return renderPosterLookupTable(stdout, page)
		},
	}

	cmd.SetContext(context.Background())

	f := cmd.Flags()
	f.BoolVar(&exact, "exact", false,
		"list only posters with a name equal to <name> after normalization")
	f.IntVar(&k, "k", core.DefaultK, fmt.Sprintf("page size (max %d)", core.MaxK))
	f.IntVar(&maxTotal, "max-total", core.DefaultMaxTotal,
		"delivery budget across the cursor chain")
	f.StringVar(&cursor, "cursor", "",
		"resume token from a prior poster-lookup page (exclusive with <name> and every other flag of this command)")
	f.BoolVar(&asJSON, "json", false, "emit the page as JSON instead of a table")
	return cmd
}
