package main

// `recall poster conversations <poster-id>` and `recall conversation
// members <conversation-ref>` bindings. This
// file wires the flag surface only: parse, validate through the core's
// exposed membership validation, resolve the deployment, hand off to
// core.PosterConversationsStateDir / core.ConversationMembersStateDir,
// delegate to the renderer. No visibility logic, no pagination
// arithmetic and no internal/store import (`cmd/` never imports
// internal/store).
//
// # Caller-scoped reads
//
// Membership is protected: these commands answer only within the
// caller's visible conversations (admin: all). Each invocation, after
// its own flag validation:
//
//  1. resolves the deployment (connectors.yaml, visibility.yaml and the
//     latch) with core.ResolveDeploymentStateDir, as query, fetch and
//     annotate do;
//  2. reads the admin secret through the shared loader
//     (loadAdminSecret) — which reads the secrets file only in a
//     connector deployment or under a config error, never in open mode —
//     writing its fixed message to stderr when the file is rejected or
//     the secret insecure;
//  3. writes the disabled-mode warning to stderr in disabled mode;
//  4. passes core.GatedVisibility(deployment) and the caller's
//     declaration (--principal / --principal-env) to core, which runs the
//     gate before opening the store.
//
// A refusal is core's *AccessRefusalError, returned bare: main prints
// `recall: <text>` and exits non-zero. It is unstamped, so it writes no
// invocation-log row (caller refusals are not rejections). --json emits
// the shared page struct verbatim; the table renders the same content
// with `recall query`'s trailer lines. These reads write no query_log
// row, print no request_id and consult no availability provider.
//
// # Error texts
//
// As the poster reads (poster.go): pre-core rejections in CLI spelling,
// stamped cli_validation (posterCLIValidationError); core results — a
// cursor the core cannot decode, another operation's included — stay
// unstamped (posterCLICoreError).
//
// The `conversation` parent defines no hook of its own: only the root
// has a persistent pre-run hook (persistentprerun_guard_test.go).

import (
	"context"
	"fmt"
	"io"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/core"
)

// membershipDeployment resolves the deployment a membership read runs
// under, on every invocation: steps 1 to 3 of the file comment. The
// returned deployment carries the admin secret where it is read.
func membershipDeployment(ctx context.Context, stateDir string, stderr io.Writer, readOnly ...core.StateDirReadOnly) (core.Deployment, error) {
	var mode core.StateDirReadOnly
	if len(readOnly) > 0 {
		mode = readOnly[0]
	}
	deployment, err := resolveReadDeployment(ctx, stateDir, mode)
	if err != nil {
		return core.Deployment{}, err
	}
	// this command's own read of the admin secret, before the
	// caller gate that compares it (or, under a config error, refuses).
	// Open mode reads nothing.
	deployment = loadAdminSecret(deployment, stateDir, stderr, "recall:")
	// in disabled mode every CLI read writes the fixed warning
	// line to stderr; stdout is unchanged.
	warnDisabledMode(deployment, stderr, "recall:")
	return deployment, nil
}

// membershipCallerHelp is the shared caller paragraph of both commands'
// long help: the caller gate's refusals as the CLI meets them.
const membershipCallerHelp = "Declare the caller with --principal or --principal-env. In a connector deployment " +
	"with enforcement on, an undeclared or unrecognized caller is refused, and without visibility.yaml every " +
	"caller but admin is refused with \"visibility config missing\". While a recall config file is invalid, " +
	"every caller is refused, admin included.\n"

// membershipPagingHelp is the shared pagination paragraph of both
// commands' long help; positional names the command's positional.
func membershipPagingHelp(positional string) string {
	return fmt.Sprintf("Pages follow the shared pagination contract: --k is the page size (default %d, max %d) and ", core.DefaultK, core.MaxK) +
		fmt.Sprintf("--max-total the delivery budget across the cursor chain (default %d). ", core.DefaultMaxTotal) +
		"A page with more results prints a resume --cursor. A continuation carries only --cursor: " +
		positional + ", --k and --max-total are rejected alongside it, naming the offenders, because the " +
		"cursor carries them (--json, --state-dir, --principal and --principal-env stay allowed). " +
		"A cursor resumes only the command that issued it."
}

// newPosterConversationsCmd registers `recall poster conversations
// <poster-id>`. The positional argument is the CLI form of
// recall_poster_conversations' poster_id.
//
// Flag surface (CLI → MCP recall_poster_conversations):
//
//	<poster-id>     poster_id (required without --cursor)
//	--k             k (default core.DefaultK, 1..core.MaxK)
//	--max-total     max_total (default core.DefaultMaxTotal, >= 1)
//	--cursor        cursor (exclusive with <poster-id> and every flag above)
//	--json          CLI rendering only
//
// The global --state-dir, --principal and --principal-env flags are
// inherited from the root command.
func newPosterConversationsCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		k        int
		maxTotal int
		cursor   string
		asJSON   bool
	)

	cmd := &cobra.Command{
		Use:   "conversations <poster-id>",
		Short: "List the conversations a poster is in, within the caller's visible conversations",
		Long: "List the conversations where a poster is a current member, limited to the conversations the caller " +
			"can see (admin: all). Each entry has the conversation reference, its current name, its kind, and when " +
			"recall first and last observed the membership (RFC 3339 UTC). Sorted by conversation reference " +
			"ascending (bytewise).\n" +
			"\n" +
			"<poster-id> is <instance>:<native-id>, for example work:U0EXAMPLE01. A malformed ID is rejected; an " +
			"unknown poster gives an empty page.\n" +
			"\n" +
			membershipCallerHelp +
			"\n" +
			membershipPagingHelp("<poster-id>"),
		Args:          cobra.MaximumNArgs(1),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			stateDir, readOnly, err := resolveReadStateDir(cmd.Context(), flags)
			if err != nil {
				return err
			}

			// Presence-tracked fresh parameters: a pointer only for an
			// input the operator gave. The caller declaration is
			// environment, never a cursor offender.
			f := cmd.Flags()
			req := core.PosterConversationsRequest{Cursor: cursor}
			if len(args) == 1 {
				posterID := args[0]
				req.PosterID = &posterID
			}
			if f.Changed("k") {
				req.K = &k
			}
			if f.Changed("max-total") {
				req.MaxTotal = &maxTotal
			}

			// Pre-core validation through the core's exposed rules
			// (cursor exclusivity first, then <poster-id> presence and
			// shape, k, max-total), restated in CLI spelling and stamped
			// cli_validation.
			if err := core.ValidatePosterConversationsRequest(req); err != nil {
				return posterCLIValidationError(err)
			}
			req.Caller = flags.callerDeclaration()

			deployment, err := membershipDeployment(cmd.Context(), stateDir, stderr, readOnly)
			if err != nil {
				return err
			}
			page, err := core.PosterConversationsStateDir(cmd.Context(), stateDir, req, core.GatedVisibility(deployment), readOnly)
			if err != nil {
				// BOUNDARY: everything below arrives FROM the core call
				// and stays unstamped: a caller refusal (its fixed text,
				// bare) and a cursor the core cannot decode.
				return posterCLICoreError(err)
			}

			if asJSON {
				return renderPosterJSON(stdout, page)
			}
			return renderPosterConversationsTable(stdout, page)
		},
	}

	cmd.SetContext(context.Background())

	f := cmd.Flags()
	f.IntVar(&k, "k", core.DefaultK, fmt.Sprintf("page size (max %d)", core.MaxK))
	f.IntVar(&maxTotal, "max-total", core.DefaultMaxTotal,
		"delivery budget across the cursor chain")
	f.StringVar(&cursor, "cursor", "",
		"resume token from a prior poster-conversations page (exclusive with <poster-id> and every other flag of this command)")
	f.BoolVar(&asJSON, "json", false, "emit the page as JSON instead of a table")
	return cmd
}

// newConversationCmd registers the non-runnable `conversation` parent.
// It defines no hook of its own: only the root has a persistent pre-run
// hook (persistentprerun_guard_test.go).
func newConversationCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "conversation",
		Short: "Read conversation membership, within the caller's visible conversations",
		Long: "Read conversation membership. Membership is protected: these commands answer only within " +
			"the conversations the caller can see (admin: all).",
	}
	cmd.AddCommand(newConversationMembersCmd(flags, stdout, stderr))
	return cmd
}

// newConversationMembersCmd registers `recall conversation members
// <conversation-ref>`. The positional argument is the CLI form
// of recall_conversation_members' conversation.
//
// Flag surface (CLI → MCP recall_conversation_members):
//
//	<conversation-ref>  conversation (required without --cursor)
//	--k                 k (default core.DefaultK, 1..core.MaxK)
//	--max-total         max_total (default core.DefaultMaxTotal, >= 1)
//	--humans-only       humans_only (default false)
//	--cursor            cursor (exclusive with <conversation-ref> and
//	                    every flag above)
//	--json              CLI rendering only
//
// The global --state-dir, --principal and --principal-env flags are
// inherited from the root command.
func newConversationMembersCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		k          int
		maxTotal   int
		cursor     string
		asJSON     bool
		humansOnly bool
	)

	cmd := &cobra.Command{
		Use:   "members <conversation-ref>",
		Short: "List the current members of a conversation the caller can see",
		Long: "List the current members of a conversation the caller can see (admin: any). Each entry has the " +
			"member's poster ID, current name, and bot and gone flags (true, false or null when unknown). Sorted " +
			"by poster ID ascending (bytewise). --humans-only selects known non-bots before paging and omits is_bot from JSON; the table keeps BOT.\n" +
			"\n" +
			"<conversation-ref> is <instance>:<native-conversation-id>, for example work:C0EXAMPLE01. A malformed " +
			"reference is rejected. A conversation the caller cannot see and a conversation that does not exist " +
			"both give the same empty page.\n" +
			"\n" +
			membershipCallerHelp +
			"\n" +
			membershipPagingHelp("<conversation-ref>") + "\n--humans-only (including =false) cannot accompany a cursor; the cursor keeps the filter.",
		Args:          cobra.MaximumNArgs(1),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			stateDir, readOnly, err := resolveReadStateDir(cmd.Context(), flags)
			if err != nil {
				return err
			}

			f := cmd.Flags()
			req := core.ConversationMembersRequest{Cursor: cursor}
			if len(args) == 1 {
				ref := args[0]
				req.Conversation = &ref
			}
			if f.Changed("k") {
				req.K = &k
			}
			if f.Changed("max-total") {
				req.MaxTotal = &maxTotal
			}

			if f.Changed("humans-only") {
				req.HumansOnly = &humansOnly
			}

			if err := core.ValidateConversationMembersRequest(req); err != nil {
				return posterCLIValidationError(err)
			}
			req.Caller = flags.callerDeclaration()

			deployment, err := membershipDeployment(cmd.Context(), stateDir, stderr, readOnly)
			if err != nil {
				return err
			}
			page, err := core.ConversationMembersStateDir(cmd.Context(), stateDir, req, core.GatedVisibility(deployment), readOnly)
			if err != nil {
				return posterCLICoreError(err)
			}

			if asJSON {
				return renderPosterJSON(stdout, page)
			}
			return renderConversationMembersTable(stdout, page)
		},
	}

	cmd.SetContext(context.Background())

	f := cmd.Flags()
	f.IntVar(&k, "k", core.DefaultK, fmt.Sprintf("page size (max %d)", core.MaxK))
	f.IntVar(&maxTotal, "max-total", core.DefaultMaxTotal,
		"delivery budget across the cursor chain")
	f.StringVar(&cursor, "cursor", "",
		"resume token from a prior conversation-members page (exclusive with <conversation-ref> and every other flag of this command)")
	f.BoolVar(&humansOnly, "humans-only", false, "list only members known not to be bots; omit is_bot from JSON")
	f.BoolVar(&asJSON, "json", false, "emit the page as JSON instead of a table")
	return cmd
}
