package main

// `recall topic` group and its subcommands (SR-14.1, SR-14.2, SR-4.2,
// SR-7.1 to SR-7.4, SR-1.1, SR-13.3). Design: docs/architecture/topics.md.
//
// This file is a binding: it parses, calls core and renders. It checks no
// identity, emptiness or well-formedness; every rule from tier 2 down is
// core's (internal/core topics_*.go), and cmd/recall reaches core only
// through its state-directory forms, never internal/store.
//
// # Call order of a one-shot Topic call
//
// After tier 1 (cobra and pflag parsing with the fixed texts below, the
// positional count, the refusal of a --state-dir given empty and the
// caller-flag rules), every Topic subcommand runs, stopping at the first
// error:
//
//  1. resolve the state directory;
//  2. load topics.yaml (config.ReadTopicsConfig) on every call: an invalid
//     file is its typed error, unwrapped, printed as `recall: <line>`,
//     with nothing else read or opened (SR-4.2);
//  3. resolve RECALL_QUERY_LOG (config.ResolveQueryLogging): an invalid
//     value is its existing message; pass the resolved switch and stderr
//     to core for shared Topic query logging;
//     (add and remove: between steps 3 and 4 they read --values-file, see below);
//  4. tier 2: resolve the deployment read-only
//     (core.ResolveTopicDeploymentStateDir), which never sets the
//     enforcement latch and never opens the database for writing;
//  5. load the admin secret (loadAdminSecret, adminsecret.go);
//  6. the operation's state-directory form in core (tiers 3 and on);
//  7. render: --json prints core.EncodeTopicResult's bytes plus one
//     newline; otherwise a table aligned as render.go's tables are.
//
// # Add's value input
//
// `recall topic add <key> [<value>...]` feeds core's value accumulator
// (core.TopicValueInput) with the positionals after the key, then the
// content of --values-file <path> (- is standard input), streamed in
// chunks and split on U+0000, with one trailing U+0000 dropped: empty
// content adds nothing, content with no U+0000 is one item, a lone U+0000
// is one empty item. The binding never holds the whole input and checks
// neither emptiness nor sizes; positions, the per-call limit (counted past
// 1,048,576 bytes to the true total) and every value rule are core's. The
// file is read after steps 2 and 3 and before tier 2, so an unreadable
// file (topicValuesFileUnreadable, which names the flag and never the path
// or any content) is reported after an invalid topics.yaml or
// RECALL_QUERY_LOG and before tier 2. No signal handler is installed: a
// killed add leaves its lease to expire.
//
// Every error from step 1 on is unstamped, so it carries no rejection
// class and the funnel writes no invocation_log row for it (SR-13.3).
// Errors print `recall: <text>` on stderr, exit 1 and put nothing on
// stdout (cobra's usage block is silenced).
//
// # Secrets reader, and no warning
//
// A Topic command is a secrets-file reader on every invocation in a
// connector deployment and under a config error, and reads nothing in
// open mode (core.Deployment.LoadAdminSecret returns an open deployment
// unchanged). A rejected or insecure secret writes its one fixed line,
// which is then the call's first stderr line, and admin stays disabled;
// stdout and the exit code are what they would be without it. Topic
// commands never write the disabled-mode warning (core.DisabledModeWarning)
// and never consult the message availability gate or the ingest gate.
//
// # Tier 1: fixed parse texts (SR-7.4)
//
// No Topic error text holds an argv token. The group's flag-error hook
// (topicFlagError) replaces pflag's prose, chosen by pflag's typed errors,
// with fixed texts naming the command, the flag where one is involved
// (the defined flag's name, recall's own text) and the problem class:
//
//	topic usage: unknown flag; a value that begins with "-" goes after "--"
//	topic usage: flag --owner needs a value
//	topic usage: invalid value for flag --json
//	topic list: invalid value for flag --k
//	topic usage: cannot parse the flags
//
// The hook keeps the root hook's duties: it records the flag error on
// the per-invocation marker and stamps the error cli_parse. Every Topic
// command takes zero positionals at parse time (add takes any number), and a
// command's maximum (zero for usage) is enforced as `<command>: too many arguments`. A
// stray name under the group is `topic: unknown subcommand (want one of:
// <names>)`, also cli_parse, whether the parse otherwise succeeded or met
// a flag error after the name. `recall topic` with no arguments prints
// the group help and exits 0.
//
// # Rejection records
//
// The group carries topicCommandAnnotation, read as data by the CLI
// rejection funnel: a rejection of any command in the subtree is recorded
// by the Topic keep-rule (topicRejectionArgs, principal.go), which keeps
// only recall's own names.
//
// # Where later operations join
//
// Each operation Epic adds its constructor to topicSubcommands at its
// place in SR-7.4's order (add, remove, delete, get, search, list, usage,
// alias-add, alias-remove, merge, owners), so the unknown-subcommand text
// names it there; its description and refusal texts come from core.
// Examples use placeholders only (owner work:U0EXAMPLE01).

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
)

// topicCommandAnnotation marks the `recall topic` group, and so its whole
// subtree, as Topic commands, whose rejections the funnel records by the
// Topic keep-rule (rejectionRowInput, principal.go).
const topicCommandAnnotation = "recall/topic"

// isTopicCommand reports whether cmd or an ancestor carries
// topicCommandAnnotation. A nil cmd is not a Topic command.
func isTopicCommand(cmd *cobra.Command) bool {
	for c := cmd; c != nil; c = c.Parent() {
		if _, ok := c.Annotations[topicCommandAnnotation]; ok {
			return true
		}
	}
	return false
}

// The Topic flag names, without the leading dashes.
const (
	topicOwnerFlagName  = "owner"
	topicIntentFlagName = "intent"
	topicJSONFlagName   = "json"

	// The paging flags get, list and owners share.
	topicKFlagName        = "k"
	topicMaxTotalFlagName = "max-total"
	topicCursorFlagName   = "cursor"

	// search's own flags.
	topicKeyFlagName  = "key"
	topicModeFlagName = "mode"

	// topicValuesFileFlagName is add's --values-file flag.
	topicValuesFileFlagName = "values-file"

	// topicAliasesFileFlagName is alias-add's and alias-remove's
	// --aliases-file flag.
	topicAliasesFileFlagName = "aliases-file"
)

// topicUnknownFlagClass is the problem class of an undefined flag, worded
// as SR-7.4 gives it.
const topicUnknownFlagClass = `unknown flag; a value that begins with "-" goes after "--"`

// newTopicCmd registers the `recall topic` group. marker is the
// invocation's marker (buildRootCmd), which the group's flag-error hook
// sets as the root hook does. The group runs only to print its help or to
// refuse a stray name; it defines no persistent pre-run hook
// (persistentprerun_guard_test.go), no admin-gate annotation, and accepts
// the caller flags.
func newTopicCmd(flags *rootFlags, marker *invocationMarker, stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:           "topic",
		Short:         core.TopicGroupShort,
		Long:          core.TopicGroupHelp,
		Args:          topicGroupArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		Annotations:   map[string]string{topicCommandAnnotation: ""},
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	cmd.SetFlagErrorFunc(func(c *cobra.Command, err error) error {
		if errors.Is(err, pflag.ErrHelp) {
			return err
		}
		marker.flagError = true
		return &rejectionError{class: core.RejectionCLIParse, err: topicFlagError(c, err)}
	})
	for _, sub := range topicSubcommands(flags, stdout, stderr) {
		cmd.AddCommand(sub)
	}
	return cmd
}

// topicSubcommands returns the group's subcommands, in SR-7.4's order.
// Each operation Epic inserts its constructor at its place.
func topicSubcommands(flags *rootFlags, stdout, stderr io.Writer) []*cobra.Command {
	return []*cobra.Command{
		newTopicAddCmd(flags, stdout, stderr),
		newTopicRemoveCmd(flags, stdout, stderr),
		newTopicDeleteCmd(flags, stdout, stderr),
		newTopicGetCmd(flags, stdout, stderr),
		newTopicSearchCmd(flags, stdout, stderr),
		newTopicListCmd(flags, stdout, stderr),
		newTopicUsageCmd(flags, stdout, stderr),
		newTopicAliasAddCmd(flags, stdout, stderr),
		newTopicAliasRemoveCmd(flags, stdout, stderr),
		newTopicMergeCmd(flags, stdout, stderr),
		newTopicOwnersCmd(flags, stdout, stderr),
	}
}

// topicSubcommandOrder is SR-7.4's order of the Topic subcommands: the
// order the unknown-subcommand text names the registered ones in,
// whatever order cobra keeps them in.
var topicSubcommandOrder = []string{
	"add", "remove", "delete", "get", "search", "list", "usage",
	"alias-add", "alias-remove", "merge", "owners",
}

// topicCommandName is cmd's path below the root, for example
// "topic usage": the command named in every fixed tier-1 text.
func topicCommandName(cmd *cobra.Command) string {
	return strings.TrimPrefix(cmd.CommandPath(), cmd.Root().Name()+" ")
}

// topicUnknownSubcommandError is the group's fixed refusal of a stray
// name. It names the subcommands registered on the group, in SR-7.4's
// order (topicSubcommandOrder), and never the name given.
func topicUnknownSubcommandError(group *cobra.Command) error {
	registered := map[string]bool{}
	for _, sub := range group.Commands() {
		registered[sub.Name()] = true
	}
	var names []string
	for _, name := range topicSubcommandOrder {
		if registered[name] {
			names = append(names, name)
		}
	}
	return fmt.Errorf("%s: unknown subcommand (want one of: %s)",
		topicCommandName(group), strings.Join(names, ", "))
}

// topicGroupArgs is the group's positional rule: no positional, since a
// recognized subcommand is resolved before it runs. A stray name gets the
// fixed unknown-subcommand text. The rule runs before the root's
// persistent pre-run, so the rejection classifies cli_parse.
func topicGroupArgs(cmd *cobra.Command, args []string) error {
	if len(args) > 0 {
		return topicUnknownSubcommandError(cmd)
	}
	return nil
}

// topicMaxArgs is a Topic subcommand's positional rule: at most n
// positionals, and the fixed `<command>: too many arguments` text beyond
// them. It runs before the root's persistent pre-run, so the rejection
// classifies cli_parse.
func topicMaxArgs(n int) cobra.PositionalArgs {
	return func(cmd *cobra.Command, args []string) error {
		if len(args) > n {
			return fmt.Errorf("%s: too many arguments", topicCommandName(cmd))
		}
		return nil
	}
}

// topicFlagError maps a pflag parse failure on a Topic command to its
// fixed text, by pflag's typed errors and never their prose. On the group
// itself, a positional read before the failure is a stray name, so the
// unknown-subcommand text is reported instead.
func topicFlagError(c *cobra.Command, err error) error {
	name := topicCommandName(c)
	if c.HasSubCommands() && len(c.Flags().Args()) > 0 {
		return topicUnknownSubcommandError(c)
	}
	var (
		notExist      *pflag.NotExistError
		valueRequired *pflag.ValueRequiredError
		invalidValue  *pflag.InvalidValueError
	)
	switch {
	case errors.As(err, &notExist):
		return fmt.Errorf("%s: %s", name, topicUnknownFlagClass)
	case errors.As(err, &valueRequired) && valueRequired.GetFlag() != nil:
		return fmt.Errorf("%s: flag --%s needs a value", name, valueRequired.GetFlag().Name)
	case errors.As(err, &invalidValue) && invalidValue.GetFlag() != nil:
		return fmt.Errorf("%s: invalid value for flag --%s", name, invalidValue.GetFlag().Name)
	default:
		return fmt.Errorf("%s: cannot parse the flags", name)
	}
}

// topicValuesFileUnreadable is the one fixed text for a --values-file that
// cannot be opened or read (SR-7.1). It names the flag only: never the
// path, whether it was "-", or any content.
const topicValuesFileUnreadable = "topic add: --values-file: cannot read the input"

// topicRemoveValuesFileUnreadable is the same fixed text for remove.
const topicRemoveValuesFileUnreadable = "topic remove: --values-file: cannot read the input"

// topicAliasAddFileUnreadable and topicAliasRemoveFileUnreadable are the same
// fixed text for alias-add and alias-remove: the flag only, never the path.
const (
	topicAliasAddFileUnreadable    = "topic alias-add: --aliases-file: cannot read the input"
	topicAliasRemoveFileUnreadable = "topic alias-remove: --aliases-file: cannot read the input"
)

// topicValuesChunk is the read size of a streamed values input.
const topicValuesChunk = 32 * 1024

// newTopicAddCmd registers `recall topic add <key> [<value>...]` (SR-5.1).
//
// Flag surface (CLI → MCP recall_topic_add):
//
//	<key>            key (the first positional; supplied whenever given,
//	                 the empty string included)
//	<value>...       values (the positionals after the key), then the items
//	                 of --values-file, one 0-based list
//	--values-file    values (a path, or - for standard input; items are
//	                 separated by U+0000)
//	--owner          owner (admin only; supplied whenever given)
//	--intent         intent (supplied whenever given; no effect)
//	--json           CLI rendering only
//
// The global --state-dir, --principal and --principal-env flags are
// inherited from the root command.
func newTopicAddCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		owner      string
		intent     string
		valuesFile string
		asJSON     bool
	)

	cmd := &cobra.Command{
		Use:           "add <key> [<value>...]",
		Short:         core.TopicAddShort,
		Long:          core.TopicAddDescription(),
		Args:          cobra.ArbitraryArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			f := cmd.Flags()
			req := core.TopicAddRequest{
				TopicRequest: core.TopicRequest{
					Caller:         flags.callerDeclaration(),
					Owner:          owner,
					OwnerSupplied:  f.Changed(topicOwnerFlagName),
					Intent:         intent,
					IntentSupplied: f.Changed(topicIntentFlagName),
				},
				Values: &core.TopicValueInput{},
			}
			if len(args) > 0 {
				req.Key, req.KeySupplied = args[0], true
				for _, v := range args[1:] {
					req.Values.AddItem([]byte(v))
				}
			}
			stateDir, cfg, dep, loggingEnabled, err := topicPrepareReading(ctx, flags, stderr, func() error {
				if !f.Changed(topicValuesFileFlagName) {
					return nil
				}
				return feedTopicValuesFile(req.Values, valuesFile, cmd.InOrStdin())
			})
			if err != nil {
				return err
			}
			res, err := core.TopicAddStateDir(ctx, stateDir, req,
				core.WithTopicsConfig(cfg), core.WithTopicDeployment(dep),
				core.WithTopicQueryLogging(loggingEnabled), core.WithTopicQueryLogDiagnostics(stderr), core.WithTopicSurface(core.SurfaceCLI))
			if err != nil {
				return err
			}
			if asJSON {
				return renderTopicJSON(stdout, res)
			}
			return renderTopicAddTable(stdout, res)
		},
	}

	cmd.SetContext(context.Background())

	f := cmd.Flags()
	f.StringVar(&owner, topicOwnerFlagName, "",
		"admin only, and then required: the bot whose Topics to add to (a poster ID)")
	f.StringVar(&intent, topicIntentFlagName, "",
		"why the call is made (no effect on the result)")
	f.StringVar(&valuesFile, topicValuesFileFlagName, "",
		"read values from this file, separated by U+0000 (- for standard input)")
	f.BoolVar(&asJSON, topicJSONFlagName, false, "emit the result as JSON instead of a table")
	return cmd
}

// newTopicRemoveCmd registers `recall topic remove <key> [<value>...]`
// (SR-5.1, SR-14.2). Its flags are add's; the value input is add's reader and
// counting, and the call is core's state-directory form. The one-shot CLI does
// no clean-up beyond its own calls (SR-8.4).
//
// Flag surface (CLI → MCP recall_topic_remove):
//
//	<key>            key (the first positional; supplied whenever given)
//	<value>...       values (the positionals after the key), then the items
//	                 of --values-file, one 0-based list
//	--values-file    values (a path, or - for standard input)
//	--owner          owner (admin only; supplied whenever given)
//	--intent         intent (supplied whenever given; no effect)
//	--json           CLI rendering only
func newTopicRemoveCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		owner      string
		intent     string
		valuesFile string
		asJSON     bool
	)

	cmd := &cobra.Command{
		Use:           "remove <key> [<value>...]",
		Short:         core.TopicRemoveShort,
		Long:          core.TopicRemoveDescription(),
		Args:          cobra.ArbitraryArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			f := cmd.Flags()
			req := core.TopicRemoveRequest{
				TopicRequest: core.TopicRequest{
					Caller:         flags.callerDeclaration(),
					Owner:          owner,
					OwnerSupplied:  f.Changed(topicOwnerFlagName),
					Intent:         intent,
					IntentSupplied: f.Changed(topicIntentFlagName),
				},
				Values: &core.TopicValueInput{},
			}
			if len(args) > 0 {
				req.Key, req.KeySupplied = args[0], true
				for _, v := range args[1:] {
					req.Values.AddItem([]byte(v))
				}
			}
			stateDir, cfg, dep, loggingEnabled, err := topicPrepareReading(ctx, flags, stderr, func() error {
				if !f.Changed(topicValuesFileFlagName) {
					return nil
				}
				return feedTopicValuesFileAs(req.Values, valuesFile, cmd.InOrStdin(), topicRemoveValuesFileUnreadable)
			})
			if err != nil {
				return err
			}
			res, err := core.TopicRemoveStateDir(ctx, stateDir, req,
				core.WithTopicsConfig(cfg), core.WithTopicDeployment(dep),
				core.WithTopicQueryLogging(loggingEnabled), core.WithTopicQueryLogDiagnostics(stderr), core.WithTopicSurface(core.SurfaceCLI))
			if err != nil {
				return err
			}
			if asJSON {
				return renderTopicJSON(stdout, res)
			}
			return renderTopicRemoveTable(stdout, res)
		},
	}

	cmd.SetContext(context.Background())

	f := cmd.Flags()
	f.StringVar(&owner, topicOwnerFlagName, "",
		"admin only, and then required: the bot whose Topic to remove from (a poster ID)")
	f.StringVar(&intent, topicIntentFlagName, "",
		"why the call is made (no effect on the result)")
	f.StringVar(&valuesFile, topicValuesFileFlagName, "",
		"read values from this file, separated by U+0000 (- for standard input)")
	f.BoolVar(&asJSON, topicJSONFlagName, false, "emit the result as JSON instead of a table")
	return cmd
}

// newTopicDeleteCmd registers `recall topic delete <key>` (SR-5.1, SR-14.2).
//
// Flag surface (CLI → MCP recall_topic_delete):
//
//	<key>      key (the one positional; supplied whenever given)
//	--owner    owner (admin only; supplied whenever given)
//	--intent   intent (supplied whenever given; no effect)
//	--json     CLI rendering only
func newTopicDeleteCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		owner  string
		intent string
		asJSON bool
	)

	cmd := &cobra.Command{
		Use:           "delete <key>",
		Short:         core.TopicDeleteShort,
		Long:          core.TopicDeleteDescription(),
		Args:          topicMaxArgs(1),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			stateDir, cfg, dep, loggingEnabled, err := topicPrepare(ctx, flags, stderr)
			if err != nil {
				return err
			}
			f := cmd.Flags()
			req := core.TopicDeleteRequest{
				TopicRequest: core.TopicRequest{
					Caller:         flags.callerDeclaration(),
					Owner:          owner,
					OwnerSupplied:  f.Changed(topicOwnerFlagName),
					Intent:         intent,
					IntentSupplied: f.Changed(topicIntentFlagName),
				},
			}
			if len(args) > 0 {
				req.Key, req.KeySupplied = args[0], true
			}
			res, err := core.TopicDeleteStateDir(ctx, stateDir, req,
				core.WithTopicsConfig(cfg), core.WithTopicDeployment(dep),
				core.WithTopicQueryLogging(loggingEnabled), core.WithTopicQueryLogDiagnostics(stderr), core.WithTopicSurface(core.SurfaceCLI))
			if err != nil {
				return err
			}
			if asJSON {
				return renderTopicJSON(stdout, res)
			}
			return renderTopicDeleteTable(stdout, res)
		},
	}

	cmd.SetContext(context.Background())

	f := cmd.Flags()
	f.StringVar(&owner, topicOwnerFlagName, "",
		"admin only, and then required: the bot whose Topic to delete (a poster ID)")
	f.StringVar(&intent, topicIntentFlagName, "",
		"why the call is made (no effect on the result)")
	f.BoolVar(&asJSON, topicJSONFlagName, false, "emit the result as JSON instead of a table")
	return cmd
}

// topicAliasRequest builds an alias command's request: the key (the first
// positional), then the positionals after it as the items of a fresh
// alias-mode accumulator.
func topicAliasRequest(flags *rootFlags, f *pflag.FlagSet, owner, intent string, args []string) (core.TopicRequest, string, bool, *core.TopicValueInput) {
	tr := core.TopicRequest{
		Caller:         flags.callerDeclaration(),
		Owner:          owner,
		OwnerSupplied:  f.Changed(topicOwnerFlagName),
		Intent:         intent,
		IntentSupplied: f.Changed(topicIntentFlagName),
	}
	in := core.NewTopicAliasInput()
	if len(args) == 0 {
		return tr, "", false, in
	}
	for _, a := range args[1:] {
		in.AddItem([]byte(a))
	}
	return tr, args[0], true, in
}

// newTopicAliasAddCmd registers `recall topic alias-add <key> [<alias>...]`
// (SR-5.1, SR-14.2). Its input is add's reader and counting, into the
// accumulator's alias mode, and the call is core's state-directory form.
//
// Flag surface (CLI -> MCP recall_topic_alias_add):
//
//	<key>            key (the first positional; supplied whenever given)
//	<alias>...       aliases (the positionals after the key), then the items
//	                 of --aliases-file, one 0-based list
//	--aliases-file   aliases (a path, or - for standard input)
//	--owner          owner (admin only; supplied whenever given)
//	--intent         intent (supplied whenever given; no effect)
//	--json           CLI rendering only
func newTopicAliasAddCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		owner       string
		intent      string
		aliasesFile string
		asJSON      bool
	)

	cmd := &cobra.Command{
		Use:           "alias-add <key> [<alias>...]",
		Short:         core.TopicAliasAddShort,
		Long:          core.TopicAliasAddDescription(),
		Args:          cobra.ArbitraryArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			f := cmd.Flags()
			var req core.TopicAliasAddRequest
			req.TopicRequest, req.Key, req.KeySupplied, req.Aliases = topicAliasRequest(flags, f, owner, intent, args)
			req.AliasesSupplied = len(args) > 1 || f.Changed(topicAliasesFileFlagName)
			stateDir, cfg, dep, loggingEnabled, err := topicPrepareReading(ctx, flags, stderr, func() error {
				if !f.Changed(topicAliasesFileFlagName) {
					return nil
				}
				return feedTopicValuesFileAs(req.Aliases, aliasesFile, cmd.InOrStdin(), topicAliasAddFileUnreadable)
			})
			if err != nil {
				return err
			}
			res, err := core.TopicAliasAddStateDir(ctx, stateDir, req,
				core.WithTopicsConfig(cfg), core.WithTopicDeployment(dep),
				core.WithTopicQueryLogging(loggingEnabled), core.WithTopicQueryLogDiagnostics(stderr), core.WithTopicSurface(core.SurfaceCLI))
			if err != nil {
				return err
			}
			if asJSON {
				return renderTopicJSON(stdout, res)
			}
			return renderTopicAliasTable(stdout, res.Found, res.Outcomes)
		},
	}

	cmd.SetContext(context.Background())

	f := cmd.Flags()
	f.StringVar(&owner, topicOwnerFlagName, "",
		"admin only, and then required: the bot whose Topic to add aliases to (a poster ID)")
	f.StringVar(&intent, topicIntentFlagName, "",
		"why the call is made (no effect on the result)")
	f.StringVar(&aliasesFile, topicAliasesFileFlagName, "",
		"read aliases from this file, separated by U+0000 (- for standard input)")
	f.BoolVar(&asJSON, topicJSONFlagName, false, "emit the result as JSON instead of a table")
	return cmd
}

// newTopicAliasRemoveCmd registers `recall topic alias-remove <key>
// [<alias>...]` (SR-5.1, SR-14.2). Its flags and input are alias-add's.
//
// Flag surface (CLI -> MCP recall_topic_alias_remove): as alias-add's, with
// the keys to remove as the aliases.
func newTopicAliasRemoveCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		owner       string
		intent      string
		aliasesFile string
		asJSON      bool
	)

	cmd := &cobra.Command{
		Use:           "alias-remove <key> [<alias>...]",
		Short:         core.TopicAliasRemoveShort,
		Long:          core.TopicAliasRemoveDescription(),
		Args:          cobra.ArbitraryArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			f := cmd.Flags()
			var req core.TopicAliasRemoveRequest
			req.TopicRequest, req.Key, req.KeySupplied, req.Aliases = topicAliasRequest(flags, f, owner, intent, args)
			req.AliasesSupplied = len(args) > 1 || f.Changed(topicAliasesFileFlagName)
			stateDir, cfg, dep, loggingEnabled, err := topicPrepareReading(ctx, flags, stderr, func() error {
				if !f.Changed(topicAliasesFileFlagName) {
					return nil
				}
				return feedTopicValuesFileAs(req.Aliases, aliasesFile, cmd.InOrStdin(), topicAliasRemoveFileUnreadable)
			})
			if err != nil {
				return err
			}
			res, err := core.TopicAliasRemoveStateDir(ctx, stateDir, req,
				core.WithTopicsConfig(cfg), core.WithTopicDeployment(dep),
				core.WithTopicQueryLogging(loggingEnabled), core.WithTopicQueryLogDiagnostics(stderr), core.WithTopicSurface(core.SurfaceCLI))
			if err != nil {
				return err
			}
			if asJSON {
				return renderTopicJSON(stdout, res)
			}
			return renderTopicAliasTable(stdout, res.Found, res.Outcomes)
		},
	}

	cmd.SetContext(context.Background())

	f := cmd.Flags()
	f.StringVar(&owner, topicOwnerFlagName, "",
		"admin only, and then required: the bot whose Topic to remove keys from (a poster ID)")
	f.StringVar(&intent, topicIntentFlagName, "",
		"why the call is made (no effect on the result)")
	f.StringVar(&aliasesFile, topicAliasesFileFlagName, "",
		"read keys from this file, separated by U+0000 (- for standard input)")
	f.BoolVar(&asJSON, topicJSONFlagName, false, "emit the result as JSON instead of a table")
	return cmd
}

// renderTopicAliasTable writes the alias-add and alias-remove table: the line
// `found: yes|no`, then columns POSITION and OUTCOME with one row per call
// position (no rows when the Topic was not found).
func renderTopicAliasTable(w io.Writer, found bool, outcomes []string) error {
	if _, err := fmt.Fprintf(w, "found: %s\n", topicYesNo(found)); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "POSITION\tOUTCOME"); err != nil {
		return err
	}
	for i, o := range outcomes {
		if _, err := fmt.Fprintf(tw, "%d\t%s\n", i, o); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// feedTopicValuesFile streams the content of path (or stdin when path is
// "-") into in, split on U+0000 with one trailing U+0000 dropped (see the
// file comment). Any open or read failure is topicValuesFileUnreadable.
// Only one chunk is held at a time.
func feedTopicValuesFile(in *core.TopicValueInput, path string, stdin io.Reader) error {
	return feedTopicValuesFileAs(in, path, stdin, topicValuesFileUnreadable)
}

// feedTopicValuesFileAs is feedTopicValuesFile with the command's own fixed
// unreadable-input text.
func feedTopicValuesFileAs(in *core.TopicValueInput, path string, stdin io.Reader, unreadable string) error {
	r := stdin
	if path != "-" {
		f, err := os.Open(path)
		if err != nil {
			return errors.New(unreadable)
		}
		defer func() { _ = f.Close() }()
		r = f
	}
	buf := make([]byte, topicValuesChunk)
	inItem := false // an item has begun and not yet ended
	for {
		n, err := r.Read(buf)
		for chunk := buf[:n]; len(chunk) > 0; {
			end := bytes.IndexByte(chunk, 0)
			seg := chunk
			if end >= 0 {
				seg = chunk[:end]
			}
			if !inItem {
				in.BeginItem()
				inItem = true
			}
			if len(seg) > 0 {
				in.Write(seg)
			}
			if end < 0 {
				break
			}
			in.EndItem()
			inItem = false
			chunk = chunk[end+1:]
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return errors.New(unreadable)
		}
	}
	if inItem {
		in.EndItem()
	}
	return nil
}

// renderTopicAddTable writes the add table: a line `created: yes` or
// `created: no`, then columns POSITION and OUTCOME with one row per call
// position, aligned as render.go's tables are.
func renderTopicAddTable(w io.Writer, res core.TopicAddResult) error {
	created := "no"
	if res.Created {
		created = "yes"
	}
	if _, err := fmt.Fprintf(w, "created: %s\n", created); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "POSITION\tOUTCOME"); err != nil {
		return err
	}
	for i, o := range res.Outcomes {
		if _, err := fmt.Fprintf(tw, "%d\t%s\n", i, o); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// topicYesNo is the yes/no word of the remove and delete lines.
func topicYesNo(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

// renderTopicRemoveTable writes the remove table: the lines `found: yes|no`
// and `deleted: yes|no`, then columns POSITION and OUTCOME with one row per
// call position.
func renderTopicRemoveTable(w io.Writer, res core.TopicRemoveResult) error {
	if _, err := fmt.Fprintf(w, "found: %s\ndeleted: %s\n", topicYesNo(res.Found), topicYesNo(res.Deleted)); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "POSITION\tOUTCOME"); err != nil {
		return err
	}
	for i, o := range res.Outcomes {
		if _, err := fmt.Fprintf(tw, "%d\t%s\n", i, o); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// renderTopicDeleteTable writes the delete table: the lines `found: yes|no`
// and `values removed: <n>`.
func renderTopicDeleteTable(w io.Writer, res core.TopicDeleteResult) error {
	_, err := fmt.Fprintf(w, "found: %s\nvalues removed: %d\n", topicYesNo(res.Found), res.ValuesRemoved)
	return err
}

// newTopicMergeCmd registers `recall topic merge <into-key> <from-key>`.
// Missing positionals and supplied empty strings reach core with distinct
// presence flags; the binding enforces only the two-argument maximum.
func newTopicMergeCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		owner  string
		intent string
		asJSON bool
	)
	cmd := &cobra.Command{
		Use:           "merge <into-key> <from-key>",
		Short:         core.TopicMergeShort,
		Long:          core.TopicMergeDescription(),
		Args:          topicMaxArgs(2),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			stateDir, cfg, dep, loggingEnabled, err := topicPrepare(ctx, flags, stderr)
			if err != nil {
				return err
			}
			f := cmd.Flags()
			req := core.TopicMergeRequest{
				TopicRequest: core.TopicRequest{
					Caller:         flags.callerDeclaration(),
					Owner:          owner,
					OwnerSupplied:  f.Changed(topicOwnerFlagName),
					Intent:         intent,
					IntentSupplied: f.Changed(topicIntentFlagName),
				},
			}
			if len(args) > 0 {
				req.IntoKey, req.IntoKeySupplied = args[0], true
			}
			if len(args) > 1 {
				req.FromKey, req.FromKeySupplied = args[1], true
			}
			res, err := core.TopicMergeStateDir(ctx, stateDir, req,
				core.WithTopicsConfig(cfg), core.WithTopicDeployment(dep),
				core.WithTopicQueryLogging(loggingEnabled), core.WithTopicQueryLogDiagnostics(stderr), core.WithTopicSurface(core.SurfaceCLI))
			if err != nil {
				return err
			}
			if asJSON {
				return renderTopicJSON(stdout, res)
			}
			return renderTopicMergeTable(stdout, res)
		},
	}
	cmd.SetContext(context.Background())
	f := cmd.Flags()
	f.StringVar(&owner, topicOwnerFlagName, "",
		"admin only, and then required: the bot whose Topics to merge (a poster ID)")
	f.StringVar(&intent, topicIntentFlagName, "",
		"why the call is made (no effect on the result)")
	f.BoolVar(&asJSON, topicJSONFlagName, false, "emit the result as JSON instead of a table")
	return cmd
}

// renderTopicMergeTable writes the outcome, the missing parameter only for
// not_found, and all three counts. No submitted key is rendered.
func renderTopicMergeTable(w io.Writer, res core.TopicMergeResult) error {
	if _, err := fmt.Fprintf(w, "outcome: %s\n", res.Outcome); err != nil {
		return err
	}
	if res.Outcome == core.TopicOutcomeNotFound {
		if _, err := fmt.Fprintf(w, "missing: %s\n", res.Missing); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintf(w, "values moved: %d\nvalues collapsed: %d\nkeys moved: %d\n",
		res.ValuesMoved, res.ValuesCollapsed, res.KeysMoved)
	return err
}

// newTopicUsageCmd registers `recall topic usage` (SR-5.9).
//
// Flag surface (CLI → MCP recall_topic_usage):
//
//	--owner   owner (admin only; supplied whenever given, --owner "" and
//	          --owner= included)
//	--intent  intent (supplied whenever given; no effect)
//	--json    CLI rendering only
//
// The global --state-dir, --principal and --principal-env flags are
// inherited from the root command.
func newTopicUsageCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		owner  string
		intent string
		asJSON bool
	)

	cmd := &cobra.Command{
		Use:           "usage",
		Short:         core.TopicUsageShort,
		Long:          core.TopicUsageDescription,
		Args:          topicMaxArgs(0),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			stateDir, cfg, dep, loggingEnabled, err := topicPrepare(ctx, flags, stderr)
			if err != nil {
				return err
			}
			f := cmd.Flags()
			req := core.TopicRequest{
				Caller:         flags.callerDeclaration(),
				Owner:          owner,
				OwnerSupplied:  f.Changed(topicOwnerFlagName),
				Intent:         intent,
				IntentSupplied: f.Changed(topicIntentFlagName),
			}
			res, err := core.TopicUsageStateDir(ctx, stateDir, req,
				core.WithTopicsConfig(cfg), core.WithTopicDeployment(dep),
				core.WithTopicQueryLogging(loggingEnabled), core.WithTopicQueryLogDiagnostics(stderr), core.WithTopicSurface(core.SurfaceCLI))
			if err != nil {
				return err
			}
			if asJSON {
				return renderTopicJSON(stdout, res)
			}
			return renderTopicUsageTable(stdout, res)
		},
	}

	cmd.SetContext(context.Background())

	f := cmd.Flags()
	f.StringVar(&owner, topicOwnerFlagName, "",
		"admin only, and then required: the bot whose usage to show (a poster ID)")
	f.StringVar(&intent, topicIntentFlagName, "",
		"why the call is made (no effect on the result)")
	f.BoolVar(&asJSON, topicJSONFlagName, false, "emit the result as JSON instead of a table")
	return cmd
}

// topicPrepare runs steps 1 to 5 of a one-shot Topic call (see the file
// comment): the state directory, topics.yaml, RECALL_QUERY_LOG, the
// read-only deployment resolution (tier 2) and the admin secret, in that
// order, returning the resolved query-log switch or the first error unwrapped.
func topicPrepare(ctx context.Context, flags *rootFlags, stderr io.Writer) (string, config.TopicsConfig, core.Deployment, bool, error) {
	return topicPrepareReading(ctx, flags, stderr, nil)
}

// topicPrepareReading is topicPrepare with a step between RECALL_QUERY_LOG
// and tier 2: read, when not nil, runs there and its error is returned
// unwrapped (add reads --values-file in it).
func topicPrepareReading(ctx context.Context, flags *rootFlags, stderr io.Writer, read func() error) (string, config.TopicsConfig, core.Deployment, bool, error) {
	stateDir, err := resolveStateDir(flags)
	if err != nil {
		return "", config.TopicsConfig{}, core.Deployment{}, false, err
	}
	cfg, err := config.ReadTopicsConfig(stateDir)
	if err != nil {
		return "", config.TopicsConfig{}, core.Deployment{}, false, err
	}
	loggingEnabled, err := config.ResolveQueryLogging()
	if err != nil {
		return "", config.TopicsConfig{}, core.Deployment{}, false, err
	}
	if read != nil {
		if err := read(); err != nil {
			return "", config.TopicsConfig{}, core.Deployment{}, false, err
		}
	}
	dep, err := core.ResolveTopicDeploymentStateDir(ctx, stateDir)
	if err != nil {
		return "", config.TopicsConfig{}, core.Deployment{}, false, err
	}
	dep = loadAdminSecret(dep, stateDir, stderr, "recall:")
	return stateDir, cfg, dep, loggingEnabled, nil
}

// renderTopicJSON writes core's one encoding of a Topic result plus one
// newline: exactly the text recall_topic_usage returns, then the newline.
func renderTopicJSON(w io.Writer, res core.TopicResult) error {
	b, err := core.EncodeTopicResult(res)
	if err != nil {
		return err
	}
	_, err = w.Write(append(b, '\n'))
	return err
}

// renderTopicUsageTable writes the usage table: columns USAGE, USED and
// LIMIT, rows topics, values and bytes, aligned as render.go's tables are.
func renderTopicUsageTable(w io.Writer, res core.TopicUsageResult) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	rows := []struct {
		name        string
		used, limit int64
	}{
		{"topics", res.TopicsUsed, res.TopicsLimit},
		{"values", res.ValuesUsed, res.ValuesLimit},
		{"bytes", res.BytesUsed, res.BytesLimit},
	}
	if _, err := fmt.Fprintln(tw, "USAGE\tUSED\tLIMIT"); err != nil {
		return err
	}
	for _, r := range rows {
		if _, err := fmt.Fprintf(tw, "%s\t%d\t%d\n", r.name, r.used, r.limit); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// topicPageFlags are the paging flags get, list and owners share. Every one
// counts as supplied whenever it is given (f.Changed), an empty --cursor
// included; the binding checks none of them.
type topicPageFlags struct {
	k        int64
	maxTotal int64
	cursor   string
}

// define registers --k, --max-total and --cursor on f. A --k or --max-total
// beyond the signed 64-bit range is pflag's invalid-value error, which the
// group's flag-error hook words as `invalid value for flag --k` (tier 1).
func (p *topicPageFlags) define(f *pflag.FlagSet) {
	f.Int64Var(&p.k, topicKFlagName, 0, "page size")
	f.Int64Var(&p.maxTotal, topicMaxTotalFlagName, 0, "the most results the whole chain delivers")
	f.StringVar(&p.cursor, topicCursorFlagName, "", "continue a chain from a prior page's cursor")
}

// params builds core's presence-tracked paging parameters from f.
func (p *topicPageFlags) params(f *pflag.FlagSet) core.TopicPageParams {
	return core.TopicPageParams{
		K:                p.k,
		KSupplied:        f.Changed(topicKFlagName),
		MaxTotal:         p.maxTotal,
		MaxTotalSupplied: f.Changed(topicMaxTotalFlagName),
		Cursor:           p.cursor,
		CursorSupplied:   f.Changed(topicCursorFlagName),
	}
}

// topicReadCommon is the state a Topic read command parses: the common
// flags and the paging flags.
type topicReadCommon struct {
	owner  string
	intent string
	asJSON bool
	page   topicPageFlags
}

// define registers --owner, --intent, --json and the paging flags on cmd.
func (c *topicReadCommon) define(cmd *cobra.Command, ownerHelp string) {
	f := cmd.Flags()
	f.StringVar(&c.owner, topicOwnerFlagName, "", ownerHelp)
	f.StringVar(&c.intent, topicIntentFlagName, "",
		"why the call is made (no effect on the result)")
	c.page.define(f)
	f.BoolVar(&c.asJSON, topicJSONFlagName, false, "emit the result as JSON instead of a table")
}

// request builds the common request from cmd's flags.
func (c *topicReadCommon) request(cmd *cobra.Command, flags *rootFlags) core.TopicRequest {
	f := cmd.Flags()
	return core.TopicRequest{
		Caller:         flags.callerDeclaration(),
		Owner:          c.owner,
		OwnerSupplied:  f.Changed(topicOwnerFlagName),
		Intent:         c.intent,
		IntentSupplied: f.Changed(topicIntentFlagName),
	}
}

// newTopicGetCmd registers `recall topic get [<key>]` (SR-5.1, SR-14.2).
//
// Flag surface (CLI → MCP recall_topic_get):
//
//	<key>        key (the one positional; supplied whenever given, the
//	             empty string included)
//	--k          k (supplied whenever given)
//	--max-total  max_total (supplied whenever given)
//	--cursor     cursor (supplied whenever given, --cursor "" included)
//	--owner      owner (admin only; supplied whenever given)
//	--intent     intent (supplied whenever given; no effect)
//	--json       CLI rendering only
//
// The global --state-dir, --principal and --principal-env flags are
// inherited from the root command.
func newTopicGetCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var c topicReadCommon
	cmd := &cobra.Command{
		Use:           "get [<key>]",
		Short:         core.TopicGetShort,
		Long:          core.TopicGetDescription(),
		Args:          topicMaxArgs(1),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			stateDir, cfg, dep, loggingEnabled, err := topicPrepare(ctx, flags, stderr)
			if err != nil {
				return err
			}
			req := core.TopicGetRequest{
				TopicRequest:    c.request(cmd, flags),
				TopicPageParams: c.page.params(cmd.Flags()),
			}
			if len(args) > 0 {
				req.Key, req.KeySupplied = args[0], true
			}
			res, err := core.TopicGetStateDir(ctx, stateDir, req,
				core.WithTopicsConfig(cfg), core.WithTopicDeployment(dep),
				core.WithTopicQueryLogging(loggingEnabled), core.WithTopicQueryLogDiagnostics(stderr), core.WithTopicSurface(core.SurfaceCLI))
			if err != nil {
				return err
			}
			if c.asJSON {
				return renderTopicJSON(stdout, res)
			}
			return renderTopicGetTable(stdout, res)
		},
	}
	cmd.SetContext(context.Background())
	c.define(cmd, "admin only, and then required unless a cursor is given: the bot whose Topic to read (a poster ID)")
	return cmd
}

// newTopicListCmd registers `recall topic list` (SR-5.1, SR-14.2). Its flags
// are get's without the key.
func newTopicListCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var c topicReadCommon
	cmd := &cobra.Command{
		Use:           "list",
		Short:         core.TopicListShort,
		Long:          core.TopicListDescription(),
		Args:          topicMaxArgs(0),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			stateDir, cfg, dep, loggingEnabled, err := topicPrepare(ctx, flags, stderr)
			if err != nil {
				return err
			}
			req := core.TopicListRequest{
				TopicRequest:    c.request(cmd, flags),
				TopicPageParams: c.page.params(cmd.Flags()),
			}
			res, err := core.TopicListStateDir(ctx, stateDir, req,
				core.WithTopicsConfig(cfg), core.WithTopicDeployment(dep),
				core.WithTopicQueryLogging(loggingEnabled), core.WithTopicQueryLogDiagnostics(stderr), core.WithTopicSurface(core.SurfaceCLI))
			if err != nil {
				return err
			}
			if c.asJSON {
				return renderTopicJSON(stdout, res)
			}
			return renderTopicListTable(stdout, res)
		},
	}
	cmd.SetContext(context.Background())
	c.define(cmd, "admin only, and then required unless a cursor is given: the bot whose Topics to list (a poster ID)")
	return cmd
}

// newTopicOwnersCmd registers `recall topic owners` (SR-5.1, SR-14.2). Its
// flags are list's; --owner is accepted so core can refuse it as the
// catalogue says.
func newTopicOwnersCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var c topicReadCommon
	cmd := &cobra.Command{
		Use:           "owners",
		Short:         core.TopicOwnersShort,
		Long:          core.TopicOwnersDescription(),
		Args:          topicMaxArgs(0),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			stateDir, cfg, dep, loggingEnabled, err := topicPrepare(ctx, flags, stderr)
			if err != nil {
				return err
			}
			req := core.TopicOwnersRequest{
				TopicRequest:    c.request(cmd, flags),
				TopicPageParams: c.page.params(cmd.Flags()),
			}
			res, err := core.TopicOwnersStateDir(ctx, stateDir, req,
				core.WithTopicsConfig(cfg), core.WithTopicDeployment(dep),
				core.WithTopicQueryLogging(loggingEnabled), core.WithTopicQueryLogDiagnostics(stderr), core.WithTopicSurface(core.SurfaceCLI))
			if err != nil {
				return err
			}
			if c.asJSON {
				return renderTopicJSON(stdout, res)
			}
			return renderTopicOwnersTable(stdout, res)
		},
	}
	cmd.SetContext(context.Background())
	c.define(cmd, "not accepted by this operation (admin's call is refused with the catalogue's text)")
	return cmd
}

// topicQuotedAliases is the aliases cell shared by get and list: each alias
// Go-quoted, comma-separated, or `-` when there are none.
func topicQuotedAliases(aliases []string) string {
	if len(aliases) == 0 {
		return "-"
	}
	q := make([]string, len(aliases))
	for i, a := range aliases {
		q[i] = strconv.Quote(a)
	}
	return strings.Join(q, ", ")
}

// topicCursorPtr returns &c, or nil when c is empty (the trailer's form).
func topicCursorPtr(c string) *string {
	if c == "" {
		return nil
	}
	return &c
}

// renderTopicGetTable writes the get table: the lines `display key: <Go-quoted>`
// and `aliases: <Go-quoted, comma-separated>` (or `-`), a VALUE column of
// Go-quoted values in add order and the shared pagination trailer. A Topic
// that was not found prints only `--- Topic not found`.
func renderTopicGetTable(w io.Writer, res core.TopicGetResult) error {
	if !res.Found {
		_, err := fmt.Fprintln(w, "--- Topic not found")
		return err
	}
	if _, err := fmt.Fprintf(w, "display key: %s\naliases: %s\n", strconv.Quote(res.DisplayKey),
		topicQuotedAliases(res.Aliases)); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "VALUE"); err != nil {
		return err
	}
	for _, v := range res.Results {
		if _, err := fmt.Fprintln(tw, strconv.Quote(v.Value)); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	return renderPaginationTrailer(w, res.HasMore, topicCursorPtr(res.Cursor), res.MoreBeyondBudget)
}

// renderTopicListTable writes the list table: columns DISPLAY KEY
// (Go-quoted), ALIASES and VALUES, the usage line and the shared pagination
// trailer.
func renderTopicListTable(w io.Writer, res core.TopicListResult) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "DISPLAY KEY\tALIASES\tVALUES"); err != nil {
		return err
	}
	for _, r := range res.Results {
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%d\n", strconv.Quote(r.DisplayKey),
			topicQuotedAliases(r.Aliases), r.Values); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	u := res.Usage
	if _, err := fmt.Fprintf(w, "\n--- usage: %d of %d Topics, %d of %d values, %d of %d bytes\n",
		u.TopicsUsed, u.TopicsLimit, u.ValuesUsed, u.ValuesLimit, u.BytesUsed, u.BytesLimit); err != nil {
		return err
	}
	return renderPaginationTrailer(w, res.HasMore, topicCursorPtr(res.Cursor), res.MoreBeyondBudget)
}

// renderTopicOwnersTable writes the owners table: columns OWNER (as stored,
// not quoted), TOPICS, VALUES and BYTES, then the shared pagination trailer.
func renderTopicOwnersTable(w io.Writer, res core.TopicOwnersResult) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "OWNER\tTOPICS\tVALUES\tBYTES"); err != nil {
		return err
	}
	for _, r := range res.Results {
		if _, err := fmt.Fprintf(tw, "%s\t%d\t%d\t%d\n", r.Owner, r.Topics, r.ValuesUsed, r.BytesUsed); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	return renderPaginationTrailer(w, res.HasMore, topicCursorPtr(res.Cursor), res.MoreBeyondBudget)
}

// newTopicSearchCmd registers `recall topic search [<text>]` (SR-5.1,
// SR-14.2). The binding validates nothing beyond tier 1: a blank text, an
// unknown mode and --k 0 all reach core. Core calls the lazy embedder
// resolver only for semantic and hybrid once tier 6 is reached.
//
// Flag surface (CLI → MCP recall_topic_search):
//
//	<text>       text (the one positional; supplied whenever given, the
//	             empty string included)
//	--key        key (supplied whenever given, --key "" included)
//	--mode       mode (supplied whenever given, --mode= included)
//	--k          k (supplied whenever given)
//	--max-total  max_total (supplied whenever given)
//	--cursor     cursor (supplied whenever given, --cursor "" included)
//	--owner      owner (admin only; supplied whenever given)
//	--intent     intent (supplied whenever given; no effect)
//	--json       CLI rendering only
//
// The global --state-dir, --principal and --principal-env flags are
// inherited from the root command.
func newTopicSearchCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		c    topicReadCommon
		key  string
		mode string
	)
	cmd := &cobra.Command{
		Use:           "search [<text>]",
		Short:         core.TopicSearchShort,
		Long:          core.TopicSearchDescription(),
		Args:          topicMaxArgs(1),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			stateDir, cfg, dep, loggingEnabled, err := topicPrepare(ctx, flags, stderr)
			if err != nil {
				return err
			}
			f := cmd.Flags()
			req := core.TopicSearchRequest{
				TopicRequest:    c.request(cmd, flags),
				TopicPageParams: c.page.params(f),
				Key:             key,
				KeySupplied:     f.Changed(topicKeyFlagName),
				Mode:            mode,
				ModeSupplied:    f.Changed(topicModeFlagName),
			}
			if len(args) > 0 {
				req.Text, req.TextSupplied = args[0], true
			}
			res, err := core.TopicSearchStateDir(ctx, stateDir, req,
				core.WithTopicsConfig(cfg), core.WithTopicDeployment(dep),
				core.WithTopicSearchEmbedderResolver(func(context.Context) (core.Embedder, error) {
					return resolveEmbedder()
				}),
				core.WithTopicQueryLogging(loggingEnabled), core.WithTopicQueryLogDiagnostics(stderr), core.WithTopicSurface(core.SurfaceCLI))
			if err != nil {
				return err
			}
			if c.asJSON {
				return renderTopicJSON(stdout, res)
			}
			return renderTopicSearchTable(stdout, res)
		},
	}
	cmd.SetContext(context.Background())
	c.define(cmd, "admin only, and then required unless a cursor is given: the bot whose Topics to search (a poster ID)")
	f := cmd.Flags()
	f.StringVar(&key, topicKeyFlagName, "", "search only the Topic this key names (default: every Topic)")
	f.StringVar(&mode, topicModeFlagName, "", "lexical, semantic or hybrid (default semantic)")
	return cmd
}

// renderTopicSearchTable writes the search table: columns SCORE and VALUE
// within one Topic (found is present), SCORE, DISPLAY KEY and VALUE across
// Topics. Scores print with four decimals as `recall query` prints them;
// values and display keys are Go-quoted. Semantic and hybrid pages add the
// not-yet-searchable count before the shared pagination trailer. A Topic
// that was not found prints only `--- Topic not found`.
func renderTopicSearchTable(w io.Writer, res core.TopicSearchResult) error {
	if res.Found != nil && !*res.Found {
		_, err := fmt.Fprintln(w, "--- Topic not found")
		return err
	}
	within := res.Found != nil
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	header := "SCORE\tDISPLAY KEY\tVALUE"
	if within {
		header = "SCORE\tVALUE"
	}
	if _, err := fmt.Fprintln(tw, header); err != nil {
		return err
	}
	for _, r := range res.Results {
		var err error
		if within {
			_, err = fmt.Fprintf(tw, "%.4f\t%s\n", r.Score, strconv.Quote(r.Value))
		} else {
			_, err = fmt.Fprintf(tw, "%.4f\t%s\t%s\n", r.Score, strconv.Quote(r.DisplayKey), strconv.Quote(r.Value))
		}
		if err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if res.NotYetSearchable != nil {
		if _, err := fmt.Fprintf(w, "--- not yet searchable: %d\n", *res.NotYetSearchable); err != nil {
			return err
		}
	}
	return renderPaginationTrailer(w, res.HasMore, topicCursorPtr(res.Cursor), res.MoreBeyondBudget)
}
