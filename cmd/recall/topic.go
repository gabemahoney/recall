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
//     value is its existing message;
//  4. tier 2: resolve the deployment read-only
//     (core.ResolveTopicDeploymentStateDir), which never sets the
//     enforcement latch and never opens the database for writing;
//  5. load the admin secret (loadAdminSecret, adminsecret.go);
//  6. the operation's state-directory form in core (tiers 3 and on);
//  7. render: --json prints core.EncodeTopicResult's bytes plus one
//     newline; otherwise a table aligned as render.go's tables are.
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
//	topic usage: cannot parse the flags
//
// The hook keeps the root hook's duties: it records the flag error on
// the per-invocation marker and stamps the error cli_parse. Every Topic
// command takes zero positionals at parse time, and a command's maximum
// (zero for usage) is enforced as `<command>: too many arguments`. A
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
	"context"
	"errors"
	"fmt"
	"io"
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
		newTopicUsageCmd(flags, stdout, stderr),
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
			stateDir, cfg, dep, err := topicPrepare(ctx, flags, stderr)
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
				core.WithTopicsConfig(cfg), core.WithTopicDeployment(dep))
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
// order, returning the first error unwrapped.
func topicPrepare(ctx context.Context, flags *rootFlags, stderr io.Writer) (string, config.TopicsConfig, core.Deployment, error) {
	stateDir, err := resolveStateDir(flags)
	if err != nil {
		return "", config.TopicsConfig{}, core.Deployment{}, err
	}
	cfg, err := config.ReadTopicsConfig(stateDir)
	if err != nil {
		return "", config.TopicsConfig{}, core.Deployment{}, err
	}
	if _, err := config.ResolveQueryLogging(); err != nil {
		return "", config.TopicsConfig{}, core.Deployment{}, err
	}
	dep, err := core.ResolveTopicDeploymentStateDir(ctx, stateDir)
	if err != nil {
		return "", config.TopicsConfig{}, core.Deployment{}, err
	}
	dep = loadAdminSecret(dep, stateDir, stderr, "recall:")
	return stateDir, cfg, dep, nil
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
