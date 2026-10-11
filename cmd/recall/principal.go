package main

// Caller declaration flags (SR-11.1, SR-11.4, SR-0.4).
//
// `--principal <id>` and `--principal-env <VAR>` are root persistent
// flags: the only way a CLI caller declares its poster ID. recall has no
// built-in variable name and never takes the caller implicitly from the
// environment; --principal-env reads only the variable the caller names.
// Like --state-dir the flags are environment, not query parameters: they
// are on no cursor-exclusivity offender list, because those lists name
// only the command's own flags.
//
// # One validation for every command
//
// installCallerFlagValidation wraps the RunE of every command in the tree
// with validateCallerFlags, so accepting the flags is the default for any
// command added later, and no non-root persistent pre-run is needed
// (persistentprerun_guard_test.go). The wrapper runs after the root
// PersistentPreRun set the execution-reached marker (and after the
// refusal of a --state-dir given empty, statedirflag.go), so its
// rejections are classified through the typed stamp as cli_validation:
//
//   - both flags supplied: errCallerFlagsExclusive;
//   - either flag on a command annotated rejectsCallerFlagsAnnotation
//     (`recall serve`, the `recall supervise` group and the `recall
//     secrets` group):
//     errCallerFlagsNotAccepted, before the command does anything.
//
// Otherwise the declaration is resolved once into rootFlags.declared: the
// --principal value, or the named variable's value; an empty value, an
// empty name, or an unset or empty variable is no declaration. The
// commands that resolve a caller (query, annotate, status, the membership
// reads, mcp-stdio's header and the admin gate, admingate.go) read it;
// every other command accepts and ignores it. No
// rejection text (these two, or the bridge's errPrincipalNotSendable)
// echoes a value.
//
// # Redaction
//
// redactPrincipalArgs is applied to argv before the invocation-log
// funnel serializes it (recordCLIRejection in main.go), through
// rejectionRowInput, which also cuts argv after an unknown command name.
// A rejection of a Topic command is recorded by the Topic keep-rule
// instead (topicRejectionArgs), called from inside rejectionRowInput,
// which keeps only recall's own names and so replaces every --principal
// and --principal-env value with the placeholder.

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
)

// The caller declaration flag names, without the leading dashes.
const (
	principalFlagName    = "principal"
	principalEnvFlagName = "principal-env"
)

// rejectsCallerFlagsAnnotation marks a command (and its subtree) that
// refuses both caller declaration flags. Set by `recall serve`, the
// `recall supervise` group and the `recall secrets` group, which never
// act for a caller.
const rejectsCallerFlagsAnnotation = "recall/rejects-caller-flags"

// errCallerFlagsExclusive is the fixed cli_validation text for supplying
// both flags.
var errCallerFlagsExclusive = errors.New("--principal and --principal-env are mutually exclusive; declare the caller with one of them")

// errCallerFlagsNotAccepted is the fixed cli_validation text for either
// flag on `recall serve`, `recall supervise …` or `recall secrets …`.
var errCallerFlagsNotAccepted = errors.New("--principal and --principal-env declare a caller; recall serve, recall supervise and recall secrets do not accept them")

// errPrincipalNotSendable is `recall mcp-stdio`'s start-time refusal of a
// declaration that cannot be sent as the mcp.PrincipalHeader value,
// stamped cli_validation. Built here so the bridge file stays within its
// import charter.
var errPrincipalNotSendable error = &rejectionError{
	class: core.RejectionCLIValidation,
	err:   errors.New(mcp.UnrepresentablePrincipalText),
}

// installCallerFlagValidation wraps the RunE of every command under root
// so validateCallerFlags runs first. Commands without a RunE (cobra's
// lazily-added help and completion commands) are not wrapped and ignore
// the flags.
func installCallerFlagValidation(root *cobra.Command, flags *rootFlags) {
	var walk func(cmd *cobra.Command)
	walk = func(cmd *cobra.Command) {
		if run := cmd.RunE; run != nil {
			cmd.RunE = func(c *cobra.Command, args []string) error {
				if err := validateCallerFlags(c, flags); err != nil {
					return err
				}
				return run(c, args)
			}
		}
		for _, child := range cmd.Commands() {
			walk(child)
		}
	}
	walk(root)
}

// validateCallerFlags applies the rules in the file comment for the
// command being run and resolves flags.declared.
func validateCallerFlags(cmd *cobra.Command, flags *rootFlags) error {
	f := cmd.Flags()
	principalSet := f.Changed(principalFlagName)
	envSet := f.Changed(principalEnvFlagName)
	if !principalSet && !envSet {
		flags.declared = ""
		return nil
	}
	if rejectsCallerFlags(cmd) {
		return &rejectionError{class: core.RejectionCLIValidation, err: errCallerFlagsNotAccepted}
	}
	if principalSet && envSet {
		return &rejectionError{class: core.RejectionCLIValidation, err: errCallerFlagsExclusive}
	}
	if principalSet {
		flags.declared = flags.principal
		return nil
	}
	flags.declared = ""
	if flags.principalEnv != "" {
		flags.declared = os.Getenv(flags.principalEnv)
	}
	return nil
}

// rejectsCallerFlags reports whether cmd or an ancestor carries
// rejectsCallerFlagsAnnotation.
func rejectsCallerFlags(cmd *cobra.Command) bool {
	for c := cmd; c != nil; c = c.Parent() {
		if _, ok := c.Annotations[rejectsCallerFlagsAnnotation]; ok {
			return true
		}
	}
	return false
}

// redactPrincipalArgs returns args with every --principal value replaced
// by core.CallerPlaceholder (SR-11.4): the token after a bare
// `--principal` (whatever it is, as the flag parser would take it), and
// the part after `--principal=`. A trailing `--principal` with no value is
// kept as is. --principal-env and its variable name, and every other
// token, are unchanged. Every position is redacted, including after `--`
// and on invocations rejected before parsing, so a value can never reach
// the row. args itself is never modified; when nothing needs redacting it
// is returned as is, so rows without the flag are byte-identical.
func redactPrincipalArgs(args []string) []string {
	const bare = "--" + principalFlagName
	const withValue = bare + "="
	var out []string
	set := func(i int, v string) {
		if out == nil {
			out = append([]string(nil), args...)
		}
		out[i] = v
	}
	for i := 0; i < len(args); i++ {
		switch {
		case args[i] == bare && i+1 < len(args):
			set(i+1, core.CallerPlaceholder)
			i++
		case strings.HasPrefix(args[i], withValue):
			set(i, withValue+core.CallerPlaceholder)
		}
	}
	if out == nil {
		return args
	}
	return out
}

// rejectionRowInput returns the argv and error text a CLI rejection row
// records (recordCLIRejection, main.go), given the invocation's argv, the
// command cobra's resolver settled on (ExecuteC's command), whether the
// flag-error hook fired (invocationMarker.flagError) and the message
// printed after "recall: ". It reads only parse data, never error text,
// and holds no state, so repeated in-process invocations stay independent.
//
// Topic commands (SR-13.3): when the resolved command is in the `topic`
// subtree (isTopicCommand, topic.go's annotation read as data), the row's
// argv is the Topic keep-rule's (topicRejectionArgs) and its error text
// the printed message unchanged, which for a Topic command is one of the
// fixed tier-1 texts (topic.go). This runs ahead of the unknown-name
// reading below, which never applies under `topic`: an unrecognized
// subcommand there is recorded as the placeholder, never as given, and
// the `unknown command %q for %q` form is never used.
//
// Unknown name (SR-13.3): argv is replayed as cobra's resolver (Find) read
// it, down the chain of commands it resolved. At each command a token is
// read as a name when it is the first non-empty token not starting with
// "-", before any `--`; a flag token without "=" (`--name`, or `-x` of
// two characters) takes the next token as its value, so that token is
// never read as a name, unless the command defines the flag with a
// no-option default (a bool flag); a flag the command does not define
// takes a value too, and so do the help and version flags, which cobra
// adds only when a command runs, after resolving. A flag token with at
// most one token after it ends the reading, as in the resolver. Each
// matched command name is removed before the next command's reading.
//
// At the resolved command, the name is read one of two ways:
//   - A runnable group (it has subcommands and runs, as `secrets` and
//     `supervise` do) whose flag parse did not fail: cobra's argument
//     check (NoArgs) rejects the first positional argument of that parse,
//     so the unknown name is that argument, read by pflagFirstPositional
//     as pflag reads the tokens left at that level. An empty token counts,
//     and after `--` the next token is the name, so a `--` before it is
//     kept: `recall supervise -- bogus more` records supervise, `--` and
//     bogus, and `recall supervise "" bogus` records supervise and "".
//     With no positional argument there is no unknown name. Should the
//     reading meet a token the parse would have rejected, which a parse
//     that succeeded cannot hold, the resolver's reading below is used.
//   - Otherwise (the root, a group that does not run, or a flag error),
//     the resolver's reading above continues at the resolved command.
//
// When the resolved command has subcommands (the root or a group) and
// its reading finds a name, that name is unknown, and the row records:
//   - argv up to and including the unknown name, exactly as given, and
//     nothing after it; tokens before it are kept;
//   - the printed message when the flag parse did not fail, as it is then
//     cobra's own unknown-command message for that name; otherwise (a flag
//     error, whose message may hold text from after the name) the fixed
//     form `unknown command "<name>" for "<command path>"`.
//
// A known leaf given an extra argument (`recall status extra`) has no
// unknown name, nor, outside a runnable group, does a token after `--`:
// those rows, and every other rejection's, record the whole argv and the
// printed message.
//
// --principal redaction (redactPrincipalArgs) is applied unchanged to
// whatever argv is kept, so `recall --principal work:U0EXAMPLE01 topik x`
// records --principal, the placeholder and topik.
func rejectionRowInput(args []string, resolved *cobra.Command, flagError bool, printed string) ([]string, string) {
	var chain []*cobra.Command
	for c := resolved; c != nil; c = c.Parent() {
		chain = append([]*cobra.Command{c}, chain...)
	}
	// A Topic rejection is recorded by the Topic keep-rule alone, ahead of
	// the unknown-name reading, with the printed fixed text unchanged.
	if isTopicCommand(resolved) {
		return topicRejectionArgs(args, chain), printed
	}
	// rest holds the argv positions the resolver still reads: argv less
	// the command names matched so far.
	rest := make([]int, len(args))
	for i := range rest {
		rest[i] = i
	}
	for depth, c := range chain {
		if depth == len(chain)-1 && c.HasSubCommands() && c.Runnable() && !flagError {
			if pos, ok := pflagFirstPositional(args, rest, c); ok {
				if pos < 0 {
					break
				}
				return redactPrincipalArgs(args[:pos+1]), printed
			}
		}
		name := resolverName(args, rest, c)
		if name < 0 {
			break
		}
		if depth < len(chain)-1 {
			rest = append(rest[:name], rest[name+1:]...)
			continue
		}
		if !c.HasSubCommands() {
			break
		}
		unknown := args[rest[name]]
		kept := redactPrincipalArgs(args[:rest[name]+1])
		if flagError {
			return kept, fmt.Sprintf("unknown command %q for %q", unknown, c.CommandPath())
		}
		return kept, printed
	}
	return redactPrincipalArgs(args), printed
}

// resolverName returns the index in rest (argv positions the resolver
// still reads) of the token cobra's resolver (Find) reads as c's next
// command name, or -1 when it reads none. The reading is the one
// rejectionRowInput's comment describes: the first non-empty token not
// starting with "-", before any `--`, where a flag token without "="
// takes the next token as its value unless c defines it with a no-option
// default (help and version, which cobra adds only when a command runs,
// take a value), and a flag token with at most one token after it ends
// the reading.
func resolverName(args []string, rest []int, c *cobra.Command) int {
	fs := c.Flags()
	for j := 0; j < len(rest); j++ {
		s := args[rest[j]]
		takesValue := false
		switch {
		case s == "--":
			return -1
		case strings.HasPrefix(s, "--") && !strings.Contains(s, "="):
			f := fs.Lookup(s[2:])
			takesValue = f == nil || f.NoOptDefVal == "" || f.Annotations[cobra.FlagSetByCobraAnnotation] != nil
		case strings.HasPrefix(s, "-") && !strings.Contains(s, "=") && len(s) == 2:
			f := fs.ShorthandLookup(s[1:])
			takesValue = f == nil || f.NoOptDefVal == "" || f.Annotations[cobra.FlagSetByCobraAnnotation] != nil
		case s != "" && !strings.HasPrefix(s, "-"):
			return j
		}
		if takesValue {
			if len(rest)-j-1 <= 1 {
				return -1
			}
			j++
		}
	}
	return -1
}

// topicRejectionArgs is the Topic keep-rule (SR-13.3): the argv a
// rejection of a command in the `topic` subtree records, given the
// invocation's argv and the chain of commands from the root to the one
// cobra resolved. It reads argv left to right as the parser reads it and
// keeps a token only where it is read as one of recall's own names; every
// other token becomes core.CallerPlaceholder. It reads only parse data.
//
// Kept:
//   - the command path (`topic` and a recognized subcommand), at the
//     positions the resolver matched them (resolverName);
//   - a flag name the resolved command or the root defines (parseFlag;
//     the help flag included), wherever a flag can stand, before or after
//     the command path: `--name` as given, `--name=value` as `--name=`
//     followed by the placeholder;
//   - a shorthand token made only of defined flags that take no value
//     (`-h`), or whose last letter takes the next token as its value;
//   - the `--` separator.
//
// Replaced: positionals (the empty token and "-" included); the token
// after a value-taking flag, whatever it looks like; the part after "=";
// every token after `--`; an undefined flag and, when it has no "=", the
// token after it (the parse cannot tell whether that is its value or a
// name); a flag token of invalid syntax; any other shorthand token.
// Reading continues after a token the parse rejects, so later names are
// still kept and later values still replaced.
//
// On the group itself (a stray name under `topic`), the first token the
// group's parse reads as a positional, after `--` included, is the
// unrecognized subcommand: it is replaced and argv is cut after it, so the
// row records `topic`, the placeholder and nothing after it.
//
// `--principal` redaction (redactPrincipalArgs) is subsumed: a
// --principal value is a flag value, so it becomes the placeholder, as
// does a --principal-env variable name.
func topicRejectionArgs(args []string, chain []*cobra.Command) []string {
	resolved := chain[len(chain)-1]
	out := make([]string, len(args))
	for i := range out {
		out[i] = core.CallerPlaceholder
	}
	rest := make([]int, len(args))
	for i := range rest {
		rest[i] = i
	}
	for _, c := range chain[:len(chain)-1] {
		j := resolverName(args, rest, c)
		if j < 0 {
			break
		}
		out[rest[j]] = args[rest[j]]
		rest = append(rest[:j], rest[j+1:]...)
	}
	group := resolved.HasSubCommands()
	for j := 0; j < len(rest); j++ {
		i := rest[j]
		s := args[i]
		switch {
		case s == "--":
			out[i] = s
			if group && j+1 < len(rest) {
				return out[:rest[j+1]+1]
			}
			return out
		case len(s) < 2 || s[0] != '-':
			if group {
				return out[:i+1]
			}
		case s[1] == '-':
			name, _, hasValue := strings.Cut(s[2:], "=")
			if name == "" || name[0] == '-' {
				continue
			}
			noOpt, found := parseFlag(resolved, name, false)
			switch {
			case !found:
				if !hasValue && !nextIsSeparator(args, rest, j) {
					j++
				}
			case hasValue:
				out[i] = "--" + name + "=" + core.CallerPlaceholder
			default:
				out[i] = s
				if noOpt == "" {
					j++
				}
			}
		default:
			keep, takesNext := true, false
			for sh := s[1:]; sh != ""; {
				noOpt, found := parseFlag(resolved, sh[:1], true)
				if !found {
					keep, takesNext = false, len(s) == 2
					break
				}
				if noOpt != "" {
					sh = sh[1:]
					continue
				}
				if len(sh) > 1 {
					keep = false
				} else {
					takesNext = true
				}
				break
			}
			if keep {
				out[i] = s
			}
			if takesNext && (keep || !nextIsSeparator(args, rest, j)) {
				j++
			}
		}
	}
	return out
}

// nextIsSeparator reports whether the token after rest[j] is `--`, which
// the Topic keep-rule never reads as the value of an undefined flag: it
// stays a name, and what follows it is replaced.
func nextIsSeparator(args []string, rest []int, j int) bool {
	return j+1 < len(rest) && args[rest[j+1]] == "--"
}

// pflagFirstPositional returns the argv position of the first positional
// argument c's flag parse yields from the argv positions in rest (argv
// less the command names cobra's resolver removed), or -1 when the parse
// yields none. It reads the tokens as pflag (v1.0.9) does:
//   - an empty token, "-" or any token not starting with "-" is
//     positional;
//   - after `--` every token is positional, so the next one is the first;
//   - `--name=value` takes no further token; `--name` takes the next one
//     unless its flag has a no-option default (a bool flag);
//   - a shorthand cluster `-abc` reads one flag per letter: `-a=value` or
//     a letter followed by more letters ends the cluster with that value,
//     unless the letter's flag has a no-option default; a last letter
//     whose flag needs a value takes the next token; `-test.…` is skipped.
//
// With DisableFlagParsing every token is positional. ok is false when the
// reading meets a token the parse rejects (an unknown flag, bad flag
// syntax, or a missing value): a parse that succeeded holds none, so the
// caller then falls back to the resolver's reading.
func pflagFirstPositional(args []string, rest []int, c *cobra.Command) (pos int, ok bool) {
	if c.DisableFlagParsing {
		if len(rest) == 0 {
			return -1, true
		}
		return rest[0], true
	}
	for j := 0; j < len(rest); j++ {
		s := args[rest[j]]
		switch {
		case len(s) == 0 || s[0] != '-' || len(s) == 1:
			return rest[j], true
		case s == "--":
			if j+1 < len(rest) {
				return rest[j+1], true
			}
			return -1, true
		case s[1] == '-':
			if s[2] == '-' || s[2] == '=' {
				return -1, false
			}
			name, _, hasValue := strings.Cut(s[2:], "=")
			noOpt, found := parseFlag(c, name, false)
			if !found {
				return -1, false
			}
			if !hasValue && noOpt == "" {
				if j+1 >= len(rest) {
					return -1, false
				}
				j++
			}
		default:
			takesNext := false
			for shorthands := s[1:]; shorthands != "" && !strings.HasPrefix(shorthands, "test."); {
				noOpt, found := parseFlag(c, shorthands[:1], true)
				if !found {
					return -1, false
				}
				takesNext = false
				switch {
				case len(shorthands) > 2 && shorthands[1] == '=':
					shorthands = ""
				case noOpt != "":
					shorthands = shorthands[1:]
				case len(shorthands) > 1:
					shorthands = ""
				default:
					takesNext = true
					shorthands = ""
				}
			}
			if takesNext {
				if j+1 >= len(rest) {
					return -1, false
				}
				j++
			}
		}
	}
	return -1, true
}

// parseFlag reports whether the flag named name (a one-letter shorthand
// when short is set) is in c's parse, and its no-option default (empty
// for a flag that takes a value). It looks in c's own flag set, which
// holds every inherited persistent flag once cobra has run c, then in the
// persistent flags of c and its parents, so a command resolved but not
// yet run reads the same. cobra adds its help flag (a bool, shorthand
// "h" when free) to every command before the parse, so an absent help
// flag reads as that one.
func parseFlag(c *cobra.Command, name string, short bool) (noOptDefVal string, found bool) {
	sets := []*pflag.FlagSet{c.Flags()}
	for p := c; p != nil; p = p.Parent() {
		sets = append(sets, p.PersistentFlags())
	}
	for _, set := range sets {
		var f *pflag.Flag
		if short {
			f = set.ShorthandLookup(name)
		} else {
			f = set.Lookup(name)
		}
		if f != nil {
			return f.NoOptDefVal, true
		}
	}
	if (short && name == "h") || (!short && name == "help") {
		return "true", true
	}
	return "", false
}
