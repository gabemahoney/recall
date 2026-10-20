package testkit

// Cross-surface Topic runners (SR-17.4, SR-14.1; Epic 5b): sibling of
// posterrunner.go, for the Topic operations `recall topic <op>` and
// recall_topic_<op>. The tables hold every Topic operation so far; each later
// operation Epic appends its rows (search, Epic 9, and alias add and alias
// remove, Epic 10, among them). An add or remove request carries the key,
// the values passed as arguments and the items a file or standard input
// supplies on the CLI (TopicInput), which MCP receives as array elements; an
// alias add or alias remove carries its key, then its aliases the same way
// (Aliases and AliasInput, --aliases-file); a delete request carries the key
// only.
//
// # Scope
//
//   - TopicRequest, the surface-neutral request: an operation and the
//     usage parameters. A pointer field keeps an absent parameter apart
//     from an explicit empty one (--owner "" is supplied; no --owner is
//     not). A search's text is the CLI's one positional and its key is
//     --key (TopicParamSpelling.CLIFor); TopicResult.Search holds its page.
//   - TopicOperations and TopicParamSpellings, the one name table: CLI
//     command path, MCP tool and documented parameter order, and each
//     MCP property's CLI flag. They are the only place in testkit a
//     Topic command, flag or tool name is spelled; no test file spells
//     one either, and builds every argv from them (TopicCLIArgs,
//     TopicCommand, TopicGroupCommand, TopicFlag).
//   - RunCLITopic runs the real binary with --json and RunCLITopicHelp
//     reads a command's --help. Both start a child with RunCLI's
//     environment discipline (sanitisedServeEnv, then the harness's own
//     environment), declared callers only as a SurfaceCaller (a secret
//     never reaches argv), and refuse a final environment that could
//     reach a live sidecar (CheckSidecarEnv). A refusal is a result, not
//     an error.
//   - TopicResult: the output bytes unmodified, the decoded usage result
//     on success, the stderr text and exit code on a refusal.
//
// The MCP half:
//
//   - RunMCPTopic calls the tool over serve's loopback Streamable HTTP
//     transport on a fresh session sending the caller's header;
//     RunMCPTopicRaw sends exact argument bytes (the builders of
//     topic_raw_args.go) so a payload no map can carry reaches serve
//     untouched; RunTopic runs one request on both surfaces.
//   - TopicCanonical reduces a result to the form both surfaces share:
//     the CLI's stdout minus its one newline equals the MCP text, the
//     CLI's stderr after "recall: " equals the MCP error text. The CLI's
//     admin-secret line (a secrets reader's fixed message, first on
//     stderr) is the one extra thing allowed; any other extra stderr
//     line is a violation. A tier-1 rejection (an MCP schema error)
//     compares by outcome only: its text is surface-specific by design.
//   - CheckTopicEquivalence applies TopicCanonical to a set of results.
//   - TopicToolSchema reads the advertised input schema.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
)

// TopicOp is one Topic operation.
type TopicOp string

// The Topic operations.
const (
	// TopicOpUsage is `recall topic usage` / recall_topic_usage.
	TopicOpUsage TopicOp = "usage"
	// TopicOpAdd is `recall topic add` / recall_topic_add.
	TopicOpAdd TopicOp = "add"
	// TopicOpRemove is `recall topic remove` / recall_topic_remove.
	TopicOpRemove TopicOp = "remove"
	// TopicOpDelete is `recall topic delete` / recall_topic_delete.
	TopicOpDelete TopicOp = "delete"
	// TopicOpGet is `recall topic get` / recall_topic_get.
	TopicOpGet TopicOp = "get"
	// TopicOpList is `recall topic list` / recall_topic_list.
	TopicOpList TopicOp = "list"
	// TopicOpOwners is `recall topic owners` / recall_topic_owners (admin).
	TopicOpOwners TopicOp = "owners"
	// TopicOpSearch is `recall topic search` / recall_topic_search.
	TopicOpSearch TopicOp = "search"
	// TopicOpAliasAdd is `recall topic alias-add` / recall_topic_alias_add.
	TopicOpAliasAdd TopicOp = "alias-add"
	// TopicOpAliasRemove is `recall topic alias-remove` /
	// recall_topic_alias_remove.
	TopicOpAliasRemove TopicOp = "alias-remove"
	// TopicOpMerge atomically combines two Topics.
	TopicOpMerge TopicOp = "merge"
)

// TopicParam is an MCP property name of a Topic operation.
type TopicParam string

// The Topic parameters.
const (
	// TopicParamKey is `key`: the CLI's first positional.
	TopicParamKey TopicParam = "key"
	// TopicParamIntoKey and TopicParamFromKey are merge positionals.
	TopicParamIntoKey TopicParam = "into_key"
	TopicParamFromKey TopicParam = "from_key"
	// TopicParamValues is `values`: the CLI's positionals after the key and
	// the items of --values-file; an array of strings on MCP.
	TopicParamValues TopicParam = "values"
	// TopicParamAliases is `aliases`: the CLI's positionals after the key and
	// the items of --aliases-file; an array of strings on MCP.
	TopicParamAliases TopicParam = "aliases"
	// TopicParamOwner is `owner` (--owner): admin only, the bot a call
	// acts on.
	TopicParamOwner TopicParam = "owner"
	// TopicParamIntent is `intent` (--intent): no effect on the result.
	TopicParamIntent TopicParam = "intent"
	// TopicParamText is `text`: search's query, the CLI's one positional.
	TopicParamText TopicParam = "text"
	// TopicParamMode is `mode` (--mode): search's mode.
	TopicParamMode TopicParam = "mode"
	// TopicParamK is `k` (--k): the page size of get, list and owners.
	TopicParamK TopicParam = "k"
	// TopicParamMaxTotal is `max_total` (--max-total): the chain's budget.
	TopicParamMaxTotal TopicParam = "max_total"
	// TopicParamCursor is `cursor` (--cursor): continues a chain.
	TopicParamCursor TopicParam = "cursor"
)

// topicGroupName is the CLI command group of every Topic command.
const topicGroupName = "topic"

// TopicJSONFlag is the CLI's output switch, which has no MCP property.
const TopicJSONFlag = "--json"

// TopicInputMode is how the CLI receives the items of TopicInput.
type TopicInputMode int

const (
	// TopicInputArgs: no file or standard input (the zero value).
	TopicInputArgs TopicInputMode = iota
	// TopicInputFile: the items are written into a test-owned temporary
	// file named by --values-file.
	TopicInputFile
	// TopicInputStdin: the items are piped to standard input, which
	// --values-file names as "-".
	TopicInputStdin
)

// TopicInput is the items an add reads after TopicRequest.Values (an alias
// operation's after TopicRequest.Aliases).
type TopicInput struct {
	// Mode is how the CLI receives them; MCP always receives them as array
	// elements after Values, whatever the mode (the zero Mode sends them
	// as arguments on the CLI too).
	Mode TopicInputMode
	// Items are the items, written U+0000-separated with no trailing
	// U+0000 into the file or standard input.
	Items []string
	// Raw, when not nil, is the exact content written in place of Items
	// (CLI only: the input-file contents of SR-5.1's splitting rule).
	Raw []byte
}

// TopicRequest is the surface-neutral Topic request. Every field the
// caller sets is sent as set, so tests drive the real validation.
type TopicRequest struct {
	// IntoKey and FromKey preserve absent versus explicitly empty merge keys.
	IntoKey *string
	FromKey *string
	Op      TopicOp

	// Key is `key` (the CLI's first positional); a nil pointer is an
	// absent key, a pointer to "" a supplied empty one.
	Key *string
	// Values are the items passed as arguments: the CLI's positionals
	// after the key, the first elements of MCP's array. Nil is an absent
	// `values` property on MCP; an empty non-nil slice is an empty array.
	Values []string
	// Input holds the items that follow Values, by file or standard input.
	Input TopicInput

	// Aliases are an alias add's or alias remove's aliases passed as arguments:
	// the CLI's positionals after the key, the first elements of MCP's array.
	// Nil is an absent `aliases` property on MCP; an empty non-nil slice is an
	// empty array. AliasInput holds the items that follow them, by file
	// (--aliases-file) or standard input.
	Aliases    []string
	AliasInput TopicInput

	// Owner is `owner` / --owner; Intent is `intent` / --intent. A nil
	// pointer is an absent parameter; a pointer to "" is a supplied
	// empty one.
	Owner  *string
	Intent *string

	// K, MaxTotal and Cursor are the paging parameters of get, list, owners
	// and search (`k`, `max_total`, `cursor`); a nil pointer is absent, so a
	// supplied empty cursor is expressible.
	K        *int64
	MaxTotal *int64
	Cursor   *string

	// Text and Mode are search's own parameters (`text`, the CLI's one
	// positional; `mode`, --mode); a nil pointer is absent, so a supplied
	// empty text or mode is expressible. A search carries its Topic in Key,
	// which is --key on the CLI (the positional is the text).
	Text *string
	Mode *string
}

// TopicOperation is one operation's names on each surface.
type TopicOperation struct {
	Op TopicOp
	// Command is the CLI command path under `recall`.
	Command []string
	// Tool is the MCP tool name.
	Tool string
	// Params are the operation's parameters, in documented order.
	Params []TopicParam
}

// TopicOperations is the operation half of the name table.
var TopicOperations = []TopicOperation{
	{
		Op:      TopicOpUsage,
		Command: []string{topicGroupName, "usage"},
		Tool:    "recall_topic_usage",
		Params:  []TopicParam{TopicParamOwner, TopicParamIntent},
	},
	{
		Op:      TopicOpAdd,
		Command: []string{topicGroupName, "add"},
		Tool:    "recall_topic_add",
		Params:  []TopicParam{TopicParamKey, TopicParamValues, TopicParamOwner, TopicParamIntent},
	},
	{
		Op:      TopicOpRemove,
		Command: []string{topicGroupName, "remove"},
		Tool:    "recall_topic_remove",
		Params:  []TopicParam{TopicParamKey, TopicParamValues, TopicParamOwner, TopicParamIntent},
	},
	{
		Op:      TopicOpDelete,
		Command: []string{topicGroupName, "delete"},
		Tool:    "recall_topic_delete",
		Params:  []TopicParam{TopicParamKey, TopicParamOwner, TopicParamIntent},
	},
	{
		Op:      TopicOpGet,
		Command: []string{topicGroupName, "get"},
		Tool:    "recall_topic_get",
		Params:  []TopicParam{TopicParamKey, TopicParamK, TopicParamMaxTotal, TopicParamCursor, TopicParamOwner, TopicParamIntent},
	},
	{
		Op:      TopicOpList,
		Command: []string{topicGroupName, "list"},
		Tool:    "recall_topic_list",
		Params:  []TopicParam{TopicParamK, TopicParamMaxTotal, TopicParamCursor, TopicParamOwner, TopicParamIntent},
	},
	{
		Op:      TopicOpOwners,
		Command: []string{topicGroupName, "owners"},
		Tool:    "recall_topic_owners",
		Params:  []TopicParam{TopicParamK, TopicParamMaxTotal, TopicParamCursor, TopicParamOwner, TopicParamIntent},
	},
	{
		Op:      TopicOpSearch,
		Command: []string{topicGroupName, "search"},
		Tool:    "recall_topic_search",
		Params: []TopicParam{TopicParamText, TopicParamKey, TopicParamMode, TopicParamK, TopicParamMaxTotal,
			TopicParamCursor, TopicParamOwner, TopicParamIntent},
	},
	{
		Op:      TopicOpAliasAdd,
		Command: []string{topicGroupName, "alias-add"},
		Tool:    "recall_topic_alias_add",
		Params:  []TopicParam{TopicParamKey, TopicParamAliases, TopicParamOwner, TopicParamIntent},
	},
	{
		Op:      TopicOpAliasRemove,
		Command: []string{topicGroupName, "alias-remove"},
		Tool:    "recall_topic_alias_remove",
		Params:  []TopicParam{TopicParamKey, TopicParamAliases, TopicParamOwner, TopicParamIntent},
	},
	{Op: TopicOpMerge, Command: []string{topicGroupName, "merge"}, Tool: "recall_topic_merge", Params: []TopicParam{TopicParamIntoKey, TopicParamFromKey, TopicParamOwner, TopicParamIntent}},
}

// TopicParamSpelling is one parameter's names: MCP is the property name;
// CLI is the flag, empty for a positional (the key, and search's text).
// Values are the positionals after the key and the items of the CLI flag.
// CLIFor overrides CLI for an operation that spells the parameter another
// way (search's key is --key, its text the positional).
type TopicParamSpelling struct {
	MCP    TopicParam
	CLI    string
	CLIFor map[TopicOp]string

	// value returns the request's value for the parameter and whether it
	// is set.
	value func(TopicRequest) (any, bool)
}

// TopicParamSpellings is the parameter half of the name table, and the
// only place a Topic parameter is spelled for either surface.
var TopicParamSpellings = []TopicParamSpelling{
	{MCP: TopicParamIntoKey, CLI: "", value: func(r TopicRequest) (any, bool) { return derefAny(r.IntoKey) }},
	{MCP: TopicParamFromKey, CLI: "", value: func(r TopicRequest) (any, bool) { return derefAny(r.FromKey) }},
	{MCP: TopicParamText, CLI: "", value: func(r TopicRequest) (any, bool) { return derefAny(r.Text) }},
	{MCP: TopicParamKey, CLI: "", CLIFor: map[TopicOp]string{TopicOpSearch: "--key"}, value: func(r TopicRequest) (any, bool) { return derefAny(r.Key) }},
	{MCP: TopicParamMode, CLI: "--mode", value: func(r TopicRequest) (any, bool) { return derefAny(r.Mode) }},
	{MCP: TopicParamValues, CLI: "--values-file", value: topicValuesValue},
	{MCP: TopicParamAliases, CLI: "--aliases-file", value: topicAliasesValue},
	{MCP: TopicParamK, CLI: "--k", value: func(r TopicRequest) (any, bool) { return derefAny(r.K) }},
	{MCP: TopicParamMaxTotal, CLI: "--max-total", value: func(r TopicRequest) (any, bool) { return derefAny(r.MaxTotal) }},
	{MCP: TopicParamCursor, CLI: "--cursor", value: func(r TopicRequest) (any, bool) { return derefAny(r.Cursor) }},
	{MCP: TopicParamOwner, CLI: "--owner", value: func(r TopicRequest) (any, bool) { return derefAny(r.Owner) }},
	{MCP: TopicParamIntent, CLI: "--intent", value: func(r TopicRequest) (any, bool) { return derefAny(r.Intent) }},
}

// topicValuesValue is the MCP `values` array of r: Values then the items of
// Input; absent when neither is set.
func topicValuesValue(r TopicRequest) (any, bool) {
	if r.Values == nil && r.Input.Items == nil {
		return nil, false
	}
	return append(append([]string{}, r.Values...), r.Input.Items...), true
}

// topicAliasesValue is the MCP `aliases` array of r: Aliases then the items of
// AliasInput; absent when neither is set.
func topicAliasesValue(r TopicRequest) (any, bool) {
	if r.Aliases == nil && r.AliasInput.Items == nil {
		return nil, false
	}
	return append(append([]string{}, r.Aliases...), r.AliasInput.Items...), true
}

// topicInputOf is the file or standard-input input the CLI reads for r: the
// aliases' for an alias operation, the values' for any other.
func topicInputOf(r TopicRequest) TopicInput {
	if r.Op == TopicOpAliasAdd || r.Op == TopicOpAliasRemove {
		return r.AliasInput
	}
	return r.Input
}

// cliFor is the CLI spelling of the parameter under op: empty for a
// positional.
func (s TopicParamSpelling) cliFor(op TopicOp) string {
	if f, ok := s.CLIFor[op]; ok {
		return f
	}
	return s.CLI
}

// TopicTextArg returns a pointer to v, for TopicRequest.Text.
func TopicTextArg(v string) *string { return &v }

// TopicModeArg returns a pointer to v, for TopicRequest.Mode.
func TopicModeArg(v string) *string { return &v }

// TopicAliasReq is an alias add or alias remove (op) of key with aliases as
// arguments, the common case of TopicRequest.
func TopicAliasReq(op TopicOp, key string, aliases ...string) TopicRequest {
	return TopicRequest{Op: op, Key: &key, Aliases: aliases}
}

// TopicKeyArg returns a pointer to v, for TopicRequest.Key.
func TopicKeyArg(v string) *string { return &v }

// TopicOwnerArg returns a pointer to v, for TopicRequest.Owner.
func TopicOwnerArg(v string) *string { return &v }

// TopicIntentArg returns a pointer to v, for TopicRequest.Intent.
func TopicIntentArg(v string) *string { return &v }

// TopicKArg returns a pointer to v, for TopicRequest.K.
func TopicKArg(v int64) *int64 { return &v }

// TopicMaxTotalArg returns a pointer to v, for TopicRequest.MaxTotal.
func TopicMaxTotalArg(v int64) *int64 { return &v }

// TopicCursorArg returns a pointer to v, for TopicRequest.Cursor.
func TopicCursorArg(v string) *string { return &v }

// TopicOperationFor returns op's row of TopicOperations.
func TopicOperationFor(op TopicOp) (TopicOperation, error) {
	for _, o := range TopicOperations {
		if o.Op == op {
			return o, nil
		}
	}
	return TopicOperation{}, fmt.Errorf("testkit: unknown Topic operation %q", op)
}

// TopicFlag returns the CLI flag of parameter p, for a test that builds
// an argv the request type cannot (a flag with no value).
func TopicFlag(p TopicParam) string {
	for _, s := range TopicParamSpellings {
		if s.MCP == p {
			return s.CLI
		}
	}
	panic(fmt.Sprintf("testkit: not a Topic parameter: %q", p))
}

// TopicFlagFor is TopicFlag for the parameter as op spells it: search's key
// is --key, where every other operation's is the first positional (empty).
func TopicFlagFor(op TopicOp, p TopicParam) string {
	for _, s := range TopicParamSpellings {
		if s.MCP == p {
			return s.cliFor(op)
		}
	}
	panic(fmt.Sprintf("testkit: not a Topic parameter: %q", p))
}

// TopicCommand returns op's CLI command path under `recall`; it panics
// for an operation with no row.
func TopicCommand(op TopicOp) []string {
	o, err := TopicOperationFor(op)
	if err != nil {
		panic(err.Error())
	}
	return append([]string(nil), o.Command...)
}

// TopicGroupCommand returns the Topic group's command path under
// `recall`.
func TopicGroupCommand() []string { return []string{topicGroupName} }

// topicSubcommandOrder is SR-7.4's order of the Topic subcommands, the order
// the unknown-subcommand text names them in.
var topicSubcommandOrder = []string{
	"add", "remove", "delete", "get", "search", "list", "usage",
	"alias-add", "alias-remove", "merge", "owners",
}

// TopicUnknownSubcommandText is the text `recall topic <name>` prints for a
// stray name: the group, then the registered subcommands in SR-7.4's order.
func TopicUnknownSubcommandText() string {
	var names []string
	for _, n := range topicSubcommandOrder {
		for _, o := range TopicOperations {
			if o.Command[len(o.Command)-1] == n {
				names = append(names, n)
			}
		}
	}
	return topicGroupName + ": unknown subcommand (want one of: " + strings.Join(names, ", ") + ")"
}

// topicCommandName is op's CLI command path joined, for diagnostics.
func topicCommandName(op TopicOp) string {
	if o, err := TopicOperationFor(op); err == nil {
		return strings.Join(o.Command, " ")
	}
	return string(op)
}

// TopicCLIArgs maps req onto `recall --state-dir <dir> topic <op> ...`:
// the key and the Values as positionals (a search's text is its one
// positional and its key is --key), then every other set parameter in
// table order, then --json when asJSON. A set flag is always sent as `flag
// value` (a separate token), so an empty value reaches the command's
// supplied rule. A positional that begins with "-" moves the positionals
// after "--". Input in file mode is refused here (it needs a file the
// runner writes: see TopicCLIArgsFile); stdin mode names "-".
func TopicCLIArgs(stateDir string, req TopicRequest, asJSON bool) ([]string, error) {
	return TopicCLIArgsFile(stateDir, req, asJSON, "")
}

// TopicCLIArgsFile is TopicCLIArgs with valuesFile the path --values-file
// (--aliases-file for an alias operation) names in file mode.
func TopicCLIArgsFile(stateDir string, req TopicRequest, asJSON bool, valuesFile string) ([]string, error) {
	op, err := TopicOperationFor(req.Op)
	if err != nil {
		return nil, err
	}
	var positionals, flags []string
	for _, p := range TopicParamSpellings {
		v, ok := p.value(req)
		if !ok {
			continue
		}
		switch p.MCP {
		case TopicParamKey, TopicParamText, TopicParamIntoKey, TopicParamFromKey:
			if flag := p.cliFor(req.Op); flag != "" {
				flags = append(flags, flag, v.(string))
			} else {
				positionals = append(positionals, v.(string))
			}
			continue
		case TopicParamValues, TopicParamAliases:
			if req.Key == nil {
				return nil, errors.New("testkit: Topic CLI request has items but no key: the key is the first positional")
			}
			lead, in := req.Values, req.Input
			if p.MCP == TopicParamAliases {
				lead, in = req.Aliases, req.AliasInput
			}
			positionals = append(positionals, lead...)
			switch in.Mode {
			case TopicInputArgs:
				positionals = append(positionals, in.Items...)
			case TopicInputFile:
				if valuesFile == "" {
					return nil, errors.New("testkit: Topic CLI request reads an input file but names none")
				}
				flags = append(flags, p.CLI, valuesFile)
			case TopicInputStdin:
				flags = append(flags, p.CLI, "-")
			}
			continue
		}
		switch v := v.(type) {
		case string:
			flags = append(flags, p.CLI, v)
		case int:
			flags = append(flags, p.CLI, strconv.Itoa(v))
		case int64:
			flags = append(flags, p.CLI, strconv.FormatInt(v, 10))
		default:
			return nil, fmt.Errorf("testkit: Topic parameter %q has unsupported type %T", p.MCP, v)
		}
	}
	if asJSON {
		flags = append(flags, TopicJSONFlag)
	}
	args := append([]string{"--state-dir", stateDir}, op.Command...)
	if slices.ContainsFunc(positionals, func(s string) bool { return strings.HasPrefix(s, "-") }) {
		args = append(append(args, flags...), "--")
		return append(args, positionals...), nil
	}
	return append(append(args, positionals...), flags...), nil
}

// TopicInputContent is the bytes a file or standard input carries for req:
// Raw, or Items separated by U+0000 with no trailing U+0000.
func TopicInputContent(req TopicRequest) []byte {
	in := topicInputOf(req)
	if in.Raw != nil {
		return in.Raw
	}
	return []byte(strings.Join(in.Items, "\x00"))
}

// TopicResult is what one surface returned for one Topic request.
type TopicResult struct {
	// Merge is the decoded merge result.
	Merge *core.TopicMergeResult
	// Surface is StatusSurfaceCLI or StatusSurfaceMCP.
	Surface string
	// Op is the request's operation.
	Op TopicOp

	// Output is the success output as the surface wrote it: the CLI's
	// stdout bytes. On a CLI refusal it is whatever reached stdout
	// (nothing, when the CLI is correct).
	Output []byte

	// Usage is the decoded usage result, on success.
	Usage *core.TopicUsageResult

	// Add is the decoded add result, on success.
	Add *core.TopicAddResult

	// AliasAdd and AliasRemove are the decoded alias add and alias remove
	// results, on success.
	AliasAdd    *core.TopicAliasAddResult
	AliasRemove *core.TopicAliasRemoveResult

	// Remove and Delete are the decoded remove and delete results, on success.
	Remove *core.TopicRemoveResult
	Delete *core.TopicDeleteResult

	// Get, List and Owners are the decoded read pages, on success.
	Get    *core.TopicGetResult
	List   *core.TopicListResult
	Owners *core.TopicOwnersResult

	// Search is the decoded search page, on success.
	Search *core.TopicSearchResult

	// ErrorText is the CLI's stderr without its final newline (so
	// CLIRefusalPrefix plus the text on a refusal, empty on a clean
	// success).
	ErrorText string

	// ExitCode is the CLI's exit code.
	ExitCode int
	// IsError is the MCP result's IsError flag; false for the CLI.
	IsError bool
}

// Rejected reports whether the surface rejected the request: a non-zero
// CLI exit or an MCP tool error.
func (r TopicResult) Rejected() bool {
	if r.Surface == StatusSurfaceMCP {
		return r.IsError
	}
	return r.ExitCode != 0
}

// decodeTopicOutput decodes a successful result's Output into the field
// its operation fills.
func decodeTopicOutput(res *TopicResult) error {
	switch res.Op {
	case TopicOpMerge:
		var m core.TopicMergeResult
		if err := decodeTopicStrict(res, &m); err != nil {
			return err
		}
		res.Merge = &m
	case TopicOpUsage:
		var u core.TopicUsageResult
		dec := json.NewDecoder(strings.NewReader(string(res.Output)))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&u); err != nil {
			return fmt.Errorf("decode recall %s output: %w", topicCommandName(res.Op), err)
		}
		res.Usage = &u
	case TopicOpAdd:
		var a core.TopicAddResult
		dec := json.NewDecoder(strings.NewReader(string(res.Output)))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&a); err != nil {
			return fmt.Errorf("decode recall %s output: %w", topicCommandName(res.Op), err)
		}
		res.Add = &a
	case TopicOpRemove:
		var r core.TopicRemoveResult
		if err := decodeTopicStrict(res, &r); err != nil {
			return err
		}
		res.Remove = &r
	case TopicOpAliasAdd:
		var a core.TopicAliasAddResult
		if err := decodeTopicStrict(res, &a); err != nil {
			return err
		}
		res.AliasAdd = &a
	case TopicOpAliasRemove:
		var a core.TopicAliasRemoveResult
		if err := decodeTopicStrict(res, &a); err != nil {
			return err
		}
		res.AliasRemove = &a
	case TopicOpDelete:
		var d core.TopicDeleteResult
		if err := decodeTopicStrict(res, &d); err != nil {
			return err
		}
		res.Delete = &d
	case TopicOpGet:
		var g core.TopicGetResult
		if err := decodeTopicStrict(res, &g); err != nil {
			return err
		}
		res.Get = &g
	case TopicOpList:
		var l core.TopicListResult
		if err := decodeTopicStrict(res, &l); err != nil {
			return err
		}
		res.List = &l
	case TopicOpOwners:
		var o core.TopicOwnersResult
		if err := decodeTopicStrict(res, &o); err != nil {
			return err
		}
		res.Owners = &o
	case TopicOpSearch:
		var sr core.TopicSearchResult
		if err := decodeTopicStrict(res, &sr); err != nil {
			return err
		}
		res.Search = &sr
	default:
		return fmt.Errorf("testkit: no decoder for Topic operation %q", res.Op)
	}
	return nil
}

// decodeTopicStrict decodes res.Output into v, refusing unknown fields.
func decodeTopicStrict(res *TopicResult, v any) error {
	dec := json.NewDecoder(strings.NewReader(string(res.Output)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("decode recall %s output: %w", topicCommandName(res.Op), err)
	}
	return nil
}

// TopicPageMeta is a successful read or search page's flags: has_more and
// more_beyond_budget. Both are false for a rejection or another operation.
func (r TopicResult) TopicPageMeta() (hasMore, moreBeyondBudget bool) {
	switch {
	case r.Get != nil:
		return r.Get.HasMore, r.Get.MoreBeyondBudget
	case r.List != nil:
		return r.List.HasMore, r.List.MoreBeyondBudget
	case r.Owners != nil:
		return r.Owners.HasMore, r.Owners.MoreBeyondBudget
	case r.Search != nil:
		return r.Search.HasMore, r.Search.MoreBeyondBudget
	}
	return false, false
}

// NextCursor is the cursor a successful get, list, owners or search page carries, or
// "" when it carries none (a final page, a rejection or another operation).
func (r TopicResult) NextCursor() string {
	switch {
	case r.Get != nil:
		return r.Get.Cursor
	case r.List != nil:
		return r.List.Cursor
	case r.Owners != nil:
		return r.Owners.Cursor
	case r.Search != nil:
		return r.Search.Cursor
	}
	return ""
}

// TopicPageItems is the items a successful read page holds, one string each,
// for comparing chains: a get page's values, a list page's display keys with
// their aliases and value counts, an owners page's rows, a search page's
// results as TopicSearchItem renders them. Nil for any other result.
func TopicPageItems(r TopicResult) []string {
	var out []string
	switch {
	case r.Get != nil:
		for _, v := range r.Get.Results {
			out = append(out, v.Value)
		}
	case r.List != nil:
		for _, row := range r.List.Results {
			out = append(out, TopicListItem(row.DisplayKey, row.Aliases, row.Values))
		}
	case r.Owners != nil:
		for _, row := range r.Owners.Results {
			out = append(out, TopicOwnerItem(row))
		}
	case r.Search != nil:
		for _, row := range r.Search.Results {
			out = append(out, TopicSearchItem(row))
		}
	}
	return out
}

// TopicSearchItem is the item string TopicPageItems gives a search result:
// the display key (empty within one Topic), the value and the score at full
// precision, so a chain compares scores as well as values.
func TopicSearchItem(row core.TopicSearchRow) string {
	return fmt.Sprintf("%q %q %s", row.DisplayKey, row.Value, strconv.FormatFloat(row.Score, 'g', -1, 64))
}

// TopicSearchHitItem is the item string TopicPageItems gives a hit of known
// score.
func TopicSearchHitItem(displayKey, value string, score float64) string {
	return TopicSearchItem(core.TopicSearchRow{DisplayKey: displayKey, Value: value, Score: score})
}

// TopicSearchValues is the values of a successful search page, in order.
func TopicSearchValues(r TopicResult) []string {
	if r.Search == nil {
		return nil
	}
	out := make([]string, len(r.Search.Results))
	for i, row := range r.Search.Results {
		out[i] = row.Value
	}
	return out
}

// TopicSearchHits is the results of a successful search page as hits (the
// display key empty within one Topic), in order.
func TopicSearchHits(r TopicResult) []TopicSearchHit {
	if r.Search == nil {
		return nil
	}
	out := make([]TopicSearchHit, len(r.Search.Results))
	for i, row := range r.Search.Results {
		out[i] = TopicSearchHit{DisplayKey: row.DisplayKey, Value: row.Value}
	}
	return out
}

// TopicListItem is the item string TopicPageItems gives a list row.
func TopicListItem(displayKey string, aliases []string, values int64) string {
	return fmt.Sprintf("%q %q %d", displayKey, aliases, values)
}

// TopicOwnerItem is the item string TopicPageItems gives an owners row.
func TopicOwnerItem(row core.TopicOwnerRow) string {
	return fmt.Sprintf("%q %d %d %d", row.Owner, row.Topics, row.ValuesUsed, row.BytesUsed)
}

// TopicChainItems flattens every page of a chain with TopicPageItems.
func TopicChainItems(pages []TopicResult) []string {
	var out []string
	for _, p := range pages {
		out = append(out, TopicPageItems(p)...)
	}
	return out
}

// checkTopicStructured requires an MCP success's structured content to
// decode to the same value as its text (the SDK may escape characters in
// the structured form, so the decoded values are compared, never bytes).
func checkTopicStructured(res TopicResult, structured any) error {
	if structured == nil {
		return fmt.Errorf("recall %s: MCP success carries no structured content", topicCommandName(res.Op))
	}
	raw, err := json.Marshal(structured)
	if err != nil {
		return fmt.Errorf("recall %s: structured content: %w", topicCommandName(res.Op), err)
	}
	var fromStructured, fromText any
	for _, c := range []struct {
		in  []byte
		out *any
	}{{raw, &fromStructured}, {res.Output, &fromText}} {
		dec := json.NewDecoder(strings.NewReader(string(c.in)))
		dec.UseNumber()
		if err := dec.Decode(c.out); err != nil {
			return fmt.Errorf("recall %s: structured content or text is not JSON: %w", topicCommandName(res.Op), err)
		}
	}
	if !reflect.DeepEqual(fromStructured, fromText) {
		return fmt.Errorf("recall %s: structured content decodes to a different value than the text", topicCommandName(res.Op))
	}
	return nil
}

// RunCLITopic runs req as a one-shot `recall topic <op> --json`
// subprocess against h's state directory with caller's declaration
// (the zero SurfaceCaller declares nothing) and returns what came back.
// A non-zero exit is a result, not an error; the error is for a failure
// to run (a child killed because ctx ended included), a final
// environment that could reach a live sidecar, or a success output that
// does not decode.
func RunCLITopic(ctx context.Context, h *ServeHarness, req TopicRequest, caller SurfaceCaller) (TopicResult, error) {
	if h == nil {
		return TopicResult{}, errors.New("testkit.RunCLITopic: nil harness")
	}
	out, err := runCLITopicOutcome(ctx, h, req, caller, true)
	if err != nil {
		return TopicResult{}, err
	}
	res := TopicResult{
		Surface:   StatusSurfaceCLI,
		Op:        req.Op,
		Output:    []byte(out.Stdout),
		ErrorText: strings.TrimSuffix(out.Stderr, "\n"),
		ExitCode:  out.ExitCode,
	}
	if out.ExitCode != 0 {
		return res, nil
	}
	return res, caller.redactErr(decodeTopicOutput(&res))
}

// RunCLITopicHelp runs `recall topic <op> --help` and returns its
// stdout, for the name pins.
func RunCLITopicHelp(ctx context.Context, h *ServeHarness, op TopicOp) (string, error) {
	if h == nil {
		return "", errors.New("testkit.RunCLITopicHelp: nil harness")
	}
	o, err := TopicOperationFor(op)
	if err != nil {
		return "", err
	}
	args := append(append([]string{"--state-dir", h.StateDir}, o.Command...), "--help")
	out, err := runCLIOutcome(ctx, h, topicCommandName(op)+" --help", args, SurfaceCaller{})
	if err != nil {
		return "", err
	}
	if out.ExitCode != 0 {
		return "", fmt.Errorf("recall %s --help: exit %d\n--- stderr ---\n%s", strings.Join(o.Command, " "), out.ExitCode, out.Stderr)
	}
	return out.Stdout, nil
}

// RunCLITopicTable runs req as a one-shot `recall topic <op>` (no --json)
// declaring caller and returns the raw outcome: the table a person reads.
// A non-zero exit is an outcome, not an error.
func RunCLITopicTable(ctx context.Context, h *ServeHarness, req TopicRequest, caller SurfaceCaller) (CLIOutcome, error) {
	if h == nil {
		return CLIOutcome{}, errors.New("testkit.RunCLITopicTable: nil harness")
	}
	return runCLITopicOutcome(ctx, h, req, caller, false)
}

// runCLITopicOutcome runs req as a one-shot CLI child declaring caller. In
// file mode the input goes into a temporary file the call removes; in
// standard-input mode it is piped.
func runCLITopicOutcome(ctx context.Context, h *ServeHarness, req TopicRequest, caller SurfaceCaller, asJSON bool) (CLIOutcome, error) {
	var path string
	var stdin []byte
	switch topicInputOf(req).Mode {
	case TopicInputFile:
		dir, err := os.MkdirTemp("", "topic-values-*")
		if err != nil {
			return CLIOutcome{}, fmt.Errorf("testkit: Topic input file: %w", err)
		}
		defer func() { _ = os.RemoveAll(dir) }()
		path = filepath.Join(dir, "values")
		if err := os.WriteFile(path, TopicInputContent(req), 0o600); err != nil {
			return CLIOutcome{}, fmt.Errorf("testkit: Topic input file: %w", err)
		}
	case TopicInputStdin:
		stdin = TopicInputContent(req)
		if stdin == nil {
			stdin = []byte{}
		}
	}
	args, err := TopicCLIArgsFile(h.StateDir, req, asJSON, path)
	if err != nil {
		return CLIOutcome{}, err
	}
	return runCLIOutcomeStdin(ctx, h, topicCommandName(req.Op), withCallerArgs(args, caller), caller, stdin)
}

// topicUsageTableHeader and topicUsageTableRows are the usage table's
// header cells and its rows' names, in order.
var (
	topicUsageTableHeader = []string{"USAGE", "USED", "LIMIT"}
	topicUsageTableRows   = []string{"topics", "values", "bytes"}
)

// ParseTopicUsageTable reads the usage table `recall topic usage` prints
// without --json: a header line and one line per resource (topics, values,
// bytes), each of used and limit, whitespace separated. It fails on any
// other shape.
func ParseTopicUsageTable(out string) (core.TopicUsageResult, error) {
	var zero core.TopicUsageResult
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if len(lines) != 1+len(topicUsageTableRows) || !slices.Equal(strings.Fields(lines[0]), topicUsageTableHeader) {
		return zero, fmt.Errorf("usage table has the wrong shape:\n%s", out)
	}
	var figures [3][2]int64
	for i, name := range topicUsageTableRows {
		f := strings.Fields(lines[1+i])
		if len(f) != 3 || f[0] != name {
			return zero, fmt.Errorf("usage table row %d is %q; want %q, used and limit", i+1, lines[1+i], name)
		}
		for j := range figures[i] {
			n, err := strconv.ParseInt(f[1+j], 10, 64)
			if err != nil {
				return zero, fmt.Errorf("usage table row %q: %w", lines[1+i], err)
			}
			figures[i][j] = n
		}
	}
	return core.TopicUsageResult{
		TopicsUsed: figures[0][0], TopicsLimit: figures[0][1],
		ValuesUsed: figures[1][0], ValuesLimit: figures[1][1],
		BytesUsed: figures[2][0], BytesLimit: figures[2][1],
	}, nil
}

// topicMCPArgs maps req onto the tool's arguments: every set parameter
// under its MCP name, so tests drive the real validation.
func topicMCPArgs(req TopicRequest) (map[string]any, error) {
	if req.Input.Raw != nil || req.AliasInput.Raw != nil {
		return nil, errors.New("testkit: Topic request carries raw file content, which only the CLI reads")
	}
	args := map[string]any{}
	for _, p := range TopicParamSpellings {
		if v, ok := p.value(req); ok {
			args[string(p.MCP)] = v
		}
	}
	return args, nil
}

// RunMCPTopic calls req's tool over h's loopback Streamable HTTP
// transport on a fresh session sending caller's header (the zero
// SurfaceCaller sends none) and returns what came back. A tool error is a
// result, not an error; the error is for a failure to call or a success
// text that does not decode.
func RunMCPTopic(ctx context.Context, h *ServeHarness, req TopicRequest, caller SurfaceCaller) (TopicResult, error) {
	if h == nil {
		return TopicResult{}, errors.New("testkit.RunMCPTopic: nil harness")
	}
	args, err := topicMCPWireArgs(req)
	if err != nil {
		return TopicResult{}, err
	}
	return runMCPTopicArgs(ctx, h, req.Op, args, caller)
}

// TopicCallTiming is the exact CallTool interval. Argument construction,
// session dialing/initialization and result validation lie outside it.
type TopicCallTiming struct {
	Began, Ended time.Time
	Duration     time.Duration
}

// TopicSessionCallTimeout is a call backstop, independent of latency targets.
const TopicSessionCallTimeout = 120 * time.Second

// CallTopicTimed calls a Topic tool on this already initialized caller
// session. Parameters use the shared name tables and byte-preserving encoder.
// Refusals remain decoded results; a measurement must reject them as samples.
func (s *MCPCallerSession) CallTopicTimed(ctx context.Context, req TopicRequest) (TopicResult, TopicCallTiming, error) {
	return s.CallTopicTimedWithTimeout(ctx, req, TopicSessionCallTimeout)
}

// CallTopicTimedWithTimeout is CallTopicTimed with an explicit call backstop
// for workloads that must finish earlier spaced batches before returning.
// The parent context can still cancel or impose an earlier deadline.
func (s *MCPCallerSession) CallTopicTimedWithTimeout(ctx context.Context, req TopicRequest, timeout time.Duration) (TopicResult, TopicCallTiming, error) {
	var timing TopicCallTiming
	o, err := TopicOperationFor(req.Op)
	if err != nil {
		return TopicResult{}, timing, err
	}
	args, err := topicMCPWireArgs(req)
	if err != nil {
		return TopicResult{}, timing, err
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	timing.Began = time.Now()
	call, err := s.CallTool(callCtx, &sdk.CallToolParams{Name: o.Tool, Arguments: args})
	timing.Ended = time.Now()
	timing.Duration = timing.Ended.Sub(timing.Began)
	if err != nil {
		return TopicResult{}, timing, s.Caller().redactErr(err)
	}
	res := TopicResult{Surface: StatusSurfaceMCP, Op: req.Op, IsError: call.IsError}
	if call.IsError {
		res.ErrorText = mcpTextOf(call)
		return res, timing, nil
	}
	res.Output = []byte(mcpTextOf(call))
	if err := decodeTopicOutput(&res); err != nil {
		return res, timing, s.Caller().redactErr(err)
	}
	return res, timing, s.Caller().redactErr(checkTopicStructured(res, call.StructuredContent))
}

// RunMCPTopicRaw is RunMCPTopic with the exact argument bytes raw (see
// topic_raw_args.go), sent as the request's arguments member unmodified.
func RunMCPTopicRaw(ctx context.Context, h *ServeHarness, op TopicOp, raw json.RawMessage, caller SurfaceCaller) (TopicResult, error) {
	if h == nil {
		return TopicResult{}, errors.New("testkit.RunMCPTopicRaw: nil harness")
	}
	return runMCPTopicArgs(ctx, h, op, raw, caller)
}

// runMCPTopicArgs calls op's tool with args (a map or raw bytes).
func runMCPTopicArgs(ctx context.Context, h *ServeHarness, op TopicOp, args any, caller SurfaceCaller) (TopicResult, error) {
	if h.MCPURL == "" {
		return TopicResult{}, errors.New("testkit: Topic MCP call: harness has no MCP surface (CLI-only harness)")
	}
	o, err := TopicOperationFor(op)
	if err != nil {
		return TopicResult{}, err
	}
	session, err := dialForCaller(ctx, h, caller)
	if err != nil {
		return TopicResult{}, err
	}
	defer func() { _ = session.Close() }()
	callCtx, cancel := context.WithTimeout(ctx, httpDefaultTimeout)
	defer cancel()
	callRes, err := session.CallTool(callCtx, &sdk.CallToolParams{Name: o.Tool, Arguments: args})
	if err != nil {
		return TopicResult{}, caller.redactErr(fmt.Errorf("%s CallTool: %w", o.Tool, err))
	}
	text := mcpTextOf(callRes)
	res := TopicResult{Surface: StatusSurfaceMCP, Op: op, IsError: callRes.IsError}
	if callRes.IsError {
		res.ErrorText = text
		return res, nil
	}
	res.Output = []byte(text)
	if err := decodeTopicOutput(&res); err != nil {
		return res, caller.redactErr(err)
	}
	return res, caller.redactErr(checkTopicStructured(res, callRes.StructuredContent))
}

// RunTopic runs req on both surfaces of h declaring caller and returns
// the results keyed by StatusSurfaceCLI and StatusSurfaceMCP, for
// CheckTopicEquivalence.
func RunTopic(ctx context.Context, h *ServeHarness, req TopicRequest, caller SurfaceCaller) (map[string]TopicResult, error) {
	cli, err := RunCLITopic(ctx, h, req, caller)
	if err != nil {
		return nil, fmt.Errorf("surface %q: %w", StatusSurfaceCLI, err)
	}
	mcp, err := RunMCPTopic(ctx, h, req, caller)
	if err != nil {
		return nil, fmt.Errorf("surface %q: %w", StatusSurfaceMCP, err)
	}
	return map[string]TopicResult{StatusSurfaceCLI: cli, StatusSurfaceMCP: mcp}, nil
}

// isAdminSecretLine reports whether stderr line is a secrets reader's
// fixed admin-secret message: the CLI prefix then the insecure-secret
// message or a secrets-file load failure.
func isAdminSecretLine(line string) bool {
	msg, ok := strings.CutPrefix(line, CLIRefusalPrefix)
	if !ok {
		return false
	}
	return msg == config.AdminSecretInsecureMessage ||
		(strings.HasPrefix(msg, "secrets file ") && strings.Contains(msg, " not loaded: "))
}

// TopicCanonical returns r's success output or rejection text in the form
// both surfaces reduce to, whether r is a rejection and whether it is a
// tier-1 rejection (an MCP schema error, whose text is exempt from the
// comparison). The error names the convention r breaks: a CLI success
// without exactly one trailing newline, any stderr line beyond a leading
// admin-secret line, a CLI rejection with stdout output or without the
// "recall: " prefix, an MCP success with a trailing newline.
func TopicCanonical(r TopicResult) (canonical string, rejected, tier1 bool, err error) {
	switch r.Surface {
	case StatusSurfaceMCP:
		if r.IsError {
			return r.ErrorText, true, topicSchemaErrorText(r), nil
		}
		if strings.HasSuffix(string(r.Output), "\n") {
			return "", false, false, errors.New("MCP success text has a trailing newline")
		}
		return string(r.Output), false, false, nil
	case StatusSurfaceCLI:
	default:
		return "", false, false, fmt.Errorf("unknown surface %q", r.Surface)
	}
	lines := []string{}
	if r.ErrorText != "" {
		lines = strings.Split(r.ErrorText, "\n")
	}
	if len(lines) > 0 && isAdminSecretLine(lines[0]) {
		lines = lines[1:]
	}
	if r.ExitCode == 0 {
		if len(lines) != 0 {
			return "", false, false, fmt.Errorf("CLI success wrote stderr beyond the admin-secret line: %q", strings.Join(lines, "\n"))
		}
		out := string(r.Output)
		body, ok := strings.CutSuffix(out, "\n")
		if !ok || strings.HasSuffix(body, "\n") {
			return "", false, false, fmt.Errorf("CLI success output does not end in exactly one newline: %q", out)
		}
		return body, false, false, nil
	}
	if len(r.Output) != 0 {
		return "", true, false, fmt.Errorf("CLI rejection wrote stdout: %q", r.Output)
	}
	if len(lines) != 1 {
		return "", true, false, fmt.Errorf("CLI rejection stderr is not exactly one line after the admin-secret line: %q", strings.Join(lines, "\n"))
	}
	text, ok := strings.CutPrefix(lines[0], CLIRefusalPrefix)
	if !ok {
		return "", true, false, fmt.Errorf("CLI rejection line lacks the %q prefix: %q", CLIRefusalPrefix, lines[0])
	}
	return text, true, false, nil
}

// topicSchemaErrorText reports whether an MCP rejection is the tool's
// tier-1 schema error ("<tool>: invalid arguments: ...").
func topicSchemaErrorText(r TopicResult) bool {
	o, err := TopicOperationFor(r.Op)
	return err == nil && strings.HasPrefix(r.ErrorText, o.Tool+": invalid arguments: ")
}

// CheckTopicEquivalence returns nil when every result has the same
// outcome and the same canonical form (TopicCanonical): byte-identical
// outputs or identical rejection texts under the per-surface conventions
// and nothing else. A tier-1 rejection on any result compares by outcome
// only. Keys are labels for the diagnostic; an empty map is an error and
// one result is checked against the conventions only.
func CheckTopicEquivalence(results map[string]TopicResult) error {
	if len(results) == 0 {
		return errors.New("testkit.CheckTopicEquivalence: no results supplied")
	}
	labels := make([]string, 0, len(results))
	for label := range results {
		labels = append(labels, label)
	}
	sort.Strings(labels)

	var lines []string
	canon := map[string]string{}
	rejected := map[string]bool{}
	tier1 := map[string]bool{}
	for _, label := range labels {
		c, rej, t1, err := TopicCanonical(results[label])
		if err != nil {
			lines = append(lines, fmt.Sprintf("%q (%s): %v", label, results[label].Surface, err))
		}
		canon[label], rejected[label], tier1[label] = c, rej, t1
	}
	base := labels[0]
	for _, label := range labels[1:] {
		if rejected[label] != rejected[base] {
			lines = append(lines, fmt.Sprintf("%q %s but %q %s: %q vs %q", label, outcome(rejected[label]),
				base, outcome(rejected[base]), canon[label], canon[base]))
			continue
		}
		if rejected[label] && (tier1[label] || tier1[base]) {
			continue
		}
		if canon[label] != canon[base] {
			lines = append(lines, fmt.Sprintf("%q diverges from %q: %s", label, base, firstDifference(canon[base], canon[label])))
		}
	}
	if len(lines) == 0 {
		return nil
	}
	return fmt.Errorf("Topic equivalence failed:\n  %s", strings.Join(lines, "\n  "))
}

// TopicToolInputSchema is the part of the Topic tool's input schema the
// name pins read.
type TopicToolInputSchema = PosterToolInputSchema

// TopicToolSchema lists the tools of h's MCP surface and returns op's
// tool's input schema.
func TopicToolSchema(ctx context.Context, h *ServeHarness, op TopicOp) (TopicToolInputSchema, error) {
	var zero TopicToolInputSchema
	if h == nil {
		return zero, errors.New("testkit.TopicToolSchema: nil harness")
	}
	o, err := TopicOperationFor(op)
	if err != nil {
		return zero, err
	}
	return mcpToolSchema(ctx, h, o.Tool)
}

// TopicMergeReq supplies both merge keys, including explicitly empty ones.
func TopicMergeReq(into, from string) TopicRequest {
	return TopicRequest{Op: TopicOpMerge, IntoKey: &into, FromKey: &from}
}
