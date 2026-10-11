package testkit

// Cross-surface Topic runners (SR-17.4, SR-14.1; Epic 5b): sibling of
// posterrunner.go, for the Topic operations `recall topic <op>` and
// recall_topic_<op>. This Epic fills the tables for usage only; each
// later operation Epic appends its rows.
//
// # Scope
//
//   - TopicRequest, the surface-neutral request: an operation and the
//     usage parameters. A pointer field keeps an absent parameter apart
//     from an explicit empty one (--owner "" is supplied; no --owner is
//     not).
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
	"slices"
	"sort"
	"strconv"
	"strings"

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
)

// TopicParam is an MCP property name of a Topic operation.
type TopicParam string

// The Topic parameters.
const (
	// TopicParamOwner is `owner` (--owner): admin only, the bot a call
	// acts on.
	TopicParamOwner TopicParam = "owner"
	// TopicParamIntent is `intent` (--intent): no effect on the result.
	TopicParamIntent TopicParam = "intent"
)

// topicGroupName is the CLI command group of every Topic command.
const topicGroupName = "topic"

// TopicJSONFlag is the CLI's output switch, which has no MCP property.
const TopicJSONFlag = "--json"

// TopicRequest is the surface-neutral Topic request. Every field the
// caller sets is sent as set, so tests drive the real validation.
type TopicRequest struct {
	Op TopicOp

	// Owner is `owner` / --owner; Intent is `intent` / --intent. A nil
	// pointer is an absent parameter; a pointer to "" is a supplied
	// empty one.
	Owner  *string
	Intent *string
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
}

// TopicParamSpelling is one parameter's names: MCP is the property name;
// CLI is the flag.
type TopicParamSpelling struct {
	MCP TopicParam
	CLI string

	// value returns the request's value for the parameter and whether it
	// is set.
	value func(TopicRequest) (any, bool)
}

// TopicParamSpellings is the parameter half of the name table, and the
// only place a Topic parameter is spelled for either surface.
var TopicParamSpellings = []TopicParamSpelling{
	{MCP: TopicParamOwner, CLI: "--owner", value: func(r TopicRequest) (any, bool) { return derefAny(r.Owner) }},
	{MCP: TopicParamIntent, CLI: "--intent", value: func(r TopicRequest) (any, bool) { return derefAny(r.Intent) }},
}

// TopicOwnerArg returns a pointer to v, for TopicRequest.Owner.
func TopicOwnerArg(v string) *string { return &v }

// TopicIntentArg returns a pointer to v, for TopicRequest.Intent.
func TopicIntentArg(v string) *string { return &v }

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

// topicCommandName is op's CLI command path joined, for diagnostics.
func topicCommandName(op TopicOp) string {
	if o, err := TopicOperationFor(op); err == nil {
		return strings.Join(o.Command, " ")
	}
	return string(op)
}

// TopicCLIArgs maps req onto `recall --state-dir <dir> topic <op> ...`:
// every set parameter in table order, then --json when asJSON. A set
// parameter is always sent as `flag value` (a separate token), so an
// empty value reaches the command's supplied rule.
func TopicCLIArgs(stateDir string, req TopicRequest, asJSON bool) ([]string, error) {
	op, err := TopicOperationFor(req.Op)
	if err != nil {
		return nil, err
	}
	args := append([]string{"--state-dir", stateDir}, op.Command...)
	for _, p := range TopicParamSpellings {
		v, ok := p.value(req)
		if !ok {
			continue
		}
		switch v := v.(type) {
		case string:
			args = append(args, p.CLI, v)
		case int:
			args = append(args, p.CLI, strconv.Itoa(v))
		default:
			return nil, fmt.Errorf("testkit: Topic parameter %q has unsupported type %T", p.MCP, v)
		}
	}
	if asJSON {
		args = append(args, TopicJSONFlag)
	}
	return args, nil
}

// TopicResult is what one surface returned for one Topic request.
type TopicResult struct {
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
	case TopicOpUsage:
		var u core.TopicUsageResult
		dec := json.NewDecoder(strings.NewReader(string(res.Output)))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&u); err != nil {
			return fmt.Errorf("decode recall %s output: %w", topicCommandName(res.Op), err)
		}
		res.Usage = &u
	default:
		return fmt.Errorf("testkit: no decoder for Topic operation %q", res.Op)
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
	args, err := TopicCLIArgs(h.StateDir, req, true)
	if err != nil {
		return TopicResult{}, err
	}
	out, err := runCLIOutcome(ctx, h, topicCommandName(req.Op), withCallerArgs(args, caller), caller)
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
	args, err := TopicCLIArgs(h.StateDir, req, false)
	if err != nil {
		return CLIOutcome{}, err
	}
	return runCLIOutcome(ctx, h, topicCommandName(req.Op), withCallerArgs(args, caller), caller)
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
	args, err := topicMCPArgs(req)
	if err != nil {
		return TopicResult{}, err
	}
	return runMCPTopicArgs(ctx, h, req.Op, args, caller)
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
	return res, caller.redactErr(decodeTopicOutput(&res))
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
