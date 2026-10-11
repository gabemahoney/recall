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
// The MCP half (RunMCPTopic, RunTopic, RunMCPTopicRaw,
// CheckTopicEquivalence, TopicToolSchema) arrives with the MCP binding.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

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
