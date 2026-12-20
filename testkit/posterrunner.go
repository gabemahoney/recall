package testkit

// Cross-surface poster runners. Sibling of
// surfacerunner.go (query pages), statusrunner.go (status) and
// refusalrunner.go (refusals): the same ServeHarness and env
// discipline, for the poster operations `recall poster
// list|get|lookup|conversations` and `recall conversation members`, and
// recall_poster_list|get|lookup|conversations and
// recall_conversation_members (the last two are the membership
// reads).
//
// # Scope
//
//   - PosterRequest, the surface-neutral request: an operation, the
//     positional poster ID, lookup name or conversation reference, and
//     the list, lookup and membership parameters. Every field the
//     caller sets is sent, exactly as set, on both surfaces, including
//     combinations a surface rejects (a cursor with fresh parameters),
//     so rejection tests drive the real validation.
//   - PosterParamSpellings and PosterOperations, the one name table
//     (CLI flag or positional → MCP parameter, command path →
//     tool name). RunCLIPoster and RunMCPPoster build every argv and
//     argument map from it, so no test file hand-builds them, and the
//     parity test pins the names against it.
//   - RunCLIPoster runs the real binary with --json; RunMCPPoster calls
//     the real MCP Streamable HTTP endpoint. Both return a PosterResult:
//     the output bytes unmodified, the decoded list page, record,
//     lookup page or membership page, or the rejection text with the
//     exit code or IsError flag. Membership MCP runners also check text
//     against structured content before decoding. NextCursor, MembershipKeys and
//     MembershipPaging read a paged result's cursor, a membership
//     page's entry keys and its has_more and more_beyond_budget flags.
//   - CheckPosterEquivalence compares any number of results (two
//     surfaces, or a baseline and a row) under the per-surface
//     conventions below and reports the first difference: its byte
//     offset and, when both sides are JSON, the path of the first
//     diverging JSON field.
//   - RunCLIPosterHelp and PosterToolSchema expose the names each
//     surface advertises (`--help`, the tool's input schema) for the
//     name pins.
//   - LoadPosterPagingSources loads poster-paging records into a state
//     directory and keeps each instance's harness open (the shared
//     loader of the core, CLI and acceptance poster tests);
//     PreparePosterPagingState loads the base fixture through it into a
//     state directory that a connector-deployment serve can serve.
//
// # Per-surface conventions
//
// The surfaces are byte-identical apart from these, which
// CheckPosterEquivalence (through PosterCanonical) accepts and nothing
// else:
//
//   - Success output: the CLI's JSON encoder ends its output with
//     exactly one "\n"; the MCP TextContent carries the same bytes with
//     no trailing newline (as `recall query --json` against
//     recall_query). The canonical output is the CLI's stdout minus
//     that one newline, and the MCP text as is; a missing or doubled
//     CLI newline, or an MCP trailing newline, is a difference.
//   - Rejection prefix: the CLI prints "recall: <text>" on stderr
//     (CLIRefusalPrefix) and exits non-zero with nothing on stdout; MCP
//     returns a tool error whose text is "<tool>: <text>".
//   - Parameter spelling: the CLI names a parameter by its flag
//     ("--max-total") or positional ("<poster-id>"), MCP by its
//     parameter name ("max_total"), as whole words.
//   - Bound wording: MCP words a list parameter's bound "<param>
//     <reason>" ("k must be >= 1 (got 0)", recall_query's style), the
//     CLI "<flag>: <reason>" ("--k: must be >= 1 (got 0)"). The
//     canonical form is "<param>: <reason>".
//   - Caller refusal (the membership reads only): MCP returns
//     the fixed refusal text bare, with no tool prefix, as recall_query
//     does; the CLI prints it after "recall: ". Only the three fixed
//     caller texts (core.RefusalCallerIdentityMissing,
//     core.RefusalCallerNotRecognized,
//     core.RefusalVisibilityConfigMissing) are accepted bare.
//   - Disabled-mode warning: in disabled mode a CLI membership
//     read writes the fixed warning line ("recall: " and
//     core.DisabledModeWarning) on stderr first; MCP has no stderr. The
//     canonical form drops that one leading line, on success and on
//     rejection alike.
//
// # Extension
//
// A later operation is a PosterOp value with a row in PosterOperations
// and, for new parameters, fields on PosterRequest with rows in
// PosterParamSpellings, a decode case in decodePosterOutput and, for a
// paged result, a case in PosterResult.NextCursor; lookup and membership reads also supply cursors (PosterOpConversations,
// PosterOpMembers) that way, adding only the caller-refusal and
// disabled-mode conventions above, which a gated read needs and an
// open record read never meets.
//
// A caller declaration is not a request field: the sibling runners
// RunCLIPosterCaller and RunMCPPosterCaller (postercaller.go) take it
// as a SurfaceCaller alongside the same PosterRequest, and build the
// argv, argument map and decoded result through the same
// posterCLIArgs, posterMCPArgs and decodePosterOutput, so every
// operation in PosterOperations, lookup and its continuation cursors
// included, runs with a declaration without further change.
//
// Nothing here fails a testing.TB except the two loaders:
// runners return transport and decode failures as errors and a
// rejection as a PosterResult, so a test pins its own diagnostic.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
)

// PosterOp is one poster operation.
type PosterOp string

const (
	// PosterOpList is `recall poster list` / recall_poster_list.
	PosterOpList PosterOp = "list"
	// PosterOpGet is `recall poster get <poster-id>` / recall_poster_get.
	PosterOpGet PosterOp = "get"
	// PosterOpLookup is `recall poster lookup <name>` /
	// recall_poster_lookup.
	PosterOpLookup PosterOp = "lookup"
	// PosterOpConversations is `recall poster conversations <poster-id>`
	// / recall_poster_conversations: a membership read.
	PosterOpConversations PosterOp = "conversations"
	// PosterOpMembers is `recall conversation members
	// <conversation-ref>` / recall_conversation_members: a
	// membership read.
	PosterOpMembers PosterOp = "members"
)

// IsMembership reports whether op is a membership read: protected
// data, read under the caller gate, unlike the open
// poster records of list, get and lookup.
func (op PosterOp) IsMembership() bool {
	return op == PosterOpConversations || op == PosterOpMembers
}

// PosterRequest is the surface-neutral poster request. Pointer fields
// keep an absent parameter apart from an explicit zero value
// (--bot=false, --k 0, --source "", an empty lookup name); an empty
// PosterID, Conversation or Cursor is absent.
type PosterRequest struct {
	Op PosterOp

	// PosterID is the positional <poster-id> / poster_id of get and of
	// poster conversations.
	PosterID string

	// Conversation is conversation members' positional
	// <conversation-ref> / conversation.
	Conversation string

	// Name is lookup's positional <name> / name, sent raw; Exact is
	// lookup's --exact / exact.
	Name  *string
	Exact *bool

	HumansOnly  *bool
	Bot         *bool
	Source      *string
	IncludeGone *bool
	K           *int
	MaxTotal    *int
	Cursor      string
}

// PosterOperation is one operation's names on each surface.
type PosterOperation struct {
	Op PosterOp
	// Command is the CLI command path under `recall`.
	Command []string
	// Tool is the MCP tool name.
	Tool string
	// Params are the operation's parameters, in table order.
	Params []core.PosterParam
}

// PosterOperations is the operation half of the name table.
var PosterOperations = []PosterOperation{
	{
		Op:      PosterOpList,
		Command: []string{"poster", "list"},
		Tool:    "recall_poster_list",
		Params: []core.PosterParam{
			core.PosterParamBot, core.PosterParamSource, core.PosterParamIncludeGone,
			core.PosterParamK, core.PosterParamMaxTotal, core.PosterParamCursor,
		},
	},
	{
		Op:      PosterOpGet,
		Command: []string{"poster", "get"},
		Tool:    "recall_poster_get",
		Params:  []core.PosterParam{core.PosterParamPosterID},
	},
	{
		Op:      PosterOpLookup,
		Command: []string{"poster", "lookup"},
		Tool:    "recall_poster_lookup",
		Params: []core.PosterParam{
			core.PosterParamName, core.PosterParamExact,
			core.PosterParamK, core.PosterParamMaxTotal, core.PosterParamCursor,
		},
	},
	{
		Op:      PosterOpConversations,
		Command: []string{"poster", "conversations"},
		Tool:    "recall_poster_conversations",
		Params: []core.PosterParam{
			core.PosterParamPosterID, core.PosterParamK, core.PosterParamMaxTotal, core.PosterParamCursor,
		},
	},
	{
		Op:      PosterOpMembers,
		Command: []string{"conversation", "members"},
		Tool:    "recall_conversation_members",
		Params: []core.PosterParam{
			core.PosterParamConversation, core.PosterParamK, core.PosterParamMaxTotal, core.PosterParamHumansOnly, core.PosterParamCursor,
		},
	},
}

// PosterParamSpelling is one parameter's names: MCP is the canonical
// core.PosterParam; CLI is the flag, or for a positional the usage
// placeholder.
type PosterParamSpelling struct {
	MCP        core.PosterParam
	CLI        string
	Positional bool

	// value returns the request's value for the parameter and whether
	// it is set: a bool, an int or a string.
	value func(PosterRequest) (any, bool)
}

// PosterParamSpellings is the parameter half of the name table,
// and the only place a poster parameter is spelled for either surface.
var PosterParamSpellings = []PosterParamSpelling{
	{MCP: core.PosterParamPosterID, CLI: "<poster-id>", Positional: true, value: func(r PosterRequest) (any, bool) { return r.PosterID, r.PosterID != "" }},
	{MCP: core.PosterParamConversation, CLI: "<conversation-ref>", Positional: true, value: func(r PosterRequest) (any, bool) { return r.Conversation, r.Conversation != "" }},
	{MCP: core.PosterParamName, CLI: "<name>", Positional: true, value: func(r PosterRequest) (any, bool) { return derefAny(r.Name) }},
	{MCP: core.PosterParamExact, CLI: "--exact", value: func(r PosterRequest) (any, bool) { return derefAny(r.Exact) }},
	{MCP: core.PosterParamHumansOnly, CLI: "--humans-only", value: func(r PosterRequest) (any, bool) { return derefAny(r.HumansOnly) }},
	{MCP: core.PosterParamBot, CLI: "--bot", value: func(r PosterRequest) (any, bool) { return derefAny(r.Bot) }},
	{MCP: core.PosterParamSource, CLI: "--source", value: func(r PosterRequest) (any, bool) { return derefAny(r.Source) }},
	{MCP: core.PosterParamIncludeGone, CLI: "--include-gone", value: func(r PosterRequest) (any, bool) { return derefAny(r.IncludeGone) }},
	{MCP: core.PosterParamK, CLI: "--k", value: func(r PosterRequest) (any, bool) { return derefAny(r.K) }},
	{MCP: core.PosterParamMaxTotal, CLI: "--max-total", value: func(r PosterRequest) (any, bool) { return derefAny(r.MaxTotal) }},
	{MCP: core.PosterParamCursor, CLI: "--cursor", value: func(r PosterRequest) (any, bool) { return r.Cursor, r.Cursor != "" }},
}

// derefAny returns *p and true, or nil and false for a nil p.
func derefAny[T any](p *T) (any, bool) {
	if p == nil {
		return nil, false
	}
	return *p, true
}

// posterCommandName is op's CLI command path under `recall`, for
// diagnostics; the operation's name when it has no row.
func posterCommandName(op PosterOp) string {
	if o, err := PosterOperationFor(op); err == nil {
		return strings.Join(o.Command, " ")
	}
	return string(op)
}

// PosterOperationFor returns op's row of PosterOperations.
func PosterOperationFor(op PosterOp) (PosterOperation, error) {
	for _, o := range PosterOperations {
		if o.Op == op {
			return o, nil
		}
	}
	return PosterOperation{}, fmt.Errorf("testkit: unknown poster operation %q", op)
}

// PosterResult is what one surface returned for one poster request.
type PosterResult struct {
	// Surface is StatusSurfaceCLI or StatusSurfaceMCP.
	Surface string
	// Op is the request's operation.
	Op PosterOp

	// Output is the success output as the surface wrote it: the CLI's
	// stdout bytes, or the MCP result's TextContent. On a CLI rejection
	// it is whatever reached stdout (nothing, when the CLI is correct);
	// on an MCP rejection it is empty.
	Output []byte

	// Page is the decoded list page, Record the decoded record,
	// LookupPage the decoded lookup page, ConversationsPage the decoded
	// poster-conversations page and MembersPage the decoded
	// conversation-members page, on success.
	Page              *core.PosterPage
	Record            *core.PosterRecord
	LookupPage        *core.PosterLookupPage
	ConversationsPage *core.PosterConversationsPage
	MembersPage       *core.ConversationMembersPage

	// ErrText is the CLI's stderr without its final newline (so
	// "recall: <text>" for a rejection, empty on a clean success), or
	// the MCP text on a tool error.
	ErrText string

	// ExitCode is the CLI's exit code; 0 for MCP.
	ExitCode int
	// IsError is the MCP result's IsError flag; false for the CLI.
	IsError bool
}

// Rejected reports whether the surface rejected the request: a non-zero
// CLI exit or an MCP tool error.
func (r PosterResult) Rejected() bool {
	if r.Surface == StatusSurfaceMCP {
		return r.IsError
	}
	return r.ExitCode != 0
}

// NextCursor returns the resume cursor of a successful paged result (a
// list, lookup or membership page), or "" on the final page, for a
// record and for a rejection.
func (r PosterResult) NextCursor() string {
	switch {
	case r.Page != nil && r.Page.NextCursor != nil:
		return *r.Page.NextCursor
	case r.LookupPage != nil && r.LookupPage.NextCursor != nil:
		return *r.LookupPage.NextCursor
	case r.ConversationsPage != nil && r.ConversationsPage.NextCursor != nil:
		return *r.ConversationsPage.NextCursor
	case r.MembersPage != nil && r.MembersPage.NextCursor != nil:
		return *r.MembersPage.NextCursor
	}
	return ""
}

// MembershipPaging returns a successful membership page's has_more and
// more_beyond_budget flags, and false for every other result.
func (r PosterResult) MembershipPaging() (hasMore, moreBeyondBudget, ok bool) {
	switch {
	case r.ConversationsPage != nil:
		return r.ConversationsPage.HasMore, r.ConversationsPage.MoreBeyondBudget, true
	case r.MembersPage != nil:
		return r.MembersPage.HasMore, r.MembersPage.MoreBeyondBudget, true
	}
	return false, false, false
}

// MembershipKeys returns a successful membership page's entry keys in
// page order: the conversation references of a poster-conversations
// page, the poster IDs of a conversation-members page; nil for every
// other result.
func (r PosterResult) MembershipKeys() []string {
	var out []string
	switch {
	case r.ConversationsPage != nil:
		out = make([]string, 0, len(r.ConversationsPage.Results))
		for _, c := range r.ConversationsPage.Results {
			out = append(out, c.Conversation)
		}
	case r.MembersPage != nil:
		out = make([]string, 0, len(r.MembersPage.Results))
		for _, m := range r.MembersPage.Results {
			out = append(out, m.PosterID)
		}
	}
	return out
}

// posterCLIArgs maps req onto `recall --state-dir <dir> poster <op>
// --json ...`: every set parameter in table order, the positional last.
// Booleans use the --flag=value form, the only one that can say false.
func posterCLIArgs(stateDir string, req PosterRequest) ([]string, error) {
	op, err := PosterOperationFor(req.Op)
	if err != nil {
		return nil, err
	}
	args := append([]string{"--state-dir", stateDir}, op.Command...)
	args = append(args, "--json")
	var positional []string
	for _, p := range PosterParamSpellings {
		v, ok := p.value(req)
		if !ok {
			continue
		}
		if p.Positional {
			positional = append(positional, fmt.Sprint(v))
			continue
		}
		switch v := v.(type) {
		case bool:
			args = append(args, p.CLI+"="+strconv.FormatBool(v))
		case int:
			args = append(args, p.CLI, strconv.Itoa(v))
		case string:
			args = append(args, p.CLI, v)
		default:
			return nil, fmt.Errorf("testkit: poster parameter %q has unsupported type %T", p.MCP, v)
		}
	}
	return append(args, positional...), nil
}

// posterMCPArgs maps req onto the tool's argument map: every set
// parameter under its MCP name.
func posterMCPArgs(req PosterRequest) map[string]any {
	out := map[string]any{}
	for _, p := range PosterParamSpellings {
		if v, ok := p.value(req); ok {
			out[string(p.MCP)] = v
		}
	}
	return out
}

// RunCLIPoster runs req as a one-shot `recall poster <op> --json`
// subprocess against h's state directory, with RunCLI's env discipline,
// and returns what came back. A non-zero exit is a result, not an
// error; the error is for a failure to run (a child killed because ctx
// ended included, cliRunErr), or a success output that does not decode.
func RunCLIPoster(ctx context.Context, h *ServeHarness, req PosterRequest) (PosterResult, error) {
	if h == nil {
		return PosterResult{}, errors.New("testkit.RunCLIPoster: nil harness")
	}
	args, err := posterCLIArgs(h.StateDir, req)
	if err != nil {
		return PosterResult{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, surfaceCallTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, h.BinPath, args...)
	cmd.Env = append(sanitisedServeEnv(), h.Env...)
	if err := CheckSidecarEnv(cmd.Env); err != nil {
		return PosterResult{}, fmt.Errorf("run recall %s: %w", posterCommandName(req.Op), err)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	code := 0
	if err := cliRunErr(ctx, cmd.Run()); err != nil {
		var ee *exec.ExitError
		if !errors.As(err, &ee) {
			return PosterResult{}, fmt.Errorf("run recall %s: %w", posterCommandName(req.Op), err)
		}
		code = ee.ExitCode()
	}
	res := PosterResult{
		Surface:  StatusSurfaceCLI,
		Op:       req.Op,
		Output:   stdout.Bytes(),
		ErrText:  strings.TrimSuffix(stderr.String(), "\n"),
		ExitCode: code,
	}
	if code != 0 {
		return res, nil
	}
	return res, decodePosterOutput(&res)
}

// RunMCPPoster calls req's tool over h's loopback Streamable HTTP
// transport and returns what came back. A tool error is a result, not
// an error; the error is for a failure to call, or a success text that
// does not decode.
func RunMCPPoster(ctx context.Context, h *ServeHarness, req PosterRequest) (PosterResult, error) {
	if h == nil {
		return PosterResult{}, errors.New("testkit.RunMCPPoster: nil harness")
	}
	if h.MCPURL == "" {
		return PosterResult{}, errors.New("testkit.RunMCPPoster: harness has no MCP surface (CLI-only harness)")
	}
	op, err := PosterOperationFor(req.Op)
	if err != nil {
		return PosterResult{}, err
	}
	session, err := DialMCPHTTP(ctx, h.MCPURL)
	if err != nil {
		return PosterResult{}, err
	}
	defer func() { _ = session.Close() }()
	callCtx, cancel := context.WithTimeout(ctx, httpDefaultTimeout)
	defer cancel()
	callRes, err := session.CallTool(callCtx, &sdk.CallToolParams{Name: op.Tool, Arguments: posterMCPArgs(req)})
	if err != nil {
		return PosterResult{}, fmt.Errorf("%s CallTool: %w", op.Tool, err)
	}
	text := mcpTextOf(callRes)
	res := PosterResult{Surface: StatusSurfaceMCP, Op: req.Op, IsError: callRes.IsError}
	if callRes.IsError {
		res.ErrText = text
		return res, nil
	}
	res.Output = []byte(text)
	if err := checkMembershipStructured(res, callRes.StructuredContent); err != nil {
		return res, err
	}
	return res, decodePosterOutput(&res)
}

// decodePosterOutput decodes a success output into res.Page,
// res.Record, res.LookupPage, res.ConversationsPage or res.MembersPage.
func decodePosterOutput(res *PosterResult) error {
	var err error
	switch res.Op {
	case PosterOpList:
		res.Page = &core.PosterPage{}
		err = json.Unmarshal(res.Output, res.Page)
	case PosterOpGet:
		res.Record = &core.PosterRecord{}
		err = json.Unmarshal(res.Output, res.Record)
	case PosterOpLookup:
		res.LookupPage = &core.PosterLookupPage{}
		err = json.Unmarshal(res.Output, res.LookupPage)
	case PosterOpConversations:
		res.ConversationsPage = &core.PosterConversationsPage{}
		err = json.Unmarshal(res.Output, res.ConversationsPage)
	case PosterOpMembers:
		res.MembersPage = &core.ConversationMembersPage{}
		err = json.Unmarshal(res.Output, res.MembersPage)
	default:
		return fmt.Errorf("testkit: unknown poster operation %q", res.Op)
	}
	if err != nil {
		return fmt.Errorf("decode %s poster %s output: %w\n--- output ---\n%s", res.Surface, res.Op, err, res.Output)
	}
	return nil
}

// RunPoster runs req on both surfaces of h and returns the results
// keyed by StatusSurfaceCLI and StatusSurfaceMCP, for
// CheckPosterEquivalence.
func RunPoster(ctx context.Context, h *ServeHarness, req PosterRequest) (map[string]PosterResult, error) {
	cli, err := RunCLIPoster(ctx, h, req)
	if err != nil {
		return nil, fmt.Errorf("surface %q: %w", StatusSurfaceCLI, err)
	}
	mcp, err := RunMCPPoster(ctx, h, req)
	if err != nil {
		return nil, fmt.Errorf("surface %q: %w", StatusSurfaceMCP, err)
	}
	return map[string]PosterResult{StatusSurfaceCLI: cli, StatusSurfaceMCP: mcp}, nil
}

// PosterCanonical returns r's output or rejection text in the canonical
// form the per-surface conventions (file comment) reduce both surfaces
// to, and whether r is a rejection. The error names the convention r
// breaks: a CLI success without its single trailing newline or with
// stderr output, an MCP success with a trailing newline, a CLI
// rejection with stdout output or without the "recall: " prefix, an MCP
// rejection without its tool prefix (a membership read's bare caller
// refusal excepted).
func PosterCanonical(r PosterResult) (canonical string, rejected bool, err error) {
	if r.Surface != StatusSurfaceCLI && r.Surface != StatusSurfaceMCP {
		return "", false, fmt.Errorf("unknown surface %q", r.Surface)
	}
	rejected = r.Rejected()
	errText := r.ErrText
	if r.Surface == StatusSurfaceCLI && r.Op.IsMembership() {
		errText = withoutDisabledModeWarning(errText)
	}
	if !rejected {
		out := string(r.Output)
		if r.Surface == StatusSurfaceMCP {
			if strings.HasSuffix(out, "\n") {
				return out, false, errors.New("MCP text ends with a newline; the JSON text carries none")
			}
			return out, false, nil
		}
		if errText != "" {
			return out, false, fmt.Errorf("CLI succeeded but wrote to stderr: %q", errText)
		}
		trimmed, ok := strings.CutSuffix(out, "\n")
		if !ok || strings.HasSuffix(trimmed, "\n") {
			return out, false, errors.New("CLI stdout does not end with exactly one newline")
		}
		return trimmed, false, nil
	}

	op, err := PosterOperationFor(r.Op)
	if err != nil {
		return "", true, err
	}
	if r.Surface == StatusSurfaceMCP {
		if r.Op.IsMembership() && slices.Contains(posterCallerRefusals, r.ErrText) {
			return r.ErrText, true, nil
		}
		text, ok := strings.CutPrefix(r.ErrText, op.Tool+": ")
		if !ok {
			return r.ErrText, true, fmt.Errorf("MCP tool error %q lacks the %q prefix", r.ErrText, op.Tool+": ")
		}
		return canonicalPosterBound(text), true, nil
	}
	if len(r.Output) > 0 {
		return errText, true, fmt.Errorf("CLI rejection also wrote stdout %q", r.Output)
	}
	text, ok := strings.CutPrefix(errText, CLIRefusalPrefix)
	if !ok {
		return errText, true, fmt.Errorf("CLI rejection %q lacks the %q prefix", errText, CLIRefusalPrefix)
	}
	if r.Op.IsMembership() && slices.Contains(posterCallerRefusals, text) {
		return text, true, nil
	}
	return cliToMCPNames(text), true, nil
}

// posterCallerRefusals are the fixed caller refusal texts a membership
// read returns bare on MCP.
var posterCallerRefusals = []string{
	core.RefusalCallerIdentityMissing,
	core.RefusalCallerNotRecognized,
	core.RefusalVisibilityConfigMissing,
}

// PosterDisabledModeWarning is the line a CLI membership read writes on
// stderr in disabled mode, before its output or rejection.
const PosterDisabledModeWarning = CLIRefusalPrefix + core.DisabledModeWarning

// withoutDisabledModeWarning drops a leading disabled-mode warning line
// from a CLI stderr text.
func withoutDisabledModeWarning(errText string) string {
	if errText == PosterDisabledModeWarning {
		return ""
	}
	if rest, ok := strings.CutPrefix(errText, PosterDisabledModeWarning+"\n"); ok {
		return rest
	}
	return errText
}

// canonicalPosterBound rewrites MCP's "<param> <reason>" for a list
// parameter other than the cursor to "<param>: <reason>". Lookup's
// bounded parameters (k, max_total) are list parameters too; its name
// errors are already worded "name: <reason>" on MCP.
func canonicalPosterBound(text string) string {
	for _, p := range core.PosterListFreshParams() {
		if rest, ok := strings.CutPrefix(text, string(p)+" "); ok {
			return string(p) + ": " + rest
		}
	}
	return text
}

// cliToMCPNames replaces each CLI spelling in text, as a whole word,
// with its MCP name, longest spelling first.
func cliToMCPNames(text string) string {
	spellings := append([]PosterParamSpelling(nil), PosterParamSpellings...)
	sort.SliceStable(spellings, func(i, j int) bool { return len(spellings[i].CLI) > len(spellings[j].CLI) })
	for _, p := range spellings {
		text = replaceWord(text, p.CLI, string(p.MCP))
	}
	return text
}

// replaceWord replaces every occurrence of word in s that is not part
// of a longer flag-like word (letters, digits, '-', '_' on either side).
func replaceWord(s, word, with string) string {
	var b strings.Builder
	for {
		i := strings.Index(s, word)
		if i < 0 {
			b.WriteString(s)
			return b.String()
		}
		end := i + len(word)
		if (i > 0 && isFlagWordByte(s[i-1])) || (end < len(s) && isFlagWordByte(s[end])) {
			b.WriteString(s[:end])
		} else {
			b.WriteString(s[:i])
			b.WriteString(with)
		}
		s = s[end:]
	}
}

func isFlagWordByte(c byte) bool {
	return c == '-' || c == '_' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

// CheckPosterEquivalence returns nil when every result has the same
// outcome (success or rejection) and the same canonical form
// (PosterCanonical): byte-identical outputs, or identical rejection
// texts, under the per-surface conventions and nothing else. Keys are
// labels for the diagnostic ("cli", "mcp", "baseline cli", ...); each
// result's Surface picks its conventions, so results of one surface
// from two states compare as readily as two surfaces. The error names
// each result that breaks a convention and the first difference of
// each result from the first label in sorted order, with its byte
// offset and the text around it. An empty map is an error; one result
// is checked against the conventions only.
func CheckPosterEquivalence(results map[string]PosterResult) error {
	if len(results) == 0 {
		return errors.New("testkit.CheckPosterEquivalence: no results supplied")
	}
	labels := make([]string, 0, len(results))
	for label := range results {
		labels = append(labels, label)
	}
	sort.Strings(labels)

	var lines []string
	canon := make(map[string]string, len(results))
	rejected := make(map[string]bool, len(results))
	for _, label := range labels {
		c, rej, err := PosterCanonical(results[label])
		if err != nil {
			lines = append(lines, fmt.Sprintf("%q (%s): %v", label, results[label].Surface, err))
		}
		canon[label], rejected[label] = c, rej
	}
	base := labels[0]
	for _, label := range labels[1:] {
		if rejected[label] != rejected[base] {
			lines = append(lines, fmt.Sprintf("%q %s but %q %s: %q vs %q", label, outcome(rejected[label]),
				base, outcome(rejected[base]), canon[label], canon[base]))
			continue
		}
		if canon[label] != canon[base] {
			field := ""
			if path, ok := jsonFirstDiffPath(canon[base], canon[label]); ok {
				field = fmt.Sprintf(" at field %q", path)
			}
			lines = append(lines, fmt.Sprintf("%q diverges from %q%s: %s", label, base, field, firstDifference(canon[base], canon[label])))
		}
	}
	if len(lines) == 0 {
		return nil
	}
	return fmt.Errorf("poster equivalence failed:\n  %s", strings.Join(lines, "\n  "))
}

func outcome(rejected bool) string {
	if rejected {
		return "was rejected"
	}
	return "succeeded"
}

// jsonFirstDiffPath returns the path of the first JSON value at which b
// differs from a ("results[2].current_name", "has_more", or "(top
// level)"), when both parse as JSON; false otherwise or when the two
// are equal as values (their bytes differ in layout only). Object keys
// are visited in sorted order, the union of both sides'.
func jsonFirstDiffPath(a, b string) (string, bool) {
	var va, vb any
	if json.Unmarshal([]byte(a), &va) != nil || json.Unmarshal([]byte(b), &vb) != nil {
		return "", false
	}
	path, diff := jsonDiff("", va, vb)
	if diff && path == "" {
		path = "(top level)"
	}
	return path, diff
}

// jsonDiff walks a and b together and returns the first diverging path.
func jsonDiff(path string, a, b any) (string, bool) {
	switch av := a.(type) {
	case map[string]any:
		bv, ok := b.(map[string]any)
		if !ok {
			return path, true
		}
		keys := slices.Sorted(maps.Keys(av))
		for k := range bv {
			if _, ok := av[k]; !ok {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		for _, k := range keys {
			child := k
			if path != "" {
				child = path + "." + k
			}
			if p, diff := jsonDiff(child, av[k], bv[k]); diff {
				return p, true
			}
		}
		return "", false
	case []any:
		bv, ok := b.([]any)
		if !ok {
			return path, true
		}
		for i := range max(len(av), len(bv)) {
			if i >= len(av) || i >= len(bv) {
				return fmt.Sprintf("%s[%d]", path, i), true
			}
			if p, diff := jsonDiff(fmt.Sprintf("%s[%d]", path, i), av[i], bv[i]); diff {
				return p, true
			}
		}
		return "", false
	}
	if a != b {
		return path, true
	}
	return "", false
}

// firstDifference describes the first byte at which b differs from a,
// with up to 40 bytes of context on each side.
func firstDifference(a, b string) string {
	i := 0
	for i < len(a) && i < len(b) && a[i] == b[i] {
		i++
	}
	window := func(s string) string {
		lo, hi := max(i-40, 0), min(i+40, len(s))
		if lo > len(s) {
			lo = len(s)
		}
		return strconv.Quote(s[lo:hi])
	}
	return fmt.Sprintf("first difference at byte %d (lengths %d vs %d): %s vs %s", i, len(a), len(b), window(a), window(b))
}

// RunCLIPosterHelp runs `recall poster <op> --help` and returns its
// stdout, for the name pins.
func RunCLIPosterHelp(ctx context.Context, h *ServeHarness, op PosterOp) (string, error) {
	if h == nil {
		return "", errors.New("testkit.RunCLIPosterHelp: nil harness")
	}
	o, err := PosterOperationFor(op)
	if err != nil {
		return "", err
	}
	args := append(append([]string{"--state-dir", h.StateDir}, o.Command...), "--help")
	ctx, cancel := context.WithTimeout(ctx, surfaceCallTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, h.BinPath, args...)
	cmd.Env = append(sanitisedServeEnv(), h.Env...)
	if err := CheckSidecarEnv(cmd.Env); err != nil {
		return "", fmt.Errorf("recall %s --help: %w", strings.Join(o.Command, " "), err)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cliRunErr(ctx, cmd.Run()); err != nil {
		return "", fmt.Errorf("recall %s --help: %w\n--- stderr ---\n%s", strings.Join(o.Command, " "), err, stderr.String())
	}
	return stdout.String(), nil
}

// PosterToolInputSchema is the part of a tool's input schema the name
// pins read.
type PosterToolInputSchema struct {
	// Properties are the parameter names, sorted.
	Properties []string
	// Required are the required parameter names, sorted.
	Required []string
	// AdditionalProperties is the schema's additionalProperties value;
	// nil when absent.
	AdditionalProperties *bool
}

// PosterToolSchema lists the tools of h's MCP surface and returns op's
// tool's input schema.
func PosterToolSchema(ctx context.Context, h *ServeHarness, op PosterOp) (PosterToolInputSchema, error) {
	var zero PosterToolInputSchema
	if h == nil {
		return zero, errors.New("testkit.PosterToolSchema: nil harness")
	}
	o, err := PosterOperationFor(op)
	if err != nil {
		return zero, err
	}
	return mcpToolSchema(ctx, h, o.Tool)
}

// mcpToolSchema lists the tools of h's MCP surface and returns the named
// tool's input schema.
func mcpToolSchema(ctx context.Context, h *ServeHarness, name string) (PosterToolInputSchema, error) {
	var zero PosterToolInputSchema
	session, err := DialMCPHTTP(ctx, h.MCPURL)
	if err != nil {
		return zero, err
	}
	defer func() { _ = session.Close() }()
	callCtx, cancel := context.WithTimeout(ctx, httpDefaultTimeout)
	defer cancel()
	list, err := session.ListTools(callCtx, &sdk.ListToolsParams{})
	if err != nil {
		return zero, fmt.Errorf("tools/list: %w", err)
	}
	for _, tool := range list.Tools {
		if tool.Name != name {
			continue
		}
		raw, err := json.Marshal(tool.InputSchema)
		if err != nil {
			return zero, fmt.Errorf("%s input schema: %w", name, err)
		}
		var s struct {
			Properties           map[string]json.RawMessage `json:"properties"`
			Required             []string                   `json:"required"`
			AdditionalProperties *bool                      `json:"additionalProperties"`
		}
		if err := json.Unmarshal(raw, &s); err != nil {
			return zero, fmt.Errorf("%s input schema: %w\n%s", name, err, raw)
		}
		out := PosterToolInputSchema{Required: append([]string(nil), s.Required...), AdditionalProperties: s.AdditionalProperties}
		for prop := range s.Properties {
			out.Properties = append(out.Properties, prop)
		}
		sort.Strings(out.Properties)
		sort.Strings(out.Required)
		return out, nil
	}
	return zero, fmt.Errorf("tools/list has no %s", name)
}

// PosterPagingState is a state directory holding the base poster-paging
// fixture (both instances), with no serve running.
type PosterPagingState struct {
	StateDir string
	// Connectors makes StateDir a connector deployment of the fixture's
	// two instances (ConnectorsMulti) when passed to
	// ServeOptions.Connectors or written into it. Its source paths do
	// not exist, so a serve's cycles fail as source_unavailable and
	// change no poster: every read sees the posters exactly as loaded.
	Connectors ConnectorsFixture
}

// LoadPosterPagingSources loads each instance's source records into one
// test-owned state directory: one in-process JSONL harness per instance,
// in instance-name order, on one test clock starting at ContractEpoch
// (so name times are whole test-clock seconds), with one cycle each. It
// returns the state directory and each instance's open Handle, whose
// JSONL harness a test may append to and cycle again; Load closes every
// store at cleanup. No connectors.yaml is written. It fails tb on any
// error. The sources are usually PosterPagingWorkRecords and
// PosterPagingHomeRecords, or PosterPagingBulkRecords for the paging
// defaults.
func LoadPosterPagingSources(tb testing.TB, sources map[string][]JSONLRecord) (string, map[string]*Handle) {
	tb.Helper()
	stateDir := tb.TempDir()
	clk := NewTestClock(ContractEpoch)
	handles := make(map[string]*Handle, len(sources))
	for _, inst := range slices.Sorted(maps.Keys(sources)) {
		h := Load(tb, Options{StateDir: stateDir, JSONL: &JSONLOptions{NoFile: true, Instance: inst, Clock: clk}})
		h.JSONL.RewriteSource(tb, RenderJSONLFile(sources[inst]...))
		if rep := h.JSONL.Cycle(tb); rep.InstanceError != nil || rep.Aborted {
			tb.Fatalf("testkit.LoadPosterPagingSources: instance %q cycle: error %v, aborted %v", inst, rep.InstanceError, rep.Aborted)
		}
		handles[inst] = h
	}
	return stateDir, handles
}

// PreparePosterPagingState loads the base poster-paging fixture (both
// instances) through LoadPosterPagingSources and closes the stores so
// the directory can be served. It fails tb on any error.
func PreparePosterPagingState(tb testing.TB) PosterPagingState {
	tb.Helper()
	stateDir, handles := LoadPosterPagingSources(tb, map[string][]JSONLRecord{
		PosterPagingInstanceHome: PosterPagingHomeRecords,
		PosterPagingInstanceWork: PosterPagingWorkRecords,
	})
	for _, inst := range slices.Sorted(maps.Keys(handles)) {
		if err := handles[inst].Close(); err != nil {
			tb.Fatalf("testkit.PreparePosterPagingState: instance %q close store: %v", inst, err)
		}
	}
	absent := tb.TempDir()
	return PosterPagingState{
		StateDir: stateDir,
		Connectors: ConnectorsMulti(
			filepath.Join(absent, PosterPagingInstanceWork+".jsonl"),
			filepath.Join(absent, PosterPagingInstanceHome+".jsonl"),
			filepath.Join(absent, ConnectorsInstanceDisabled+".jsonl"),
		),
	}
}

// checkMembershipStructured compares membership text with the structured
// payload, including absent keys versus null, before typed decoding.
func checkMembershipStructured(r PosterResult, structured any) error {
	if !r.Op.IsMembership() {
		return nil
	}
	var text any
	if err := json.Unmarshal(r.Output, &text); err != nil {
		return err
	}
	if !reflect.DeepEqual(text, structured) {
		return fmt.Errorf("membership MCP text and structured content differ")
	}
	return nil
}
