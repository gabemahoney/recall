package testkit

// Cross-surface refusal runner (SR-11.3, SR-18.2). Sibling of
// surfacerunner.go (query pages) and statusrunner.go (status): the same
// ServeHarness and env discipline, for operations that must be REFUSED.
// RunCLI and RunMCP return pages only and treat a refusal as a plain
// error, so they cannot check what a refusal carries; these executors
// can.
//
// # Scope
//
//   - Executors for a message read (recall query / recall_query: any
//     mode, fresh or continuing a cursor) and for annotate (recall
//     annotate / recall_annotate: by internal item ID or by
//     (source, external ID)), on both surfaces: RunCLIRefusal and
//     RunMCPRefusal take a RefusalOp.
//   - A CLI-only variant for state directories where serve does not or
//     cannot run (a config error makes serve refuse to start):
//     NewCLIOnlyHarness returns a ServeHarness with no process, which
//     RunCLIRefusal (and RunCLI and RunCLIStatus) accept.
//   - Each executor returns a RefusalResult: the raw refusal text, the
//     CLI exit code or the MCP IsError flag, and whether a payload (a
//     page, items or counts) came back.
//   - CheckRefusal asserts the refusal contract over a map of results:
//     every surface refused, none carried a payload, and the texts are
//     byte-identical once the CLI's "recall: " prefix is stripped (and
//     equal to the expected text, when one is given). A failure names
//     the diverging surface.
//
// The executors build every argv and MCP argument map here, so no test
// file hand-builds them (SR-18.2). The binary comes from
// EnsureRecallBinary, and the child env is sanitisedServeEnv plus the
// harness's recorded env, exactly as RunCLI's: no real backend is
// dialled. Later work (caller declarations) extends RefusalOp rather
// than adding parallel executors.
//
// Nothing here fails a testing.TB: executors return transport and
// setup failures as errors, and a refusal (or an unexpected success) as
// a RefusalResult, so a test pins its own diagnostic.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"sort"
	"strconv"
	"strings"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// CLIRefusalPrefix is the only thing the CLI adds to a refusal text:
// main prints every command error as "recall: <text>".
const CLIRefusalPrefix = "recall: "

// mcpAnnotateToolName is the MCP tool spelling of annotate (see
// internal/mcp/server.go), kept beside mcpStatusToolName's discipline.
const mcpAnnotateToolName = "recall_annotate"

// RefusalAnnotateTag is the tag a refused annotate tries to attach. A
// refused annotate writes nothing, so it must never be found on an
// item afterwards.
const RefusalAnnotateTag = "refusal-runner-tag"

// RefusalOp is one operation to drive on a surface: exactly one of
// Query and Annotate is set.
type RefusalOp struct {
	// Query is a message read: any mode, fresh or with a Cursor.
	Query *SurfaceRequest

	// Annotate is an annotate of one item.
	Annotate *RefusalAnnotate
}

// RefusalAnnotate names the item an annotate targets: ItemID, or
// Source and ExternalID together. The annotate attaches
// RefusalAnnotateTag.
type RefusalAnnotate struct {
	ItemID     int64
	Source     string
	ExternalID string
}

// String describes the operation for diagnostics.
func (op RefusalOp) String() string {
	switch {
	case op.Query != nil && op.Query.Cursor != "":
		return "query (cursor)"
	case op.Query != nil:
		mode := op.Query.Mode
		if mode == "" {
			mode = "default mode"
		}
		return "query (" + mode + ")"
	case op.Annotate != nil && op.Annotate.ItemID != 0:
		return "annotate (item id)"
	case op.Annotate != nil:
		return "annotate (external ref)"
	}
	return "empty op"
}

func (op RefusalOp) validate() error {
	if (op.Query == nil) == (op.Annotate == nil) {
		return errors.New("testkit: RefusalOp needs exactly one of Query and Annotate")
	}
	if a := op.Annotate; a != nil {
		byID := a.ItemID != 0
		byRef := a.Source != "" || a.ExternalID != ""
		if byID == byRef || (byRef && (a.Source == "" || a.ExternalID == "")) {
			return errors.New("testkit: RefusalAnnotate needs ItemID, or Source and ExternalID")
		}
	}
	return nil
}

// RefusalResult is what one surface returned for one operation.
type RefusalResult struct {
	// Surface is StatusSurfaceCLI or StatusSurfaceMCP.
	Surface string

	// Text is the refusal text as the surface rendered it: the CLI's
	// stderr without its final line terminator (so "recall: <text>"
	// for a refusal), or the MCP result's text content.
	Text string

	// ExitCode is the CLI's exit code; 0 for MCP.
	ExitCode int

	// IsError is the MCP result's IsError flag; false for the CLI.
	IsError bool

	// Payload reports that something besides the refusal text came
	// back: CLI stdout output, or MCP structured content, a non-text
	// content block, or text that decodes as JSON.
	Payload bool

	// Stdout is the CLI's stdout, for diagnostics; empty for MCP.
	Stdout string
}

// Refused reports whether the surface signalled a refusal: a non-zero
// CLI exit or an MCP tool error.
func (r RefusalResult) Refused() bool {
	if r.Surface == StatusSurfaceMCP {
		return r.IsError
	}
	return r.ExitCode != 0
}

// NewCLIOnlyHarness returns a harness with no serve process, for the
// CLI executors (RunCLIRefusal, RunCLI, RunCLIStatus) against a bare
// state directory: env is recorded as ServeOptions.Env would be. Its
// MCP fields are empty, so the MCP executors fail on it, and Close is a
// no-op.
func NewCLIOnlyHarness(stateDir string, env []string) (*ServeHarness, error) {
	if stateDir == "" {
		return nil, errors.New("testkit.NewCLIOnlyHarness: stateDir is required")
	}
	bin, err := EnsureRecallBinary()
	if err != nil {
		return nil, fmt.Errorf("build recall binary: %w", err)
	}
	return &ServeHarness{
		StateDir: stateDir,
		BinPath:  bin,
		Env:      append([]string(nil), env...),
	}, nil
}

// RunCLIRefusal runs op as a one-shot CLI subprocess (`recall query
// --json` or `recall annotate --json`) against h's state directory,
// with RunCLI's env discipline, and returns what came back. A non-zero
// exit is a result, not an error; the error is for a failure to run.
func RunCLIRefusal(ctx context.Context, h *ServeHarness, op RefusalOp) (RefusalResult, error) {
	if h == nil {
		return RefusalResult{}, errors.New("testkit.RunCLIRefusal: nil harness")
	}
	if err := op.validate(); err != nil {
		return RefusalResult{}, err
	}
	var args []string
	if op.Query != nil {
		args = buildCLIArgs(h.StateDir, *op.Query)
	} else {
		args = buildCLIAnnotateArgs(h.StateDir, *op.Annotate)
	}
	cmd := exec.CommandContext(ctx, h.BinPath, args...)
	cmd.Env = append(sanitisedServeEnv(), h.Env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	code := 0
	if err := cmd.Run(); err != nil {
		var ee *exec.ExitError
		if !errors.As(err, &ee) {
			return RefusalResult{}, fmt.Errorf("run recall %s: %w", op, err)
		}
		code = ee.ExitCode()
	}
	return RefusalResult{
		Surface:  StatusSurfaceCLI,
		Text:     strings.TrimSuffix(stderr.String(), "\n"),
		ExitCode: code,
		Payload:  stdout.Len() > 0,
		Stdout:   stdout.String(),
	}, nil
}

// buildCLIAnnotateArgs maps a RefusalAnnotate onto `recall annotate`.
func buildCLIAnnotateArgs(stateDir string, a RefusalAnnotate) []string {
	args := []string{"--state-dir", stateDir, "annotate", "--json", "--tag", RefusalAnnotateTag}
	if a.ItemID != 0 {
		return append(args, strconv.FormatInt(a.ItemID, 10))
	}
	return append(args, "--source", a.Source, "--external-id", a.ExternalID)
}

// mcpAnnotateArgs maps a RefusalAnnotate onto recall_annotate's
// arguments.
func mcpAnnotateArgs(a RefusalAnnotate) map[string]any {
	out := map[string]any{"tags": []string{RefusalAnnotateTag}}
	if a.ItemID != 0 {
		out["item_id"] = a.ItemID
		return out
	}
	out["source"] = a.Source
	out["external_id"] = a.ExternalID
	return out
}

// RunMCPRefusal calls op's tool (recall_query or recall_annotate) over
// h's loopback Streamable HTTP transport and returns what came back. A
// fresh query without an Intent gets DefaultMCPIntent, as RunMCP does,
// so the handler's own argument checks pass and the call reaches the
// gate. A tool error is a result, not an error; the error is for a
// failure to call.
func RunMCPRefusal(ctx context.Context, h *ServeHarness, op RefusalOp) (RefusalResult, error) {
	if h == nil {
		return RefusalResult{}, errors.New("testkit.RunMCPRefusal: nil harness")
	}
	if h.MCPURL == "" {
		return RefusalResult{}, errors.New("testkit.RunMCPRefusal: harness has no MCP surface (CLI-only harness)")
	}
	if err := op.validate(); err != nil {
		return RefusalResult{}, err
	}
	name := MCPQueryToolName
	var args map[string]any
	if op.Query != nil {
		req := *op.Query
		if req.Cursor == "" && req.Intent == "" {
			req.Intent = DefaultMCPIntent
		}
		args = mcpArgs(req)
	} else {
		name = mcpAnnotateToolName
		args = mcpAnnotateArgs(*op.Annotate)
	}
	session, err := DialMCPHTTP(ctx, h.MCPURL)
	if err != nil {
		return RefusalResult{}, err
	}
	defer func() { _ = session.Close() }()
	callCtx, cancel := context.WithTimeout(ctx, httpDefaultTimeout)
	defer cancel()
	res, err := session.CallTool(callCtx, &sdk.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		return RefusalResult{}, fmt.Errorf("%s CallTool: %w", name, err)
	}
	text := mcpTextOf(res)
	return RefusalResult{
		Surface: StatusSurfaceMCP,
		Text:    text,
		IsError: res.IsError,
		Payload: mcpResultHasPayload(res, text),
	}, nil
}

// mcpResultHasPayload reports structured content, a non-text content
// block, or text that decodes as JSON (a page or annotate result).
func mcpResultHasPayload(res *sdk.CallToolResult, text string) bool {
	if res.StructuredContent != nil {
		return true
	}
	for _, c := range res.Content {
		if _, ok := c.(*sdk.TextContent); !ok {
			return true
		}
	}
	return json.Valid([]byte(text))
}

// RunRefusal runs op on both surfaces against h and returns the results
// keyed by StatusSurfaceCLI and StatusSurfaceMCP, for CheckRefusal.
func RunRefusal(ctx context.Context, h *ServeHarness, op RefusalOp) (map[string]RefusalResult, error) {
	cli, err := RunCLIRefusal(ctx, h, op)
	if err != nil {
		return nil, fmt.Errorf("surface %q: %w", StatusSurfaceCLI, err)
	}
	mcp, err := RunMCPRefusal(ctx, h, op)
	if err != nil {
		return nil, fmt.Errorf("surface %q: %w", StatusSurfaceMCP, err)
	}
	return map[string]RefusalResult{StatusSurfaceCLI: cli, StatusSurfaceMCP: mcp}, nil
}

// RefusalBareText is a result's refusal text with the CLI's
// CLIRefusalPrefix stripped (MCP text is returned unchanged). ok is
// false when a CLI text lacks the prefix.
func RefusalBareText(r RefusalResult) (text string, ok bool) {
	if r.Surface != StatusSurfaceCLI {
		return r.Text, true
	}
	if !strings.HasPrefix(r.Text, CLIRefusalPrefix) {
		return r.Text, false
	}
	return strings.TrimPrefix(r.Text, CLIRefusalPrefix), true
}

// CheckRefusal returns nil when every result is a refusal with no
// payload and every bare text (RefusalBareText) is byte-identical:
// equal to want when want is non-empty, and to each other always. The
// error lists each problem and names the surface it is on. One result
// is enough when only one surface can run (a CLI-only harness); an
// empty map is an error.
func CheckRefusal(results map[string]RefusalResult, want string) error {
	if len(results) == 0 {
		return errors.New("testkit.CheckRefusal: no results supplied")
	}
	names := make([]string, 0, len(results))
	for name := range results {
		names = append(names, name)
	}
	sort.Strings(names)

	var lines []string
	bare := make(map[string]string, len(results))
	for _, name := range names {
		r := results[name]
		if !r.Refused() {
			lines = append(lines, fmt.Sprintf("surface %q: not refused (exit code %d, is_error %v, text %q)",
				name, r.ExitCode, r.IsError, r.Text))
		}
		if r.Payload {
			lines = append(lines, fmt.Sprintf("surface %q: a payload came back with the refusal (stdout %q, text %q)",
				name, r.Stdout, r.Text))
		}
		text, ok := RefusalBareText(r)
		if !ok {
			lines = append(lines, fmt.Sprintf("surface %q: text %q lacks the %q prefix", name, r.Text, CLIRefusalPrefix))
		}
		bare[name] = text
		if want != "" && text != want {
			lines = append(lines, fmt.Sprintf("surface %q: refusal text %q, want %q", name, text, want))
		}
	}
	base := names[0]
	for _, name := range names[1:] {
		if bare[name] != bare[base] {
			lines = append(lines, fmt.Sprintf("surface %q diverges from %q: %q vs %q",
				name, base, bare[name], bare[base]))
		}
	}
	if len(lines) == 0 {
		return nil
	}
	return fmt.Errorf("refusal check failed:\n  %s", strings.Join(lines, "\n  "))
}
