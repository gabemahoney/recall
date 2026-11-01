package testkit

// Caller declaration for the surface runners. A SurfaceCaller is what a test declares about the caller of
// one operation; the runners in surfacerunner.go, statusrunner.go and
// this file map it onto each surface, so no test hand-builds a flag, a
// child environment or a header.
//
// # Mapping
//
//   - CLI: CallerLiteral is `--principal <value>`; CallerEnv and
//     CallerEnvUnset are `--principal-env <NAME>`. The flag goes right
//     after `--state-dir`, before the subcommand. A named variable is set
//     (or, for CallerEnvUnset, removed) in the one CLI child's
//     environment only: never on argv, never in the serve harness's
//     recorded env. CallerEnvWithoutFlag sets the variable and passes no
//     flag, for proving the CLI never takes the caller implicitly from
//     the environment.
//   - MCP: CallerLiteral and CallerEnv send their value as the
//     mcp.PrincipalHeader on every HTTP request of the session (what the
//     stdio bridge does for --principal / --principal-env); a literal ""
//     sends the header with an empty value. CallerEnvUnset and
//     CallerEnvWithoutFlag send no header (the bridge declares nothing in
//     those cases). The tool arguments (mcpArgs) never carry the
//     declaration.
//
// Usage rule: an admin secret is passed only through CallerEnv, never
// CallerLiteral, so it never reaches argv. CallerLiteral is
// for non-secret values such as placeholder poster IDs and run-time
// wrong secrets.
//
// # Redaction
//
// A SurfaceCaller formats as a description that never contains its
// value (every fmt verb, String and GoString), so printing a
// SurfaceRequest is safe. Every runner error text has the declared value
// replaced by CallerRedactionMarker wherever argv, environment, stderr,
// stdout or response text is quoted. The raw outcomes (CLIOutcome, the
// *sdk.CallToolResult) are returned unredacted: they are what a
// never-exposed sweep inspects.
//
// # Sessions
//
// DialMCPHTTPCaller opens an SDK session whose header can be changed or
// cleared between calls (MCPCallerSession.SetCaller); DialMCPHTTP is
// unchanged and sends no header. RunMCP, the raw MCP runners and the MCP
// status runners open a fresh session per call with the declaration's
// header; with the zero SurfaceCaller they dial through DialMCPHTTP
// exactly as before.
//
// # Raw outcomes
//
// RunCLIQueryOutcome / RunCLIAnnotateOutcome, and RunCLICommandOutcome
// for a command with no dedicated runner (such as `poster get`), return
// the CLI's exit code, stdout and stderr; RunMCPQueryResult / RunMCPAnnotateResult and
// the MCPCallerSession methods return the raw tool result. A refusal is
// an outcome, not an error; the error is only for a failure to run or
// call. Annotate targets reuse RefusalAnnotate and its argument mappers
// (refusalrunner.go).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"sync"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/mcp"
)

// CallerRedactionMarker replaces a declared value in every runner error
// text, and stands for the value in a SurfaceCaller's description.
const CallerRedactionMarker = "[declared caller]"

// The CLI caller declaration flags (cmd/recall/principal.go).
const (
	cliPrincipalFlag    = "--principal"
	cliPrincipalEnvFlag = "--principal-env"
)

// callerKind is the declaration form of a SurfaceCaller.
type callerKind int

const (
	callerAbsent callerKind = iota
	callerLiteral
	callerEnv
	callerEnvUnset
	callerEnvWithoutFlag
)

// SurfaceCaller is a test's caller declaration for one operation. The
// zero value declares nothing: no flag, no variable, no header. Build
// other values with CallerLiteral, CallerEnv, CallerEnvUnset or
// CallerEnvWithoutFlag; see the file comment for the per-surface
// mapping.
type SurfaceCaller struct {
	kind  callerKind
	name  string // variable name, for the env forms
	value string // declared value; never rendered
}

// CallerLiteral declares value directly: `--principal <value>` on the
// CLI, the header on MCP. Not for admin secrets (use CallerEnv).
func CallerLiteral(value string) SurfaceCaller {
	return SurfaceCaller{kind: callerLiteral, value: value}
}

// CallerEnv declares value through the variable name:
// `--principal-env <name>` with name=value in the CLI child's
// environment only, and value as the header on MCP.
func CallerEnv(name, value string) SurfaceCaller {
	return SurfaceCaller{kind: callerEnv, name: name, value: value}
}

// CallerEnvUnset passes `--principal-env <name>` with name removed from
// the CLI child's environment; MCP sends no header.
func CallerEnvUnset(name string) SurfaceCaller {
	return SurfaceCaller{kind: callerEnvUnset, name: name}
}

// CallerEnvWithoutFlag sets name=value in the CLI child's environment
// and passes no flag; MCP sends no header. Nothing is declared: it
// proves no caller is taken implicitly from the environment.
func CallerEnvWithoutFlag(name, value string) SurfaceCaller {
	return SurfaceCaller{kind: callerEnvWithoutFlag, name: name, value: value}
}

// IsZero reports whether c is the zero value (nothing declared, no
// variable touched).
func (c SurfaceCaller) IsZero() bool { return c.kind == callerAbsent }

// String describes the declaration without its value, for subtest
// names and diagnostics.
func (c SurfaceCaller) String() string {
	switch c.kind {
	case callerLiteral:
		return "literal " + CallerRedactionMarker
	case callerEnv:
		return "env " + c.name + "=" + CallerRedactionMarker
	case callerEnvUnset:
		return "env " + c.name + " unset"
	case callerEnvWithoutFlag:
		return "no flag, env " + c.name + "=" + CallerRedactionMarker
	}
	return "no declaration"
}

// GoString returns String, so %#v never shows the value.
func (c SurfaceCaller) GoString() string { return c.String() }

// Format writes String for every verb and flag, so no fmt rendering,
// including %+v or %#v of an enclosing SurfaceRequest, shows the value.
func (c SurfaceCaller) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, c.String())
}

// cliArgs returns the CLI flag tokens for c (nil when it passes none).
func (c SurfaceCaller) cliArgs() []string {
	switch c.kind {
	case callerLiteral:
		return []string{cliPrincipalFlag, c.value}
	case callerEnv, callerEnvUnset:
		return []string{cliPrincipalEnvFlag, c.name}
	}
	return nil
}

// childEnv returns base with c's variable applied: set (last wins) for
// the env forms that carry a value, removed for CallerEnvUnset.
func (c SurfaceCaller) childEnv(base []string) []string {
	switch c.kind {
	case callerEnv, callerEnvWithoutFlag:
		return append(withoutEnvVar(base, c.name), c.name+"="+c.value)
	case callerEnvUnset:
		return withoutEnvVar(base, c.name)
	}
	return base
}

// withoutEnvVar returns env without any name=... entry.
func withoutEnvVar(env []string, name string) []string {
	prefix := name + "="
	out := make([]string, 0, len(env))
	for _, kv := range env {
		if !strings.HasPrefix(kv, prefix) {
			out = append(out, kv)
		}
	}
	return out
}

// header returns the mcp.PrincipalHeader value c sends, and whether it
// sends one.
func (c SurfaceCaller) header() (string, bool) {
	switch c.kind {
	case callerLiteral, callerEnv:
		return c.value, true
	}
	return "", false
}

// redact replaces every rendering of c's value in s (raw, Go-quoted
// and JSON-escaped) with CallerRedactionMarker.
func (c SurfaceCaller) redact(s string) string {
	if c.value == "" {
		return s
	}
	forms := []string{c.value}
	if q := strconv.Quote(c.value); q[1:len(q)-1] != c.value {
		forms = append(forms, q[1:len(q)-1])
	}
	if j, err := json.Marshal(c.value); err == nil && string(j[1:len(j)-1]) != c.value {
		forms = append(forms, string(j[1:len(j)-1]))
	}
	for _, f := range forms {
		s = strings.ReplaceAll(s, f, CallerRedactionMarker)
	}
	return s
}

// redactErr returns err with c's value removed from its text. errors.Is
// and errors.As still see the wrapped chain; only Error() is redacted.
func (c SurfaceCaller) redactErr(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	if red := c.redact(msg); red != msg {
		return &redactedError{msg: red, err: err}
	}
	return err
}

// redactedError is an error whose text has a declared value replaced.
type redactedError struct {
	msg string
	err error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.err }

// withCallerArgs inserts c's CLI flags after the leading
// `--state-dir <dir>` pair of args.
func withCallerArgs(args []string, c SurfaceCaller) []string {
	flags := c.cliArgs()
	if len(flags) == 0 {
		return args
	}
	out := make([]string, 0, len(args)+len(flags))
	out = append(out, args[:2]...)
	out = append(out, flags...)
	return append(out, args[2:]...)
}

// cliCommand returns the CLI subprocess for args against h with RunCLI's
// env discipline (sanitisedServeEnv, then the harness env) and c's
// variable applied. It returns CheckSidecarEnv's error instead when that
// environment could reach a live sidecar; the caller starts no child.
func cliCommand(ctx context.Context, h *ServeHarness, args []string, c SurfaceCaller) (*exec.Cmd, error) {
	cmd := exec.CommandContext(ctx, h.BinPath, args...)
	cmd.Env = c.childEnv(append(sanitisedServeEnv(), h.Env...))
	if err := CheckSidecarEnv(cmd.Env); err != nil {
		return nil, err
	}
	return cmd, nil
}

// CLIOutcome is what a CLI subprocess returned, unredacted.
type CLIOutcome struct {
	ExitCode int
	Stdout   string
	Stderr   string
}

// runCLIOutcome runs args and returns the outcome. A non-zero exit is an
// outcome; the error (redacted) is for a failure to run, including a
// child killed because ctx ended or its per-call bound (SurfaceCallTimeout)
// passed (cliRunErr).
func runCLIOutcome(ctx context.Context, h *ServeHarness, what string, args []string, c SurfaceCaller) (CLIOutcome, error) {
	return runCLIOutcomeStdin(ctx, h, what, args, c, nil)
}

// runCLIOutcomeStdin is runCLIOutcome with stdin as the child's standard
// input (the child reads end of file at once when stdin is nil).
func runCLIOutcomeStdin(ctx context.Context, h *ServeHarness, what string, args []string, c SurfaceCaller, stdin []byte) (CLIOutcome, error) {
	ctx, cancel := context.WithTimeout(ctx, surfaceCallTimeout)
	defer cancel()
	cmd, err := cliCommand(ctx, h, args, c)
	if err != nil {
		return CLIOutcome{}, c.redactErr(fmt.Errorf("run recall %s: %w", what, err))
	}
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	code := 0
	if err := cliRunErr(ctx, cmd.Run()); err != nil {
		var ee *exec.ExitError
		if !errors.As(err, &ee) {
			return CLIOutcome{}, c.redactErr(fmt.Errorf("run recall %s: %w", what, err))
		}
		code = ee.ExitCode()
	}
	return CLIOutcome{ExitCode: code, Stdout: stdout.String(), Stderr: stderr.String()}, nil
}

// cliRunErr returns err, the result of running a CLI child under ctx,
// or ctx's error when the child failed after ctx ended: exec kills the
// child then, and its *exec.ExitError (exit code -1, nothing on stderr)
// would otherwise read as a rejection with empty text.
func cliRunErr(ctx context.Context, err error) error {
	if err != nil && ctx.Err() != nil && !errors.Is(err, ctx.Err()) {
		return fmt.Errorf("%w (%v)", ctx.Err(), err)
	}
	return err
}

// RunCLIQueryOutcome runs `recall query --json` for req (declaration
// from req.Caller) against h and returns the raw outcome.
func RunCLIQueryOutcome(ctx context.Context, h *ServeHarness, req SurfaceRequest) (CLIOutcome, error) {
	if h == nil {
		return CLIOutcome{}, errors.New("testkit.RunCLIQueryOutcome: nil harness")
	}
	return runCLIOutcome(ctx, h, "query", buildCLIArgs(h.StateDir, req), req.Caller)
}

// RunCLIAnnotateOutcome runs `recall annotate --json` for a (attaching
// RefusalAnnotateTag) with the declaration caller against h and returns
// the raw outcome.
func RunCLIAnnotateOutcome(ctx context.Context, h *ServeHarness, a RefusalAnnotate, caller SurfaceCaller) (CLIOutcome, error) {
	if h == nil {
		return CLIOutcome{}, errors.New("testkit.RunCLIAnnotateOutcome: nil harness")
	}
	if err := (RefusalOp{Annotate: &a}).validate(); err != nil {
		return CLIOutcome{}, err
	}
	return runCLIOutcome(ctx, h, "annotate", buildCLIAnnotateArgs(h.StateDir, a, caller), caller)
}

// RunCLICommandOutcome runs `recall --state-dir <h.StateDir> <caller's
// flags> <args...>` against h and returns the raw outcome: for a command
// with no dedicated runner, such as `poster get`. args must not
// carry a caller declaration or --state-dir; declare the caller with
// caller.
func RunCLICommandOutcome(ctx context.Context, h *ServeHarness, caller SurfaceCaller, args ...string) (CLIOutcome, error) {
	if h == nil {
		return CLIOutcome{}, errors.New("testkit.RunCLICommandOutcome: nil harness")
	}
	if len(args) == 0 {
		return CLIOutcome{}, errors.New("testkit.RunCLICommandOutcome: no command")
	}
	full := withCallerArgs(append([]string{"--state-dir", h.StateDir}, args...), caller)
	return runCLIOutcome(ctx, h, args[0], full, caller)
}

// callerRoundTripper sets the mcp.PrincipalHeader of the current
// declaration on a clone of every request it carries.
type callerRoundTripper struct {
	base   http.RoundTripper
	mu     sync.Mutex
	caller SurfaceCaller
}

func (t *callerRoundTripper) current() SurfaceCaller {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.caller
}

func (t *callerRoundTripper) set(c SurfaceCaller) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.caller = c
}

// RoundTrip sends a clone of req with the header set, or req unchanged
// when the current declaration sends none.
func (t *callerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	v, ok := t.current().header()
	if !ok {
		return t.base.RoundTrip(req)
	}
	out := req.Clone(req.Context())
	out.Header.Set(mcp.PrincipalHeader, v)
	return t.base.RoundTrip(out)
}

// MCPCallerSession is an SDK client session over the Streamable HTTP
// transport whose requests carry the current declaration's header. The
// embedded *sdk.ClientSession is the live session; Close tears it down.
type MCPCallerSession struct {
	*sdk.ClientSession
	rt *callerRoundTripper
}

// DialMCPHTTPCaller is DialMCPHTTP with caller's header on every request
// of the session, from initialize on. The client has no timeout, like
// the SDK default and the stdio bridge.
func DialMCPHTTPCaller(ctx context.Context, baseURL string, caller SurfaceCaller) (*MCPCallerSession, error) {
	rt := &callerRoundTripper{base: http.DefaultTransport, caller: caller}
	session, err := dialMCP(ctx, baseURL, &http.Client{Transport: rt})
	if err != nil {
		return nil, caller.redactErr(err)
	}
	return &MCPCallerSession{ClientSession: session, rt: rt}, nil
}

// SetCaller changes the declaration sent on the session's later
// requests; the zero value clears the header.
func (s *MCPCallerSession) SetCaller(c SurfaceCaller) { s.rt.set(c) }

// Caller returns the session's current declaration.
func (s *MCPCallerSession) Caller() SurfaceCaller { return s.rt.current() }

// CallQuery calls recall_query for req with the session's current
// declaration and returns the raw result. A fresh req without an Intent
// gets DefaultMCPIntent, as RunMCP does. req.Caller must be the zero
// value: on a session the declaration is SetCaller's.
func (s *MCPCallerSession) CallQuery(ctx context.Context, req SurfaceRequest) (*sdk.CallToolResult, error) {
	if !req.Caller.IsZero() {
		return nil, errors.New("testkit.MCPCallerSession.CallQuery: req.Caller is set; declare the session's caller with SetCaller")
	}
	c := s.Caller()
	return callMCPTool(ctx, s.ClientSession, MCPQueryToolName, mcpQueryArgs(req), c)
}

// CallAnnotate calls recall_annotate for a (attaching
// RefusalAnnotateTag) with the session's current declaration and
// returns the raw result.
func (s *MCPCallerSession) CallAnnotate(ctx context.Context, a RefusalAnnotate) (*sdk.CallToolResult, error) {
	if err := (RefusalOp{Annotate: &a}).validate(); err != nil {
		return nil, err
	}
	return callMCPTool(ctx, s.ClientSession, mcpAnnotateToolName, mcpAnnotateArgs(a), s.Caller())
}

// dialForCaller opens a session sending caller's header: DialMCPHTTP
// exactly when nothing is declared.
func dialForCaller(ctx context.Context, h *ServeHarness, caller SurfaceCaller) (*sdk.ClientSession, error) {
	if caller.IsZero() {
		return DialMCPHTTP(ctx, h.MCPURL)
	}
	s, err := DialMCPHTTPCaller(ctx, h.MCPURL, caller)
	if err != nil {
		return nil, err
	}
	return s.ClientSession, nil
}

// callMCPTool calls the tool name with args on session, bounded by
// httpDefaultTimeout, and returns the raw result; the error is redacted.
func callMCPTool(ctx context.Context, session *sdk.ClientSession, name string, args map[string]any, c SurfaceCaller) (*sdk.CallToolResult, error) {
	callCtx, cancel := context.WithTimeout(ctx, httpDefaultTimeout)
	defer cancel()
	res, err := session.CallTool(callCtx, &sdk.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		return nil, c.redactErr(fmt.Errorf("%s CallTool: %w", name, err))
	}
	return res, nil
}

// runMCPToolResult opens a fresh session with caller's header, calls one
// tool and returns the raw result.
func runMCPToolResult(ctx context.Context, h *ServeHarness, name string, args map[string]any, caller SurfaceCaller) (*sdk.CallToolResult, error) {
	session, err := dialForCaller(ctx, h, caller)
	if err != nil {
		return nil, err
	}
	defer func() { _ = session.Close() }()
	return callMCPTool(ctx, session, name, args, caller)
}

// RunMCPQueryResult calls recall_query for req over a fresh session with
// req.Caller's header and returns the raw tool result. A fresh req
// without an Intent gets DefaultMCPIntent, as RunMCP does.
func RunMCPQueryResult(ctx context.Context, h *ServeHarness, req SurfaceRequest) (*sdk.CallToolResult, error) {
	if h == nil {
		return nil, errors.New("testkit.RunMCPQueryResult: nil harness")
	}
	return runMCPToolResult(ctx, h, MCPQueryToolName, mcpQueryArgs(req), req.Caller)
}

// RunMCPAnnotateResult calls recall_annotate for a (attaching
// RefusalAnnotateTag) over a fresh session with caller's header and
// returns the raw tool result.
func RunMCPAnnotateResult(ctx context.Context, h *ServeHarness, a RefusalAnnotate, caller SurfaceCaller) (*sdk.CallToolResult, error) {
	if h == nil {
		return nil, errors.New("testkit.RunMCPAnnotateResult: nil harness")
	}
	if err := (RefusalOp{Annotate: &a}).validate(); err != nil {
		return nil, err
	}
	return runMCPToolResult(ctx, h, mcpAnnotateToolName, mcpAnnotateArgs(a), caller)
}

// mcpQueryArgs is mcpArgs with RunMCP's fresh-query default intent.
func mcpQueryArgs(req SurfaceRequest) map[string]any {
	if req.Cursor == "" && req.Intent == "" {
		req.Intent = DefaultMCPIntent
	}
	return mcpArgs(req)
}
