package testkit

// Sensitivity of CheckRefusal (refusalrunner.go): the acceptance tests
// only ever see it pass, so this file proves each broken result is
// reported and names its surface. The executors' refusal paths are
// exercised by the acceptance tests that use them; the caller
// declaration mapping (no acceptance test declares a caller through them
// yet) is pinned here against a stand-in binary and a recording MCP
// server.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/mcp"
)

func TestCheckRefusal_ReportsEachProblemBySurface(t *testing.T) {
	const want = "refused for a reason"
	good := func() map[string]RefusalResult {
		return map[string]RefusalResult{
			StatusSurfaceCLI: {Surface: StatusSurfaceCLI, Text: CLIRefusalPrefix + want, ExitCode: 1},
			StatusSurfaceMCP: {Surface: StatusSurfaceMCP, Text: want, IsError: true},
		}
	}
	if err := CheckRefusal(good(), want); err != nil {
		t.Fatalf("CheckRefusal on a matching pair: %v", err)
	}
	if err := CheckRefusal(good(), ""); err != nil {
		t.Fatalf("CheckRefusal on a matching pair, no expected text: %v", err)
	}

	cases := []struct {
		name    string
		surface string
		mutate  func(*RefusalResult)
		want    string
		report  string
	}{
		{"CLI exited zero", StatusSurfaceCLI, func(r *RefusalResult) { r.ExitCode = 0 }, want, "not refused"},
		{"MCP not a tool error", StatusSurfaceMCP, func(r *RefusalResult) { r.IsError = false }, want, "not refused"},
		{"CLI printed a payload", StatusSurfaceCLI, func(r *RefusalResult) { r.Payload = true }, want, "payload"},
		{"MCP returned a payload", StatusSurfaceMCP, func(r *RefusalResult) { r.Payload = true }, want, "payload"},
		{"CLI text lacks the prefix", StatusSurfaceCLI, func(r *RefusalResult) { r.Text = want }, want, "prefix"},
		{"CLI text carries an extra line", StatusSurfaceCLI, func(r *RefusalResult) { r.Text += "\nrequest_id: x" }, "", "diverges"},
		{"MCP text differs", StatusSurfaceMCP, func(r *RefusalResult) { r.Text = want + "." }, "", "diverges"},
		{"both differ from the expected text", StatusSurfaceMCP, func(r *RefusalResult) {}, "another reason", "want"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			results := good()
			r := results[tc.surface]
			tc.mutate(&r)
			results[tc.surface] = r
			err := CheckRefusal(results, tc.want)
			if err == nil {
				t.Fatal("CheckRefusal returned nil; want a report")
			}
			if msg := err.Error(); !strings.Contains(msg, tc.report) || !strings.Contains(msg, `"`+tc.surface+`"`) {
				t.Errorf("report %q does not name surface %q with %q", msg, tc.surface, tc.report)
			}
		})
	}

	if err := CheckRefusal(nil, want); err == nil {
		t.Error("CheckRefusal(nil) returned nil; want an error")
	}
}

// randomCallerHex returns n random bytes as uppercase hex, for run-time
// caller values and variable names (never constants).
func randomCallerHex(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("crypto/rand: %v", err)
	}
	return strings.ToUpper(hex.EncodeToString(b))
}

// echoBinary writes a stand-in for the recall binary that prints its
// argv and the variable name (or "unset") to stderr and exits 3, so the
// executors' argv and child env can be read back from the result.
func echoBinary(t *testing.T, name string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "recall-echo")
	script := "#!/bin/sh\n" +
		"printf 'argv:%s\\n' \"$*\" >&2\n" +
		"if [ \"${" + name + "+set}\" = set ]; then printf 'env:%s\\n' \"$" + name + "\" >&2; else echo 'env:unset' >&2; fi\n" +
		"exit 3\n"
	writeStandIn(t, path, script)
	return path
}

// writeStandIn writes an executable stand-in script while holding
// syscall.ForkLock for reading, so no fork in a concurrent test can
// inherit the write descriptor before it is closed; an inherited one
// makes exec of the script fail with ETXTBSY ("text file busy",
// golang/go#22315).
func writeStandIn(t *testing.T, path, script string) {
	t.Helper()
	syscall.ForkLock.RLock()
	err := os.WriteFile(path, []byte(script), 0o700)
	syscall.ForkLock.RUnlock()
	if err != nil {
		t.Fatalf("write stand-in %s: %v", filepath.Base(path), err)
	}
}

// TestRunCLIRefusal_CarriesCallerDeclaration proves RunCLIRefusal maps
// an op's declaration as RunCLI does: the flag right after --state-dir,
// a named variable in the child's environment only (set for CallerEnv,
// removed for CallerEnvUnset), never the variable's value on argv, and
// argv unchanged with no declaration.
func TestRunCLIRefusal_CarriesCallerDeclaration(t *testing.T) {
	name := "RECALL_TESTKIT_CALLER_" + randomCallerHex(t, 4)
	value := "work:U" + randomCallerHex(t, 5)
	stateDir := t.TempDir()
	harnessEnv := []string{name + "=stale-" + randomCallerHex(t, 4)}
	h := &ServeHarness{StateDir: stateDir, BinPath: echoBinary(t, name)}

	annotate := &RefusalAnnotate{ItemID: 7}
	annotateTail := "annotate --json --tag " + RefusalAnnotateTag + " 7"
	query := func(c SurfaceCaller) *SurfaceRequest { return &SurfaceRequest{Mode: "browse", Caller: c} }
	queryTail := "query --json"

	cases := []struct {
		name     string
		op       RefusalOp
		withEnv  bool // harness env carries a stale value of the variable
		argvHead string
		tail     string
		env      string
	}{
		{"annotate, no declaration", RefusalOp{Annotate: annotate}, false,
			"--state-dir " + stateDir + " ", annotateTail, "unset"},
		{"annotate, literal", RefusalOp{Annotate: annotate, Caller: CallerLiteral(value)}, false,
			"--state-dir " + stateDir + " --principal " + value + " ", annotateTail, "unset"},
		{"annotate, named variable", RefusalOp{Annotate: annotate, Caller: CallerEnv(name, value)}, true,
			"--state-dir " + stateDir + " --principal-env " + name + " ", annotateTail, value},
		{"annotate, named variable unset", RefusalOp{Annotate: annotate, Caller: CallerEnvUnset(name)}, true,
			"--state-dir " + stateDir + " --principal-env " + name + " ", annotateTail, "unset"},
		{"annotate, variable without flag", RefusalOp{Annotate: annotate, Caller: CallerEnvWithoutFlag(name, value)}, false,
			"--state-dir " + stateDir + " ", annotateTail, value},
		{"query, no declaration", RefusalOp{Query: query(SurfaceCaller{})}, false,
			"--state-dir " + stateDir + " ", queryTail, "unset"},
		{"query, named variable on Query.Caller", RefusalOp{Query: query(CallerEnv(name, value))}, true,
			"--state-dir " + stateDir + " --principal-env " + name + " ", queryTail, value},
		{"query, literal on op.Caller", RefusalOp{Query: query(SurfaceCaller{}), Caller: CallerLiteral(value)}, false,
			"--state-dir " + stateDir + " --principal " + value + " ", queryTail, "unset"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h.Env = nil
			if tc.withEnv {
				h.Env = append([]string(nil), harnessEnv...)
			}
			res, err := RunCLIRefusal(context.Background(), h, tc.op)
			if err != nil {
				t.Fatalf("RunCLIRefusal: %v", err)
			}
			if res.Surface != StatusSurfaceCLI || res.ExitCode != 3 || res.Payload {
				t.Fatalf("result surface %q exit %d payload %v; want CLI, 3, no payload", res.Surface, res.ExitCode, res.Payload)
			}
			lines := strings.Split(res.Text, "\n")
			if len(lines) != 2 {
				t.Fatalf("echo output has %d lines, want 2: %q", len(lines), res.Text)
			}
			argv := strings.TrimPrefix(lines[0], "argv:")
			want := tc.argvHead + tc.tail
			if tc.op.Annotate != nil && argv != want {
				t.Errorf("argv %q, want %q", argv, want)
			}
			if !strings.HasPrefix(argv, want) {
				t.Errorf("argv %q, want it to begin %q", argv, want)
			}
			literal := strings.Contains(tc.argvHead, "--principal ")
			if strings.Contains(argv, value) != literal {
				t.Errorf("argv %q: value on argv is %v, want %v (only a literal goes on argv)",
					argv, !literal, literal)
			}
			if got := strings.TrimPrefix(lines[1], "env:"); got != tc.env {
				t.Errorf("child variable %q, want %q", got, tc.env)
			}
			for _, kv := range h.Env {
				if strings.HasSuffix(kv, "="+value) {
					t.Errorf("harness env gained %q; the variable belongs to the child only", kv)
				}
			}
		})
	}

	both := RefusalOp{Query: query(CallerLiteral(value)), Caller: CallerLiteral(value)}
	if _, err := RunCLIRefusal(context.Background(), h, both); err == nil {
		t.Error("RunCLIRefusal accepted a declaration on both Caller and Query.Caller; want an error")
	}
}

// headerRecordingMCP is a loopback MCP server with recall_query and
// recall_annotate tools that refuse every call. It records, for every
// HTTP request, whether mcp.PrincipalHeader was present and its value,
// and the arguments of every tool call.
type headerRecordingMCP struct {
	srv  *httptest.Server
	mu   sync.Mutex
	hdrs [][]string // mcp.PrincipalHeader values per HTTP request
	args []string   // raw tool-call arguments
}

const headerRecordingRefusal = "refused by the recording server"

func newHeaderRecordingMCP(t *testing.T) *headerRecordingMCP {
	t.Helper()
	r := &headerRecordingMCP{}
	server := sdk.NewServer(&sdk.Implementation{Name: "testkit-header-recorder", Version: "0"}, nil)
	refuse := func(_ context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		r.mu.Lock()
		r.args = append(r.args, string(req.Params.Arguments))
		r.mu.Unlock()
		return &sdk.CallToolResult{IsError: true, Content: []sdk.Content{&sdk.TextContent{Text: headerRecordingRefusal}}}, nil
	}
	for _, name := range []string{MCPQueryToolName, mcpAnnotateToolName} {
		server.AddTool(&sdk.Tool{Name: name, InputSchema: map[string]any{"type": "object"}}, refuse)
	}
	inner := sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return server }, nil)
	r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		r.hdrs = append(r.hdrs, req.Header.Values(mcp.PrincipalHeader))
		r.mu.Unlock()
		inner.ServeHTTP(w, req)
	}))
	t.Cleanup(func() {
		r.srv.CloseClientConnections()
		r.srv.Close()
	})
	return r
}

// take returns and clears what was recorded.
func (r *headerRecordingMCP) take() (hdrs [][]string, args []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	hdrs, args = r.hdrs, r.args
	r.hdrs, r.args = nil, nil
	return hdrs, args
}

// TestRunMCPRefusal_CarriesCallerDeclaration proves RunMCPRefusal sends
// an op's declaration as mcp.PrincipalHeader on every HTTP request of
// its session (one value, the declared one), sends no header with no
// declaration or with a declaration that declares nothing, and never
// puts the value in the tool arguments.
func TestRunMCPRefusal_CarriesCallerDeclaration(t *testing.T) {
	rec := newHeaderRecordingMCP(t)
	h := &ServeHarness{MCPURL: rec.srv.URL}
	name := "RECALL_TESTKIT_CALLER_" + randomCallerHex(t, 4)
	value := "work:U" + randomCallerHex(t, 5)
	annotate := &RefusalAnnotate{Source: "slack", ExternalID: "C0EXAMPLE01:1"}

	cases := []struct {
		name string
		op   RefusalOp
		sent bool
	}{
		{"annotate, no declaration", RefusalOp{Annotate: annotate}, false},
		{"annotate, literal", RefusalOp{Annotate: annotate, Caller: CallerLiteral(value)}, true},
		{"annotate, named variable", RefusalOp{Annotate: annotate, Caller: CallerEnv(name, value)}, true},
		{"annotate, named variable unset", RefusalOp{Annotate: annotate, Caller: CallerEnvUnset(name)}, false},
		{"annotate, variable without flag", RefusalOp{Annotate: annotate, Caller: CallerEnvWithoutFlag(name, value)}, false},
		{"query, no declaration", RefusalOp{Query: &SurfaceRequest{Mode: "browse"}}, false},
		{"query, named variable on Query.Caller", RefusalOp{Query: &SurfaceRequest{Mode: "browse", Caller: CallerEnv(name, value)}}, true},
		{"query, literal on op.Caller", RefusalOp{Query: &SurfaceRequest{Mode: "browse"}, Caller: CallerLiteral(value)}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec.take()
			res, err := RunMCPRefusal(context.Background(), h, tc.op)
			if err != nil {
				t.Fatalf("RunMCPRefusal: %v", err)
			}
			if !res.IsError || res.Text != headerRecordingRefusal || res.Payload {
				t.Fatalf("result is_error %v text %q payload %v; want the recording server's refusal", res.IsError, res.Text, res.Payload)
			}
			hdrs, args := rec.take()
			if len(hdrs) == 0 || len(args) != 1 {
				t.Fatalf("recorded %d HTTP requests and %d tool calls; want at least one and exactly one", len(hdrs), len(args))
			}
			for i, vals := range hdrs {
				switch {
				case tc.sent && (len(vals) != 1 || vals[0] != value):
					t.Errorf("HTTP request %d carried %d header values (match %v); want exactly the declared value",
						i, len(vals), len(vals) == 1 && vals[0] == value)
				case !tc.sent && vals != nil:
					t.Errorf("HTTP request %d carried %d header values; want no header", i, len(vals))
				}
			}
			if strings.Contains(args[0], value) || strings.Contains(args[0], name) {
				t.Errorf("tool arguments %q carry the declaration", args[0])
			}
		})
	}
}
