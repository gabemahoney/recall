package testkit

// Checks of functional MCP deadlines, Topic runners' argument mapping and
// CheckTopicEquivalence (topicrunner.go). The acceptance tests only ever
// see the checker pass, so this file proves it accepts exactly the
// documented per-surface conventions (the CLI's one trailing newline, the
// leading admin-secret line, a tier-1 text difference) and reports
// everything else: a differing stdout or error text, an extra stderr
// line, a one-surface rejection. The executors are exercised by the
// acceptance tests that use them.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
)

// topicRunnerBody is a stand-in success body; the checker compares bytes
// and never decodes them.
const topicRunnerBody = `{"stand":"in"}`

func topicCLIOK(stdout, stderr string) TopicResult {
	return TopicResult{Surface: StatusSurfaceCLI, Op: TopicOpUsage, Output: []byte(stdout), ErrorText: stderr}
}

func topicCLIRefused(stdout, stderr string) TopicResult {
	r := topicCLIOK(stdout, stderr)
	r.ExitCode = 1
	return r
}

func topicMCPOK(text string) TopicResult {
	return TopicResult{Surface: StatusSurfaceMCP, Op: TopicOpUsage, Output: []byte(text)}
}

func topicMCPRefused(text string) TopicResult {
	return TopicResult{Surface: StatusSurfaceMCP, Op: TopicOpUsage, IsError: true, ErrorText: text}
}

// Observe the actual MCP HTTP request rather than just an outer
// context: a nested harness or transport timeout can silently shorten it.
type mcpDeadlineTransport struct {
	base    http.RoundTripper
	method  string
	observe func(context.Context) error
}

func (rt mcpDeadlineTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodPost && req.Body != nil {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		_ = req.Body.Close()
		req.Body = io.NopCloser(bytes.NewReader(body))
		var envelope struct{ Method string }
		if json.Unmarshal(body, &envelope) == nil && envelope.Method == rt.method {
			if err := rt.observe(req.Context()); err != nil {
				return nil, err
			}
		}
	}
	return rt.base.RoundTrip(req)
}

func newTopicDeadlineMCP(t *testing.T, op TopicOp) *httptest.Server {
	t.Helper()
	tool, _ := TopicOperationFor(op)
	server := sdk.NewServer(&sdk.Implementation{Name: "topic-deadline", Version: "0"}, nil)
	server.AddTool(&sdk.Tool{Name: tool.Tool, InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			return &sdk.CallToolResult{IsError: true, Content: []sdk.Content{&sdk.TextContent{Text: core.TopicTextOwnerRequired}}}, nil
		})
	srv := httptest.NewServer(sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return server }, nil))
	t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })
	return srv
}

// These are the two paths in the slow-responsive-server reproduction. Check
// their real outgoing deadlines without waiting six or eleven wall seconds.
func TestMCPFunctionalDeadlines(t *testing.T) {
	srv := newTopicDeadlineMCP(t, TopicOpUsage)
	for _, phase := range []struct {
		name, method string
		budget       time.Duration
		run          func(context.Context) error
	}{
		{"initialize", "initialize", mcpDialTimeout, func(ctx context.Context) error {
			session, err := DialMCPHTTP(ctx, srv.URL)
			if err == nil {
				_ = session.Close()
			}
			return err
		}},
		{"topic_call", "tools/call", httpDefaultTimeout, func(ctx context.Context) error {
			result, err := RunMCPTopicRaw(ctx, &ServeHarness{MCPURL: srv.URL}, TopicOpUsage, json.RawMessage(`{}`), SurfaceCaller{})
			if err == nil && (!result.Rejected() || result.ErrorText != core.TopicTextOwnerRequired) {
				return errors.New("Topic call lost the expected owner-required refusal")
			}
			return err
		}},
	} {
		for _, mode := range []string{"fresh_backstop", "earlier_parent_deadline", "parent_cancellation"} {
			t.Run(phase.name+"/"+mode, func(t *testing.T) {
				// Serial: the public helpers use http.DefaultTransport. Restore it
				// before any parallel tests resume.
				base := http.DefaultTransport
				t.Cleanup(func() { http.DefaultTransport = base })
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var parentDeadline time.Time
				if mode == "earlier_parent_deadline" {
					parentDeadline = time.Now().Add(30 * time.Second)
					var stop context.CancelFunc
					ctx, stop = context.WithDeadline(ctx, parentDeadline)
					defer stop()
				}
				observed := make(chan time.Time, 1)
				http.DefaultTransport = mcpDeadlineTransport{base: base, method: phase.method, observe: func(requestCtx context.Context) error {
					deadline, _ := requestCtx.Deadline()
					observed <- deadline
					if mode == "parent_cancellation" {
						cancel()
						<-requestCtx.Done()
						return requestCtx.Err()
					}
					return nil
				}}
				// Reuse the parent: each operation must receive its own full budget.
				for call := 0; call < 2; call++ {
					started := time.Now()
					err := phase.run(ctx)
					ended := time.Now()
					if mode == "parent_cancellation" {
						if !errors.Is(err, context.Canceled) {
							t.Fatalf("error=%v, want caller cancellation", err)
						}
					} else if err != nil {
						t.Fatal(err)
					}
					select {
					case deadline := <-observed:
						if mode == "earlier_parent_deadline" {
							if !deadline.Equal(parentDeadline) {
								t.Errorf("HTTP deadline=%s want parent=%s", deadline, parentDeadline)
							}
						} else if mode == "fresh_backstop" {
							if deadline.Before(started.Add(time.Minute)) {
								t.Errorf("HTTP %s budget=%s; want at least a minute for a responsive operation", phase.method, deadline.Sub(started))
							}
							if deadline.Before(started.Add(phase.budget)) || deadline.After(ended.Add(phase.budget)) {
								t.Errorf("HTTP deadline=%s; want a fresh finite %s budget for call %d", deadline, phase.budget, call+1)
							}
						}
					default:
						t.Fatal("no outgoing request observed")
					}
					if mode == "parent_cancellation" {
						break
					}
				}
			})
		}
	}
}

func TestDialMCP_HungInitializeBounded(t *testing.T) {
	// No network or wall-clock delay: the transport stalls at initialization
	// until the helper's own deadline cancels the real SDK request.
	synctest.Test(t, func(t *testing.T) {
		base := http.DefaultTransport
		defer func() { http.DefaultTransport = base }()
		http.DefaultTransport = mcpDeadlineTransport{base: base, method: "initialize", observe: func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}}
		parent := t.Context()
		session, err := DialMCPHTTP(parent, "http://unused.invalid")
		if session != nil {
			_ = session.Close()
		}
		if !errors.Is(err, context.DeadlineExceeded) || parent.Err() != nil {
			t.Fatalf("hung initialize: error=%v parent=%v; want helper deadline only", err, parent.Err())
		}
	})
}

func TestCallTopicTimed_CallDeadlineReachesHTTP(t *testing.T) {
	srv := newTopicDeadlineMCP(t, TopicOpMerge)
	for _, tc := range []struct {
		name   string
		custom bool
		parent bool
	}{
		{name: "ordinary call keeps 120 second backstop"},
		{name: "completion call exceeds ordinary backstop", custom: true},
		{name: "completion call retains earlier parent deadline", custom: true, parent: true},
		{name: "ordinary call retains earlier parent deadline", parent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observed := make(chan time.Time, 1)
			rt := &callerRoundTripper{base: mcpDeadlineTransport{base: http.DefaultTransport, method: "tools/call", observe: func(ctx context.Context) error {
				deadline, _ := ctx.Deadline()
				observed <- deadline
				return nil
			}}}
			client, err := dialMCP(t.Context(), srv.URL, &http.Client{Transport: rt})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			session := &MCPCallerSession{ClientSession: client, rt: rt}
			ctx := t.Context()
			var parentDeadline time.Time
			if tc.parent {
				parentDeadline = time.Now().Add(TopicSessionCallTimeout / 2)
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, parentDeadline)
				defer cancel()
			}
			started := time.Now()
			budget := TopicSessionCallTimeout
			var result TopicResult
			var timing TopicCallTiming
			if tc.custom {
				budget = TopicLockMergeCompletionCallTimeout
				result, timing, err = session.CallTopicTimedWithTimeout(ctx, TopicRequest{Op: TopicOpMerge}, budget)
			} else {
				result, timing, err = session.CallTopicTimed(ctx, TopicRequest{Op: TopicOpMerge})
			}
			ended := time.Now()
			if err != nil || !result.Rejected() || result.ErrorText != core.TopicTextOwnerRequired {
				t.Fatalf("timed merge: result=%+v error=%v", result, err)
			}
			if timing.Began.Before(started) || timing.Ended.After(ended) || timing.Duration != timing.Ended.Sub(timing.Began) {
				t.Fatalf("tool timing no longer encloses just the RPC: %+v", timing)
			}
			select {
			case deadline := <-observed:
				if tc.parent {
					if !deadline.Equal(parentDeadline) {
						t.Fatalf("HTTP deadline=%s want parent=%s", deadline, parentDeadline)
					}
				} else if deadline.Before(started.Add(budget)) || deadline.After(ended.Add(budget)) {
					t.Fatalf("HTTP call budget=%s want=%s; a nested deadline clipped the call", deadline.Sub(started), budget)
				}
				t.Logf("HTTP call backstop=%s parent-limited=%t", budget, tc.parent)
			default:
				t.Fatal("no outgoing tools/call request observed")
			}
		})
	}
}

func TestTopicLockMergeCompletionCallBudget(t *testing.T) {
	if TopicSessionCallTimeout != 120*time.Second {
		t.Fatal("ordinary Topic call backstop changed")
	}
	if topicLockMergeCompletionBatches != 782 {
		t.Fatalf("full 24,999-row move needs 782 batches, got %d", topicLockMergeCompletionBatches)
	}
	// Even the mandated gaps alone nearly exhaust the ordinary call budget.
	spacing := time.Duration(topicLockMergeCompletionBatches-1) * 150 * time.Millisecond
	if spacing != 117150*time.Millisecond || TopicLockMergeCompletionCallTimeout < 2*(spacing+782*250*time.Millisecond)+TopicSessionCallTimeout {
		t.Fatalf("completion budget=%s does not cover spacing=%s plus full holds and contention margin", TopicLockMergeCompletionCallTimeout, spacing)
	}
	t.Logf("rows=%d batches=%d minimum-spacing=%s generic=%s completion=%s", TopicLockMergeMany, topicLockMergeCompletionBatches, spacing, TopicSessionCallTimeout, TopicLockMergeCompletionCallTimeout)
}

// adminSecretLines are the two fixed admin-secret messages a secrets
// reader writes, CLI-prefixed.
func adminSecretLines() map[string]string {
	loadFailure := (&config.SecretsFileError{Path: "/state/secrets", Problem: config.SecretsFileGroupOrOtherAccess}).Error()
	return map[string]string{
		"insecure": CLIRefusalPrefix + config.AdminSecretInsecureMessage,
		"rejected": CLIRefusalPrefix + loadFailure,
	}
}

func TestTopicMCPArgs_SupplyEachSetParameterOnly(t *testing.T) {
	if got, _ := topicMCPArgs(TopicRequest{Op: TopicOpUsage}); len(got) != 0 {
		t.Fatalf("empty request MCP arguments = %v; want none", got)
	}
	got, _ := topicMCPArgs(TopicRequest{Op: TopicOpUsage, Owner: TopicOwnerArg(""), Intent: TopicIntentArg("")})
	if v, ok := got[string(TopicParamOwner)]; !ok || v != "" {
		t.Errorf("an empty owner must be sent as supplied, got %v", got)
	}
	if v, ok := got[string(TopicParamIntent)]; !ok || v != "" {
		t.Errorf("an empty intent must be sent as supplied, got %v", got)
	}
}

// Exercise the SDK's real HTTP encoding and handler dispatch, rather than only
// inspecting an intermediate map: an ordinary map repairs invalid UTF-8 there.
// Both synchronous and staged calls must deliver all string fields unchanged.
func TestTopicMCPWireArgs_ReachesHTTPHandlerUnchanged(t *testing.T) {
	t.Parallel()
	const input = "a\xff\"\\\n"
	const quoted = `"a` + "\xff" + `\u0022\u005c\u000a"`
	tool, _ := TopicOperationFor(TopicOpMerge)
	received := make(chan json.RawMessage, 1)
	server := sdk.NewServer(&sdk.Implementation{Name: "topic-wire", Version: "0"}, nil)
	server.AddTool(&sdk.Tool{Name: tool.Tool, InputSchema: map[string]any{"type": "object"}},
		func(_ context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			received <- bytes.Clone(req.Params.Arguments)
			return &sdk.CallToolResult{IsError: true, Content: []sdk.Content{&sdk.TextContent{Text: core.TopicTextOwnerRequired}}}, nil
		})
	srv := httptest.NewServer(sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return server }, nil))
	t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })
	h := &ServeHarness{MCPURL: srv.URL}
	cases := []struct {
		name string
		req  TopicRequest
		want string
	}{
		{"absent", TopicRequest{Op: TopicOpMerge}, `{}`},
		{"explicit empty", TopicRequest{Op: TopicOpMerge, IntoKey: TopicKeyArg(""), Values: []string{}, Aliases: []string{}, Owner: TopicOwnerArg("")}, `{"into_key":"","values":[],"aliases":[],"owner":""}`},
		{"all string bytes and numeric types", TopicRequest{
			Op: TopicOpMerge, IntoKey: TopicKeyArg(input), FromKey: TopicKeyArg(input),
			Key: TopicKeyArg(input), Text: TopicTextArg(input), Mode: TopicModeArg(input),
			Values: []string{input}, Input: TopicInput{Items: []string{input}},
			Aliases: []string{input}, AliasInput: TopicInput{Items: []string{input}},
			K: TopicKArg(0), MaxTotal: TopicMaxTotalArg(math.MaxInt64), Cursor: TopicCursorArg(input), Owner: TopicOwnerArg(input), Intent: TopicIntentArg(input),
		}, `{"into_key":` + quoted + `,"from_key":` + quoted + `,"text":` + quoted + `,"key":` + quoted + `,"mode":` + quoted + `,"values":[` + quoted + `,` + quoted + `],"aliases":[` + quoted + `,` + quoted + `],"k":0,"max_total":9223372036854775807,"cursor":` + quoted + `,"owner":` + quoted + `,"intent":` + quoted + `}`},
		{"literal replacement character", TopicRequest{Op: TopicOpMerge, IntoKey: TopicKeyArg("\uFFFD")}, `{"into_key":"` + "\uFFFD" + `"}`},
	}
	for _, tc := range cases {
		for _, staged := range []bool{false, true} {
			name := tc.name + "/sync"
			if staged {
				name = tc.name + "/staged"
			}
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				if staged {
					session, err := dialForCaller(ctx, h, SurfaceCaller{})
					if err != nil {
						t.Fatal(err)
					}
					defer session.Close()
					if out := WaitTopicCall(t, StartTopicMCPCall(ctx, session, tc.req)); out.Err != nil || !out.Result.Rejected() {
						t.Fatalf("staged call: rejected %v, error %v", out.Result.Rejected(), out.Err)
					}
				} else if got, err := RunMCPTopic(ctx, h, tc.req, SurfaceCaller{}); err != nil || !got.Rejected() {
					t.Fatalf("call: rejected %v, error %v", got.Rejected(), err)
				}
				select {
				case got := <-received:
					if !bytes.Equal(got, []byte(tc.want)) {
						t.Errorf("handler received %q; want exact bytes %q", got, tc.want)
					}
				case <-ctx.Done():
					t.Fatal("handler did not receive arguments")
				}
			})
		}
	}
}

func TestCheckTopicEquivalence_Accepts(t *testing.T) {
	refusal := core.TopicTextAdminCallerRequired
	tool, _ := TopicOperationFor(TopicOpUsage)
	cases := map[string]map[string]TopicResult{
		"identical success, CLI newline dropped": {
			"cli": topicCLIOK(topicRunnerBody+"\n", ""),
			"mcp": topicMCPOK(topicRunnerBody),
		},
		"identical refusal": {
			"cli": topicCLIRefused("", CLIRefusalPrefix+refusal),
			"mcp": topicMCPRefused(refusal),
		},
		"tier-1 texts differ": {
			"cli": topicCLIRefused("", CLIRefusalPrefix+"a parse text"),
			"mcp": topicMCPRefused(tool.Tool + ": invalid arguments: a schema text"),
		},
		"one result": {"cli": topicCLIOK(topicRunnerBody+"\n", "")},
	}
	for name, line := range adminSecretLines() {
		cases["admin-secret line first on a refusal ("+name+")"] = map[string]TopicResult{
			"cli": topicCLIRefused("", line+"\n"+CLIRefusalPrefix+refusal),
			"mcp": topicMCPRefused(refusal),
		}
		cases["admin-secret line first on a success ("+name+")"] = map[string]TopicResult{
			"cli": topicCLIOK(topicRunnerBody+"\n", line),
			"mcp": topicMCPOK(topicRunnerBody),
		}
	}
	for name, results := range cases {
		t.Run(name, func(t *testing.T) {
			if err := CheckTopicEquivalence(results); err != nil {
				t.Fatalf("CheckTopicEquivalence rejected a conforming set: %v", err)
			}
		})
	}
}

func TestCheckTopicEquivalence_Rejects(t *testing.T) {
	refusal := core.TopicTextAdminCallerRequired
	insecure := adminSecretLines()["insecure"]
	tool, _ := TopicOperationFor(TopicOpUsage)
	cases := []struct {
		name    string
		results map[string]TopicResult
		want    string
	}{
		{"differing stdout", map[string]TopicResult{
			"cli": topicCLIOK(topicRunnerBody+"\n", ""),
			"mcp": topicMCPOK(`{"stand":"out"}`),
		}, "diverges"},
		{"differing error text", map[string]TopicResult{
			"cli": topicCLIRefused("", CLIRefusalPrefix+refusal),
			"mcp": topicMCPRefused(core.TopicTextOwnerRequired),
		}, "diverges"},
		{"extra stderr line on a refusal", map[string]TopicResult{
			"cli": topicCLIRefused("", "a warning\n"+CLIRefusalPrefix+refusal),
			"mcp": topicMCPRefused(refusal),
		}, "not exactly one line"},
		{"admin-secret line after the refusal", map[string]TopicResult{
			"cli": topicCLIRefused("", CLIRefusalPrefix+refusal+"\n"+insecure),
			"mcp": topicMCPRefused(refusal),
		}, "not exactly one line"},
		{"stderr on a CLI success", map[string]TopicResult{
			"cli": topicCLIOK(topicRunnerBody+"\n", "a warning"),
			"mcp": topicMCPOK(topicRunnerBody),
		}, "stderr beyond"},
		{"stdout on a CLI refusal", map[string]TopicResult{
			"cli": topicCLIRefused(topicRunnerBody+"\n", CLIRefusalPrefix+refusal),
			"mcp": topicMCPRefused(refusal),
		}, "wrote stdout"},
		{"CLI refusal without its prefix", map[string]TopicResult{
			"cli": topicCLIRefused("", refusal),
			"mcp": topicMCPRefused(refusal),
		}, "prefix"},
		{"CLI success without its newline", map[string]TopicResult{
			"cli": topicCLIOK(topicRunnerBody, ""),
			"mcp": topicMCPOK(topicRunnerBody),
		}, "exactly one newline"},
		{"CLI success with two newlines", map[string]TopicResult{
			"cli": topicCLIOK(topicRunnerBody+"\n\n", ""),
			"mcp": topicMCPOK(topicRunnerBody),
		}, "exactly one newline"},
		{"MCP success with a newline", map[string]TopicResult{
			"cli": topicCLIOK(topicRunnerBody+"\n", ""),
			"mcp": topicMCPOK(topicRunnerBody + "\n"),
		}, "trailing newline"},
		{"only the CLI rejects", map[string]TopicResult{
			"cli": topicCLIRefused("", CLIRefusalPrefix+refusal),
			"mcp": topicMCPOK(topicRunnerBody),
		}, "was rejected"},
		{"only MCP rejects", map[string]TopicResult{
			"cli": topicCLIOK(topicRunnerBody+"\n", ""),
			"mcp": topicMCPRefused(refusal),
		}, "was rejected"},
		{"only MCP rejects with a tier-1 text", map[string]TopicResult{
			"cli": topicCLIOK(topicRunnerBody+"\n", ""),
			"mcp": topicMCPRefused(tool.Tool + ": invalid arguments: x"),
		}, "was rejected"},
		{"no results", nil, "no results"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := CheckTopicEquivalence(c.results)
			if err == nil {
				t.Fatal("CheckTopicEquivalence accepted a non-conforming set")
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error does not mention %q: %v", c.want, err)
			}
		})
	}
}

// TestParseTopicUsageTable reads the table the CLI prints and rejects
// every other shape.
func TestParseTopicUsageTable(t *testing.T) {
	want := core.TopicUsageResult{TopicsUsed: 1, TopicsLimit: 2, ValuesUsed: 3, ValuesLimit: 4, BytesUsed: 5, BytesLimit: 6}
	good := "USAGE   USED  LIMIT\ntopics  1     2\nvalues  3     4\nbytes   5     6\n"
	got, err := ParseTopicUsageTable(good)
	if err != nil || got != want {
		t.Fatalf("ParseTopicUsageTable(good) = %+v, %v; want %+v", got, err, want)
	}
	for name, bad := range map[string]string{
		"empty":         "",
		"header only":   "USAGE USED LIMIT\n",
		"wrong header":  strings.Replace(good, "USAGE", "NAME", 1),
		"wrong row":     strings.Replace(good, "values", "keys", 1),
		"non-numeric":   strings.Replace(good, "3", "x", 1),
		"extra row":     good + "topics 1 2\n",
		"missing limit": strings.Replace(good, "  2\n", "\n", 1),
	} {
		if _, err := ParseTopicUsageTable(bad); err == nil {
			t.Errorf("%s: ParseTopicUsageTable accepted %q", name, bad)
		}
	}
}

// TestTopicCLIArgs_Add: the key and values are positionals, in order, then
// the flags; a value that begins with "-" moves the positionals after "--";
// file mode names the path and standard-input mode "-"; the MCP arguments
// carry the combined array.
func TestTopicCLIArgs_Add(t *testing.T) {
	op := TopicCommand(TopicOpAdd)
	valuesFlag := TopicFlag(TopicParamValues)
	ownerFlag := TopicFlag(TopicParamOwner)
	base := append([]string{"--state-dir", "d"}, op...)
	req := TopicRequest{Op: TopicOpAdd, Key: TopicKeyArg("k"), Values: []string{"v1", "v2"}}
	cases := []struct {
		name string
		req  func(TopicRequest) TopicRequest
		json bool
		want []string
	}{
		{"positionals", func(r TopicRequest) TopicRequest { return r }, false, append(slicesClone(base), "k", "v1", "v2")},
		{"with --json and an owner", func(r TopicRequest) TopicRequest { r.Owner = TopicOwnerArg("o"); return r }, true,
			append(slicesClone(base), "k", "v1", "v2", ownerFlag, "o", TopicJSONFlag)},
		{"a dash-leading value", func(r TopicRequest) TopicRequest { r.Values = []string{"-v"}; return r }, true,
			append(slicesClone(base), TopicJSONFlag, "--", "k", "-v")},
		{"file mode", func(r TopicRequest) TopicRequest {
			r.Input = TopicInput{Mode: TopicInputFile, Items: []string{"f"}}
			return r
		}, false,
			append(slicesClone(base), "k", "v1", "v2", valuesFlag, "P")},
		{"stdin mode", func(r TopicRequest) TopicRequest { r.Input = TopicInput{Mode: TopicInputStdin}; return r }, false,
			append(slicesClone(base), "k", "v1", "v2", valuesFlag, "-")},
		{"an empty key", func(r TopicRequest) TopicRequest { r.Key, r.Values = TopicKeyArg(""), nil; return r }, false,
			append(slicesClone(base), "")},
	}
	for _, c := range cases {
		got, err := TopicCLIArgsFile("d", c.req(req), c.json, "P")
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if !slicesEqual(got, c.want) {
			t.Errorf("%s: argv %q; want %q", c.name, got, c.want)
		}
	}
	if _, err := TopicCLIArgsFile("d", TopicRequest{Op: TopicOpAdd, Values: []string{"v"}}, false, ""); err == nil {
		t.Errorf("values without a key must be refused")
	}
	mcp, err := topicMCPArgs(TopicRequest{Op: TopicOpAdd, Key: TopicKeyArg("k"), Values: []string{"a"}, Input: TopicInput{Mode: TopicInputFile, Items: []string{"b"}}})
	if err != nil {
		t.Fatal(err)
	}
	if got := mcp[string(TopicParamValues)].([]string); !slicesEqual(got, []string{"a", "b"}) {
		t.Errorf("MCP values = %q; want the arguments then the streamed items", got)
	}
	if _, ok := mcp[string(TopicParamOwner)]; ok {
		t.Errorf("an unset owner was sent")
	}
	if got, _ := topicMCPArgs(TopicRequest{Op: TopicOpAdd, Key: TopicKeyArg("k"), Values: []string{}}); got[string(TopicParamValues)] == nil {
		t.Errorf("an empty non-nil Values must be sent as an empty array")
	}
}

func slicesClone(s []string) []string { return append([]string(nil), s...) }

func slicesEqual(a, b []string) bool {
	return len(a) == len(b) && strings.Join(a, "\x00") == strings.Join(b, "\x00")
}

// TestTopicInputContent: items join with U+0000 and no trailing one; Raw is
// the exact content.
func TestTopicInputContent(t *testing.T) {
	got := TopicInputContent(TopicRequest{Input: TopicInput{Items: []string{"a", "b"}}})
	if string(got) != "a\x00b" {
		t.Errorf("content %q; want a, U+0000, b", got)
	}
	if got := TopicInputContent(TopicRequest{Input: TopicInput{Items: []string{"a"}, Raw: []byte("r\x00")}}); string(got) != "r\x00" {
		t.Errorf("raw content %q; want the raw bytes", got)
	}
}

// TestTopicCLIArgs_Search: a search's text is its one positional and its key
// a --key flag; mode and the paging flags follow in table order; a text that
// begins with "-" moves it after "--"; an empty text and key are supplied; the
// MCP arguments name text, key and mode as properties. Search joins
// TopicOperations in the documented order.
func TestTopicCLIArgs_Search(t *testing.T) {
	op := TopicCommand(TopicOpSearch)
	base := append([]string{"--state-dir", "d"}, op...)
	keyFlag, modeFlag := TopicFlagFor(TopicOpSearch, TopicParamKey), TopicFlag(TopicParamMode)
	if keyFlag == "" || TopicFlagFor(TopicOpGet, TopicParamKey) != "" {
		t.Errorf("key flag: search %q, get %q; want search's a flag and get's the positional", keyFlag, TopicFlagFor(TopicOpGet, TopicParamKey))
	}
	req := TopicRequest{Op: TopicOpSearch, Text: TopicTextArg("t"), Key: TopicKeyArg("k"), Mode: TopicModeArg("m"), K: TopicKArg(3)}
	cases := []struct {
		name string
		req  func(TopicRequest) TopicRequest
		json bool
		want []string
	}{
		{"text positional, key and mode flags", func(r TopicRequest) TopicRequest { return r }, true,
			append(slicesClone(base), "t", keyFlag, "k", modeFlag, "m", TopicFlag(TopicParamK), "3", TopicJSONFlag)},
		{"no text", func(r TopicRequest) TopicRequest { r.Text = nil; return r }, false,
			append(slicesClone(base), keyFlag, "k", modeFlag, "m", TopicFlag(TopicParamK), "3")},
		{"empty text, key and mode are supplied", func(r TopicRequest) TopicRequest {
			r.Text, r.Key, r.Mode, r.K = TopicTextArg(""), TopicKeyArg(""), TopicModeArg(""), nil
			return r
		}, false, append(slicesClone(base), "", keyFlag, "", modeFlag, "")},
		{"a dash-leading text", func(r TopicRequest) TopicRequest { r.Text = TopicTextArg("-t"); return r }, false,
			append(slicesClone(base), keyFlag, "k", modeFlag, "m", TopicFlag(TopicParamK), "3", "--", "-t")},
	}
	for _, c := range cases {
		got, err := TopicCLIArgsFile("d", c.req(req), c.json, "")
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if !slicesEqual(got, c.want) {
			t.Errorf("%s: argv %q; want %q", c.name, got, c.want)
		}
	}
	mcp, err := topicMCPArgs(req)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []TopicParam{TopicParamText, TopicParamKey, TopicParamMode, TopicParamK} {
		if _, ok := mcp[string(p)]; !ok {
			t.Errorf("MCP arguments %v lack %q", mcp, p)
		}
	}
	if got, _ := topicMCPArgs(TopicRequest{Op: TopicOpSearch}); len(got) != 0 {
		t.Errorf("an empty search sent %v", got)
	}

	o, err := TopicOperationFor(TopicOpSearch)
	if err != nil {
		t.Fatal(err)
	}
	want := []TopicParam{TopicParamText, TopicParamKey, TopicParamMode, TopicParamK, TopicParamMaxTotal, TopicParamCursor, TopicParamOwner, TopicParamIntent}
	if !slices.Equal(o.Params, want) {
		t.Errorf("search's documented order %v; want %v", o.Params, want)
	}
	if !strings.Contains(TopicUnknownSubcommandText(), "get, search, list") {
		t.Errorf("the unknown-subcommand text %q lacks search between get and list", TopicUnknownSubcommandText())
	}
}

// TestTopicSearchResult_DecodesAndFlattens: a search page decodes strictly
// into TopicResult.Search, NextCursor and TopicPageMeta read it, and
// TopicPageItems renders each row with its display key and exact score.
func TestTopicSearchResult_DecodesAndFlattens(t *testing.T) {
	res := TopicResult{Op: TopicOpSearch, Output: []byte(`{"results":[{"value":"v","score":1.5,"display_key":"d"},{"value":"w","score":0.1}],"has_more":true,"more_beyond_budget":false,"cursor":"c"}`)}
	if err := decodeTopicOutput(&res); err != nil {
		t.Fatal(err)
	}
	if res.Search == nil || res.NextCursor() != "c" {
		t.Fatalf("decoded %+v, cursor %q", res.Search, res.NextCursor())
	}
	if hasMore, beyond := res.TopicPageMeta(); !hasMore || beyond {
		t.Errorf("page meta %v %v; want has_more only", hasMore, beyond)
	}
	want := []string{TopicSearchItem(core.TopicSearchRow{DisplayKey: "d", Value: "v", Score: 1.5}), TopicSearchItem(core.TopicSearchRow{Value: "w", Score: 0.1})}
	if got := TopicPageItems(res); !slicesEqual(got, want) || want[0] == want[1] {
		t.Errorf("items %q; want %q", got, want)
	}
	if got := TopicSearchValues(res); !slicesEqual(got, []string{"v", "w"}) {
		t.Errorf("values %q", got)
	}
	if got := TopicSearchHits(res); len(got) != 2 || got[0] != (TopicSearchHit{DisplayKey: "d", Value: "v"}) || got[1].DisplayKey != "" {
		t.Errorf("hits %+v", got)
	}
	bad := TopicResult{Op: TopicOpSearch, Output: []byte(`{"results":[],"has_more":false,"more_beyond_budget":false,"extra":1}`)}
	if err := decodeTopicOutput(&bad); err == nil {
		t.Errorf("an unknown field in a search page was accepted")
	}
}

// TestTopicRawSearchCases_HaveACLIEquivalent: every raw search payload has a
// CLI request, and the refusals are all the invalid-UTF-8 text.
func TestTopicRawSearchCases_HaveACLIEquivalent(t *testing.T) {
	cli := TopicRawSearchCLIRequests()
	cases := TopicRawSearchCases()
	if len(cli) != len(cases) {
		t.Errorf("%d CLI requests for %d raw cases", len(cli), len(cases))
	}
	for _, c := range cases {
		if _, ok := cli[c.Name]; !ok {
			t.Errorf("raw case %q has no CLI request", c.Name)
		}
		if !json.Valid(c.Args) && c.WantText == "" {
			t.Errorf("raw case %q: a payload meant to be valid text is not valid JSON: %s", c.Name, c.Args)
		}
		if c.WantText != "" && c.WantText != core.ErrTopicTextInvalidUTF8.Error() {
			t.Errorf("raw case %q refusal %q", c.Name, c.WantText)
		}
	}
}

// TestTopicCLIArgs_Alias: an alias operation's aliases follow the key as
// positionals, its file mode names --aliases-file and its standard-input mode
// "-"; the MCP arguments carry the combined `aliases` array and no `values`;
// the unknown-subcommand text lists both operations in their specified place.
func TestTopicCLIArgs_Alias(t *testing.T) {
	for _, op := range []TopicOp{TopicOpAliasAdd, TopicOpAliasRemove} {
		base := append([]string{"--state-dir", "d"}, TopicCommand(op)...)
		file := TopicFlag(TopicParamAliases)
		req := TopicAliasReq(op, "k", "a1", "a2")
		cases := []struct {
			name string
			req  func(TopicRequest) TopicRequest
			want []string
		}{
			{"positionals", func(r TopicRequest) TopicRequest { return r }, append(slicesClone(base), "k", "a1", "a2")},
			{"file mode", func(r TopicRequest) TopicRequest {
				r.AliasInput = TopicInput{Mode: TopicInputFile, Items: []string{"f"}}
				return r
			}, append(slicesClone(base), "k", "a1", "a2", file, "P")},
			{"stdin mode", func(r TopicRequest) TopicRequest { r.AliasInput = TopicInput{Mode: TopicInputStdin}; return r },
				append(slicesClone(base), "k", "a1", "a2", file, "-")},
		}
		for _, c := range cases {
			got, err := TopicCLIArgsFile("d", c.req(req), false, "P")
			if err != nil || !slicesEqual(got, c.want) {
				t.Errorf("%s %s: argv %q, err %v; want %q", op, c.name, got, err, c.want)
			}
		}
		if string(TopicInputContent(TopicRequest{Op: op, AliasInput: TopicInput{Items: []string{"a", "b"}}})) != "a\x00b" {
			t.Errorf("%s: the input content is not the alias items joined by U+0000", op)
		}
		mcp, err := topicMCPArgs(TopicRequest{Op: op, Key: TopicKeyArg("k"), Aliases: []string{"a"}, AliasInput: TopicInput{Mode: TopicInputFile, Items: []string{"b"}}})
		if err != nil {
			t.Fatal(err)
		}
		if got := mcp[string(TopicParamAliases)].([]string); !slicesEqual(got, []string{"a", "b"}) {
			t.Errorf("%s: MCP aliases = %q; want the arguments then the streamed items", op, got)
		}
		if _, ok := mcp[string(TopicParamValues)]; ok {
			t.Errorf("%s: MCP sent `values`", op)
		}
		if got, _ := topicMCPArgs(TopicRequest{Op: op, Key: TopicKeyArg("k"), Aliases: []string{}}); got[string(TopicParamAliases)] == nil {
			t.Errorf("%s: an empty non-nil Aliases must be sent as an empty array", op)
		}
		if _, err := TopicCLIArgsFile("d", TopicRequest{Op: op, Aliases: []string{"a"}}, false, ""); err == nil {
			t.Errorf("%s: aliases without a key must be refused", op)
		}
	}
	if !strings.Contains(TopicUnknownSubcommandText(), "usage, alias-add, alias-remove, merge, owners") {
		t.Errorf("the unknown-subcommand text %q lacks the alias subcommands between usage and owners", TopicUnknownSubcommandText())
	}
}

// TestTopicAliasResult_Decodes: both alias results decode strictly into their
// fields.
func TestTopicAliasResult_Decodes(t *testing.T) {
	for _, op := range []TopicOp{TopicOpAliasAdd, TopicOpAliasRemove} {
		res := TopicResult{Op: op, Output: []byte(`{"outcomes":["x","y"]}`)}
		if err := decodeTopicOutput(&res); err != nil {
			t.Fatalf("%s: %v", op, err)
		}
		var got []string
		if op == TopicOpAliasAdd {
			got = res.AliasAdd.Outcomes
		} else {
			got = res.AliasRemove.Outcomes
		}
		if !slicesEqual(got, []string{"x", "y"}) {
			t.Errorf("%s: outcomes %q", op, got)
		}
		bad := TopicResult{Op: op, Output: []byte(`{"outcomes":[],"extra":1}`)}
		if err := decodeTopicOutput(&bad); err == nil {
			t.Errorf("%s: an unknown field must be refused", op)
		}
	}
}
