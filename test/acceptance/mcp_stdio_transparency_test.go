package acceptance

// mcp_stdio_transparency_test.go — cross-transport JSON-RPC error-object
// identity for the `recall mcp-stdio` bridge (Epic t1.d9w.36 Task
// t2.d9w.36.sq subtask t3.d9w.36.sq.fe; SR-4.4, SR-8.3). Scope: a
// tools/call forwarded through the stdio bridge must present the SAME
// JSON-RPC error object to its client as the resident MCP surface
// presents over its loopback Streamable HTTP transport. Real-wire only
// (SR-8.3): one healthy `recall serve` resident plus a real `recall
// mcp-stdio` subprocess, driven through the shared startParityHarness /
// spawnBridge seams (mcp_stdio_test.go) and the SR-9.4 callToolRaw
// helper (mcp_helpers_test.go). No mocked middleware chain.
//
// Covered here:
//
//   - Unknown-tool error-object identity: an unknown (unregistered) tool
//     name driven through BOTH transports yields a wire error that
//     unwraps to *jsonrpc.Error on each side, and Code, Message, and
//     Data are identical across the two transports — exactly those three
//     members (SR-8.3), with no framing or session-ID comparison.
//   - Registered-tool verbatim round-trip: one argument-free
//     deterministic registered-tool call (recall_status) returns a
//     decoded result identical across transports — a single sanity case
//     documenting the SR-4.4 forwarding AC.
//   - Poster tools mirrored unchanged (SR-8.1): over a serve holding the
//     testkit poster-paging fixture (two connector instances, fake
//     sidecars), tools/list through the bridge is byte-identical to the
//     resident's (names, descriptions, schemas) and holds the three
//     poster tools; one recall_poster_list call (a partial page carrying
//     a cursor) and one recall_poster_get not-found call return results
//     byte-identical to the resident's. The bridge carries no per-tool
//     code, so this pins that new tools need no bridge change.
//   - recall_poster_lookup mirrored unchanged (SR-8.1, Epic t1.4oh.fh):
//     over a serve holding the testkit name-lookup main set, one
//     successful lookup (a partial page carrying a cursor) and one
//     rejected lookup (name missing on a fresh lookup) return results
//     byte-identical to the resident's.
//   - The membership tools mirrored unchanged (SR-8.1, SR-8.7, Epic
//     t1.4oh.wn): tools/list through the bridge holds
//     recall_poster_conversations and recall_conversation_members (the
//     poster-tools case above), and over the testkit status fixture a
//     bridge declaring an accepted bot (the bridge's own declaration
//     seam) and an HTTP session declaring the same bot return
//     byte-identical results for one call of each: a partial
//     poster-conversations page carrying a cursor, and a page of
//     members.
//
// HONEST DETECTOR SCOPE (pinned by the task; do not overclaim):
// pre-change, the bridge's local unknown-tool rejection and the
// post-change forwarded resident rejection are byte-identical on the
// wire (same SDK version both sides), so the identity assertion does NOT
// prove the call reached the resident. What it genuinely detects is a
// forwarding-without-unwrap implementation — the bridge-baked
// `calling "tools/call": ` prefix would survive in the wire Message and
// fail the comparison. The Message assertion is that unwrap detector.
// The forwarding-happened proof (exactly one mcp_dispatch row in the
// RESIDENT's invocation_log) is owned by Epic t1.d9w.72, which depends
// on this epic.
//
// Deliberately NOT covered here:
//
//   - invocation_log rows / mcp_dispatch counts — Epic t1.d9w.72.
//   - decoded result parity for recall_query, recall_status and
//     recall_annotate, healthy and backend-down — mcp_stdio_test.go
//     (this file's recall_status case is a single sanity round-trip, not
//     that suite).
//   - poster list, get and lookup semantics (ordering, filters, scoring,
//     cursor chains, validation, CLI/MCP parity, open records) — the
//     poster acceptance files and the core, store and MCP unit tests;
//     here the poster calls only prove verbatim forwarding.
//   - the bridge's availability and exit posture (serve down at start,
//     serve restarts, upstream loss, exit status) —
//     mcp_stdio_failure_test.go.
//   - transport frames, _meta propagation, retry counts, or JSON-RPC
//     session-ID / error-framing envelope fields.

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// unknownToolName is a tool name that is deliberately NOT a registered
// recall tool (the advertised set is the one serve lists, which the
// bridge advertises too: toolQuery/toolStatus/toolAnnotate and the poster
// tools) and is NOT a corpus literal — it names nothing in the fixture. Driving
// a tools/call with it exercises the resident's authoritative
// unknown-tool rejection (SR-4.4), whose wire error the bridge must
// forward byte-identically. Named (not a bare string) per the
// test-writing-guide surface-literal discipline.
const unknownToolName = "recall_does_not_exist"

// TestMCPStdioTransparency_UnknownToolErrorIdentity drives a tools/call
// for an unregistered tool name through the Streamable HTTP session and
// the stdio-bridge session against one healthy resident, and asserts the
// two wire errors are the SAME JSON-RPC error object: identical Code,
// Message, and Data (SR-8.3 — exactly those three members).
//
// Each side's transport-level error MUST unwrap to *jsonrpc.Error; a
// non-matching errors.As is a FATAL failure (not a skip), because a
// bridge that surfaced a differently-shaped error would be exactly the
// regression this test exists to catch. The Message comparison is the
// unwrap detector per the file's HONEST DETECTOR SCOPE: a
// forward-without-unwrap bridge would leak the `calling "tools/call": `
// prefix into the stdio-side Message and diverge from the HTTP side.
func TestMCPStdioTransparency_UnknownToolErrorIdentity(t *testing.T) {
	t.Parallel()
	http, bridge := startParityHarness(t)

	httpWire := unknownToolWireError(t, "HTTP", http)
	bridgeWire := unknownToolWireError(t, "stdio bridge", bridge)

	if httpWire.Code != bridgeWire.Code {
		t.Errorf("unknown-tool error Code diverges across transports: HTTP=%d stdio bridge=%d",
			httpWire.Code, bridgeWire.Code)
	}
	if httpWire.Message != bridgeWire.Message {
		t.Errorf("unknown-tool error Message diverges across transports (unwrap detector)\n--- HTTP ---\n%q\n--- stdio bridge ---\n%q",
			httpWire.Message, bridgeWire.Message)
	}
	if !dataEqual(httpWire.Data, bridgeWire.Data) {
		t.Errorf("unknown-tool error Data diverges across transports\n--- HTTP ---\n%s\n--- stdio bridge ---\n%s",
			httpWire.Data, bridgeWire.Data)
	}
}

// unknownToolWireError drives one unknown-tool tools/call on the given
// session via callToolRaw and extracts the wire *jsonrpc.Error. It
// FATALS (SR-8.3: loudly, not skip) if the call unexpectedly succeeded
// or if the transport error does not unwrap to *jsonrpc.Error — the
// identity assertion is meaningless without a real wire error on both
// sides.
func unknownToolWireError(t *testing.T, transport string, session *sdk.ClientSession) *jsonrpc.Error {
	t.Helper()
	res, err := callToolRaw(t, session, unknownToolName, map[string]any{})
	if err == nil {
		t.Fatalf("%s: tools/call for unknown tool %q unexpectedly succeeded (IsError=%v); expected a JSON-RPC error",
			transport, unknownToolName, res != nil && res.IsError)
	}
	var wire *jsonrpc.Error
	if !errors.As(err, &wire) {
		t.Fatalf("%s: unknown-tool error does not unwrap to *jsonrpc.Error: %v", transport, err)
	}
	return wire
}

// dataEqual compares two JSON-RPC error Data payloads. A JSON-RPC error
// object MAY omit Data (json.RawMessage nil / empty), so a byte compare
// after normalising both absent forms to nil is the identity check —
// two errors that both omit Data are equal, and two present payloads
// must be byte-identical (both sides serialise from the same resident).
func dataEqual(a, b json.RawMessage) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	return string(a) == string(b)
}

// TestMCPStdioTransparency_RegisteredToolRoundTrip pins a single
// sanity round-trip: recall_status (argument-free, deterministic) called
// through both transports returns a decoded result identical across
// them. This documents the SR-4.4 forwarding AC on the success path;
// full query/status/annotate decoded parity remains mcp_stdio_test.go's
// job.
func TestMCPStdioTransparency_RegisteredToolRoundTrip(t *testing.T) {
	t.Parallel()
	http, bridge := startParityHarness(t)

	httpStatus := decodeStatus(t, callTool(t, http, toolStatus, map[string]any{}))
	bridgeStatus := decodeStatus(t, callTool(t, bridge, toolStatus, map[string]any{}))
	assertJSONEqual(t, "recall_status round-trip", httpStatus, bridgeStatus)
}

// bridgePosterListK is the page size of the mirrored recall_poster_list
// call: smaller than the fixture's poster count, so the page carries a
// cursor and has_more, and the forwarded result holds every page field.
const bridgePosterListK = testkit.PosterPagingMidChainK

// TestMCPStdioTransparency_PosterToolsMirrored proves the bridge mirrors
// the poster tools with no change to its mirroring logic (SR-8.1): the
// tool list and two poster calls are byte-identical across the resident's
// Streamable HTTP transport and the stdio bridge.
func TestMCPStdioTransparency_PosterToolsMirrored(t *testing.T) {
	t.Parallel()
	http, bridge := startPosterBridgeHarness(t)

	t.Run("tools/list through the bridge equals the resident's", func(t *testing.T) {
		httpTools := listTools(t, "HTTP", http)
		bridgeTools := listTools(t, "stdio bridge", bridge)
		httpJSON := mustMarshal(t, "HTTP tools/list", httpTools)
		bridgeJSON := mustMarshal(t, "stdio bridge tools/list", bridgeTools)
		if httpJSON != bridgeJSON {
			t.Errorf("tools/list diverges across transports\n--- HTTP ---\n%s\n--- stdio bridge ---\n%s", httpJSON, bridgeJSON)
		}
		names := make([]string, len(bridgeTools))
		for i, tool := range bridgeTools {
			names[i] = tool.Name
		}
		for _, want := range []string{toolPosterList, toolPosterGet, toolPosterLookup, toolPosterConversations, toolConversationMembers} {
			if !slices.Contains(names, want) {
				t.Errorf("stdio bridge tools/list = %v; missing %q", names, want)
			}
		}
	})

	t.Run("recall_poster_list is forwarded byte-identically", func(t *testing.T) {
		args := map[string]any{string(core.PosterParamK): bridgePosterListK}
		httpRes := callPosterTool(t, "HTTP", http, toolPosterList, args)
		bridgeRes := callPosterTool(t, "stdio bridge", bridge, toolPosterList, args)
		if httpRes.IsError {
			t.Fatalf("HTTP %s returned IsError=true: %s", toolPosterList, textOf(httpRes))
		}
		assertResultIdentity(t, toolPosterList, httpRes, bridgeRes)

		// Non-vacuity: the compared page is the fixture's first page,
		// with a cursor, not an empty or exhausted one.
		var page core.PosterPage
		if err := json.Unmarshal([]byte(textOf(httpRes)), &page); err != nil {
			t.Fatalf("decode %s page: %v\n--- payload ---\n%s", toolPosterList, err, textOf(httpRes))
		}
		got := make([]string, len(page.Results))
		for i, r := range page.Results {
			got[i] = r.ID
		}
		if want := testkit.PosterPagingAllIDs[:bridgePosterListK]; !slices.Equal(got, want) {
			t.Errorf("%s page IDs = %v; want %v", toolPosterList, got, want)
		}
		if !page.HasMore || page.NextCursor == nil {
			t.Errorf("%s page has_more=%v cursor=%v; want a partial page with a cursor", toolPosterList, page.HasMore, page.NextCursor)
		}
	})

	t.Run("recall_poster_get not-found is forwarded byte-identically", func(t *testing.T) {
		args := map[string]any{string(core.PosterParamPosterID): testkit.PosterPagingAbsentID}
		httpRes := callPosterTool(t, "HTTP", http, toolPosterGet, args)
		bridgeRes := callPosterTool(t, "stdio bridge", bridge, toolPosterGet, args)
		if !httpRes.IsError {
			t.Fatalf("HTTP %s for an absent poster returned success; want a not-found tool error. text=%q", toolPosterGet, textOf(httpRes))
		}
		if !strings.Contains(textOf(httpRes), testkit.PosterPagingAbsentID) {
			t.Errorf("HTTP %s not-found text %q does not name the ID %q", toolPosterGet, textOf(httpRes), testkit.PosterPagingAbsentID)
		}
		assertResultIdentity(t, toolPosterGet, httpRes, bridgeRes)
	})
}

// bridgePosterLookupK is the page size of the mirrored
// recall_poster_lookup call: one candidate, fewer than the ladder query
// matches, so the page carries a cursor and has_more, and the forwarded
// result holds every page and candidate field.
const bridgePosterLookupK = 1

// TestMCPStdioTransparency_PosterLookupMirrored proves the bridge
// mirrors recall_poster_lookup with no change to its mirroring logic
// (SR-8.1): a successful and a rejected lookup are byte-identical across
// the resident's Streamable HTTP transport and the stdio bridge. That the
// bridge's tools/list holds the tool is asserted by
// TestMCPStdioTransparency_PosterToolsMirrored.
func TestMCPStdioTransparency_PosterLookupMirrored(t *testing.T) {
	t.Parallel()
	http, bridge := startNameLookupBridgeHarness(t)

	t.Run("successful lookup is forwarded byte-identically", func(t *testing.T) {
		args := map[string]any{
			string(core.PosterParamName): testkit.NameLookupQueryLadder,
			string(core.PosterParamK):    bridgePosterLookupK,
		}
		httpRes := callPosterTool(t, "HTTP", http, toolPosterLookup, args)
		bridgeRes := callPosterTool(t, "stdio bridge", bridge, toolPosterLookup, args)
		if httpRes.IsError {
			t.Fatalf("HTTP %s returned IsError=true: %s", toolPosterLookup, textOf(httpRes))
		}
		assertResultIdentity(t, toolPosterLookup, httpRes, bridgeRes)

		// Non-vacuity: the compared page is the ladder query's first
		// page (its exact match), with a cursor, not an empty one.
		var page core.PosterLookupPage
		if err := json.Unmarshal([]byte(textOf(httpRes)), &page); err != nil {
			t.Fatalf("decode %s page: %v\n--- payload ---\n%s", toolPosterLookup, err, textOf(httpRes))
		}
		got := make([]string, len(page.Results))
		for i, r := range page.Results {
			got[i] = r.PosterID
		}
		if want := []string{testkit.NameLookupLadderExactID}; !slices.Equal(got, want) {
			t.Errorf("%s page IDs = %v; want %v", toolPosterLookup, got, want)
		}
		if !page.HasMore || page.NextCursor == nil {
			t.Errorf("%s page has_more=%v cursor=%v; want a partial page with a cursor", toolPosterLookup, page.HasMore, page.NextCursor)
		}
	})

	t.Run("rejected lookup is forwarded byte-identically", func(t *testing.T) {
		// A fresh lookup without a name: the resident's handler rejects
		// it before the core runs.
		args := map[string]any{}
		httpRes := callPosterTool(t, "HTTP", http, toolPosterLookup, args)
		bridgeRes := callPosterTool(t, "stdio bridge", bridge, toolPosterLookup, args)
		if !httpRes.IsError {
			t.Fatalf("HTTP %s without a name returned success; want a tool error. text=%q", toolPosterLookup, textOf(httpRes))
		}
		if prefix := toolPosterLookup + ": " + string(core.PosterParamName) + ": "; !strings.HasPrefix(textOf(httpRes), prefix) {
			t.Errorf("HTTP %s rejection text %q does not start with %q", toolPosterLookup, textOf(httpRes), prefix)
		}
		assertResultIdentity(t, toolPosterLookup, httpRes, bridgeRes)
	})
}

// TestMCPStdioTransparency_MembershipToolsMirrored proves the bridge
// mirrors the membership tools with no change to its mirroring logic
// (SR-8.1): over the testkit status fixture (a connector deployment
// whose instance never cycles, so both transports read the same state),
// one call of each, declared as the same accepted bot on both
// transports, returns byte-identical results. That the bridge's
// tools/list holds both tools is asserted by
// TestMCPStdioTransparency_PosterToolsMirrored.
func TestMCPStdioTransparency_MembershipToolsMirrored(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{})
	bot := testkit.JSONLPosterID(testkit.JSONLBotOne)
	ctx, cancel := context.WithTimeout(context.Background(), bridgeDialTimeout)
	defer cancel()
	http, err := testkit.DialMCPHTTPCaller(ctx, d.Serve.MCPURL, testkit.CallerLiteral(bot))
	if err != nil {
		t.Fatalf("testkit.DialMCPHTTPCaller: %v", err)
	}
	t.Cleanup(func() { _ = http.Close() })
	bridge := spawnBridgeDeclaring(t, d.StateDir, d.Serve.MCPPort, declareLiteral(bot))
	m := testkit.StatusFixtureMemberships()
	scope := testkit.MembershipScopeOf(testkit.JSONLChannelOne, testkit.JSONLDM, testkit.StatusFixtureEmptyConversation)
	human := testkit.JSONLPosterID(testkit.JSONLHuman)

	t.Run("recall_poster_conversations is forwarded byte-identically", func(t *testing.T) {
		args := map[string]any{string(core.PosterParamPosterID): human, string(core.PosterParamK): 1}
		httpRes := callPosterTool(t, "HTTP", http.ClientSession, toolPosterConversations, args)
		bridgeRes := callPosterTool(t, "stdio bridge", bridge.Session, toolPosterConversations, args)
		if httpRes.IsError {
			t.Fatalf("HTTP %s returned IsError=true: %s", toolPosterConversations, textOf(httpRes))
		}
		assertResultIdentity(t, toolPosterConversations, httpRes, bridgeRes)

		// Non-vacuity: the bot's first visible conversation of the
		// human's, with a cursor to the rest.
		var page core.PosterConversationsPage
		if err := json.Unmarshal([]byte(textOf(httpRes)), &page); err != nil {
			t.Fatalf("decode %s page: %v\n--- payload ---\n%s", toolPosterConversations, err, textOf(httpRes))
		}
		want := m.PosterConversations(human, scope)
		if len(page.Results) != 1 || page.Results[0].Conversation != want[0] || !page.HasMore || page.NextCursor == nil {
			t.Errorf("%s page = %s; want %q first, with a cursor", toolPosterConversations, textOf(httpRes), want[0])
		}
	})

	t.Run("recall_conversation_members is forwarded byte-identically", func(t *testing.T) {
		args := map[string]any{string(core.PosterParamConversation): testkit.JSONLConversationRef(testkit.JSONLChannelOne)}
		httpRes := callPosterTool(t, "HTTP", http.ClientSession, toolConversationMembers, args)
		bridgeRes := callPosterTool(t, "stdio bridge", bridge.Session, toolConversationMembers, args)
		if httpRes.IsError {
			t.Fatalf("HTTP %s returned IsError=true: %s", toolConversationMembers, textOf(httpRes))
		}
		assertResultIdentity(t, toolConversationMembers, httpRes, bridgeRes)

		var page core.ConversationMembersPage
		if err := json.Unmarshal([]byte(textOf(httpRes)), &page); err != nil {
			t.Fatalf("decode %s page: %v\n--- payload ---\n%s", toolConversationMembers, err, textOf(httpRes))
		}
		got := make([]string, len(page.Results))
		for i, r := range page.Results {
			got[i] = r.PosterID
		}
		if want := m.ConversationMembers(testkit.JSONLChannelOne, scope); !slices.Equal(got, want) {
			t.Errorf("%s members = %v; want %v", toolConversationMembers, got, want)
		}
	})
}

// startNameLookupBridgeHarness serves the testkit name-lookup main set —
// a connector deployment of its instance whose source is absent, so no
// cycle changes a poster — with fake sidecars (connectorServeEnv), and
// opens the HTTP and stdio-bridge sessions through the shared
// dialBothTransports / spawnBridge seams. Both transports therefore read
// the same, unchanging state.
func startNameLookupBridgeHarness(t *testing.T) (*sdk.ClientSession, *sdk.ClientSession) {
	t.Helper()
	st := testkit.PrepareNameLookupState(t, testkit.NameLookupMainSet)
	harness, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: st.StateDir, Env: connectorServeEnv(t), Connectors: &st.Connectors, Visibility: ptr(testkit.VisibilityEmpty())})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	return dialBothTransports(t, harness)
}

// startPosterBridgeHarness serves the poster-paging state through
// poster_surface_parity_test.go's startPosterServe — the base fixture
// preloaded, a connector deployment of both instances whose sources are
// absent, so no cycle changes a poster — with fake sidecars
// (connectorServeEnv), and opens the HTTP and stdio-bridge sessions
// through the shared dialBothTransports / spawnBridge seams. Both
// transports therefore read the same, unchanging state.
func startPosterBridgeHarness(t *testing.T) (*sdk.ClientSession, *sdk.ClientSession) {
	t.Helper()
	harness, _ := startPosterServe(t, connectorServeEnv(t))
	return dialBothTransports(t, harness)
}

// listTools returns a session's tools/list, fatalling on a transport
// error.
func listTools(t *testing.T, transport string, session *sdk.ClientSession) []*sdk.Tool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), toolCallTimeout)
	defer cancel()
	res, err := session.ListTools(ctx, &sdk.ListToolsParams{})
	if err != nil {
		t.Fatalf("%s ListTools: %v", transport, err)
	}
	return res.Tools
}

// callPosterTool drives one tools/call through callToolRaw, fatalling on
// a transport-level error: a poster call answers with a result, a tool
// error included, never a JSON-RPC error.
func callPosterTool(t *testing.T, transport string, session *sdk.ClientSession, name string, args map[string]any) *sdk.CallToolResult {
	t.Helper()
	res, err := callToolRaw(t, session, name, args)
	if err != nil {
		t.Fatalf("%s %s: unexpected transport error: %v", transport, name, err)
	}
	return res
}

// assertResultIdentity fails unless the two results are byte-identical:
// the TextContent bytes, and the whole result (content, structured
// content, isError) as serialised. The result _meta is left out: the
// bridge's own SDK server stamps its serverInfo there, the accepted
// serverInfo deviation of cmd/recall/mcpstdio.go, not a forwarding
// change.
func assertResultIdentity(t *testing.T, what string, httpRes, bridgeRes *sdk.CallToolResult) {
	t.Helper()
	if httpText, bridgeText := textOf(httpRes), textOf(bridgeRes); httpText != bridgeText {
		t.Errorf("%s: text diverges across transports\n--- HTTP ---\n%s\n--- stdio bridge ---\n%s", what, httpText, bridgeText)
	}
	httpBody, bridgeBody := *httpRes, *bridgeRes
	httpBody.Meta, bridgeBody.Meta = nil, nil
	httpJSON := mustMarshal(t, what+" (HTTP)", httpBody)
	bridgeJSON := mustMarshal(t, what+" (stdio bridge)", bridgeBody)
	if httpJSON != bridgeJSON {
		t.Errorf("%s: result diverges across transports\n--- HTTP ---\n%s\n--- stdio bridge ---\n%s", what, httpJSON, bridgeJSON)
	}
}

// mustMarshal returns v's JSON, fatalling on a marshal error.
func mustMarshal(t *testing.T, what string, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("%s: marshal: %v", what, err)
	}
	return string(b)
}
