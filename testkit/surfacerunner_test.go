package testkit

// The MCP dial helpers' response headroom (surfacerunner.go's dialMCP,
// shared by DialMCPHTTP and DialMCPHTTPCaller): a session they open reads
// a server-sent event larger than sdk.DefaultMaxEventSize, up to
// mcp.MaxResponseEventBytes (SR-14.5, SR-17.3). The runners built on these
// helpers are covered by the acceptance tests that use them; the figure
// the headroom must reach is pinned in mcp_sizes_test.go.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/mcp"
)

// largeResultToolName is the one tool of newLargeResultMCP.
const largeResultToolName = "large_result"

// newLargeResultMCP starts an in-process go-sdk Streamable HTTP server
// whose one tool returns text as its single text content, and closes it
// at cleanup.
func newLargeResultMCP(t *testing.T, text string) *httptest.Server {
	t.Helper()
	server := sdk.NewServer(&sdk.Implementation{Name: "testkit-large-result", Version: "0"}, nil)
	server.AddTool(&sdk.Tool{Name: largeResultToolName, InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: text}}}, nil
		})
	srv := httptest.NewServer(sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return server }, nil))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	return srv
}

// TestDialMCP_AcceptsEventsOverSDKDefault proves a session opened by
// DialMCPHTTP or DialMCPHTTPCaller receives, intact, a tool result whose
// event exceeds sdk.DefaultMaxEventSize. The go-sdk documents that default
// as the cap of a StreamableClientTransport whose MaxEventSize is zero,
// though the pinned release applies no cap then; this test holds the
// helpers to the headroom whichever the SDK does. Because the large result
// alone passes with no cap too, the session's event bound is also read,
// white-box, and must be mcp.MaxResponseEventBytes.
func TestDialMCP_AcceptsEventsOverSDKDefault(t *testing.T) {
	size := sdk.DefaultMaxEventSize + sdk.DefaultMaxEventSize/16
	if size >= mcp.MaxResponseEventBytes {
		t.Fatalf("result size %d does not fit within mcp.MaxResponseEventBytes %d", size, mcp.MaxResponseEventBytes)
	}
	text := strings.Repeat("x", size)
	srv := newLargeResultMCP(t, text)

	cases := []struct {
		name string
		dial func(context.Context, string) (*sdk.ClientSession, error)
	}{
		{"DialMCPHTTP", DialMCPHTTP},
		{"DialMCPHTTPCaller", func(ctx context.Context, url string) (*sdk.ClientSession, error) {
			s, err := DialMCPHTTPCaller(ctx, url, SurfaceCaller{})
			if err != nil {
				return nil, err
			}
			return s.ClientSession, nil
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			session, err := tc.dial(context.Background(), srv.URL)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			defer func() { _ = session.Close() }()
			if got := sessionMaxEventSize(t, session); got != mcp.MaxResponseEventBytes {
				t.Errorf("%s's session accepts events up to %d bytes; want mcp.MaxResponseEventBytes (%d)", tc.name, got, mcp.MaxResponseEventBytes)
			}
			res, err := callMCPTool(context.Background(), session, largeResultToolName, nil, SurfaceCaller{})
			if err != nil {
				t.Fatalf("call through %s: %v", tc.name, err)
			}
			if res.IsError {
				t.Fatalf("result is a tool error: %.200q", mcpTextOf(res))
			}
			if got := mcpTextOf(res); got != text {
				t.Errorf("result text is %d bytes, want the %d-byte text intact", len(got), len(text))
			}
		})
	}
}

// sessionMaxEventSize reads, by reflection, the event-size bound of the
// streamable client connection under session: go-sdk v1.8.0's
// ClientSession.mcpConn, a *streamableClientConn whose maxEventSize the
// transport's MaxEventSize set. A go-sdk upgrade that moves either field
// fails here, naming it.
func sessionMaxEventSize(t *testing.T, session *sdk.ClientSession) int {
	t.Helper()
	conn := reflect.ValueOf(session).Elem().FieldByName("mcpConn")
	if !conn.IsValid() || conn.Kind() != reflect.Interface || conn.IsNil() {
		t.Fatalf("sdk.ClientSession has no connection field mcpConn; update this check for the go-sdk in go.mod")
	}
	conn = conn.Elem()
	if conn.Kind() != reflect.Pointer || conn.Elem().Kind() != reflect.Struct {
		t.Fatalf("the session's connection is a %s; want a pointer to the streamable client connection", conn.Type())
	}
	size := conn.Elem().FieldByName("maxEventSize")
	if !size.IsValid() || !size.CanInt() {
		t.Fatalf("%s has no integer field maxEventSize; update this check for the go-sdk in go.mod", conn.Type())
	}
	return int(size.Int())
}
