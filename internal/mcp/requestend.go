package mcp

// Request-end cancellation of Topic writes (SR-8.3: a staged write whose
// caller goes away before publish abandons its stage and releases its
// lease).
//
// go-sdk's stateful Streamable HTTP handler runs a tool call on a context
// detached from the HTTP request, so a dropped POST would not cancel the
// call: a staged add would run on and publish, or, held before its publish,
// keep renewing its lease and hold the bot's other writes. Serve has no
// EventStore, so a result written to a request that has ended can never be
// resumed or fetched; running on has no use.
//
// The mechanism has two halves joined by an internal token:
//
//   - trackRequestEnd wraps the HTTP handler. For every request it first
//     removes any value of RequestEndHeader the client sent, so no client
//     can supply, guess or suppress a token. For a POST it then sets the
//     header to a fresh random token and records the request's context
//     under it, removing the entry when the handler returns. net/http
//     cancels that context when the client's connection ends and when the
//     handler returns, and the SDK's POST handler returns only after the
//     call's result is written or the request ends.
//   - cancelOnRequestEnd wraps the handlers of the Topic write tools
//     (topicWriteToolNames). The SDK exposes the POST's header map to the
//     handler (the request's Extra.Header, the map trackRequestEnd wrote),
//     so the handler finds the token, looks up the request context and
//     ties its call context to it with context.AfterFunc.
//
// Every other tool is unchanged (SR-15.1): only a name in
// topicWriteToolNames gets the tie. A call that arrives with no token (an
// in-memory transport, or a header map that is not serve's) is not tied.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"sync"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// RequestEndHeader is the recall-internal header that carries the request
// token between trackRequestEnd and cancelOnRequestEnd. It is set by serve
// on every POST and stripped from every request first, so a client's value
// is never seen by a handler. Serve never logs request headers.
const RequestEndHeader = "X-Recall-Request-End"

// topicWriteToolNames are the tools whose call is cancelled when its POST
// ends before the result is written. Every Topic write tool joins here by
// name; the Topic reads (recall_topic_usage, get, search, list, owners) do not.
var topicWriteToolNames = map[string]bool{
	topicAddToolName:    true,
	topicRemoveToolName: true,
	topicDeleteToolName: true,

	topicAliasAddToolName:    true,
	topicAliasRemoveToolName: true,
	topicMergeToolName:       true,
}

// IsTopicWriteTool reports whether name is a Topic write tool: one whose
// call is cancelled when its POST ends. The stdio bridge can reconnect and
// retry a connection failure once; caller cancellation is never retried.
func IsTopicWriteTool(name string) bool { return topicWriteToolNames[name] }

// requestEnds maps a live POST's token to its request context. An entry
// lives from the POST's arrival until its handler returns.
var requestEnds sync.Map // string -> context.Context

// trackRequestEnd wraps next with the request token (see the file comment).
func trackRequestEnd(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Del(RequestEndHeader)
		if r.Method != http.MethodPost {
			next.ServeHTTP(w, r)
			return
		}
		var raw [16]byte
		if _, err := rand.Read(raw[:]); err != nil {
			// No token, no tie: the call runs as it did before.
			next.ServeHTTP(w, r)
			return
		}
		token := hex.EncodeToString(raw[:])
		r.Header.Set(RequestEndHeader, token)
		requestEnds.Store(token, r.Context())
		defer requestEnds.Delete(token)
		next.ServeHTTP(w, r)
	})
}

// cancelOnRequestEnd returns a handler that runs h on a context cancelled
// when the call's POST ends, if serve's wrapper tracked it. The call's own
// context still governs too, and nothing outlives the call: the tie is
// stopped when h returns.
func cancelOnRequestEnd(h sdk.ToolHandler) sdk.ToolHandler {
	return func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		if req == nil || req.Extra == nil || req.Extra.Header == nil {
			return h(ctx, req)
		}
		token := req.Extra.Header.Get(RequestEndHeader)
		if token == "" {
			return h(ctx, req)
		}
		v, ok := requestEnds.Load(token)
		if !ok {
			return h(ctx, req)
		}
		callCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(v.(context.Context), cancel)
		defer stop()
		return h(callCtx, req)
	}
}
