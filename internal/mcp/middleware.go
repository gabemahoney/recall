package mcp

// Dispatch-rejection receiving middleware (SR-4.1/4.2/4.3). This is the
// row-producing mechanism on the resident MCP server: the single hook that
// turns a tools/call for a name that is NOT one of the canonical registered
// tools into an mcp_dispatch rejection row, while staying a pure observer of
// every value that flows through it.
//
// # Why positive name discrimination
//
// recall installs this middleware with AddReceivingMiddleware AFTER
// sdk.NewServer, so it wraps OUTSIDE the SDK's own multi-round-trip
// middleware (installed inside newServer). That means SDK-internal Go errors
// for a REGISTERED tool can traverse this hook. Recording therefore keys on
// the attempted name being ABSENT from the canonical collection
// (isRegisteredTool, read as data) — never on the presence, prose, or code of
// the Go error. A non-nil Go error whose attempted name IS registered records
// nothing; the row is a pure "hallucinated tool name" signal.
//
// # Observer-only (SR-4.2)
//
// On every path — recording, registered-name no-row, non-tools/call,
// success — the middleware returns the EXACT result value and EXACT error
// value it received from the wrapped handler. It never wraps, substitutes,
// or synthesizes a result or error. Recording is a side effect only.

import (
	"context"
	"encoding/json"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
)

// methodCallTool is the JSON-RPC method literal for a tool invocation. The
// SDK's own methodCallTool constant is unexported, so we compare against the
// wire literal (same approach the bridge middleware in cmd/recall/mcpstdio.go
// uses).
const methodCallTool = "tools/call"

// dispatchRejectionMiddleware returns the resident server's receiving
// middleware. It filters to tools/call; every other method passes through
// with zero observation. For tools/call it extracts the attempted tool name
// and the verbatim raw arguments, invokes the wrapped handler, and — IFF the
// wrapped handler returned a non-nil Go error AND the attempted name is not a
// member of the canonical tool collection — records one mcp_dispatch
// rejection. The returned result and error are always exactly those received
// from the wrapped handler (SR-4.2 observer-only).
//
// The recorder is the serve-built closure that stamps the timestamp and the
// surface and swallows any write failure; this middleware passes the raw
// argument bytes UNTOUCHED (empty/absent arguments cross verbatim — the core
// rejection builder owns {} normalization; do not duplicate it here).
func dispatchRejectionMiddleware(record RejectionRecorderFunc) sdk.Middleware {
	return func(next sdk.MethodHandler) sdk.MethodHandler {
		return func(ctx context.Context, method string, req sdk.Request) (sdk.Result, error) {
			// Non-tools/call methods pass through with zero observation.
			if method != methodCallTool {
				return next(ctx, method, req)
			}

			// Capture the attempted name and verbatim raw arguments BEFORE
			// dispatch. A params type other than *CallToolParamsRaw is a
			// shape the SDK screens before dispatch; fall through as a pure
			// observer rather than mis-handle it.
			params, ok := req.GetParams().(*sdk.CallToolParamsRaw)
			if !ok {
				return next(ctx, method, req)
			}
			attempted := params.Name
			rawArgs := params.Arguments

			// Invoke the wrapped handler and hold its EXACT return values.
			res, err := next(ctx, method, req)

			// Row condition, exactly: method == tools/call AND the wrapped
			// handler returned a non-nil Go error AND the attempted name is
			// NOT a member of the canonical collection. Membership is checked
			// as data (isRegisteredTool reads toolNames); no error-prose,
			// code, or substring comparison anywhere. A non-nil error with a
			// registered name records nothing.
			if err != nil && !isRegisteredTool(attempted) {
				record(core.RejectionMCPDispatch, attempted, json.RawMessage(rawArgs), err.Error())
			}

			// SR-4.2: return the exact result and error received. No wrapping
			// or substitution on any path.
			return res, err
		}
	}
}
