package mcp

// Per-request panic containment for the MCP surface (b.f74). go-sdk runs
// each tools/call on a goroutine it spawns itself, and net/http's
// per-connection recover does not reach it, so without these guards one
// panicking request kills the resident `recall serve` process for every
// caller.
//
// Scope is deliberately the per-request path only: the registered tool
// handlers and the rejection recorder. Startup, ingest, workers, the Slack
// tail and gap repair, the upgrade engine, the serve host and the transport
// shutdown watcher recover nothing; a panic there crashes the process,
// which is the intended posture.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"runtime/debug"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
)

// internalErrorText is the client-facing detail of the tool error a
// recovered handler panic returns, after the "<tool>: " prefix every tool
// error carries. Deliberately generic: the panic value and stack go to the
// diagnostics writer only, never to the caller. It does not claim the
// request had no effect: a handler can panic after a durable write (an
// annotation committed before rendering, a query_log row written before
// the page renders), so the effects are reported as unknown.
const internalErrorText = "internal error: unexpected server fault; the request failed and its effects are unknown (details are in the server log)"

// recoverToolPanics wraps a registered tool handler so a panic while it
// serves one tools/call is contained to that call. The panic is logged once
// with its stack to diag and answered as an IsError tool result with a NIL
// Go error, keeping SR-4.3 invariant (1) — a registered tool never returns a
// Go error — true on the panic path too.
func recoverToolPanics(name string, diag io.Writer, h sdk.ToolHandler) sdk.ToolHandler {
	return func(ctx context.Context, req *sdk.CallToolRequest) (res *sdk.CallToolResult, err error) {
		defer func() {
			if v := recover(); v != nil {
				logPanic(diag, "tool "+name, v)
				res, err = toolError(name+": "+internalErrorText), nil
			}
		}()
		return h(ctx, req)
	}
}

// recoverRecorderPanics wraps the rejection recorder so a panic while
// recording is logged and swallowed, like every other recording failure
// (SR-1.3: recording never disturbs the served invocation). It matters most
// for the dispatch middleware, which records outside any tool handler. A
// nil recorder stays nil so the NOT INSTALLED semantics (SR-5.1) hold.
func recoverRecorderPanics(record RejectionRecorderFunc, diag io.Writer) RejectionRecorderFunc {
	if record == nil {
		return nil
	}
	return func(class core.RejectionClass, attempted string, rawArgs json.RawMessage, errText string) {
		defer func() {
			if v := recover(); v != nil {
				logPanic(diag, fmt.Sprintf("rejection recorder (class %s, tool %q)", class, attempted), v)
			}
		}()
		record(class, attempted, rawArgs, errText)
	}
}

// logPanic writes one diagnostics entry — the site, the panic value and the
// goroutine stack — in a single Write so concurrent entries cannot
// interleave. Called from the deferred recover, so debug.Stack still holds
// the panicking frames. A nil diag drops the entry; a failed write is
// ignored because there is no further place to report it.
func logPanic(diag io.Writer, site string, v any) {
	if diag == nil {
		return
	}
	_, _ = fmt.Fprintf(diag, "recall mcp: recovered panic in %s: %v\n%s", site, v, debug.Stack())
}
