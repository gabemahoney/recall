package mcp

// mcp_handler rejection-recording and boundary-rule tests (SR-5.3 / SR-8.2,
// epic t1.d9w.ph). This file pins the handler-tier half of the pre-core
// rejection log: the mcp_handler class the three handlers stamp through the
// shared handlerRejection funnel (server.go), and the SR-5.3 discriminator
// that separates a recorded row from a silent tool error.
//
// # The SR-5.3 discriminator: "closure invoked"
//
// The MCP no-record set is defined by whether the bound CORE CLOSURE
// (Query / Annotate / Status) was INVOKED — NOT by whether a core call
// conceptually happened. This is the deliberate asymmetry with the CLI's
// SR-3.3 rule (which keys on the core CALL). Concretely:
//
//   - A pre-closure rejection (bad args caught before the handler dispatches
//     to the bound closure) records exactly ONE mcp_handler row and the
//     closure counter stays ZERO: row recorded => closure not invoked.
//
//   - A post-closure error (the closure ran and returned a plain error, a
//     QueryRefusalError, an IngestRefusalError, or a CursorError that
//     reshapeQueryError restates) surfaces a tool error to the client but
//     records ZERO rows, with the closure counter proving the closure WAS
//     invoked: closure invoked => no row.
//
// This file asserts the discriminator BOTH ways. The handler-recording table
// pins the pre-closure direction (one row, zero closure calls) for every
// reachable pre-closure raise site; the boundary-rule test pins the
// post-closure direction (zero rows, closure demonstrably invoked) for
// failing closures, both refusal shapes, and a reshaped CursorError.
//
// # Reachability notes (structurally-covered, not tested here)
//
//   - core.NewFilter failure inside handleQuery is UNREACHABLE through the
//     real registration path: buildKVPairs shadows NewFilter's only error
//     (an empty pair key) before NewFilter is called. It is covered
//     structurally by the impl's uniform handlerRejection helper and its
//     boundary comment; this file does not manufacture it.
//
//   - recall_status's takes-no-arguments handler probe is likewise
//     UNREACHABLE through a real session: statusInputSchema declares
//     additionalProperties=false with no properties, so any argument object
//     with a key is rejected at the schema boundary (an mcp_schema row, owned
//     by the schema-recording sibling test) before handleStatus's defensive
//     probe runs. The probe is retained as defense in depth; it is not an
//     mcp_handler row through the registration wiring, so it is not asserted
//     as one here.
//
//   - half_life_days NaN / +Inf reach a distinct handler branch, but neither
//     is expressible as a JSON number, so they cannot arrive through a real
//     CallTool. The reachable non-positive branch (half_life_days <= 0) is
//     covered below; the NaN/Inf branches are covered structurally by the
//     shared handlerRejection helper.
//
// Every case drives the REAL in-process registration path (NewInProcess via
// newEnforcementSessionRecording, reusing enforcement_test.go's capturing
// recorder and its Query/Annotate/Status invocation counters). The verbatim
// raw arguments are asserted byte-for-byte against the exact JSON payload the
// caller sent (json.RawMessage in, bytesEqual out — the recorder must not
// reserialize or normalize). Class comparisons use core.RejectionMCPHandler;
// tool names use the queryToolName/… constants. No class or tool-name string
// literals.

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
)

// callRawRecording drives one tool call through a fresh recording in-process
// session with the VERBATIM raw JSON bytes (not a map, so the recorded
// rawArgs can be asserted byte-for-byte). It returns the result and the
// recorder holding the captured rows and the Query/Annotate/Status
// invocation counters.
func callRawRecording(t *testing.T, tool string, raw json.RawMessage) (*sdk.CallToolResult, *enforcementDeps) {
	t.Helper()
	session, rec := newEnforcementSessionRecording(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := session.CallTool(ctx, &sdk.CallToolParams{
		Name:      tool,
		Arguments: raw,
	})
	if err != nil {
		t.Fatalf("%s CallTool transport error: %v", tool, err)
	}
	return res, rec
}

// TestMCPHandlerRejectionRecording is the pre-closure direction of the SR-5.3
// discriminator: every reachable handler-tier raise site records EXACTLY ONE
// mcp_handler row and dispatches to NO core closure. Each row carries the
// class (core.RejectionMCPHandler), the attempted tool name, the VERBATIM raw
// arguments (byte-identical to what the caller sent), and error_text equal to
// the exact tool-error text the client sees. The closure counters (queryCalls
// / annotateCalls / statusCalls) must all be zero: a recorded row means the
// bound closure was NOT invoked.
//
// Only raise sites REACHABLE through the real registration path appear here.
// The schema-shadowed sites (core.NewFilter, the recall_status probe, the
// half_life_days NaN/Inf branches) are covered structurally per the file
// docstring, not manufactured.
func TestMCPHandlerRejectionRecording(t *testing.T) {
	cases := []struct {
		name    string
		tool    string
		raw     json.RawMessage
		wantMsg string
		// wantPrefix, when non-empty, is a product-owned prefix the
		// tool-error text must start with, for cases whose text is not
		// pinned exactly.
		wantPrefix string
		// pinExactText selects the assertion posture for the tool-error text.
		// When true (the default for product-owned wording), the client-facing
		// text and the row errText are pinned byte-equal to wantMsg. When false,
		// wantMsg is left empty and the load-bearing SR-5.3 property — the row
		// errText byte-equals the tool-error text the caller saw — is asserted
		// against textOfResult(res) instead, so cases whose message embeds
		// Go-stdlib error prose (time.Parse / encoding/json wording, fragile
		// across Go releases) are not pinned to that prose verbatim.
		pinExactText bool
	}{
		{
			// Fresh query with no cursor and no intent: SR-5.2 conditional
			// requiredness the flat schema cannot express, enforced in-handler.
			name:         "query/missing-intent",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"text":"deploy rollback"}`),
			wantMsg:      "recall_query: intent is required on fresh queries; pass the underlying natural-language question verbatim",
			pinExactText: true,
		},
		{
			// Cursor exclusivity (SR-5.4): the offender is named so the caller
			// drops exactly the wrong parameter.
			name:         "query/cursor-exclusivity",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"cursor":"opaque","text":"x"}`),
			wantMsg:      "recall_query: cursor is exclusive with fresh-query parameters; remove: text",
			pinExactText: true,
		},
		{
			// Non-positive k: explicit 0 is a surface error (absence would take
			// the core default). Integer type passes the schema; the bound is
			// a handler check.
			name:         "query/k-non-positive",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"intent":"q","k":0}`),
			wantMsg:      "recall_query: k must be >= 1 (got 0)",
			pinExactText: true,
		},
		{
			// k above core.MaxK (1000): the schema has no maximum, so the ceiling
			// is a handler check.
			name:         "query/k-over-max",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"intent":"q","k":1001}`),
			wantMsg:      "recall_query: k must be <= 1000 (got 1001)",
			pinExactText: true,
		},
		{
			name:         "query/max-total-non-positive",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"intent":"q","max_total":0}`),
			wantMsg:      "recall_query: max_total must be >= 1 (got 0)",
			pinExactText: true,
		},
		{
			// half_life_days non-positive: the reachable bad shape (NaN / +Inf
			// are not expressible as JSON numbers, so they cannot arrive here).
			name:         "query/half-life-non-positive",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"intent":"q","half_life_days":-1.5}`),
			wantMsg:      "recall_query: half_life_days must be > 0 (got -1.5)",
			pinExactText: true,
		},
		{
			// Malformed RFC3339 after: string type passes the schema; the parse
			// is a handler check. The message embeds time.Parse's stdlib prose
			// (fragile across Go releases), so the exact text is NOT pinned — only
			// the SR-5.3 property (row errText == the tool-error text the caller
			// saw) is asserted for this case.
			name: "query/after-malformed",
			tool: queryToolName,
			raw:  json.RawMessage(`{"intent":"q","after":"nope"}`),
		},
		{
			// Malformed RFC3339 before: the sibling field, to pin that both
			// bounds funnel through the same handler raise site with their own
			// field name. Same stdlib-prose fragility as after-malformed, so the
			// exact text is not pinned — only the SR-5.3 errText == wire-text
			// property is asserted.
			name: "query/before-malformed",
			tool: queryToolName,
			raw:  json.RawMessage(`{"intent":"q","before":"nope"}`),
		},
		{
			// Empty filter key: the schema requires the "key" property to be
			// present, but an empty string satisfies it — buildKVPairs rejects
			// the empty value in the handler, naming the entry position.
			name:         "query/empty-filter-key",
			tool:         queryToolName,
			raw:          json.RawMessage(`{"intent":"q","filters":[{"key":""}]}`),
			wantMsg:      "recall_query: filters[0]: empty key",
			pinExactText: true,
		},
		{
			// Typed-struct unmarshal failure: an integer within the schema's
			// "integer" type but overflowing Go int. The schema map-decode
			// accepts it; the handler's json.Unmarshal into queryArgs.k fails,
			// funnelling through the same mcp_handler raise site. The message
			// embeds encoding/json's stdlib prose (fragile across Go releases), so
			// the exact text is not pinned — only the SR-5.3 errText == wire-text
			// property is asserted.
			name:       "query/args-unmarshal-failure",
			tool:       queryToolName,
			raw:        json.RawMessage(`{"intent":"q","k":99999999999999999999}`),
			wantPrefix: "recall_query: invalid arguments: ",
		},
		{
			// b.im2: max_total has no service-imposed maximum, but one past
			// math.MaxInt64 cannot be represented. It is rejected, like an
			// oversized k above, never clamped into a silently truncating
			// chain. math.MaxInt64 itself is accepted (see
			// test/acceptance/cross_surface_max_total_test.go).
			name:       "query/max-total-past-max-int64",
			tool:       queryToolName,
			raw:        json.RawMessage(`{"intent":"q","max_total":9223372036854775808}`),
			wantPrefix: "recall_query: invalid arguments: ",
		},
		{
			// Annotate item-reference conflict: both item_id and
			// source/external_id supplied (buildItemRef rejects "both").
			name:         "annotate/item-reference-conflict",
			tool:         annotateToolName,
			raw:          json.RawMessage(`{"item_id":1,"source":"s","external_id":"e","tags":["x"]}`),
			wantMsg:      "recall_annotate: item reference: item_id and source/external_id are mutually exclusive; supply exactly one form",
			pinExactText: true,
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			res, rec := callRawRecording(t, tc.tool, tc.raw)

			// Client-facing tool error: IsError. When the message is product-
			// owned wording (pinExactText), the exact text is pinned to wantMsg;
			// otherwise the wire text carries stdlib prose and is not pinned here.
			if !res.IsError {
				t.Fatalf("%s: IsError=false; want a handler rejection. payload=%s", tc.tool, textOfResult(res))
			}
			wireText := textOfResult(res)
			if tc.pinExactText {
				if wireText != tc.wantMsg {
					t.Fatalf("%s: tool-error text = %q; want %q", tc.tool, wireText, tc.wantMsg)
				}
			}
			if !strings.HasPrefix(wireText, tc.wantPrefix) {
				t.Fatalf("%s: tool-error text = %q; want prefix %q", tc.tool, wireText, tc.wantPrefix)
			}

			// Exactly one recorded row.
			if rec.rejectionCalls != 1 {
				t.Fatalf("%s: recorded %d rejection rows; want exactly 1: %+v", tc.tool, rec.rejectionCalls, rec.rejections)
			}
			row := rec.rejections[0]
			if row.class != core.RejectionMCPHandler {
				t.Errorf("%s: row class = %q, want %q", tc.tool, row.class, core.RejectionMCPHandler)
			}
			if row.attempted != tc.tool {
				t.Errorf("%s: row attempted = %q, want %q", tc.tool, row.attempted, tc.tool)
			}
			if !bytesEqual(row.rawArgs, tc.raw) {
				t.Errorf("%s: row rawArgs = %s, want verbatim %s", tc.tool, row.rawArgs, tc.raw)
			}
			// The load-bearing SR-5.3 property (asserted for EVERY case): the row
			// error_text is byte-equal to the tool-error text the caller saw — the
			// recorder stamps the SAME string handed to the caller, with no second
			// spelling or re-extraction. This holds regardless of whether the text
			// is product-owned wording or embeds stdlib error prose.
			if row.errText != wireText {
				t.Errorf("%s: row errText = %q, want %q (equal to the wire tool-error text)", tc.tool, row.errText, wireText)
			}

			// The discriminator's pre-closure direction: NO core closure ran.
			// A recorded row means the closure was NOT invoked.
			if rec.queryCalls != 0 || rec.annotateCalls != 0 || rec.statusCalls != 0 {
				t.Fatalf("%s: closure invoked on a pre-closure rejection: query=%d annotate=%d status=%d; want all 0 "+
					"(a recorded mcp_handler row means the bound closure was NOT reached)",
					tc.tool, rec.queryCalls, rec.annotateCalls, rec.statusCalls)
			}
		})
	}
}

// boundaryDeps builds a capturing Deps whose Query and Annotate closures are
// supplied per-case (so a case can inject a closure that returns a plain
// error, a QueryRefusalError, an IngestRefusalError, or a reshaped
// CursorError) while COUNTING its own invocation. The rejection recorder is
// always wired, so "zero rows" is a positive assertion on captured state.
// This is the post-closure fixture the shared enforcementDeps cannot provide:
// enforcementDeps counts invocations but its closures always succeed, and
// invariantDeps injects errors but does not count invocations — the SR-5.3
// boundary pin needs BOTH (an error-returning closure whose invocation is
// proven), so it lives here rather than mutating a sibling helper.
type boundaryDeps struct {
	query    QueryFunc
	annotate AnnotateFunc

	queryCalls    int
	annotateCalls int

	rejections []rejectionRecord
}

func (d *boundaryDeps) deps() Deps {
	return Deps{
		Query: func(ctx context.Context, req core.PageRequest) (*core.Page, error) {
			d.queryCalls++
			return d.query(ctx, req)
		},
		Annotate: func(ctx context.Context, req core.AnnotateRequest) (core.AnnotateResult, error) {
			d.annotateCalls++
			return d.annotate(ctx, req)
		},
		Status: func(context.Context) availability.Status {
			return availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateOperational},
			}
		},
		RecordRejection: func(class core.RejectionClass, attempted string, rawArgs json.RawMessage, errText string) {
			d.rejections = append(d.rejections, rejectionRecord{
				class:     class,
				attempted: attempted,
				rawArgs:   rawArgs,
				errText:   errText,
			})
		},
	}
}

// TestMCPHandlerBoundaryRule_ClosureInvokedNoRow is the post-closure direction
// of the SR-5.3 discriminator: when the bound core closure IS invoked and then
// fails — a plain error, a QueryRefusalError, an IngestRefusalError, or a
// CursorError that reshapeQueryError restates — the client sees a tool error
// but ZERO rows are recorded, with the closure counter proving the closure
// ran. This is the mirror of the recording table above: closure invoked => no
// row.
func TestMCPHandlerBoundaryRule_ClosureInvokedNoRow(t *testing.T) {
	// A CursorError reshaped by reshapeQueryError: the handler runs the Query
	// closure (a cursor resume dispatches to the core), which returns the typed
	// error; the tool-error text carries the reshaped "cursor:" prefix.
	cursorErr := &core.CursorError{Kind: core.CursorErrMalformed, Msg: "cursor decode failed; re-issue the query"}

	cases := []struct {
		name    string
		tool    string
		raw     json.RawMessage
		deps    func() *boundaryDeps
		wantMsg string
		// wantQuery / wantAnnotate: which closure counter must be 1 afterward.
		wantQuery    int
		wantAnnotate int
	}{
		{
			// Query closure returns a plain error → reshapeQueryError wraps it.
			name: "query/plain-error",
			tool: queryToolName,
			raw:  json.RawMessage(`{"intent":"q","text":"deploy"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					query: func(context.Context, core.PageRequest) (*core.Page, error) {
						return nil, errString("boom")
					},
				}
			},
			wantMsg:   "recall_query: boom",
			wantQuery: 1,
		},
		{
			// Query closure returns a QueryRefusalError → the bare reason is
			// surfaced (request id absent → no adjacent line), no row.
			name: "query/refusal",
			tool: queryToolName,
			raw:  json.RawMessage(`{"intent":"q","text":"deploy"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					query: func(context.Context, core.PageRequest) (*core.Page, error) {
						return nil, &core.QueryRefusalError{Reason: "query path is down"}
					},
				}
			},
			wantMsg:   "query path is down",
			wantQuery: 1,
		},
		{
			// Query closure returns a CursorError → reshapeQueryError restates
			// it with the "cursor:" prefix, no row.
			name: "query/cursor-error-reshaped",
			tool: queryToolName,
			raw:  json.RawMessage(`{"cursor":"opaque"}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					query: func(context.Context, core.PageRequest) (*core.Page, error) {
						return nil, cursorErr
					},
				}
			},
			wantMsg:   "recall_query: cursor: cursor decode failed; re-issue the query",
			wantQuery: 1,
		},
		{
			// Annotate closure returns a plain error → reshapeAnnotateError
			// passes the message through with the recall_annotate prefix.
			name: "annotate/plain-error",
			tool: annotateToolName,
			raw:  json.RawMessage(`{"item_id":1,"tags":["x"]}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					annotate: func(context.Context, core.AnnotateRequest) (core.AnnotateResult, error) {
						return core.AnnotateResult{}, errString("core exploded")
					},
				}
			},
			wantMsg:      "recall_annotate: core exploded",
			wantAnnotate: 1,
		},
		{
			// Annotate closure returns an IngestRefusalError → the bare reason
			// constant is surfaced with NO recall_annotate prefix, no row.
			name: "annotate/ingest-refusal",
			tool: annotateToolName,
			raw:  json.RawMessage(`{"item_id":1,"tags":["x"]}`),
			deps: func() *boundaryDeps {
				return &boundaryDeps{
					annotate: func(context.Context, core.AnnotateRequest) (core.AnnotateResult, error) {
						return core.AnnotateResult{}, &core.IngestRefusalError{Reason: "ingest path is down"}
					},
				}
			},
			wantMsg:      "ingest path is down",
			wantAnnotate: 1,
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			d := tc.deps()
			session, closeFn, err := NewInProcess(context.Background(), d.deps())
			if err != nil {
				t.Fatalf("NewInProcess: %v", err)
			}
			t.Cleanup(closeFn)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			res, cerr := session.CallTool(ctx, &sdk.CallToolParams{Name: tc.tool, Arguments: tc.raw})
			if cerr != nil {
				t.Fatalf("%s CallTool transport error: %v", tc.tool, cerr)
			}

			if !res.IsError {
				t.Fatalf("%s: IsError=false; want a post-closure tool error. payload=%s", tc.tool, textOfResult(res))
			}
			if got := textOfResult(res); got != tc.wantMsg {
				t.Fatalf("%s: tool-error text = %q; want %q", tc.tool, got, tc.wantMsg)
			}

			// The discriminator's post-closure direction: the closure WAS
			// invoked, and ZERO rows were recorded.
			if len(d.rejections) != 0 {
				t.Fatalf("%s: post-closure failure recorded %d row(s); want 0 (closure invoked => no row): %+v",
					tc.tool, len(d.rejections), d.rejections)
			}
			if d.queryCalls != tc.wantQuery {
				t.Fatalf("%s: queryCalls = %d, want %d (the closure must be demonstrably invoked)", tc.tool, d.queryCalls, tc.wantQuery)
			}
			if d.annotateCalls != tc.wantAnnotate {
				t.Fatalf("%s: annotateCalls = %d, want %d (the closure must be demonstrably invoked)", tc.tool, d.annotateCalls, tc.wantAnnotate)
			}
		})
	}
}

// TestMCPHandlerRejectionRecording_NilRecorderControl is the SR-5.1
// NOT-INSTALLED pin for the handler tier: with a nil recorder (the pre-feature
// server), a pre-closure handler rejection surfaces the SAME tool-error result
// — byte-identical Content and IsError — as the recording server, but records
// nothing. Only the side effect differs; the caller-facing bytes do not.
func TestMCPHandlerRejectionRecording_NilRecorderControl(t *testing.T) {
	const tool = queryToolName
	raw := json.RawMessage(`{"intent":"q","k":0}`)

	// Recording server: one row, and the reference result.
	recSession, rec := newEnforcementSessionRecording(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	recRes, err := recSession.CallTool(ctx, &sdk.CallToolParams{Name: tool, Arguments: raw})
	if err != nil {
		t.Fatalf("recording session CallTool: %v", err)
	}
	if rec.rejectionCalls != 1 {
		t.Fatalf("recording session recorded %d rows; want 1", rec.rejectionCalls)
	}

	// Nil-recorder control: same call, nothing recorded.
	nilSession, nilRec := newEnforcementSession(t)
	nilRes, nerr := nilSession.CallTool(ctx, &sdk.CallToolParams{Name: tool, Arguments: raw})
	if nerr != nil {
		t.Fatalf("nil-recorder session CallTool: %v", nerr)
	}
	if nilRec.rejectionCalls != 0 {
		t.Fatalf("nil-recorder session recorded %d rows; want 0 (recorder NOT installed)", nilRec.rejectionCalls)
	}

	// Byte-identical caller-facing result: IsError and the TextContent bytes.
	if recRes.IsError != nilRes.IsError {
		t.Errorf("IsError differs: recording=%v nil=%v", recRes.IsError, nilRes.IsError)
	}
	if got, want := textOfResult(nilRes), textOfResult(recRes); got != want {
		t.Errorf("nil-recorder tool-error text = %q; want it identical to the recording-server text %q", got, want)
	}
}

// errString is a minimal error carrying a fixed message, for a core closure
// that must return a plain (untyped) error the handler passes through
// reshapeQueryError / reshapeAnnotateError unchanged.
type errString string

func (e errString) Error() string { return string(e) }
