package mcp

// Schema-enforcement tests for the MCP tool boundary (b.sa4), plus the
// shared rejection-recorder capture fixture consumed across internal/mcp
// test files (b.d9w, SR-9.4).
//
// Scope: proves that the hand-written input schemas' "additionalProperties":
// false declaration is now ENFORCED at the tool-call boundary, not merely
// declared. Before the fix, internal/mcp registered all three tools via the
// SDK's method-form AddTool, which never validates arguments against the
// schema — so an unknown property (e.g. the canonical `recall_query
// {"txet": "deploy rollback"}` typo) was silently dropped and the request
// degraded to a plausible-looking success. status_test.go pins the schema
// DECLARATION (additionalProperties:false is present in the literal); this
// file pins the ENFORCEMENT (a violating body yields an IsError tool result
// naming the offending property).
//
// The tests drive the REAL tool-call path: mcp.NewInProcess wires the three
// tools through the same newSDKServer registration the HTTP transport uses,
// over the SDK's in-memory transport pair (no net.Listen, no subprocess).
// A validator-in-isolation unit test would not exercise the registration
// wiring where the bug lived — the point of the bug was that the wiring
// never called validate. Driving through CallTool exercises exactly that
// wiring.
//
// This file deliberately does NOT re-assert the render/behavior contracts
// (those live in status_test.go and the acceptance suites); it asserts only
// the accept/reject decision at the schema boundary and that valid calls are
// untouched.
//
// # Shared rejection-recorder fixture (SR-9.4)
//
// enforcementDeps additionally captures every RecordRejection call so
// in-package tests can assert pre-core rejection recording without a real
// store: rejectionCalls counts them and rejections holds the full row
// (class, tool name, verbatim raw arguments, error text — matching the
// Deps.RecordRejection signature). Two session-construction shapes are
// exported to sibling test files (middleware, toolset, invariant):
//
//   - newEnforcementSession — the nil-recorder control shape (SR-5.1): the
//     server is bit-for-bit the pre-feature server, RecordRejection off.
//   - newEnforcementSessionRecording — the capturing shape: Deps carries a
//     recorder closure that appends to the recorder's captured rows.
//
// Class/tool comparisons in consumers use internal/core (RejectionClass)
// and the queryToolName/… constants, never string literals.

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
)

// rejectionRecord is one captured Deps.RecordRejection call, holding every
// argument the RejectionRecorderFunc signature carries. rawArgs is the
// verbatim payload (json.RawMessage) as handed to the recorder — kept
// unparsed so a consumer can assert on the exact bytes the hook captured.
type rejectionRecord struct {
	class     core.RejectionClass
	attempted string
	rawArgs   json.RawMessage
	errText   string
}

// enforcementDeps returns a Deps bundle whose Query closure records whether
// it was invoked. The bug's signature is that a violating recall_query
// reaches QueryFunc and returns a browse success; a recorder proves the
// schema boundary short-circuits BEFORE the handler dispatches to the core.
// Annotate and Status closures are trivial non-nil stubs (newSDKServer
// requires all three non-nil); their invocation is tracked too so the
// annotate/status enforcement cases can assert the same short-circuit.
//
// It also captures every Deps.RecordRejection call (SR-9.4): rejectionCalls
// counts them and rejections holds the full row. These fields are populated
// only through depsRecording()/newEnforcementSessionRecording — the plain
// deps()/newEnforcementSession path leaves RecordRejection nil (the SR-5.1
// control shape), so rejectionCalls stays 0 there.
type enforcementDeps struct {
	queryCalls    int
	annotateCalls int
	statusCalls   int

	rejectionCalls int
	rejections     []rejectionRecord
}

// baseDeps builds the three always-non-nil handler closures shared by both
// the nil-recorder and capturing construction shapes. RecordRejection is
// left unset by the caller (deps) or set by depsRecording.
func (d *enforcementDeps) baseDeps() Deps {
	return Deps{
		Query: func(context.Context, core.PageRequest) (*core.Page, error) {
			d.queryCalls++
			// A minimal well-formed empty page: enough for renderPage to
			// succeed on the valid-call cases without needing a real store.
			return &core.Page{Results: []coretype.Envelope{}}, nil
		},
		Annotate: func(context.Context, core.AnnotateRequest) (core.AnnotateResult, error) {
			d.annotateCalls++
			return core.AnnotateResult{}, nil
		},
		Status: func(context.Context) availability.Status {
			d.statusCalls++
			return availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateOperational},
			}
		},
	}
}

// deps is the SR-5.1 control shape: RecordRejection is nil, so newSDKServer
// leaves the dispatch middleware unregistered and the server is bit-for-bit
// the pre-feature server. The schema-enforcement tests below use this shape.
func (d *enforcementDeps) deps() Deps {
	return d.baseDeps()
}

// depsRecording is the capturing shape: RecordRejection appends the full
// row to d.rejections and bumps d.rejectionCalls. Installing a non-nil
// RecordRejection arms the middleware and hook sites (per server.go).
func (d *enforcementDeps) depsRecording() Deps {
	deps := d.baseDeps()
	deps.RecordRejection = func(class core.RejectionClass, attempted string, rawArgs json.RawMessage, errText string) {
		d.rejectionCalls++
		d.rejections = append(d.rejections, rejectionRecord{
			class:     class,
			attempted: attempted,
			rawArgs:   rawArgs,
			errText:   errText,
		})
	}
	return deps
}

// callTool drives one tool call through the in-process registration wiring
// and returns the result. args is the argument object as a generic map so
// the test does not import the server-side arg structs; a nil map sends an
// absent Arguments body.
func callTool(t *testing.T, session *InProcessSession, name string, args map[string]any) *sdk.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := session.CallTool(ctx, &sdk.CallToolParams{
		Name:      name,
		Arguments: args,
	})
	if err != nil {
		t.Fatalf("%s CallTool transport error: %v", name, err)
	}
	return res
}

// newEnforcementSession wires NewInProcess with a fresh recorder in the
// nil-recorder control shape (SR-5.1): RecordRejection is off, so no
// rejection rows are captured. Returns the live session and the recorder;
// registers cleanup.
func newEnforcementSession(t *testing.T) (*InProcessSession, *enforcementDeps) {
	t.Helper()
	rec := &enforcementDeps{}
	session, closeFn, err := NewInProcess(context.Background(), rec.deps())
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	t.Cleanup(closeFn)
	return session, rec
}

// newEnforcementSessionRecording wires NewInProcess with a fresh recorder in
// the capturing shape (SR-9.4): Deps carries the rejection-recorder closure,
// arming the dispatch middleware and hook sites. After a call that rejects
// pre-core, rec.rejectionCalls and rec.rejections hold the captured rows.
// Returns the live session and the recorder; registers cleanup.
func newEnforcementSessionRecording(t *testing.T) (*InProcessSession, *enforcementDeps) {
	t.Helper()
	rec := &enforcementDeps{}
	session, closeFn, err := NewInProcess(context.Background(), rec.depsRecording())
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	t.Cleanup(closeFn)
	return session, rec
}

// TestMCPEnforcement_UnknownPropertyRejected is the b.sa4 regression pin for
// all three tools. Each tool receives an argument body carrying one unknown
// property alongside otherwise-valid fields; the schema boundary must reject
// it with IsError=true and a message naming the offending property. Before
// the fix, the unknown key was silently dropped and the call succeeded — so
// this test fails against pre-fix code (recall_query would return a browse
// success, recall_status/annotate would proceed to their handlers).
//
// The recall_query case IS the canonical bug repro: {"txet": "..."} must NOT
// degrade to a browse success.
func TestMCPEnforcement_UnknownPropertyRejected(t *testing.T) {
	cases := []struct {
		name    string
		tool    string
		args    map[string]any
		unknown string // the offending property that must be named
	}{
		{
			// Canonical repro from the ticket: a misspelled `text`.
			name:    "recall_query/txet-typo",
			tool:    queryToolName,
			args:    map[string]any{"txet": "deploy rollback", "intent": "find deploy rollback discussion"},
			unknown: "txet",
		},
		{
			name:    "recall_annotate/bogus-property",
			tool:    annotateToolName,
			args:    map[string]any{"item_id": 1, "tags": []any{"x"}, "bogus": true},
			unknown: "bogus",
		},
		{
			name:    "recall_status/stray-argument",
			tool:    statusToolName,
			args:    map[string]any{"unexpected": "value"},
			unknown: "unexpected",
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSession(t)
			res := callTool(t, session, tc.tool, tc.args)
			if !res.IsError {
				t.Fatalf("%s with unknown property %q: IsError=false; want a schema rejection. payload=%s",
					tc.tool, tc.unknown, textOfResult(res))
			}
			body := textOfResult(res)
			if body == "" {
				t.Fatalf("%s: expected non-empty error TextContent; got none", tc.tool)
			}
			// The message must name the tool and the offending property so an
			// LLM caller can self-correct the exact typo.
			if !strings.Contains(body, tc.tool) {
				t.Errorf("error text = %q; want it to name the tool %q", body, tc.tool)
			}
			if !strings.Contains(body, "invalid arguments") {
				t.Errorf("error text = %q; want it to carry the schema-rejection marker %q", body, "invalid arguments")
			}
			if !strings.Contains(body, tc.unknown) {
				t.Errorf("error text = %q; want it to name the offending property %q", body, tc.unknown)
			}
			// The reject must precede dispatch for EVERY tool: none of the
			// three handlers may have run. Asserting all three counters are
			// zero (not just the one for tc.tool) is the stronger claim —
			// it proves the unknown-property body short-circuited at the
			// schema boundary and no handler executed at all.
			if rec.queryCalls != 0 || rec.annotateCalls != 0 || rec.statusCalls != 0 {
				t.Fatalf("handler(s) ran on unknown-property reject: query=%d annotate=%d status=%d; want all 0 "+
					"(the bug was that {\"txet\":...} degraded to a browse success — no handler must run)",
					rec.queryCalls, rec.annotateCalls, rec.statusCalls)
			}
		})
	}
}

// TestMCPEnforcement_EnumViolationRejectedAtBoundary pins that an invalid
// `mode` enum value is now rejected at the SCHEMA boundary (before QueryFunc)
// rather than surfacing later as a deep core error. The rejection still holds
// at the boundary — QueryFunc never runs — but the reshape hook restates the
// enum violation in the shared CLI-parity wording (best-practices surface-
// parity rule) rather than the generic "invalid arguments" schema shape. The
// wording is pinned exactly so a regression that drops the reshape (falling
// back to the raw jsonschema enum text) is caught.
func TestMCPEnforcement_EnumViolationRejectedAtBoundary(t *testing.T) {
	session, rec := newEnforcementSession(t)
	res := callTool(t, session, queryToolName, map[string]any{
		"mode":   "not-a-mode",
		"text":   "x",
		"intent": "some question",
	})
	if !res.IsError {
		t.Fatalf("recall_query with bad mode enum: IsError=false; want a schema rejection. payload=%s",
			textOfResult(res))
	}
	body := textOfResult(res)
	// The mode-enum violation is reshaped to the CLI-parity wording. Pin the
	// exact shared message (which names the rejected value and the allowed
	// modes) so a regression back to the generic "invalid arguments" schema
	// shape — or the raw jsonschema enum text — is caught.
	const wantMsg = `recall_query: mode "not-a-mode": not a valid retrieval mode (want one of: browse, lexical, semantic, hybrid)`
	if !strings.Contains(body, wantMsg) {
		t.Errorf("error text = %q; want the shared CLI-parity mode wording %q", body, wantMsg)
	}
	if rec.queryCalls != 0 {
		t.Fatalf("QueryFunc invoked %d times on enum reject; want 0 (rejection must precede dispatch)", rec.queryCalls)
	}
}

// TestMCPEnforcement_ValidCallsUntouched pins the no-regression side of the
// fix: valid argument bodies still reach their handlers and succeed. Two
// shapes the schema must keep accepting —
//
//   - recall_status with an empty {} object (nullary tool, empty instance
//     validates), and
//   - a no-text browse recall_query (text absent → browse; the fix must not
//     start rejecting the legitimate browse path).
//
// If the validator over-rejected (e.g. treated {} or a browse as a
// violation), these would flip to IsError and the handlers would never run.
func TestMCPEnforcement_ValidCallsUntouched(t *testing.T) {
	t.Run("recall_status/empty-object", func(t *testing.T) {
		session, rec := newEnforcementSession(t)
		res := callTool(t, session, statusToolName, map[string]any{})
		if res.IsError {
			t.Fatalf("recall_status {} must succeed; got IsError=true payload=%s", textOfResult(res))
		}
		if rec.statusCalls != 1 {
			t.Fatalf("StatusFunc invoked %d times on valid {} call; want 1", rec.statusCalls)
		}
	})

	t.Run("recall_query/no-text-browse", func(t *testing.T) {
		session, rec := newEnforcementSession(t)
		// A fresh browse needs intent (SR-5.2), but NO text — the browse
		// path the bug's degraded success masqueraded as. This must remain a
		// legitimate success under the fix.
		res := callTool(t, session, queryToolName, map[string]any{
			"mode":   "browse",
			"intent": "list newest items",
		})
		if res.IsError {
			t.Fatalf("no-text browse recall_query must succeed; got IsError=true payload=%s", textOfResult(res))
		}
		if rec.queryCalls != 1 {
			t.Fatalf("QueryFunc invoked %d times on valid browse; want 1", rec.queryCalls)
		}
	})
}
