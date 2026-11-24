package mcp

// MCP recall_status binding tests (MCP surface).
//
// The recall_status tool is a nullary render-over-a-shared-struct: it
// takes no arguments (statusInputSchema pins additionalProperties=
// false + no properties), fans out to the injected StatusFunc, and
// returns the shared availability.Status as BOTH StructuredContent
// (the machine contract) and a single TextContent block (byte-
// identical JSON — the fallback for MCP clients that don't consume
// StructuredContent). The tool ALWAYS returns
// a success result — a down path is data, not an error.
//
// This file exercises the render surface directly: handleStatus is
// invoked with a hand-built *sdk.CallToolRequest and a StatusFunc
// stub per state variant, and the returned *sdk.CallToolResult is
// asserted:
//
//   - IsError=false for every variant.
//   - StructuredContent is field-identical (reflect.DeepEqual) to the
//     stub's return value.
//   - The TextContent JSON decodes to a Status field-identical to
//     StructuredContent — the "byte-identical dual rendering" pin.
//   - Nullary contract: an argument body containing a non-empty
//     object surfaces as IsError=true (the schema is the first line
//     of defense; this pins the handler's defense-in-depth branch).
//
// One variant is a degraded connector deployment: the
// embedder alone down, carrying the served-modes element, which both
// renderings must carry verbatim. Its mode values are the coretype
// retrieval-mode wire strings (this package cannot import testkit; the
// element's key and values are pinned against testkit in
// internal/availability's serialization tests).
//
// Structural render-only invariant: the imports name only
// availability shared types + reason constants (no Probe*, no
// Aggregate*, no StatusProvider) — a future refactor pulling those
// symbols into this file would be a review-visible signal that the
// render-only property has been broken.
//
// Internal test package (mcp): handleStatus, renderStatus, and the
// statusToolName / statusInputSchema constants are unexported. The
// external-package alternative would round-trip through
// sdk.NewInMemoryTransports for an integration-style exercise — the
// cross-surface acceptance test already covers that path via the
// Streamable HTTP subprocess harness.

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/supervise"
)

// mcpStatusCase names one state combination. The stub returns
// case.in; handleStatus must render it back verbatim.
type mcpStatusCase struct {
	name string
	in   availability.Status
}

// mcpStatusCases enumerates the state combinations the MCP binding
// must render faithfully — the full status coverage grid the surface
// is required to serialize.
func mcpStatusCases() []mcpStatusCase {
	prog := availability.UpgradeProgress{InProgress: true, Done: 1, Total: 4}
	progReason := availability.FormatUpgradeReason(prog)
	return []mcpStatusCase{
		{
			name: "catch_up_full",
			in: availability.Status{
				Query:   availability.PathStatus{State: availability.StateOperational},
				Ingest:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
				CatchUp: &availability.CatchUpProgress{InProgress: true, Done: 4, Total: 7},
			},
		},
		{
			name: "catch_up_withheld",
			in: availability.Status{
				Query:       availability.PathStatus{State: availability.StateOperational},
				Ingest:      availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
				CatchUp:     &availability.CatchUpProgress{InProgress: true, CountsWithheld: true},
				Mode:        availability.ModeEnforced,
				AdminSecret: &availability.AdminSecretStatus{State: availability.AdminSecretPresent},
				Caller:      &availability.CallerStatus{State: availability.CallerMissing},
			},
		},
		{
			name: "both_operational",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateOperational},
			},
		},
		{
			name: "query_down_embedder",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown},
				Ingest: availability.PathStatus{State: availability.StateOperational},
			},
		},
		{
			name: "ingest_down_chunker",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonChunkerDown},
			},
		},
		{
			name: "both_down_database",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
			},
		},
		{
			name: "upgrade_in_progress",
			in: availability.Status{
				Query:   availability.PathStatus{State: availability.StateNotOperational, Reason: progReason},
				Ingest:  availability.PathStatus{State: availability.StateNotOperational, Reason: progReason},
				Upgrade: &prog,
			},
		},
		{
			// a degraded connector deployment (the embedder alone
			// down) lists the modes it still serves, for every caller.
			name: "connector_deployment_embedder_down_served_modes",
			in: availability.Status{
				Query:            availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown},
				Ingest:           availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown},
				QueryModesServed: []string{string(coretype.RetrievalModeBrowse), string(coretype.RetrievalModeLexical)},
				Mode:             availability.ModeEnforced,
				AdminSecret:      &availability.AdminSecretStatus{State: availability.AdminSecretPresent},
				Caller:           &availability.CallerStatus{State: availability.CallerNotRecognized},
			},
		},
	}
}

// emptyReq builds a *sdk.CallToolRequest whose Arguments is the JSON
// empty object — the shape a schema-conformant client sends for a
// nullary tool. Params.Name is set to the wire spelling so the test
// runs against the exact tool name the client would use.
func emptyReq() *sdk.CallToolRequest {
	return &sdk.CallToolRequest{
		Params: &sdk.CallToolParamsRaw{
			Name:      statusToolName,
			Arguments: json.RawMessage(`{}`),
		},
	}
}

// argReq builds a *sdk.CallToolRequest whose Arguments carries the
// given raw JSON — used to exercise the defense-in-depth branch of
// handleStatus that rejects a non-empty argument object.
func argReq(arg string) *sdk.CallToolRequest {
	return &sdk.CallToolRequest{
		Params: &sdk.CallToolParamsRaw{
			Name:      statusToolName,
			Arguments: json.RawMessage(arg),
		},
	}
}

// countingStatusStub wraps s in a StatusFunc and increments *calls on
// every invocation.
func countingStatusStub(s availability.Status, calls *int) StatusFunc {
	return func(context.Context, core.CallerDeclaration) availability.Status {
		*calls++
		return s
	}
}

// textOfResult concatenates every TextContent block on res. The
// handler emits exactly one TextContent on the success path; a
// future multi-block shape is not silently truncated.
func textOfResult(res *sdk.CallToolResult) string {
	var out string
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			out += tc.Text
		}
	}
	return out
}

// TestStatusMCP_StructuredContentMatchesStub covers the status-result and rendering
// pin. For every state combination the result must be non-error, the
// StructuredContent must be an availability.Status field-identical to
// the stub, and StatusFunc must have been invoked exactly once.
func TestStatusMCP_StructuredContentMatchesStub(t *testing.T) {
	for _, tc := range mcpStatusCases() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			stub := countingStatusStub(tc.in, &calls)
			res, err := handleStatus(context.Background(), emptyReq(), stub)
			if err != nil {
				t.Fatalf("handleStatus returned err=%v (want nil)", err)
			}
			if res == nil {
				t.Fatalf("handleStatus returned nil result")
			}
			if res.IsError {
				t.Fatalf("recall_status IsError=true on healthy render: %s", textOfResult(res))
			}
			got, ok := res.StructuredContent.(availability.Status)
			if !ok {
				t.Fatalf("StructuredContent type = %T; want availability.Status", res.StructuredContent)
			}
			if !reflect.DeepEqual(got, tc.in) {
				t.Fatalf("StructuredContent did not match stub\nwant: %+v\n got: %+v",
					tc.in, got)
			}
			if calls != 1 {
				t.Fatalf("StatusFunc called %d times; want exactly 1", calls)
			}
		})
	}
}

// TestStatusMCP_TextContentEqualsStructuredContent pins the
// dual-rendering invariant: the TextContent block's JSON decodes to
// a Status field-identical to StructuredContent. Both derive from
// one json.MarshalIndent call on the server side; a future refactor
// that split the two would trip this test.
func TestStatusMCP_TextContentEqualsStructuredContent(t *testing.T) {
	for _, tc := range mcpStatusCases() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			stub := countingStatusStub(tc.in, &calls)
			res, err := handleStatus(context.Background(), emptyReq(), stub)
			if err != nil {
				t.Fatalf("handleStatus: %v", err)
			}
			body := textOfResult(res)
			if calls != 1 {
				t.Fatalf("StatusFunc called %d times; want 1", calls)
			}
			if tc.in.CatchUp != nil {
				// testkit imports mcp, so read the very same golden file without
				// creating an import cycle or a separate MCP fixture.
				want, err := os.ReadFile(filepath.Join("..", "..", "testkit", "testdata", "status_catch_up", tc.name+"_mcp_text.golden"))
				if err != nil {
					t.Fatal(err)
				}
				if body != string(want) {
					t.Fatalf("MCP bytes:\n%s\nwant:\n%s", body, want)
				}
			}
			if body == "" {
				t.Fatalf("recall_status: expected non-empty TextContent; got none")
			}
			var got availability.Status
			if err := json.Unmarshal([]byte(body), &got); err != nil {
				t.Fatalf("decode TextContent JSON: %v\n--- body ---\n%s", err, body)
			}
			if !reflect.DeepEqual(got, tc.in) {
				t.Fatalf("TextContent did not match stub\nwant: %+v\n got: %+v\nraw: %s",
					tc.in, got, body)
			}
			structured, _ := res.StructuredContent.(availability.Status)
			if !reflect.DeepEqual(got, structured) {
				t.Fatalf("TextContent vs StructuredContent divergence\ntext: %+v\nstructured: %+v",
					got, structured)
			}
		})
	}
}

// TestStatusMCP_RejectsNonEmptyArguments pins the nullary contract at
// the defense-in-depth layer. The stray-argument reject is ENFORCED
// upstream in the registration wrapper (schemaValidator.validate against
// additionalProperties=false) — NOT by the SDK boundary itself, which
// previously never validated arguments against the input schema. This test
// exercises handleStatus DIRECTLY, below that wrapper, pinning the
// retained in-handler probe: if a client somehow reaches handleStatus
// with a non-empty object, it MUST surface IsError=true with a message
// naming the constraint — not render as if the object was empty.
func TestStatusMCP_RejectsNonEmptyArguments(t *testing.T) {
	calls := 0
	stub := countingStatusStub(mcpStatusCases()[0].in, &calls)
	res, err := handleStatus(context.Background(), argReq(`{"unexpected":"value"}`), stub)
	if err != nil {
		t.Fatalf("handleStatus returned err=%v (want tool-error result, nil err)", err)
	}
	if !res.IsError {
		t.Fatalf("recall_status must reject a non-empty argument object with IsError=true")
	}
	msg := textOfResult(res)
	if !strings.Contains(msg, "takes no arguments") {
		t.Fatalf("rejection message should name the nullary constraint; got %q", msg)
	}
	if calls != 0 {
		t.Fatalf("StatusFunc called %d times on rejected input; want 0", calls)
	}
}

// TestStatusMCP_EmptyObjectAndAbsentArgumentsBothAccepted pins the
// two shapes a compliant client can send for a nullary tool: an
// empty JSON object {} or an absent Arguments field (nil
// RawMessage). Both must render successfully.
func TestStatusMCP_EmptyObjectAndAbsentArgumentsBothAccepted(t *testing.T) {
	stub := countingStatusStub(mcpStatusCases()[0].in, new(int))
	res, err := handleStatus(context.Background(), emptyReq(), stub)
	if err != nil || res.IsError {
		t.Fatalf(`Arguments={} must render successfully; err=%v IsError=%v msg=%s`, err, res.IsError, textOfResult(res))
	}
	// Absent Arguments (nil RawMessage) — handleStatus's len() branch
	// short-circuits before the Unmarshal step, so this must also
	// render.
	nilReq := &sdk.CallToolRequest{Params: &sdk.CallToolParamsRaw{Name: statusToolName}}
	res2, err := handleStatus(context.Background(), nilReq, stub)
	if err != nil || res2.IsError {
		t.Fatalf(`absent Arguments must render successfully; err=%v IsError=%v msg=%s`, err, res2.IsError, textOfResult(res2))
	}
}

// TestStatusMCP_ToolIdentityConstants pins the tool name and the
// input-schema literal to their expected wire form. A rename of the
// tool (say, "recall_status" → "recall_availability") is a wire
// break; a schema change that adds properties is also a wire break.
// Locking both here forces such a change to be a deliberate,
// review-visible edit.
func TestStatusMCP_ToolIdentityConstants(t *testing.T) {
	if statusToolName != "recall_status" {
		t.Fatalf("statusToolName = %q; want recall_status (wire break)", statusToolName)
	}
	// The schema must specify additionalProperties=false and an empty
	// properties object. Decoding into a generic map is enough to
	// pin both.
	var schema map[string]any
	if err := json.Unmarshal([]byte(statusInputSchema), &schema); err != nil {
		t.Fatalf("statusInputSchema invalid JSON: %v", err)
	}
	if got, _ := schema["type"].(string); got != "object" {
		t.Fatalf("statusInputSchema.type = %q; want object", got)
	}
	if ap, ok := schema["additionalProperties"].(bool); !ok || ap {
		t.Fatalf("statusInputSchema.additionalProperties must be literal false; got %v", schema["additionalProperties"])
	}
	props, ok := schema["properties"].(map[string]any)
	if !ok {
		t.Fatalf("statusInputSchema.properties must be an object; got %T", schema["properties"])
	}
	if len(props) != 0 {
		t.Fatalf("statusInputSchema.properties must be empty (nullary tool); got keys %v", props)
	}
}

// Placeholder device UUIDs (well-formed, obviously no real device's),
// the same values as testkit's SupervisorFixtureGPUDevice and
// SupervisorFixtureMIGDevice.
const (
	placeholderGPUDevice = "GPU-00000000-0000-0000-0000-000000000000"
	placeholderMIGDevice = "MIG-FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF"
)

// The chunker's device modes as status shows them, the same values as
// testkit's SupervisorDeviceMode* (pinned against internal/config there).
const (
	chunkerModeCPU       = "cpu"
	chunkerModeDedicated = "dedicated"
	chunkerModeShared    = "shared"
)

// TestStatusMCP_SupervisorBlockCarriedVerbatim pins that a status with
// a supervisor block comes back verbatim in both
// StructuredContent and the TextContent JSON, every child field
// included: a stopped supervisor with serve in backoff; every child the
// supervisor runs with serve started degraded (both sidecars named) and
// the embedder held by a port conflict; the embedder running on a MIG
// device (index 0) and on a whole GPU; the embedder not started for
// each device reason with serve degraded without it; the chunker on the
// CPU (device_mode alone), on a MIG device of its own and sharing the
// embedder's GPU (device_mode and device), and not started for each
// chunker device reason. The cases in
// mcpStatusCases
// carry no block and pin the unchanged no-block rendering. (This
// internal package cannot import testkit, which imports it, so child
// names, states and reasons come from internal/supervise and the
// block's key spellings are pinned in internal/availability's
// serialization tests instead. For the same reason the device UUIDs are
// this file's placeholder constants.)
func TestStatusMCP_SupervisorBlockCarriedVerbatim(t *testing.T) {
	beat := time.Date(2026, 10, 3, 12, 0, 0, 0, time.UTC)
	code := 1
	migZero := 0
	type blockCase struct {
		name  string
		block availability.SupervisorStatus
	}
	deviceRunning := func(name string, dev availability.SupervisorChildDevice) blockCase {
		return blockCase{name: name, block: availability.SupervisorStatus{
			Heartbeat:       availability.SupervisorRunning,
			LastHeartbeatAt: &beat,
			Children: []availability.SupervisorChild{
				{Name: supervise.ChildChunker, State: string(supervise.ChildRunning)},
				{Name: supervise.ChildEmbedder, State: string(supervise.ChildRunning), Device: &dev},
				{Name: supervise.ChildServe, State: string(supervise.ChildRunning)},
			},
		}}
	}
	deviceRefused := func(reason string) blockCase {
		return blockCase{name: "device_refused/" + reason, block: availability.SupervisorStatus{
			Heartbeat:       availability.SupervisorRunning,
			LastHeartbeatAt: &beat,
			Children: []availability.SupervisorChild{
				{Name: supervise.ChildChunker, State: string(supervise.ChildRunning)},
				{
					Name:    supervise.ChildEmbedder,
					State:   string(supervise.ChildNotStarted),
					Reason:  reason,
					Backoff: &availability.SupervisorChildBackoff{Delay: "1s", NextAttempt: beat.Add(time.Second)},
				},
				{
					Name:            supervise.ChildServe,
					State:           string(supervise.ChildRunning),
					StartedDegraded: true,
					MissingSidecars: []string{supervise.ChildEmbedder},
				},
			},
		}}
	}
	chunkerRunning := func(name, mode string, dev *availability.SupervisorChildDevice) blockCase {
		return blockCase{name: name, block: availability.SupervisorStatus{
			Heartbeat:       availability.SupervisorRunning,
			LastHeartbeatAt: &beat,
			Children: []availability.SupervisorChild{
				{Name: supervise.ChildChunker, State: string(supervise.ChildRunning), DeviceMode: mode, Device: dev},
				{Name: supervise.ChildEmbedder, State: string(supervise.ChildRunning), Device: &availability.SupervisorChildDevice{UUID: placeholderGPUDevice}},
				{Name: supervise.ChildServe, State: string(supervise.ChildRunning)},
			},
		}}
	}
	chunkerRefused := func(reason string) blockCase {
		return blockCase{name: "chunker_device_refused/" + reason, block: availability.SupervisorStatus{
			Heartbeat:       availability.SupervisorRunning,
			LastHeartbeatAt: &beat,
			Children: []availability.SupervisorChild{
				{
					Name:    supervise.ChildChunker,
					State:   string(supervise.ChildNotStarted),
					Reason:  reason,
					Backoff: &availability.SupervisorChildBackoff{Delay: "1s", NextAttempt: beat.Add(time.Second)},
				},
				{Name: supervise.ChildEmbedder, State: string(supervise.ChildRunning), Device: &availability.SupervisorChildDevice{UUID: placeholderGPUDevice}},
				{
					Name:            supervise.ChildServe,
					State:           string(supervise.ChildRunning),
					StartedDegraded: true,
					MissingSidecars: []string{supervise.ChildChunker},
				},
			},
		}}
	}
	cases := []blockCase{
		chunkerRunning("chunker_device_mode_cpu", chunkerModeCPU, nil),
		chunkerRunning("chunker_dedicated_mig", chunkerModeDedicated, &availability.SupervisorChildDevice{UUID: placeholderMIGDevice, GPUIndex: 1, MIGDeviceIndex: &migZero}),
		chunkerRunning("chunker_shared_gpu", chunkerModeShared, &availability.SupervisorChildDevice{UUID: placeholderGPUDevice}),
		chunkerRefused(supervise.ReasonChunkerDeviceOverrideNotListed),
		chunkerRefused(supervise.ReasonChunkerDeviceOverlapsEmbedder),
		chunkerRefused(supervise.ReasonChunkerDeviceNoneSpare),
		deviceRunning("embedder_device_gpu", availability.SupervisorChildDevice{UUID: placeholderGPUDevice}),
		deviceRunning("embedder_device_mig", availability.SupervisorChildDevice{UUID: placeholderMIGDevice, GPUIndex: 1, MIGDeviceIndex: &migZero}),
		deviceRefused(supervise.ReasonDeviceOverrideNotListed),
		deviceRefused(supervise.ReasonDeviceNoneListed),
		deviceRefused(supervise.ReasonDeviceListingUnavailable),
		deviceRefused(supervise.ReasonDeviceListingUnreadable),
		{
			name: "stopped_serve_backoff",
			block: availability.SupervisorStatus{
				Heartbeat:       availability.SupervisorNotRunning,
				LastHeartbeatAt: &beat,
				StoppedAt:       &beat,
				Children: []availability.SupervisorChild{
					{Name: supervise.ChildEmbedder, Reason: supervise.ReasonDeviceOverrideNotListed, State: string(supervise.ChildNotStarted)},
					{
						Name:             supervise.ChildServe,
						State:            string(supervise.ChildBackoff),
						RestartsLastHour: 3,
						LastExit:         &availability.SupervisorChildExit{At: beat.Add(-5 * time.Second), Code: &code, Description: "exit status 1"},
						Backoff:          &availability.SupervisorChildBackoff{Delay: "8s", NextAttempt: beat.Add(3 * time.Second)},
					},
				},
			},
		},
		{
			name: "sidecars_serve_started_degraded",
			block: availability.SupervisorStatus{
				Heartbeat:       availability.SupervisorRunning,
				LastHeartbeatAt: &beat,
				Children: []availability.SupervisorChild{
					{Name: supervise.ChildChunker, State: string(supervise.ChildWaiting)},
					{
						Name:    supervise.ChildEmbedder,
						State:   string(supervise.ChildPortConflict),
						Reason:  supervise.PortConflictReason(41001),
						Backoff: &availability.SupervisorChildBackoff{Delay: "2s", NextAttempt: beat.Add(2 * time.Second)},
					},
					{
						Name:            supervise.ChildServe,
						State:           string(supervise.ChildRunning),
						StartedDegraded: true,
						MissingSidecars: []string{supervise.ChildEmbedder, supervise.ChildChunker},
					},
				},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			block := tc.block
			in := availability.Status{
				Query:      availability.PathStatus{State: availability.StateOperational},
				Ingest:     availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
				Supervisor: &block,
			}
			res, err := handleStatus(context.Background(), emptyReq(), countingStatusStub(in, new(int)))
			if err != nil || res == nil || res.IsError {
				t.Fatalf("handleStatus: err=%v res=%+v", err, res)
			}
			structured, ok := res.StructuredContent.(availability.Status)
			if !ok || !reflect.DeepEqual(structured, in) {
				t.Fatalf("StructuredContent did not carry the block verbatim\nwant: %+v\n got: %+v", in, res.StructuredContent)
			}
			body := textOfResult(res)
			var text availability.Status
			if err := json.Unmarshal([]byte(body), &text); err != nil {
				t.Fatalf("decode TextContent JSON: %v\n--- body ---\n%s", err, body)
			}
			if !reflect.DeepEqual(text, in) {
				t.Fatalf("TextContent did not carry the block verbatim\nwant: %+v\n got: %+v\nraw: %s", in, text, body)
			}
		})
	}
}
