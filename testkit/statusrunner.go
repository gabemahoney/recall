package testkit

// Cross-surface status runner (SR-10.2, E14 t3.o7w.kh.33.mn). Sibling
// of surfacerunner.go's query executors — same three-surface fan-out,
// same ServeHarness, but the operation is `recall status` /
// GET /v1/status / recall_status MCP tool. The three responses are
// each decoded into the shared availability.Status struct and compared
// field-by-field; a divergence names the surface AND the field so the
// operator sees exactly which binding drifted.
//
// # Extension rule (see surfacerunner.go's file header)
//
// The E10 charter pins that new surface executors land in a new file
// rather than a rewrite of surfacerunner.go. This file is that new
// file for the status operation. The three executors here reuse the
// harness's env / bin path / base URL / socket path unchanged; they
// share exactly one thing with the query executors — the ServeHarness
// they run against — so a single `serve` process serves both
// operations under a single test.
//
// # Field-identical, not byte-identical
//
// SR-10.2 pins that key ordering differences must not cause failures.
// availability.Status is a plain struct with primitive fields and a
// pointer *UpgradeProgress; reflect.DeepEqual is the natural
// field-identical comparator. When a mismatch is found, the diff
// helper walks the two structs and names the first-diverging field
// (query.state, query.reason, ingest.state, ingest.reason, upgrade
// presence, upgrade.in_progress, upgrade.done, upgrade.total) — the
// SR-10.2 acceptance rule "reports which surface diverged" answered
// concretely.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"reflect"
	"strings"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/rest"
)

// StatusSurfaceCLI, StatusSurfaceREST, and StatusSurfaceMCP are the
// stable surface names Status() uses in the pages map keys and in the
// divergence diagnostic. Kept as constants so a caller can spell
// them in a targeted assertion without duplicating the string.
const (
	StatusSurfaceCLI  = "cli"
	StatusSurfaceREST = "rest"
	StatusSurfaceMCP  = "mcp"
)

// mcpStatusToolName is the MCP tool spelling the resident-process
// wiring registered (see internal/mcp/server.go statusToolName). Kept
// as a package-local constant so a spelling change on the server side
// surfaces here as a test-visible failure rather than an accidental
// silent drift.
const mcpStatusToolName = "recall_status"

// RunCLIStatus runs `recall status --json` as a subprocess against
// the harness's state directory and decodes the output into an
// availability.Status. Uses the same sanitisedServeEnv() + harness
// env discipline as RunCLI so the CLI subprocess sees byte-identical
// environment to the resident serve process.
func RunCLIStatus(ctx context.Context, h *ServeHarness) (availability.Status, error) {
	var zero availability.Status
	if h == nil {
		return zero, errors.New("testkit.RunCLIStatus: nil harness")
	}
	cmd := exec.CommandContext(ctx, h.BinPath,
		"--state-dir", h.StateDir,
		"status",
		"--json",
	)
	cmd.Env = append(sanitisedServeEnv(), h.Env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return zero, fmt.Errorf("recall status: %w\n--- stderr ---\n%s", err, stderr.String())
	}
	var s availability.Status
	if err := json.Unmarshal(stdout.Bytes(), &s); err != nil {
		return zero, fmt.Errorf("decode CLI status JSON: %w\n--- stdout ---\n%s", err, stdout.String())
	}
	return s, nil
}

// RunRESTStatus issues GET /v1/status to the harness's loopback REST
// server. Per D2 the endpoint ALWAYS answers HTTP 200 — a non-200
// response is a wiring failure and surfaces as an error.
func RunRESTStatus(ctx context.Context, h *ServeHarness) (availability.Status, error) {
	var zero availability.Status
	if h == nil {
		return zero, errors.New("testkit.RunRESTStatus: nil harness")
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, h.BaseURL+rest.StatusPath, nil)
	if err != nil {
		return zero, fmt.Errorf("build REST request: %w", err)
	}
	client := &http.Client{Timeout: httpDefaultTimeout}
	resp, err := client.Do(httpReq)
	if err != nil {
		return zero, fmt.Errorf("GET %s: %w", rest.StatusPath, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return zero, fmt.Errorf("read REST body: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return zero, fmt.Errorf("REST status %d (want 200 per D2): %s", resp.StatusCode, string(body))
	}
	var s availability.Status
	if err := json.Unmarshal(body, &s); err != nil {
		return zero, fmt.Errorf("decode REST status: %w\n--- body ---\n%s", err, string(body))
	}
	return s, nil
}

// RunMCPStatus calls the recall_status MCP tool over the harness's
// unix socket and decodes the TextContent JSON into an
// availability.Status. The tool takes no arguments; a fresh session is
// opened per call for the same reason RunMCP does — CallTool is only
// session-stateful and the runner has no reason to share a session
// across surfaces.
func RunMCPStatus(ctx context.Context, h *ServeHarness) (availability.Status, error) {
	var zero availability.Status
	if h == nil {
		return zero, errors.New("testkit.RunMCPStatus: nil harness")
	}
	session, conn, err := DialMCPSocket(ctx, h.SocketPath)
	if err != nil {
		return zero, err
	}
	defer func() {
		_ = session.Close()
		_ = conn.Close()
	}()

	callCtx, cancel := context.WithTimeout(ctx, httpDefaultTimeout)
	defer cancel()
	res, err := session.CallTool(callCtx, &sdk.CallToolParams{
		Name:      mcpStatusToolName,
		Arguments: map[string]any{},
	})
	if err != nil {
		return zero, fmt.Errorf("%s CallTool: %w", mcpStatusToolName, err)
	}
	if res.IsError {
		return zero, fmt.Errorf("%s tool error: %s", mcpStatusToolName, mcpTextOf(res))
	}
	body := mcpTextOf(res)
	if body == "" {
		return zero, fmt.Errorf("%s: empty TextContent", mcpStatusToolName)
	}
	var s availability.Status
	if err := json.Unmarshal([]byte(body), &s); err != nil {
		return zero, fmt.Errorf("decode MCP status: %w\n--- body ---\n%s", err, body)
	}
	return s, nil
}

// Status runs all three surfaces against one ServeHarness, decodes
// each response into availability.Status, asserts field-identical,
// and returns the collected map. On a decode or transport failure the
// error names the offending surface; on a field mismatch the error
// names the surface AND the diverging field so the failure output
// meets SR-10.2's "which surface, which field" acceptance criterion.
//
// The returned map's keys are StatusSurfaceCLI, StatusSurfaceREST,
// and StatusSurfaceMCP — callers may inspect any surface's decoded
// result for a targeted assertion without re-running.
func Status(ctx context.Context, h *ServeHarness) (map[string]availability.Status, error) {
	if h == nil {
		return nil, errors.New("testkit.Status: nil harness")
	}
	// Sequential fan-out. Concurrency would race the same resident
	// process — SR-10.2 does not require it and a serial pass keeps
	// the failure output easy to read.
	cliStatus, err := RunCLIStatus(ctx, h)
	if err != nil {
		return nil, fmt.Errorf("cli: %w", err)
	}
	restStatus, err := RunRESTStatus(ctx, h)
	if err != nil {
		return nil, fmt.Errorf("rest: %w", err)
	}
	mcpStatus, err := RunMCPStatus(ctx, h)
	if err != nil {
		return nil, fmt.Errorf("mcp: %w", err)
	}
	out := map[string]availability.Status{
		StatusSurfaceCLI:  cliStatus,
		StatusSurfaceREST: restStatus,
		StatusSurfaceMCP:  mcpStatus,
	}
	if err := CheckStatusEquivalence(out); err != nil {
		return out, err
	}
	return out, nil
}

// CheckStatusEquivalence returns nil when every surface's decoded
// availability.Status is field-identical to a chosen baseline
// (StatusSurfaceCLI, alphabetically first — deterministic across
// runs). A single-entry map trivially passes; an empty map is a
// caller bug (nothing to compare).
//
// Field-identical semantics: reflect.DeepEqual over the two structs
// (Query, Ingest, Upgrade). The diff helper below refines a
// DeepEqual=false verdict into a first-field name so the diagnostic
// tells the operator exactly what to fix.
func CheckStatusEquivalence(statuses map[string]availability.Status) error {
	if len(statuses) == 0 {
		return errors.New("testkit.CheckStatusEquivalence: no statuses supplied")
	}
	if len(statuses) == 1 {
		return nil
	}
	names := make([]string, 0, len(statuses))
	for name := range statuses {
		names = append(names, name)
	}
	sortStrings(names)
	baseName := names[0]
	base := statuses[baseName]

	var lines []string
	for _, name := range names[1:] {
		other := statuses[name]
		if reflect.DeepEqual(base, other) {
			continue
		}
		field := firstStatusDiff(base, other)
		lines = append(lines, fmt.Sprintf(
			"surface %q diverges from %q at field %q: %s=%s vs %s=%s",
			name, baseName, field,
			baseName, formatStatusField(base, field),
			name, formatStatusField(other, field)))
	}
	if len(lines) == 0 {
		return nil
	}
	return fmt.Errorf("cross-surface status equivalence failed (baseline=%q):\n  %s",
		baseName, strings.Join(lines, "\n  "))
}

// firstStatusDiff walks the availability.Status shape in a fixed order
// and returns the first diverging field's dotted name. The order
// mirrors the JSON serialization order (query, ingest, upgrade) so a
// failure diagnostic reads top-down. Upgrade is a *UpgradeProgress so
// presence is checked before the inner fields.
func firstStatusDiff(a, b availability.Status) string {
	if a.Query.State != b.Query.State {
		return "query.state"
	}
	if a.Query.Reason != b.Query.Reason {
		return "query.reason"
	}
	if a.Ingest.State != b.Ingest.State {
		return "ingest.state"
	}
	if a.Ingest.Reason != b.Ingest.Reason {
		return "ingest.reason"
	}
	if (a.Upgrade == nil) != (b.Upgrade == nil) {
		return "upgrade"
	}
	if a.Upgrade != nil && b.Upgrade != nil {
		if a.Upgrade.InProgress != b.Upgrade.InProgress {
			return "upgrade.in_progress"
		}
		if a.Upgrade.Done != b.Upgrade.Done {
			return "upgrade.done"
		}
		if a.Upgrade.Total != b.Upgrade.Total {
			return "upgrade.total"
		}
	}
	// reflect.DeepEqual disagreed but every named field matched — the
	// shape has grown a field this diff walker does not know about.
	// Return a sentinel so the failure surfaces rather than silently
	// passing.
	return "unknown"
}

// formatStatusField renders a single named field for the divergence
// diagnostic. Symmetric with firstStatusDiff.
func formatStatusField(s availability.Status, field string) string {
	switch field {
	case "query.state":
		return string(s.Query.State)
	case "query.reason":
		return fmt.Sprintf("%q", s.Query.Reason)
	case "ingest.state":
		return string(s.Ingest.State)
	case "ingest.reason":
		return fmt.Sprintf("%q", s.Ingest.Reason)
	case "upgrade":
		if s.Upgrade == nil {
			return "nil"
		}
		return "present"
	case "upgrade.in_progress":
		if s.Upgrade == nil {
			return "nil"
		}
		return fmt.Sprintf("%v", s.Upgrade.InProgress)
	case "upgrade.done":
		if s.Upgrade == nil {
			return "nil"
		}
		return fmt.Sprintf("%d", s.Upgrade.Done)
	case "upgrade.total":
		if s.Upgrade == nil {
			return "nil"
		}
		return fmt.Sprintf("%d", s.Upgrade.Total)
	}
	return "<unknown>"
}
