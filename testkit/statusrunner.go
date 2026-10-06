package testkit

// Cross-surface status runner (SR-10.2, E14 t3.o7w.kh.33.mn). Sibling
// of surfacerunner.go's query executors — same cross-surface fan-out,
// same ServeHarness, but the operation is `recall status` /
// recall_status MCP tool. Both responses are each decoded into the
// shared availability.Status struct and compared field-by-field; a
// divergence names the surface AND the field so the operator sees
// exactly which binding drifted.
//
// # Extension rule (see surfacerunner.go's file header)
//
// The E10 charter pins that new surface executors land in a new file
// rather than a rewrite of surfacerunner.go. This file is that new
// file for the status operation. The executors here reuse the
// harness's env / bin path / base URL unchanged; they
// share exactly one thing with the query executors — the ServeHarness
// they run against — so a single `serve` process serves both
// operations under a single test.
//
// # Field-identical, not byte-identical
//
// SR-10.2 pins that key ordering differences must not cause failures.
// availability.Status is a plain struct with primitive fields and a
// pointers *UpgradeProgress and *SupervisorStatus; reflect.DeepEqual is
// the natural field-identical comparator. When a mismatch is found, the
// diff helper walks the two structs and names the first-diverging field
// by path (query.state, query.reason, ingest.state, ingest.reason,
// upgrade presence and fields, supervisor presence, and inside the
// supervisor block down to one child's field, such as
// supervisor.children[0].backoff.delay; then mode, config_problem
// presence and fields, such as config_problem.line, admin_secret
// presence and admin_secret.state, and the connector health block down
// to one entry's field, such as connectors[0].state)
// — the SR-10.2
// acceptance rule "reports which surface diverged" answered concretely.
//
// # Raw output
//
// RunCLIStatusOutput and RunMCPStatusText return the surfaces' bytes
// unmodified for byte-identity checks (status_goldens.go); RunCLIStatus
// and RunMCPStatus decode those same bytes.
//
// # Caller declaration
//
// Every runner here has a Caller variant (RunCLIStatusCaller,
// RunCLIStatusOutputCaller, RunMCPStatusCaller, RunMCPStatusTextCaller,
// StatusCaller) taking a SurfaceCaller (see surfacecaller.go), mapped
// exactly as the query runners map SurfaceRequest.Caller: the CLI flag
// after --state-dir with a named variable in the child's environment
// only, and the mcp.PrincipalHeader on the MCP session. The plain runners
// are the Caller variants with the zero declaration, so their argv, env
// and session are unchanged. Error texts have the declared value
// replaced by CallerRedactionMarker; the returned output is unredacted.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
)

// StatusSurfaceCLI and StatusSurfaceMCP are the stable surface names
// Status() uses in the pages map keys and in the divergence
// diagnostic. Kept as constants so a caller can spell them in a
// targeted assertion without duplicating the string.
const (
	StatusSurfaceCLI = "cli"
	StatusSurfaceMCP = "mcp"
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
// environment to the resident serve process. A non-zero exit is an
// error, so a nil error also proves the command exited 0.
func RunCLIStatus(ctx context.Context, h *ServeHarness) (availability.Status, error) {
	return RunCLIStatusCaller(ctx, h, SurfaceCaller{})
}

// RunCLIStatusCaller is RunCLIStatus with the caller declaration c.
func RunCLIStatusCaller(ctx context.Context, h *ServeHarness, c SurfaceCaller) (availability.Status, error) {
	var zero availability.Status
	out, err := RunCLIStatusOutputCaller(ctx, h, true, c)
	if err != nil {
		return zero, err
	}
	var s availability.Status
	if err := json.Unmarshal(out, &s); err != nil {
		return zero, c.redactErr(fmt.Errorf("decode CLI status JSON: %w\n--- stdout ---\n%s", err, out))
	}
	return s, nil
}

// RunCLIStatusOutput runs `recall status` (with --json when asJSON) the
// same way RunCLIStatus does and returns its stdout bytes unmodified,
// for byte-identity checks against goldens and table assertions. A
// non-zero exit is an error.
//
// The CLI is a one-shot process that reads the state directory itself;
// it needs no resident serve, so this works on a harness whose serve has
// been closed.
func RunCLIStatusOutput(ctx context.Context, h *ServeHarness, asJSON bool) ([]byte, error) {
	return RunCLIStatusOutputCaller(ctx, h, asJSON, SurfaceCaller{})
}

// RunCLIStatusOutputCaller is RunCLIStatusOutput with the caller
// declaration c.
func RunCLIStatusOutputCaller(ctx context.Context, h *ServeHarness, asJSON bool, c SurfaceCaller) ([]byte, error) {
	if h == nil {
		return nil, errors.New("testkit.RunCLIStatusOutput: nil harness")
	}
	args := withCallerArgs([]string{"--state-dir", h.StateDir, "status"}, c)
	if asJSON {
		args = append(args, "--json")
	}
	cmd := cliCommand(ctx, h, args, c)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, c.redactErr(fmt.Errorf("recall status: %w\n--- stderr ---\n%s", err, stderr.String()))
	}
	return stdout.Bytes(), nil
}

// RunMCPStatus calls the recall_status MCP tool over the harness's
// loopback Streamable HTTP transport and decodes the TextContent JSON
// into an availability.Status. The tool takes no arguments; a fresh
// session is opened per call for the same reason RunMCP does —
// CallTool is only session-stateful and the runner has no reason to
// share a session across surfaces.
func RunMCPStatus(ctx context.Context, h *ServeHarness) (availability.Status, error) {
	return RunMCPStatusCaller(ctx, h, SurfaceCaller{})
}

// RunMCPStatusCaller is RunMCPStatus with the caller declaration c, sent
// as the header on the call's session.
func RunMCPStatusCaller(ctx context.Context, h *ServeHarness, c SurfaceCaller) (availability.Status, error) {
	var zero availability.Status
	body, err := RunMCPStatusTextCaller(ctx, h, c)
	if err != nil {
		return zero, err
	}
	var s availability.Status
	if err := json.Unmarshal([]byte(body), &s); err != nil {
		return zero, c.redactErr(fmt.Errorf("decode MCP status: %w\n--- body ---\n%s", err, body))
	}
	return s, nil
}

// RunMCPStatusText calls the recall_status MCP tool the same way
// RunMCPStatus does and returns its TextContent unmodified, for
// byte-identity checks against goldens. A tool error or an empty
// TextContent is an error.
func RunMCPStatusText(ctx context.Context, h *ServeHarness) (string, error) {
	return RunMCPStatusTextCaller(ctx, h, SurfaceCaller{})
}

// RunMCPStatusTextCaller is RunMCPStatusText with the caller declaration
// c, sent as the header on the call's session.
func RunMCPStatusTextCaller(ctx context.Context, h *ServeHarness, c SurfaceCaller) (string, error) {
	if h == nil {
		return "", errors.New("testkit.RunMCPStatusText: nil harness")
	}
	res, err := runMCPToolResult(ctx, h, mcpStatusToolName, map[string]any{}, c)
	if err != nil {
		return "", err
	}
	if res.IsError {
		return "", c.redactErr(fmt.Errorf("%s tool error: %s", mcpStatusToolName, mcpTextOf(res)))
	}
	body := mcpTextOf(res)
	if body == "" {
		return "", fmt.Errorf("%s: empty TextContent", mcpStatusToolName)
	}
	return body, nil
}

// Status runs both surfaces against one ServeHarness, decodes each
// response into availability.Status, asserts field-identical, and
// returns the collected map. On a decode or transport failure the
// error names the offending surface; on a field mismatch the error
// names the surface AND the diverging field so the failure output
// meets SR-10.2's "which surface, which field" acceptance criterion.
//
// The returned map's keys are StatusSurfaceCLI and StatusSurfaceMCP —
// callers may inspect either surface's decoded result for a targeted
// assertion without re-running.
func Status(ctx context.Context, h *ServeHarness) (map[string]availability.Status, error) {
	return StatusCaller(ctx, h, SurfaceCaller{})
}

// StatusCaller is Status with the caller declaration c sent on both
// surfaces.
func StatusCaller(ctx context.Context, h *ServeHarness, c SurfaceCaller) (map[string]availability.Status, error) {
	if h == nil {
		return nil, errors.New("testkit.Status: nil harness")
	}
	// Sequential fan-out. Concurrency would race the same resident
	// process — SR-10.2 does not require it and a serial pass keeps
	// the failure output easy to read.
	cliStatus, err := RunCLIStatusCaller(ctx, h, c)
	if err != nil {
		return nil, fmt.Errorf("cli: %w", err)
	}
	mcpStatus, err := RunMCPStatusCaller(ctx, h, c)
	if err != nil {
		return nil, fmt.Errorf("mcp: %w", err)
	}
	out := map[string]availability.Status{
		StatusSurfaceCLI: cliStatus,
		StatusSurfaceMCP: mcpStatus,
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
// (Query, Ingest, Upgrade, Supervisor, Mode, ModeWarnings,
// ConfigProblem, AdminSecret, Connectors). The diff
// walker below refines a DeepEqual=false verdict into the first
// diverging field's path — inside the supervisor block too, down to one
// child's field (for example "supervisor.children[0].last_exit.code" or
// "supervisor.children[0].device.mig_device_index"), and inside the
// config problem (for example "config_problem.key") — so the diagnostic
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
		d := firstStatusDiff(base, other)
		lines = append(lines, fmt.Sprintf(
			"surface %q diverges from %q at field %q: %s=%s vs %s=%s",
			name, baseName, d.path,
			baseName, d.a,
			name, d.b))
	}
	if len(lines) == 0 {
		return nil
	}
	return fmt.Errorf("cross-surface status equivalence failed (baseline=%q):\n  %s",
		baseName, strings.Join(lines, "\n  "))
}

// statusDiff is one divergence: the field path (JSON spellings joined
// by ".", list entries as "[i]") and each side's rendered value.
type statusDiff struct {
	path string
	a, b string
}

// firstStatusDiff walks the availability.Status shape in JSON
// serialization order (query, ingest, upgrade, supervisor, mode,
// mode_warnings, config_problem, admin_secret, connectors) and returns
// the first diverging field. Optional sub-objects are checked for
// presence before their fields; a presence difference reports
// "nil" / "present".
func firstStatusDiff(a, b availability.Status) statusDiff {
	w := &statusDiffWalker{}
	w.str(StatusFieldQuery+"."+StatusFieldState, string(a.Query.State), string(b.Query.State))
	w.quoted(StatusFieldQuery+"."+StatusFieldReason, a.Query.Reason, b.Query.Reason)
	w.str(StatusFieldIngest+"."+StatusFieldState, string(a.Ingest.State), string(b.Ingest.State))
	w.quoted(StatusFieldIngest+"."+StatusFieldReason, a.Ingest.Reason, b.Ingest.Reason)
	if w.presence(StatusFieldUpgrade, a.Upgrade != nil, b.Upgrade != nil) {
		p := StatusFieldUpgrade + "."
		w.str(p+StatusFieldInProgress, fmt.Sprint(a.Upgrade.InProgress), fmt.Sprint(b.Upgrade.InProgress))
		w.str(p+StatusFieldDone, fmt.Sprint(a.Upgrade.Done), fmt.Sprint(b.Upgrade.Done))
		w.str(p+StatusFieldTotal, fmt.Sprint(a.Upgrade.Total), fmt.Sprint(b.Upgrade.Total))
	}
	if w.presence(StatusFieldSupervisor, a.Supervisor != nil, b.Supervisor != nil) {
		w.supervisor(StatusFieldSupervisor, a.Supervisor, b.Supervisor)
	}
	w.quoted(StatusFieldMode, a.Mode.String(), b.Mode.String())
	w.quotedList(StatusFieldModeWarnings, a.ModeWarnings, b.ModeWarnings)
	if w.presence(StatusFieldConfigProblem, a.ConfigProblem != nil, b.ConfigProblem != nil) {
		w.configProblem(StatusFieldConfigProblem, a.ConfigProblem, b.ConfigProblem)
	}
	if w.presence(StatusFieldAdminSecret, a.AdminSecret != nil, b.AdminSecret != nil) {
		w.quoted(StatusFieldAdminSecret+"."+AdminSecretFieldState, a.AdminSecret.State.String(), b.AdminSecret.State.String())
	}
	if w.presence(StatusFieldConnectors, a.Connectors != nil, b.Connectors != nil) {
		w.connectors(StatusFieldConnectors, a.Connectors, b.Connectors)
	}
	if w.found != nil {
		return *w.found
	}
	// reflect.DeepEqual disagreed but every named field matched — the
	// shape has grown a field this diff walker does not know about.
	// Return a sentinel so the failure surfaces rather than silently
	// passing.
	return statusDiff{path: "unknown", a: "<unknown>", b: "<unknown>"}
}

// statusDiffWalker records the first divergence; every check after it
// is a no-op.
type statusDiffWalker struct {
	found *statusDiff
}

func (w *statusDiffWalker) str(path, a, b string) {
	if w.found == nil && a != b {
		w.found = &statusDiff{path: path, a: a, b: b}
	}
}

func (w *statusDiffWalker) quoted(path, a, b string) {
	if w.found == nil && a != b {
		w.found = &statusDiff{path: path, a: fmt.Sprintf("%q", a), b: fmt.Sprintf("%q", b)}
	}
}

// presence records a presence divergence at path and reports whether
// both sides are present (so the caller descends).
func (w *statusDiffWalker) presence(path string, a, b bool) bool {
	if w.found != nil {
		return false
	}
	if a != b {
		w.found = &statusDiff{path: path, a: presenceString(a), b: presenceString(b)}
		return false
	}
	return a
}

func (w *statusDiffWalker) timeAt(path string, a, b time.Time) {
	w.str(path, a.Format(time.RFC3339Nano), b.Format(time.RFC3339Nano))
}

func (w *statusDiffWalker) timePtr(path string, a, b *time.Time) {
	if w.presence(path, a != nil, b != nil) {
		w.timeAt(path, *a, *b)
	}
}

func (w *statusDiffWalker) supervisor(path string, a, b *availability.SupervisorStatus) {
	p := path + "."
	w.str(p+SupervisorFieldHeartbeat, a.Heartbeat.String(), b.Heartbeat.String())
	w.timePtr(p+SupervisorFieldLastHeartbeatAt, a.LastHeartbeatAt, b.LastHeartbeatAt)
	w.timePtr(p+SupervisorFieldStoppedAt, a.StoppedAt, b.StoppedAt)
	w.str(p+SupervisorFieldChildren+".length", fmt.Sprint(len(a.Children)), fmt.Sprint(len(b.Children)))
	if w.found != nil {
		return
	}
	for i := range a.Children {
		w.child(fmt.Sprintf("%s%s[%d]", p, SupervisorFieldChildren, i), a.Children[i], b.Children[i])
	}
}

func (w *statusDiffWalker) child(path string, a, b availability.SupervisorChild) {
	p := path + "."
	w.quoted(p+SupervisorChildFieldName, a.Name, b.Name)
	w.str(p+SupervisorChildFieldState, a.State, b.State)
	w.quoted(p+SupervisorChildFieldReason, a.Reason, b.Reason)
	w.str(p+SupervisorChildFieldRestartsLastHour, fmt.Sprint(a.RestartsLastHour), fmt.Sprint(b.RestartsLastHour))
	if w.presence(p+SupervisorChildFieldLastExit, a.LastExit != nil, b.LastExit != nil) {
		e := p + SupervisorChildFieldLastExit + "."
		w.timeAt(e+SupervisorExitFieldAt, a.LastExit.At, b.LastExit.At)
		if w.presence(e+SupervisorExitFieldCode, a.LastExit.Code != nil, b.LastExit.Code != nil) {
			w.str(e+SupervisorExitFieldCode, fmt.Sprint(*a.LastExit.Code), fmt.Sprint(*b.LastExit.Code))
		}
		w.quoted(e+SupervisorExitFieldSignal, a.LastExit.Signal, b.LastExit.Signal)
		w.quoted(e+SupervisorExitFieldDescription, a.LastExit.Description, b.LastExit.Description)
	}
	if w.presence(p+SupervisorChildFieldBackoff, a.Backoff != nil, b.Backoff != nil) {
		bo := p + SupervisorChildFieldBackoff + "."
		w.str(bo+SupervisorBackoffFieldDelay, a.Backoff.Delay, b.Backoff.Delay)
		w.timeAt(bo+SupervisorBackoffFieldNextAttempt, a.Backoff.NextAttempt, b.Backoff.NextAttempt)
	}
	w.str(p+SupervisorChildFieldStartedDegraded, fmt.Sprint(a.StartedDegraded), fmt.Sprint(b.StartedDegraded))
	w.quotedList(p+SupervisorChildFieldMissingSidecars, a.MissingSidecars, b.MissingSidecars)
	if w.presence(p+SupervisorChildFieldDevice, a.Device != nil, b.Device != nil) {
		d := p + SupervisorChildFieldDevice + "."
		w.quoted(d+SupervisorDeviceFieldUUID, a.Device.UUID, b.Device.UUID)
		w.str(d+SupervisorDeviceFieldGPUIndex, fmt.Sprint(a.Device.GPUIndex), fmt.Sprint(b.Device.GPUIndex))
		if w.presence(d+SupervisorDeviceFieldMIGDeviceIndex, a.Device.MIGDeviceIndex != nil, b.Device.MIGDeviceIndex != nil) {
			w.str(d+SupervisorDeviceFieldMIGDeviceIndex, fmt.Sprint(*a.Device.MIGDeviceIndex), fmt.Sprint(*b.Device.MIGDeviceIndex))
		}
	}
}

func (w *statusDiffWalker) configProblem(path string, a, b *availability.ConfigProblem) {
	p := path + "."
	w.quoted(p+ConfigProblemFieldFile, a.File, b.File)
	w.quoted(p+ConfigProblemFieldProblem, a.Problem, b.Problem)
	w.quoted(p+ConfigProblemFieldKey, a.Key, b.Key)
	w.str(p+ConfigProblemFieldLine, fmt.Sprint(a.Line), fmt.Sprint(b.Line))
	w.quoted(p+ConfigProblemFieldInstance, a.Instance, b.Instance)
	w.quoted(p+ConfigProblemFieldPairFile, a.PairFile, b.PairFile)
	w.quoted(p+ConfigProblemFieldPairKey, a.PairKey, b.PairKey)
	w.str(p+ConfigProblemFieldPairLine, fmt.Sprint(a.PairLine), fmt.Sprint(b.PairLine))
	w.quoted(p+ConfigProblemFieldMessage, a.Message, b.Message)
}

// connectors walks the connector health block: its length, then each
// entry's fields, so a divergence names the entry and field (for
// example "connectors[0].line").
func (w *statusDiffWalker) connectors(path string, a, b []availability.ConnectorStatus) {
	w.str(path+".length", fmt.Sprint(len(a)), fmt.Sprint(len(b)))
	if w.found != nil {
		return
	}
	for i := range a {
		p := fmt.Sprintf("%s[%d].", path, i)
		w.quoted(p+ConnectorFieldName, a[i].Name, b[i].Name)
		w.quoted(p+ConnectorFieldState, a[i].State, b[i].State)
		w.str(p+ConnectorFieldLine, fmt.Sprint(a[i].Line), fmt.Sprint(b[i].Line))
		w.timePtr(p+ConnectorFieldLastSuccessfulCycleAt, a[i].LastSuccessfulCycleAt, b[i].LastSuccessfulCycleAt)
	}
}

// quotedList compares two string lists, rendering each as a quoted
// list ("nil" for an absent one), so an absent list and an empty one
// are told apart.
func (w *statusDiffWalker) quotedList(path string, a, b []string) {
	if w.found == nil && !reflect.DeepEqual(a, b) {
		w.found = &statusDiff{path: path, a: quotedListString(a), b: quotedListString(b)}
	}
}

func quotedListString(l []string) string {
	if l == nil {
		return "nil"
	}
	return fmt.Sprintf("%q", l)
}

func presenceString(present bool) string {
	if present {
		return "present"
	}
	return "nil"
}
