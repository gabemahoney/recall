package testkit

// Cross-surface status runner. Sibling
// of surfacerunner.go's query executors — same cross-surface fan-out,
// same ServeHarness, but the operation is `recall status` /
// recall_status MCP tool. Both responses are each decoded into the
// shared availability.Status struct and compared field-by-field; a
// divergence names the surface AND the field so the operator sees
// exactly which binding drifted.
//
// # Extension rule (see surfacerunner.go's file header)
//
// The charter pins that new surface executors land in a new file
// rather than a rewrite of surfacerunner.go. This file is that new
// file for the status operation. The executors here reuse the
// harness's env / bin path / base URL unchanged; they
// share exactly one thing with the query executors — the ServeHarness
// they run against — so a single `serve` process serves both
// operations under a single test.
//
// # Field-identical, not byte-identical
//
// pins that key ordering differences must not cause failures.
// availability.Status is a plain struct with primitive fields and a
// pointers *CatchUpProgress, *UpgradeProgress and *SupervisorStatus; reflect.DeepEqual is
// the natural field-identical comparator. When a mismatch is found, the
// diff helper walks the two structs and names the first-diverging field
// by path (query.state, query.reason, ingest.state, ingest.reason,
// semantic-search presence, state and reason, Catch-Up and upgrade presence and fields,
// supervisor presence, and inside the
// supervisor block down to one child's field, such as
// supervisor.children[0].backoff.delay; then mode, config_problem
// presence and fields, such as config_problem.line, admin_secret
// presence and admin_secret.state, and the connector health block down
// to one entry's field, such as connectors[0].state, and one request
// count, such as connectors[name=work].credentials[key=reader].request_counts[method=read].last_60_minutes,
// and its DM-list warning, such as connectors[0].dm_list_warning.bot_count;
// then the caller
// block, such as caller.visible_conversations, and the conversation rows
// down to one row's column, named by its reference, such as
// conversations[ref=work:C0EXAMPLE01].snapshot.age_seconds; then the Topic
// block, compared exactly, such as topics.values_used)
// The
// acceptance rule "reports which surface diverged" answered concretely.
//
// # Now-relative values
//
// A row's lag and its snapshot age are measured at the moment each
// surface built its status, so two reads of the same state moments apart
// differ by the seconds between them. They compare presence and null
// exactly and their values within StatusAgeTolerance; every other field,
// times included, compares exactly.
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
	ctx, cancel := context.WithTimeout(ctx, surfaceCallTimeout)
	defer cancel()
	cmd, err := cliCommand(ctx, h, args, c)
	if err != nil {
		return nil, c.redactErr(fmt.Errorf("recall status: %w", err))
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cliRunErr(ctx, cmd.Run()); err != nil {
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
// meets the "which surface, which field" acceptance criterion.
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
	// process — the contract does not require it and a serial pass keeps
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
// (Query, Ingest, QueryModesServed, SemanticSearch, CatchUp, Upgrade, Supervisor, Mode,
// ModeWarnings, ConfigProblem, AdminSecret, Connectors, Caller,
// Conversations, Topics), after
// the now-relative row values (lag, snapshot age) within
// StatusAgeTolerance of the baseline's are taken as the baseline's. The
// diff walker below refines a DeepEqual=false verdict into the first
// diverging field's path — the served-modes element as
// "query_modes_served" with both lists quoted ("nil" when absent), and the
// semantic-search block's presence, state and reason exactly —
// inside the supervisor block too, down to one
// child's field (for example "supervisor.children[0].last_exit.code",
// "supervisor.children[0].device_mode" or
// "supervisor.children[0].device.mig_device_index"), inside the
// config problem (for example "config_problem.key"), and down to one
// conversation row's column, named by the row's reference (for example
// "conversations[ref=work:C0EXAMPLE01].stored_count"), and the Topic
// block (compared exactly, with no tolerance; for example
// "topics.not_yet_searchable"), and each Cutover Purge field (including exact
// completion time, with no age tolerance) — so the
// diagnostic tells the operator exactly what to fix.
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
		if reflect.DeepEqual(base, withinAgeTolerance(base, other)) {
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
// serialization order (query, ingest, query_modes_served, semantic_search,
// catch_up, upgrade, supervisor, mode,
// mode_warnings, config_problem, admin_secret, connectors, caller,
// conversations, topics) and returns the first diverging field. Optional
// sub-objects are checked for presence before their fields; a presence
// difference reports "nil" / "present". A withheld progress count reads
// "withheld"; a null value reads "null".
func firstStatusDiff(a, b availability.Status) statusDiff {
	w := &statusDiffWalker{}
	w.str(StatusFieldQuery+"."+StatusFieldState, string(a.Query.State), string(b.Query.State))
	w.quoted(StatusFieldQuery+"."+StatusFieldReason, a.Query.Reason, b.Query.Reason)
	w.str(StatusFieldIngest+"."+StatusFieldState, string(a.Ingest.State), string(b.Ingest.State))
	w.quoted(StatusFieldIngest+"."+StatusFieldReason, a.Ingest.Reason, b.Ingest.Reason)
	w.quotedList(StatusFieldQueryModesServed, a.QueryModesServed, b.QueryModesServed)
	if w.presence(StatusFieldSemanticSearch, a.SemanticSearch != nil, b.SemanticSearch != nil) {
		p := StatusFieldSemanticSearch + "."
		w.str(p+SemanticSearchFieldState, a.SemanticSearch.State, b.SemanticSearch.State)
		w.quoted(p+SemanticSearchFieldReason, a.SemanticSearch.Reason, b.SemanticSearch.Reason)
	}
	if w.presence(StatusFieldCatchUp, a.CatchUp != nil, b.CatchUp != nil) {
		p := StatusFieldCatchUp + "."
		w.str(p+StatusFieldInProgress, fmt.Sprint(a.CatchUp.InProgress), fmt.Sprint(b.CatchUp.InProgress))
		w.str(p+StatusFieldDone, catchUpCount(a.CatchUp, a.CatchUp.Done), catchUpCount(b.CatchUp, b.CatchUp.Done))
		w.str(p+StatusFieldTotal, catchUpCount(a.CatchUp, a.CatchUp.Total), catchUpCount(b.CatchUp, b.CatchUp.Total))
	}
	if w.presence(StatusFieldUpgrade, a.Upgrade != nil, b.Upgrade != nil) {
		p := StatusFieldUpgrade + "."
		w.str(p+StatusFieldInProgress, fmt.Sprint(a.Upgrade.InProgress), fmt.Sprint(b.Upgrade.InProgress))
		w.str(p+StatusFieldDone, upgradeCount(a.Upgrade, a.Upgrade.Done), upgradeCount(b.Upgrade, b.Upgrade.Done))
		w.str(p+StatusFieldTotal, upgradeCount(a.Upgrade, a.Upgrade.Total), upgradeCount(b.Upgrade, b.Upgrade.Total))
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
	if w.presence(StatusFieldCaller, a.Caller != nil, b.Caller != nil) {
		w.caller(StatusFieldCaller, a.Caller, b.Caller)
	}
	if w.presence(StatusFieldConversations, a.Conversations != nil, b.Conversations != nil) {
		w.conversations(StatusFieldConversations, a.Conversations, b.Conversations)
	}
	if w.presence(StatusFieldTopics, a.Topics != nil, b.Topics != nil) {
		w.topics(StatusFieldTopics, a.Topics, b.Topics)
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
	w.quoted(p+SupervisorChildFieldDeviceMode, a.DeviceMode, b.DeviceMode)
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
// example "connectors[0].line"), down to one request-count entry's
// figure, named by instance, Credential and method (for example
// "connectors[name=work].credentials[key=reader].request_counts[method=read].busiest_minute"),
// and the DM-list warning's presence, count and poster IDs (for example
// "connectors[0].dm_list_warning.poster_ids", an absent list reading
// "nil").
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
		w.str(p+ConnectorFieldRateLimited, fmt.Sprint(a[i].RateLimited), fmt.Sprint(b[i].RateLimited))
		w.quoted(p+ConnectorFieldThreadHorizon, a[i].ThreadHorizon, b[i].ThreadHorizon)
		w.quoted(p+ConnectorFieldThreadRereadWindow, a[i].ThreadRereadWindow, b[i].ThreadRereadWindow)
		w.quoted(p+ConnectorFieldRescanWindow, a[i].RescanWindow, b[i].RescanWindow)
		w.quoted(p+ConnectorFieldRescanPeriod, a[i].RescanPeriod, b[i].RescanPeriod)
		w.quoted(p+ConnectorFieldTenantID, a[i].TenantID, b[i].TenantID)
		w.cutoverPurge(p+ConnectorFieldCutoverPurge, a[i].CutoverPurge, b[i].CutoverPurge)
		for _, field := range []struct {
			key  string
			a, b *int
		}{
			{ConnectorFieldCredentialCount, a[i].CredentialCount, b[i].CredentialCount},
			{ConnectorFieldCredentialsFailing, a[i].CredentialsFailing, b[i].CredentialsFailing},
		} {
			if w.presence(p+field.key, field.a != nil, field.b != nil) {
				w.str(p+field.key, fmt.Sprint(*field.a), fmt.Sprint(*field.b))
			}
		}
		w.credentials(fmt.Sprintf("%s[%s=%s].%s", path, ConnectorFieldName, a[i].Name, ConnectorFieldCredentials), a[i].Credentials, b[i].Credentials)
		if w.presence(p+ConnectorFieldDMListWarning, a[i].DMListWarning != nil, b[i].DMListWarning != nil) {
			d := p + ConnectorFieldDMListWarning + "."
			w.str(d+DMListWarningFieldBotCount, fmt.Sprint(a[i].DMListWarning.BotCount), fmt.Sprint(b[i].DMListWarning.BotCount))
			w.quotedList(d+DMListWarningFieldPosterIDs, a[i].DMListWarning.PosterIDs, b[i].DMListWarning.PosterIDs)
		}
	}
}

// cutoverPurge compares both optional-field presence and persisted values.
// Completion is an exact instant, never an age measured during the request.
func (w *statusDiffWalker) cutoverPurge(path string, a, b *availability.ConnectorCutoverPurgeStatus) {
	if !w.presence(path, a != nil, b != nil) {
		return
	}
	p := path + "."
	w.quoted(p+CutoverPurgeFieldState, a.State, b.State)
	w.quoted(p+CutoverPurgeFieldNote, a.Note, b.Note)
	if w.presence(p+CutoverPurgeFieldConversations, a.Conversations != nil, b.Conversations != nil) {
		w.str(p+CutoverPurgeFieldConversations, fmt.Sprint(*a.Conversations), fmt.Sprint(*b.Conversations))
	}
	w.timePtr(p+CutoverPurgeFieldCompletedAt, a.CompletedAt, b.CompletedAt)
}

// credentials compares configured order, names, state, identity and notes
// before each Credential's counts. Diagnostic paths retain all identities.
func (w *statusDiffWalker) credentials(path string, a, b []availability.ConnectorCredentialStatus) {
	if !w.presence(path, a != nil, b != nil) {
		return
	}
	w.str(path+".length", fmt.Sprint(len(a)), fmt.Sprint(len(b)))
	for i := range a {
		if w.found != nil {
			return
		}
		w.quoted(fmt.Sprintf("%s[%d].%s", path, i, CredentialFieldKey), a[i].Key, b[i].Key)
		p := fmt.Sprintf("%s[%s=%s].", path, CredentialFieldKey, a[i].Key)
		w.quoted(p+CredentialFieldState, a[i].State, b[i].State)
		w.quoted(p+CredentialFieldPosterID, a[i].PosterID, b[i].PosterID)
		w.quoted(p+CredentialFieldDuplicateOf, a[i].DuplicateOf, b[i].DuplicateOf)
		w.quoted(p+CredentialFieldNeededScope, a[i].NeededScope, b[i].NeededScope)
		w.requestCounts(p+CredentialFieldRequestCounts, a[i].RequestCounts, b[i].RequestCounts)
	}
}

// requestCounts walks one entry's request block: its presence and
// length, then each entry's method by position and its figures, named
// by the method.
func (w *statusDiffWalker) requestCounts(path string, a, b []availability.ConnectorRequestCount) {
	if !w.presence(path, a != nil, b != nil) {
		return
	}
	w.str(path+".length", fmt.Sprint(len(a)), fmt.Sprint(len(b)))
	for i := range a {
		if w.found != nil {
			return
		}
		w.quoted(fmt.Sprintf("%s[%d].%s", path, i, RequestCountFieldMethod), a[i].Method, b[i].Method)
		p := fmt.Sprintf("%s[%s=%s].", path, RequestCountFieldMethod, a[i].Method)
		w.str(p+RequestCountFieldLast60Minutes, fmt.Sprint(a[i].Last60Minutes), fmt.Sprint(b[i].Last60Minutes))
		w.str(p+RequestCountFieldBusiestMinute, fmt.Sprint(a[i].BusiestMinute), fmt.Sprint(b[i].BusiestMinute))
	}
}

// topics walks the Topic block, compared exactly (no age tolerance): the
// block's form first (an owner shape against an admin shape, or a block
// holding neither, is a difference at the block's own path), then each
// figure of the shared form by its JSON path, in the order (for
// example "topics.not_yet_searchable").
func (w *statusDiffWalker) topics(path string, a, b *availability.TopicsStatus) {
	form := func(t *availability.TopicsStatus) string {
		switch {
		case t.Owner != nil && t.Admin == nil:
			return "owner"
		case t.Admin != nil && t.Owner == nil:
			return "admin"
		case t.Owner == nil:
			return "empty"
		}
		return "both"
	}
	w.str(path, form(a), form(b))
	if w.found != nil {
		return
	}
	p := path + "."
	if a.Owner != nil {
		x, y := a.Owner, b.Owner
		w.str(p+TopicsFieldTopicsUsed, fmt.Sprint(x.TopicsUsed), fmt.Sprint(y.TopicsUsed))
		w.str(p+TopicsFieldValuesUsed, fmt.Sprint(x.ValuesUsed), fmt.Sprint(y.ValuesUsed))
		w.str(p+TopicsFieldBytesUsed, fmt.Sprint(x.BytesUsed), fmt.Sprint(y.BytesUsed))
		w.str(p+TopicsFieldNotYetSearchable, fmt.Sprint(x.NotYetSearchable), fmt.Sprint(y.NotYetSearchable))
		w.str(p+TopicsFieldAwaitingReembed, fmt.Sprint(x.AwaitingReembed), fmt.Sprint(y.AwaitingReembed))
	}
	if a.Admin != nil {
		x, y := a.Admin, b.Admin
		w.str(p+TopicsFieldPending, fmt.Sprint(x.Pending), fmt.Sprint(y.Pending))
		w.str(p+TopicsFieldFailed, fmt.Sprint(x.Failed), fmt.Sprint(y.Failed))
		w.str(p+TopicsFieldAwaitingReembed, fmt.Sprint(x.AwaitingReembed), fmt.Sprint(y.AwaitingReembed))
		phasePath := p + TopicsFieldReembedPhase
		if w.presence(phasePath, x.ReembedPhase != nil, y.ReembedPhase != nil) {
			w.str(phasePath+"."+TopicsReembedFieldReEmbedded, fmt.Sprint(x.ReembedPhase.ReEmbedded), fmt.Sprint(y.ReembedPhase.ReEmbedded))
			w.str(phasePath+"."+TopicsReembedFieldAwaiting, fmt.Sprint(x.ReembedPhase.Awaiting), fmt.Sprint(y.ReembedPhase.Awaiting))
		}
	}
}

// caller walks the caller block: its state, then the accepted caller's
// part (present only for an accepted caller), field by field.
func (w *statusDiffWalker) caller(path string, a, b *availability.CallerStatus) {
	p := path + "."
	w.quoted(p+CallerFieldState, a.State.String(), b.State.String())
	if !w.presence(p+CallerFieldPosterID, a.CallerPoster != nil, b.CallerPoster != nil) {
		return
	}
	w.quoted(p+CallerFieldPosterID, a.PosterID, b.PosterID)
	w.nullable(p+CallerFieldName, a.Name, b.Name)
	w.str(p+CallerFieldVisibleConversations, fmt.Sprint(a.VisibleConversations), fmt.Sprint(b.VisibleConversations))
	w.quoted(p+CallerFieldWarning, a.Warning, b.Warning)
}

// conversations walks the conversation rows: their number, then each
// row's reference by position, then each row's columns, named by the
// row's reference (for example
// "conversations[ref=work:C0EXAMPLE01].snapshot.result"). Lag and the
// snapshot age compare within StatusAgeTolerance (ageSeconds).
func (w *statusDiffWalker) conversations(path string, a, b []availability.ConversationStatus) {
	w.str(path+".length", fmt.Sprint(len(a)), fmt.Sprint(len(b)))
	for i := range a {
		if w.found != nil {
			return
		}
		w.quoted(fmt.Sprintf("%s[%d].%s", path, i, ConversationFieldRef), a[i].Ref, b[i].Ref)
		w.conversation(conversationPath(path, a[i].Ref), a[i], b[i])
	}
}

// conversationPath is the path of the row whose reference is ref.
func conversationPath(path, ref string) string {
	return fmt.Sprintf("%s[%s=%s]", path, ConversationFieldRef, ref)
}

func (w *statusDiffWalker) conversation(path string, a, b availability.ConversationStatus) {
	p := path + "."
	w.nullable(p+ConversationFieldName, a.Name, b.Name)
	w.quoted(p+ConversationFieldKind, a.Kind, b.Kind)
	s := p + ConversationFieldSnapshot + "."
	w.quoted(s+SnapshotFieldResult, a.Snapshot.Result, b.Snapshot.Result)
	w.nullable(s+SnapshotFieldErrorClass, a.Snapshot.ErrorClass, b.Snapshot.ErrorClass)
	w.timePtr(s+SnapshotFieldLastAttemptAt, a.Snapshot.LastAttemptAt, b.Snapshot.LastAttemptAt)
	w.timePtr(s+SnapshotFieldLastSuccessfulAt, a.Snapshot.LastSuccessfulAt, b.Snapshot.LastSuccessfulAt)
	w.str(s+SnapshotFieldComplete, nullableBool(a.Snapshot.Complete), nullableBool(b.Snapshot.Complete))
	w.ageSeconds(s+SnapshotFieldAgeSeconds, a.Snapshot.AgeSeconds, b.Snapshot.AgeSeconds)
	w.quoted(p+ConversationFieldBackfill, a.Backfill, b.Backfill)
	w.timePtr(p+ConversationFieldLastSyncAt, a.LastSyncAt, b.LastSyncAt)
	w.nullable(p+ConversationFieldErrorClass, a.ErrorClass, b.ErrorClass)
	w.str(p+ConversationFieldFetchedCount, fmt.Sprint(a.FetchedCount), fmt.Sprint(b.FetchedCount))
	w.str(p+ConversationFieldStoredCount, fmt.Sprint(a.StoredCount), fmt.Sprint(b.StoredCount))
	if w.presence(p+ConversationFieldLag, a.Lag != nil, b.Lag != nil) {
		w.ageSeconds(p+ConversationFieldLag, a.Lag.Seconds, b.Lag.Seconds)
	}
}

// nullable compares two nullable strings, rendering a nil one as
// "null" and any other quoted.
func (w *statusDiffWalker) nullable(path string, a, b *string) {
	if w.found == nil && !reflect.DeepEqual(a, b) {
		w.found = &statusDiff{path: path, a: nullableString(a), b: nullableString(b)}
	}
}

// ageSeconds compares two now-relative values in seconds: null against
// a value always diverges; two values diverge only when they are more
// than StatusAgeTolerance apart.
func (w *statusDiffWalker) ageSeconds(path string, a, b *int64) {
	if w.found != nil {
		return
	}
	if (a == nil) != (b == nil) || (a != nil && !withinAge(*a, *b)) {
		w.found = &statusDiff{path: path, a: nullableInt(a), b: nullableInt(b)}
	}
}

// withinAge reports whether two second counts are at most
// StatusAgeTolerance apart.
func withinAge(a, b int64) bool {
	d := a - b
	if d < 0 {
		d = -d
	}
	return d <= int64(StatusAgeTolerance/time.Second)
}

// withinAgeTolerance returns b with each row's lag and snapshot age that
// is within StatusAgeTolerance of base's (same position, both non-null)
// replaced by base's, so reflect.DeepEqual compares everything else
// exactly. b itself is not modified: the rows and the replaced values
// are copies.
func withinAgeTolerance(base, b availability.Status) availability.Status {
	if len(b.Conversations) == 0 {
		return b
	}
	rows := append([]availability.ConversationStatus(nil), b.Conversations...)
	for i := range rows {
		if i >= len(base.Conversations) {
			break
		}
		want := base.Conversations[i]
		if x, y := want.Snapshot.AgeSeconds, rows[i].Snapshot.AgeSeconds; x != nil && y != nil && withinAge(*x, *y) {
			v := *x
			rows[i].Snapshot.AgeSeconds = &v
		}
		if want.Lag != nil && rows[i].Lag != nil {
			if x, y := want.Lag.Seconds, rows[i].Lag.Seconds; x != nil && y != nil && withinAge(*x, *y) {
				v := *x
				rows[i].Lag = &availability.ConversationLag{Seconds: &v}
			}
		}
	}
	b.Conversations = rows
	return b
}

// catchUpCount renders one Catch-Up count without losing the distinction
// between a withheld count and a present zero.
func catchUpCount(p *availability.CatchUpProgress, n int64) string {
	if p.CountsWithheld {
		return "withheld"
	}
	return fmt.Sprint(n)
}

// upgradeCount renders one upgrade count: "withheld" when the block
// withholds its counts, the number otherwise.
func upgradeCount(p *availability.UpgradeProgress, n int) string {
	if p.CountsWithheld {
		return "withheld"
	}
	return fmt.Sprint(n)
}

func nullableString(s *string) string {
	if s == nil {
		return "null"
	}
	return fmt.Sprintf("%q", *s)
}

func nullableInt(n *int64) string {
	if n == nil {
		return "null"
	}
	return fmt.Sprint(*n)
}

func nullableBool(v *bool) string {
	if v == nil {
		return "null"
	}
	return fmt.Sprint(*v)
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
