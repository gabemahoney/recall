package availability_test

// Shared status-struct serialization tests (t3.o7w.kh.33.k4). The two
// binding surfaces (CLI `recall status`, MCP recall_status) share ONE
// availability.Status struct; its JSON shape IS the cross-surface
// contract. This file exercises every documented
// state combination through the standard library json.Marshal path and
// pins:
//
//   - Top-level and sub-object field NAMES (via testkit constants).
//   - PathState values ("operational" / "not_operational").
//   - Reason presence-iff-down semantics (omitempty on operational,
//     required non-empty on not-operational).
//   - Upgrade sub-object presence-iff-in-progress semantics (omitempty
//     pointer on the outer struct; all three fields on the inner
//     sub-object emitted unconditionally).
//   - Supervisor block (SR-16.4) presence only when set, its key sets
//     per verdict and per child (sidecar children, serve's
//     degraded-start keys and the embedder's selected device included),
//     and its wire values, including the four device not_started
//     reasons.
//   - Deployment fields (SR-14.2, SR-3.4, SR-13.1): the `mode`,
//     `mode_warnings` and `config_problem` keys appear only when set (a
//     connector deployment, disabled mode's warning, or a config
//     problem), with the testkit key sets and mode spellings
//     (enforced, disabled, undetermined); the config problem shapes
//     cover connectors.yaml, visibility.yaml, the "visibility config
//     missing" condition and the cross-file pair (pair_file, pair_key
//     and pair_line beside file, key and line); the config problem has
//     no field that could carry a value from a file; such statuses
//     round-trip through JSON. The open-mode tests above stay as they
//     were and keep pinning the open-mode key sets.
//   - Connector health block (SR-14.3, SR-17): a connector deployment's
//     status, built from health records through AggregateConnectors,
//     emits the `connectors` block with the testkit key set for each
//     entry shape (the `line` key only for a malformed_source entry with
//     a line, the last successful cycle in UTC); the block is absent,
//     and the JSON byte-identical to the status without it, when there
//     is no enabled instance, in open mode, under a config problem and
//     when the health read fails; such statuses round-trip through JSON;
//     the json tags and wire values match the testkit constants. Which
//     records make the ingest path not operational is the aggregator
//     tests' concern.
//
// No inline JSON literals appear in test bodies — every expected field
// name, enum value, and key set is a testkit constant. If the wire
// contract changes, the diff lives in one place (testkit/status_shapes.go)
// rather than across each binding surface's own test files.

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

// decode round-trips a Status through json.Marshal → json.Unmarshal so
// tests inspect keys and values through the standard library exactly
// as a binding consumer would. The intermediate raw JSON is returned so
// individual tests can also assert absence of a specific token
// ("reason" must NOT appear at all when the path is operational).
func decode(t *testing.T, s availability.Status) (raw string, out map[string]any) {
	t.Helper()
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("json.Marshal(Status): %v", err)
	}
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("json.Unmarshal(Status): %v (raw=%s)", err, b)
	}
	return string(b), out
}

// assertKeySet fails when the actual key set of m is not exactly want
// (order-insensitive). Named helper because every state combination
// asserts a key set at least once.
func assertKeySet(t *testing.T, label string, m map[string]any, want []string) {
	t.Helper()
	got := make([]string, 0, len(m))
	for k := range m {
		got = append(got, k)
	}
	sort.Strings(got)
	wantSorted := append([]string(nil), want...)
	sort.Strings(wantSorted)
	if strings.Join(got, ",") != strings.Join(wantSorted, ",") {
		t.Fatalf("%s: JSON key set = %v, want %v", label, got, wantSorted)
	}
}

// mustPath fetches a nested map at m[key] or fails.
func mustPath(t *testing.T, label string, m map[string]any, key string) map[string]any {
	t.Helper()
	v, ok := m[key]
	if !ok {
		t.Fatalf("%s: missing key %q", label, key)
	}
	child, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("%s.%s: want JSON object, got %T", label, key, v)
	}
	return child
}

// mustString fetches a string at m[key] or fails.
func mustString(t *testing.T, label string, m map[string]any, key string) string {
	t.Helper()
	v, ok := m[key]
	if !ok {
		t.Fatalf("%s: missing key %q", label, key)
	}
	s, ok := v.(string)
	if !ok {
		t.Fatalf("%s.%s: want JSON string, got %T", label, key, v)
	}
	return s
}

// assertPathOperational pins the shape of a PathStatus that is
// operational: state=="operational" AND the reason field is absent
// entirely (omitempty). The raw JSON is passed in so the "reason field
// nowhere in this sub-object" check can look for the substring without
// re-marshaling.
func assertPathOperational(t *testing.T, label string, m map[string]any, rawParent string) {
	t.Helper()
	assertKeySet(t, label, m, testkit.PathStatusKeysOperational)
	if state := mustString(t, label, m, testkit.StatusFieldState); state != testkit.StatusStateOperational {
		t.Fatalf("%s.%s: want %q, got %q", label, testkit.StatusFieldState, testkit.StatusStateOperational, state)
	}
	// Sanity: rawParent should not include a reason under this path;
	// the key-set assertion above proves it, this reads as a tripwire.
	_ = rawParent
}

// assertPathDown pins the shape of a PathStatus that is not-operational:
// keys are {state, reason}, state=="not_operational", reason is a
// non-empty string equal to wantReason.
func assertPathDown(t *testing.T, label string, m map[string]any, wantReason string) {
	t.Helper()
	assertKeySet(t, label, m, testkit.PathStatusKeysDown)
	if state := mustString(t, label, m, testkit.StatusFieldState); state != testkit.StatusStateNotOperational {
		t.Fatalf("%s.%s: want %q, got %q", label, testkit.StatusFieldState, testkit.StatusStateNotOperational, state)
	}
	got := mustString(t, label, m, testkit.StatusFieldReason)
	if got == "" {
		t.Fatalf("%s.%s: must be non-empty when state=%q", label, testkit.StatusFieldReason, testkit.StatusStateNotOperational)
	}
	if got != wantReason {
		t.Fatalf("%s.%s: got %q, want %q", label, testkit.StatusFieldReason, got, wantReason)
	}
}

// TestStatusJSON_BothOperational pins the no-upgrade, both-paths-up
// shape: top-level {query, ingest} only (upgrade elided), each path is
// PathStatusKeysOperational.
func TestStatusJSON_BothOperational(t *testing.T) {
	s := availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateOperational},
	}
	raw, m := decode(t, s)
	assertKeySet(t, "Status", m, testkit.StatusTopLevelKeysNoUpgrade)
	assertPathOperational(t, "Status."+testkit.StatusFieldQuery, mustPath(t, "Status", m, testkit.StatusFieldQuery), raw)
	assertPathOperational(t, "Status."+testkit.StatusFieldIngest, mustPath(t, "Status", m, testkit.StatusFieldIngest), raw)
	// No reason token anywhere when both paths are up (both are
	// omitempty-elided).
	if strings.Contains(raw, `"`+testkit.StatusFieldReason+`"`) {
		t.Fatalf("both-operational Status must not emit a %q key anywhere: raw=%s", testkit.StatusFieldReason, raw)
	}
	if strings.Contains(raw, `"`+testkit.StatusFieldUpgrade+`"`) {
		t.Fatalf("both-operational Status must not emit an %q key: raw=%s", testkit.StatusFieldUpgrade, raw)
	}
}

// TestStatusJSON_QueryDown_DatabaseReason pins the query-only-down
// shape with the database reason: query is a keyed-both PathStatus,
// ingest remains operational-only.
func TestStatusJSON_QueryDown_DatabaseReason(t *testing.T) {
	s := availability.Status{
		Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
		Ingest: availability.PathStatus{State: availability.StateOperational},
	}
	raw, m := decode(t, s)
	assertKeySet(t, "Status", m, testkit.StatusTopLevelKeysNoUpgrade)
	assertPathDown(t, "Status."+testkit.StatusFieldQuery, mustPath(t, "Status", m, testkit.StatusFieldQuery), availability.ReasonDatabaseUnavailable)
	assertPathOperational(t, "Status."+testkit.StatusFieldIngest, mustPath(t, "Status", m, testkit.StatusFieldIngest), raw)
	if strings.Contains(raw, `"`+testkit.StatusFieldUpgrade+`"`) {
		t.Fatalf("no-upgrade Status must not emit an %q key: raw=%s", testkit.StatusFieldUpgrade, raw)
	}
}

// TestStatusJSON_IngestDown_ChunkerReason pins the ingest-only-down
// shape with the chunker reason (D5: chunker/tail gate ingest only).
func TestStatusJSON_IngestDown_ChunkerReason(t *testing.T) {
	s := availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonChunkerDown},
	}
	raw, m := decode(t, s)
	assertKeySet(t, "Status", m, testkit.StatusTopLevelKeysNoUpgrade)
	assertPathOperational(t, "Status."+testkit.StatusFieldQuery, mustPath(t, "Status", m, testkit.StatusFieldQuery), raw)
	assertPathDown(t, "Status."+testkit.StatusFieldIngest, mustPath(t, "Status", m, testkit.StatusFieldIngest), availability.ReasonChunkerDown)
}

// TestStatusJSON_IngestDown_TailReason exercises the second ingest-only
// reason branch so the (chunker vs tail) alternative surfaces under
// the same shape assertion.
func TestStatusJSON_IngestDown_TailReason(t *testing.T) {
	s := availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonTailDown},
	}
	_, m := decode(t, s)
	assertKeySet(t, "Status", m, testkit.StatusTopLevelKeysNoUpgrade)
	assertPathDown(t, "Status."+testkit.StatusFieldIngest, mustPath(t, "Status", m, testkit.StatusFieldIngest), availability.ReasonTailDown)
}

// TestStatusJSON_BothDown_DatabaseReason pins the both-paths-down shape
// where a shared dependency (DB) collapsed both. Reason strings must be
// present on both paths.
func TestStatusJSON_BothDown_DatabaseReason(t *testing.T) {
	s := availability.Status{
		Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
		Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
	}
	raw, m := decode(t, s)
	assertKeySet(t, "Status", m, testkit.StatusTopLevelKeysNoUpgrade)
	assertPathDown(t, "Status."+testkit.StatusFieldQuery, mustPath(t, "Status", m, testkit.StatusFieldQuery), availability.ReasonDatabaseUnavailable)
	assertPathDown(t, "Status."+testkit.StatusFieldIngest, mustPath(t, "Status", m, testkit.StatusFieldIngest), availability.ReasonDatabaseUnavailable)
	if strings.Contains(raw, `"`+testkit.StatusFieldUpgrade+`"`) {
		t.Fatalf("no-upgrade Status must not emit an %q key: raw=%s", testkit.StatusFieldUpgrade, raw)
	}
}

// TestStatusJSON_BothDown_EmbedderQueryChunkerIngest exercises the D5
// independent-reason case: query is down for one dependency (embedder),
// ingest is down for a different dependency (chunker). Each path
// carries its OWN reason string — the wire format keeps them separate.
func TestStatusJSON_BothDown_EmbedderQueryChunkerIngest(t *testing.T) {
	s := availability.Status{
		Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown},
		Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonChunkerDown},
	}
	_, m := decode(t, s)
	assertKeySet(t, "Status", m, testkit.StatusTopLevelKeysNoUpgrade)
	assertPathDown(t, "Status."+testkit.StatusFieldQuery, mustPath(t, "Status", m, testkit.StatusFieldQuery), availability.ReasonEmbedderDown)
	assertPathDown(t, "Status."+testkit.StatusFieldIngest, mustPath(t, "Status", m, testkit.StatusFieldIngest), availability.ReasonChunkerDown)
}

// TestStatusJSON_UpgradeInProgress_WithCounts pins the upgrade shape
// with a Total>0 (E15 has counted the work). The upgrade sub-object
// carries all three keys, in_progress==true, done/total match the
// input, and the reason string on each path is exactly
// FormatUpgradeReason of the same UpgradeProgress. D5 precedence: an
// in-progress upgrade collapses BOTH paths to not-operational with the
// same reason.
func TestStatusJSON_UpgradeInProgress_WithCounts(t *testing.T) {
	prog := availability.UpgradeProgress{InProgress: true, Done: 3, Total: 10}
	reason := availability.FormatUpgradeReason(prog)
	if reason == "" {
		t.Fatalf("FormatUpgradeReason returned empty for in-progress input")
	}
	s := availability.Status{
		Query:   availability.PathStatus{State: availability.StateNotOperational, Reason: reason},
		Ingest:  availability.PathStatus{State: availability.StateNotOperational, Reason: reason},
		Upgrade: &prog,
	}
	_, m := decode(t, s)
	assertKeySet(t, "Status", m, testkit.StatusTopLevelKeysWithUpgrade)
	assertPathDown(t, "Status."+testkit.StatusFieldQuery, mustPath(t, "Status", m, testkit.StatusFieldQuery), reason)
	assertPathDown(t, "Status."+testkit.StatusFieldIngest, mustPath(t, "Status", m, testkit.StatusFieldIngest), reason)

	up := mustPath(t, "Status", m, testkit.StatusFieldUpgrade)
	assertKeySet(t, "Status."+testkit.StatusFieldUpgrade, up, testkit.UpgradeProgressKeys)

	inProg, ok := up[testkit.StatusFieldInProgress].(bool)
	if !ok || !inProg {
		t.Fatalf("upgrade.%s: want bool true, got %v (%T)", testkit.StatusFieldInProgress, up[testkit.StatusFieldInProgress], up[testkit.StatusFieldInProgress])
	}
	// json numbers decode to float64.
	done, ok := up[testkit.StatusFieldDone].(float64)
	if !ok || int(done) != prog.Done {
		t.Fatalf("upgrade.%s: want %d, got %v (%T)", testkit.StatusFieldDone, prog.Done, up[testkit.StatusFieldDone], up[testkit.StatusFieldDone])
	}
	total, ok := up[testkit.StatusFieldTotal].(float64)
	if !ok || int(total) != prog.Total {
		t.Fatalf("upgrade.%s: want %d, got %v (%T)", testkit.StatusFieldTotal, prog.Total, up[testkit.StatusFieldTotal], up[testkit.StatusFieldTotal])
	}
}

// TestStatusJSON_UpgradeInProgress_TotalZero exercises the E15 "not yet
// counted" branch: Total==0 still emits the upgrade sub-object with all
// three keys, and the reason string reduces to the bare
// ReasonUpgradeInProgress constant (no " re-embedded X of Y" suffix).
func TestStatusJSON_UpgradeInProgress_TotalZero(t *testing.T) {
	prog := availability.UpgradeProgress{InProgress: true, Done: 0, Total: 0}
	reason := availability.FormatUpgradeReason(prog)
	if reason != availability.ReasonUpgradeInProgress {
		t.Fatalf("FormatUpgradeReason(Total=0): got %q, want %q", reason, availability.ReasonUpgradeInProgress)
	}
	s := availability.Status{
		Query:   availability.PathStatus{State: availability.StateNotOperational, Reason: reason},
		Ingest:  availability.PathStatus{State: availability.StateNotOperational, Reason: reason},
		Upgrade: &prog,
	}
	_, m := decode(t, s)
	assertKeySet(t, "Status", m, testkit.StatusTopLevelKeysWithUpgrade)
	up := mustPath(t, "Status", m, testkit.StatusFieldUpgrade)
	assertKeySet(t, "Status."+testkit.StatusFieldUpgrade, up, testkit.UpgradeProgressKeys)

	total, _ := up[testkit.StatusFieldTotal].(float64)
	if int(total) != 0 {
		t.Fatalf("upgrade.%s: want 0, got %v", testkit.StatusFieldTotal, total)
	}
	done, _ := up[testkit.StatusFieldDone].(float64)
	if int(done) != 0 {
		t.Fatalf("upgrade.%s: want 0, got %v", testkit.StatusFieldDone, done)
	}
}

// TestStatusJSON_UpgradeAbsent_WhenPointerNil pins the omitempty
// contract on Status.Upgrade: a nil pointer elides the entire sub-object
// from the wire form. This is the invariant every binding depends on to
// know "no upgrade" reads as "no upgrade key" rather than "upgrade: null".
func TestStatusJSON_UpgradeAbsent_WhenPointerNil(t *testing.T) {
	s := availability.Status{
		Query:   availability.PathStatus{State: availability.StateOperational},
		Ingest:  availability.PathStatus{State: availability.StateOperational},
		Upgrade: nil,
	}
	raw, m := decode(t, s)
	if _, present := m[testkit.StatusFieldUpgrade]; present {
		t.Fatalf("nil Status.Upgrade must elide the %q key entirely: raw=%s", testkit.StatusFieldUpgrade, raw)
	}
	if strings.Contains(raw, `"`+testkit.StatusFieldUpgrade+`"`) {
		t.Fatalf("nil Status.Upgrade must not emit the %q key literal anywhere: raw=%s", testkit.StatusFieldUpgrade, raw)
	}
	// null must not appear anywhere in a fully-operational status doc.
	if strings.Contains(raw, "null") {
		t.Fatalf("both-operational Status must not contain null anywhere: raw=%s", raw)
	}
}

// TestStatusJSON_ReasonAbsentIffOperational is the property assertion
// pairing state and reason across every combination the aggregator can
// produce. It's the identity property: for each of the four (query,
// ingest) x (operational, not_operational) combinations, reason MUST
// be absent iff state is operational.
func TestStatusJSON_ReasonAbsentIffOperational(t *testing.T) {
	cases := []struct {
		name  string
		query availability.PathStatus
		inges availability.PathStatus
	}{
		{
			"both_operational",
			availability.PathStatus{State: availability.StateOperational},
			availability.PathStatus{State: availability.StateOperational},
		},
		{
			"query_down_only",
			availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
			availability.PathStatus{State: availability.StateOperational},
		},
		{
			"ingest_down_only",
			availability.PathStatus{State: availability.StateOperational},
			availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonTailDown},
		},
		{
			"both_down",
			availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
			availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := availability.Status{Query: tc.query, Ingest: tc.inges}
			_, m := decode(t, s)
			for _, side := range []struct {
				name string
				want availability.PathStatus
			}{
				{testkit.StatusFieldQuery, tc.query},
				{testkit.StatusFieldIngest, tc.inges},
			} {
				child := mustPath(t, "Status", m, side.name)
				_, reasonPresent := child[testkit.StatusFieldReason]
				operational := side.want.State == availability.StateOperational
				if operational && reasonPresent {
					t.Fatalf("%s: operational path must elide %q (got %v)", side.name, testkit.StatusFieldReason, child[testkit.StatusFieldReason])
				}
				if !operational && !reasonPresent {
					t.Fatalf("%s: not-operational path must include a non-empty %q", side.name, testkit.StatusFieldReason)
				}
				if !operational {
					if got := mustString(t, side.name, child, testkit.StatusFieldReason); got == "" {
						t.Fatalf("%s: %q must be non-empty when not operational", side.name, testkit.StatusFieldReason)
					}
				}
			}
		})
	}
}

// TestStatusJSON_UpgradePresentIffInProgress pairs the outer-pointer
// omitempty with the FormatUpgradeReason semantics: passing an
// UpgradeProgress with InProgress=false via a non-nil pointer would
// still serialize as an object with in_progress=false. The contract we
// pin: bindings signal "not upgrading" by passing Upgrade=nil; a
// non-nil pointer means "upgrade sub-object present" regardless of the
// bool.
func TestStatusJSON_UpgradePresentIffInProgress(t *testing.T) {
	// Non-nil, InProgress=true → upgrade key present.
	prog := availability.UpgradeProgress{InProgress: true, Done: 1, Total: 2}
	s := availability.Status{
		Query:   availability.PathStatus{State: availability.StateNotOperational, Reason: availability.FormatUpgradeReason(prog)},
		Ingest:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.FormatUpgradeReason(prog)},
		Upgrade: &prog,
	}
	_, m := decode(t, s)
	if _, present := m[testkit.StatusFieldUpgrade]; !present {
		t.Fatalf("non-nil in-progress Upgrade must emit %q key", testkit.StatusFieldUpgrade)
	}

	// Nil pointer → upgrade key absent.
	s2 := availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateOperational},
	}
	_, m2 := decode(t, s2)
	if _, present := m2[testkit.StatusFieldUpgrade]; present {
		t.Fatalf("nil Upgrade must elide %q key", testkit.StatusFieldUpgrade)
	}
}

// Supervisor block (SR-16.4). The block is the omitempty `supervisor`
// pointer: absent with no supervisor state, and when present its keys
// and values are the testkit constants. Which state produces which
// block is the reader's concern (supervisor_reader tests); these tests
// pin only the wire shape of hand-built blocks.

// supervisorBlockTime is the fixed instant the hand-built blocks use.
var supervisorBlockTime = time.Date(2026, 10, 3, 12, 0, 0, 0, time.UTC)

// mustList fetches a JSON array at m[key] or fails.
func mustList(t *testing.T, label string, m map[string]any, key string) []any {
	t.Helper()
	v, ok := m[key]
	if !ok {
		t.Fatalf("%s: missing key %q", label, key)
	}
	l, ok := v.([]any)
	if !ok {
		t.Fatalf("%s.%s: want JSON array, got %T", label, key, v)
	}
	return l
}

// TestStatusJSON_SupervisorAbsent_WhenPointerNil pins that a status with
// no supervisor block emits no `supervisor` key at all (not null), so
// open-mode JSON keeps its pre-supervisor shape.
func TestStatusJSON_SupervisorAbsent_WhenPointerNil(t *testing.T) {
	s := availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonTailDown},
	}
	raw, m := decode(t, s)
	assertKeySet(t, "Status", m, testkit.StatusTopLevelKeysNoUpgrade)
	if strings.Contains(raw, `"`+testkit.StatusFieldSupervisor+`"`) || strings.Contains(raw, "null") {
		t.Fatalf("nil Status.Supervisor must elide the %q key entirely: raw=%s", testkit.StatusFieldSupervisor, raw)
	}
}

// TestStatusJSON_SupervisorBlockShape pins the block's key sets and
// values for each verdict: a running supervisor with children carrying
// every optional child field, a cleanly stopped one, and an unreadable
// state (verdict only).
func TestStatusJSON_SupervisorBlockShape(t *testing.T) {
	beat := supervisorBlockTime
	code := 1
	migZero := 0
	cases := []struct {
		name        string
		block       availability.SupervisorStatus
		wantVerdict string
		wantKeys    []string
	}{
		{
			name: "running_with_children",
			block: availability.SupervisorStatus{
				Heartbeat:       availability.SupervisorRunning,
				LastHeartbeatAt: &beat,
				Children: []availability.SupervisorChild{
					{Name: "embedder", State: testkit.SupervisorChildNotStarted, Reason: supervise.ReasonDeviceOverrideNotListed},
					{
						Name:             "serve",
						State:            testkit.SupervisorChildBackoff,
						RestartsLastHour: 3,
						LastExit:         &availability.SupervisorChildExit{At: beat.Add(-5 * time.Second), Code: &code, Description: "exit status 1"},
						Backoff:          &availability.SupervisorChildBackoff{Delay: "8s", NextAttempt: beat.Add(3 * time.Second)},
					},
				},
			},
			wantVerdict: testkit.SupervisorHeartbeatRunning,
			wantKeys:    testkit.SupervisorKeysWithChildren,
		},
		{
			// Every child the supervisor runs: serve started degraded
			// (readiness_bound expired before both sidecars were
			// ready), the embedder held back by a port conflict, the
			// chunker in backoff.
			name: "sidecars_and_degraded_serve",
			block: availability.SupervisorStatus{
				Heartbeat:       availability.SupervisorRunning,
				LastHeartbeatAt: &beat,
				Children: []availability.SupervisorChild{
					{
						Name:             supervise.ChildChunker,
						State:            testkit.SupervisorChildBackoff,
						RestartsLastHour: 2,
						LastExit:         &availability.SupervisorChildExit{At: beat.Add(-2 * time.Second), Signal: "killed", Description: "signal: killed"},
						Backoff:          &availability.SupervisorChildBackoff{Delay: "4s", NextAttempt: beat.Add(2 * time.Second)},
					},
					{
						Name:    supervise.ChildEmbedder,
						State:   testkit.SupervisorChildPortConflict,
						Reason:  supervise.PortConflictReason(41001),
						Backoff: &availability.SupervisorChildBackoff{Delay: "1s", NextAttempt: beat.Add(time.Second)},
					},
					{
						Name:            supervise.ChildServe,
						State:           testkit.SupervisorChildRunning,
						StartedDegraded: true,
						MissingSidecars: []string{supervise.ChildEmbedder, supervise.ChildChunker},
					},
				},
			},
			wantVerdict: testkit.SupervisorHeartbeatRunning,
			wantKeys:    testkit.SupervisorKeysWithChildren,
		},
		{
			// The embedder running on a whole GPU at index 0 (gpu_index
			// is present at 0; no mig_device_index).
			name: "embedder_device_gpu",
			block: availability.SupervisorStatus{
				Heartbeat:       availability.SupervisorRunning,
				LastHeartbeatAt: &beat,
				Children: []availability.SupervisorChild{
					{Name: supervise.ChildChunker, State: testkit.SupervisorChildRunning},
					{
						Name:   supervise.ChildEmbedder,
						State:  testkit.SupervisorChildRunning,
						Device: &availability.SupervisorChildDevice{UUID: testkit.SupervisorFixtureGPUDevice},
					},
					{Name: supervise.ChildServe, State: testkit.SupervisorChildRunning},
				},
			},
			wantVerdict: testkit.SupervisorHeartbeatRunning,
			wantKeys:    testkit.SupervisorKeysWithChildren,
		},
		{
			// The embedder running on MIG device 0 of GPU 1
			// (mig_device_index is present at 0).
			name: "embedder_device_mig",
			block: availability.SupervisorStatus{
				Heartbeat:       availability.SupervisorRunning,
				LastHeartbeatAt: &beat,
				Children: []availability.SupervisorChild{
					{
						Name:             supervise.ChildEmbedder,
						State:            testkit.SupervisorChildRunning,
						RestartsLastHour: 1,
						LastExit:         &availability.SupervisorChildExit{At: beat.Add(-time.Minute), Code: &code, Description: "exit status 1"},
						Device:           &availability.SupervisorChildDevice{UUID: testkit.SupervisorFixtureMIGDevice, GPUIndex: 1, MIGDeviceIndex: &migZero},
					},
				},
			},
			wantVerdict: testkit.SupervisorHeartbeatRunning,
			wantKeys:    testkit.SupervisorKeysWithChildren,
		},
		{
			// No device could be used: the embedder not_started with a
			// device reason and no device key; serve degraded without it.
			name: "embedder_device_refused",
			block: availability.SupervisorStatus{
				Heartbeat:       availability.SupervisorRunning,
				LastHeartbeatAt: &beat,
				Children: []availability.SupervisorChild{
					{
						Name:    supervise.ChildEmbedder,
						State:   testkit.SupervisorChildNotStarted,
						Reason:  testkit.SupervisorReasonDeviceOverrideNotListed,
						Backoff: &availability.SupervisorChildBackoff{Delay: "1s", NextAttempt: beat.Add(time.Second)},
					},
					{
						Name:            supervise.ChildServe,
						State:           testkit.SupervisorChildRunning,
						StartedDegraded: true,
						MissingSidecars: []string{supervise.ChildEmbedder},
					},
				},
			},
			wantVerdict: testkit.SupervisorHeartbeatRunning,
			wantKeys:    testkit.SupervisorKeysWithChildren,
		},
		{
			name: "clean_stop",
			block: availability.SupervisorStatus{
				Heartbeat:       availability.SupervisorNotRunning,
				LastHeartbeatAt: &beat,
				StoppedAt:       &beat,
				Children: []availability.SupervisorChild{
					{
						Name:     "serve",
						State:    testkit.SupervisorChildStopped,
						LastExit: &availability.SupervisorChildExit{At: beat, Signal: "terminated", Description: "signal: terminated"},
					},
				},
			},
			wantVerdict: testkit.SupervisorHeartbeatNotRunning,
			wantKeys:    testkit.SupervisorKeysStopped,
		},
		{
			name:        "state_unusable",
			block:       availability.SupervisorStatus{Heartbeat: availability.SupervisorUnreadable},
			wantVerdict: testkit.SupervisorHeartbeatUnreadable,
			wantKeys:    testkit.SupervisorKeysUnreadable,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			block := tc.block
			s := availability.Status{
				Query:      availability.PathStatus{State: availability.StateOperational},
				Ingest:     availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonTailDown},
				Supervisor: &block,
			}
			_, m := decode(t, s)
			assertKeySet(t, "Status", m, testkit.StatusTopLevelKeysWithSupervisor)
			sup := mustPath(t, "Status", m, testkit.StatusFieldSupervisor)
			label := "Status." + testkit.StatusFieldSupervisor
			assertKeySet(t, label, sup, tc.wantKeys)
			if got := mustString(t, label, sup, testkit.SupervisorFieldHeartbeat); got != tc.wantVerdict {
				t.Fatalf("%s.%s = %q, want %q", label, testkit.SupervisorFieldHeartbeat, got, tc.wantVerdict)
			}
			if block.LastHeartbeatAt != nil {
				if got := mustString(t, label, sup, testkit.SupervisorFieldLastHeartbeatAt); got != block.LastHeartbeatAt.Format(time.RFC3339Nano) {
					t.Fatalf("%s.%s = %q, want %q", label, testkit.SupervisorFieldLastHeartbeatAt, got, block.LastHeartbeatAt.Format(time.RFC3339Nano))
				}
			}
			if len(block.Children) == 0 {
				return
			}
			children := mustList(t, label, sup, testkit.SupervisorFieldChildren)
			if len(children) != len(block.Children) {
				t.Fatalf("%s.%s has %d entries, want %d", label, testkit.SupervisorFieldChildren, len(children), len(block.Children))
			}
			for i, want := range block.Children {
				cl := label + "." + testkit.SupervisorFieldChildren + "[" + want.Name + "]"
				c, ok := children[i].(map[string]any)
				if !ok {
					t.Fatalf("%s: want JSON object, got %T", cl, children[i])
				}
				keys := append([]string(nil), testkit.SupervisorChildKeysBase...)
				if want.StartedDegraded {
					keys = append([]string(nil), testkit.SupervisorChildKeysDegraded...)
				}
				if want.Device != nil {
					keys = append([]string(nil), testkit.SupervisorChildKeysDevice...)
				}
				if want.Reason != "" {
					keys = append(keys, testkit.SupervisorChildFieldReason)
				}
				if want.LastExit != nil {
					keys = append(keys, testkit.SupervisorChildFieldLastExit)
				}
				if want.Backoff != nil {
					keys = append(keys, testkit.SupervisorChildFieldBackoff)
				}
				assertKeySet(t, cl, c, keys)
				if got := mustString(t, cl, c, testkit.SupervisorChildFieldName); got != want.Name {
					t.Fatalf("%s.%s = %q, want %q", cl, testkit.SupervisorChildFieldName, got, want.Name)
				}
				if got := mustString(t, cl, c, testkit.SupervisorChildFieldState); got != want.State {
					t.Fatalf("%s.%s = %q, want %q", cl, testkit.SupervisorChildFieldState, got, want.State)
				}
				if want.Reason != "" {
					if got := mustString(t, cl, c, testkit.SupervisorChildFieldReason); got != want.Reason {
						t.Fatalf("%s.%s = %q, want %q", cl, testkit.SupervisorChildFieldReason, got, want.Reason)
					}
				}
				if want.StartedDegraded {
					if got, ok := c[testkit.SupervisorChildFieldStartedDegraded].(bool); !ok || !got {
						t.Fatalf("%s.%s = %v, want true", cl, testkit.SupervisorChildFieldStartedDegraded, c[testkit.SupervisorChildFieldStartedDegraded])
					}
					missing := mustList(t, cl, c, testkit.SupervisorChildFieldMissingSidecars)
					if len(missing) != len(want.MissingSidecars) {
						t.Fatalf("%s.%s = %v, want %q", cl, testkit.SupervisorChildFieldMissingSidecars, missing, want.MissingSidecars)
					}
					for j, name := range want.MissingSidecars {
						if missing[j] != name {
							t.Fatalf("%s.%s = %v, want %q (start order)", cl, testkit.SupervisorChildFieldMissingSidecars, missing, want.MissingSidecars)
						}
					}
				}
				if want.Device != nil {
					assertDeviceObject(t, cl, c, *want.Device)
				}
				if got, ok := c[testkit.SupervisorChildFieldRestartsLastHour].(float64); !ok || int(got) != want.RestartsLastHour {
					t.Fatalf("%s.%s = %v, want %d", cl, testkit.SupervisorChildFieldRestartsLastHour, c[testkit.SupervisorChildFieldRestartsLastHour], want.RestartsLastHour)
				}
				if want.LastExit != nil {
					exit := mustPath(t, cl, c, testkit.SupervisorChildFieldLastExit)
					exitKeys := testkit.SupervisorExitKeysSignal
					if want.LastExit.Code != nil {
						exitKeys = testkit.SupervisorExitKeysCode
					}
					assertKeySet(t, cl+"."+testkit.SupervisorChildFieldLastExit, exit, exitKeys)
					if got := mustString(t, cl, exit, testkit.SupervisorExitFieldDescription); got != want.LastExit.Description {
						t.Fatalf("%s.%s.%s = %q, want %q", cl, testkit.SupervisorChildFieldLastExit, testkit.SupervisorExitFieldDescription, got, want.LastExit.Description)
					}
				}
				if want.Backoff != nil {
					bo := mustPath(t, cl, c, testkit.SupervisorChildFieldBackoff)
					assertKeySet(t, cl+"."+testkit.SupervisorChildFieldBackoff, bo, testkit.SupervisorBackoffKeys)
					if got := mustString(t, cl, bo, testkit.SupervisorBackoffFieldDelay); got != want.Backoff.Delay {
						t.Fatalf("%s.%s.%s = %q, want %q", cl, testkit.SupervisorChildFieldBackoff, testkit.SupervisorBackoffFieldDelay, got, want.Backoff.Delay)
					}
				}
			}
		})
	}
}

// assertDeviceObject checks child c's device object: the GPU or MIG key
// set, and each value as recorded (indices as JSON numbers, present even
// at 0).
func assertDeviceObject(t *testing.T, label string, c map[string]any, want availability.SupervisorChildDevice) {
	t.Helper()
	dl := label + "." + testkit.SupervisorChildFieldDevice
	dev := mustPath(t, label, c, testkit.SupervisorChildFieldDevice)
	keys := testkit.SupervisorDeviceKeysGPU
	if want.MIGDeviceIndex != nil {
		keys = testkit.SupervisorDeviceKeysMIG
	}
	assertKeySet(t, dl, dev, keys)
	if got := mustString(t, dl, dev, testkit.SupervisorDeviceFieldUUID); got != want.UUID {
		t.Fatalf("%s.%s = %q, want %q", dl, testkit.SupervisorDeviceFieldUUID, got, want.UUID)
	}
	if got, ok := dev[testkit.SupervisorDeviceFieldGPUIndex].(float64); !ok || int(got) != want.GPUIndex {
		t.Fatalf("%s.%s = %v, want %d", dl, testkit.SupervisorDeviceFieldGPUIndex, dev[testkit.SupervisorDeviceFieldGPUIndex], want.GPUIndex)
	}
	if want.MIGDeviceIndex != nil {
		if got, ok := dev[testkit.SupervisorDeviceFieldMIGDeviceIndex].(float64); !ok || int(got) != *want.MIGDeviceIndex {
			t.Fatalf("%s.%s = %v, want %d", dl, testkit.SupervisorDeviceFieldMIGDeviceIndex, dev[testkit.SupervisorDeviceFieldMIGDeviceIndex], *want.MIGDeviceIndex)
		}
	}
}

// TestStatusJSON_SupervisorWireValuesMatchTestkit guards the testkit
// spellings against the production ones: every verdict constant and
// every supervise child state has its testkit constant, and the four
// embedder device reasons the supervisor records are the status texts
// testkit pins.
func TestStatusJSON_SupervisorWireValuesMatchTestkit(t *testing.T) {
	verdicts := map[availability.SupervisorVerdict]string{
		availability.SupervisorRunning:    testkit.SupervisorHeartbeatRunning,
		availability.SupervisorNotRunning: testkit.SupervisorHeartbeatNotRunning,
		availability.SupervisorUnreadable: testkit.SupervisorHeartbeatUnreadable,
	}
	for v, want := range verdicts {
		if v.String() != want {
			t.Fatalf("verdict %q has testkit spelling %q", v, want)
		}
	}
	known := map[string]bool{
		testkit.SupervisorChildRunning:      true,
		testkit.SupervisorChildWaiting:      true,
		testkit.SupervisorChildBackoff:      true,
		testkit.SupervisorChildPortConflict: true,
		testkit.SupervisorChildNotStarted:   true,
		testkit.SupervisorChildStopped:      true,
	}
	states := supervise.ChildStatuses()
	if len(states) != len(known) {
		t.Fatalf("supervise defines %d child states, testkit %d", len(states), len(known))
	}
	for _, s := range states {
		if !known[string(s)] {
			t.Fatalf("supervise child state %q has no testkit constant", s)
		}
	}
	reasons := map[string]string{
		supervise.ReasonDeviceOverrideNotListed:  testkit.SupervisorReasonDeviceOverrideNotListed,
		supervise.ReasonDeviceNoneListed:         testkit.SupervisorReasonDeviceNoneListed,
		supervise.ReasonDeviceListingUnavailable: testkit.SupervisorReasonDeviceListingUnavailable,
		supervise.ReasonDeviceListingUnreadable:  testkit.SupervisorReasonDeviceListingUnreadable,
	}
	if len(reasons) != len(testkit.SupervisorDeviceReasons) {
		t.Fatalf("supervise has %d distinct device reasons, testkit lists %d", len(reasons), len(testkit.SupervisorDeviceReasons))
	}
	for got, want := range reasons {
		if got != want {
			t.Fatalf("supervise device reason %q, want the status text %q", got, want)
		}
	}
}

// TestStatusJSON_SupervisorChildJSONTagsMatchTestkit guards the testkit
// key spellings against the struct tags: every json key a
// SupervisorChild emits is a testkit constant, and every testkit child
// key is emitted. A child with every field set emits all of them; serve's
// degraded-start keys and the device key are absent when unset.
func TestStatusJSON_SupervisorChildJSONTagsMatchTestkit(t *testing.T) {
	code := 1
	full := availability.SupervisorChild{
		Name:             supervise.ChildServe,
		State:            testkit.SupervisorChildRunning,
		Reason:           supervise.ReasonAwaitingSidecars,
		RestartsLastHour: 1,
		LastExit:         &availability.SupervisorChildExit{At: supervisorBlockTime, Code: &code, Description: "exit status 1"},
		Backoff:          &availability.SupervisorChildBackoff{Delay: "1s", NextAttempt: supervisorBlockTime},
		StartedDegraded:  true,
		MissingSidecars:  []string{supervise.ChildEmbedder},
		Device:           &availability.SupervisorChildDevice{UUID: testkit.SupervisorFixtureGPUDevice},
	}
	want := []string{
		testkit.SupervisorChildFieldName,
		testkit.SupervisorChildFieldState,
		testkit.SupervisorChildFieldReason,
		testkit.SupervisorChildFieldRestartsLastHour,
		testkit.SupervisorChildFieldLastExit,
		testkit.SupervisorChildFieldBackoff,
		testkit.SupervisorChildFieldStartedDegraded,
		testkit.SupervisorChildFieldMissingSidecars,
		testkit.SupervisorChildFieldDevice,
	}
	decodeChild := func(c availability.SupervisorChild) map[string]any {
		t.Helper()
		raw, err := json.Marshal(c)
		if err != nil {
			t.Fatalf("marshal child: %v", err)
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("unmarshal child: %v", err)
		}
		return m
	}
	assertKeySet(t, "SupervisorChild(all fields)", decodeChild(full), want)

	plain := availability.SupervisorChild{Name: supervise.ChildEmbedder, State: testkit.SupervisorChildRunning}
	assertKeySet(t, "SupervisorChild(sidecar)", decodeChild(plain), testkit.SupervisorChildKeysBase)
}

// Deployment fields (SR-14.2, SR-3.4, SR-13.1). Mode, ModeWarnings and
// ConfigProblem are omitempty: absent in open mode, present in a
// connector deployment (mode; disabled mode adds its warnings; the
// "visibility config missing" condition adds a config problem) or under
// a config problem (mode and problem).

// configProblemOf builds the status form of a connectors config error,
// its message the shared formatter's text.
func configProblemOf(e *config.ConnectorsConfigError) *availability.ConfigProblem {
	return &availability.ConfigProblem{
		File:     e.Path,
		Problem:  e.Problem.Code(),
		Key:      e.Key,
		Line:     e.Line,
		Instance: e.Instance,
		Message:  config.FormatConnectorsConfigError(e),
	}
}

// visibilityProblemOf builds the status form of a visibility config
// error, its message the shared formatter's text.
func visibilityProblemOf(e *config.VisibilityConfigError) *availability.ConfigProblem {
	return &availability.ConfigProblem{
		File:    e.Path,
		Problem: e.Problem.Code(),
		Key:     e.Key,
		Line:    e.Line,
		Message: config.FormatVisibilityConfigError(e),
	}
}

// pairProblemOf builds the status form of a cross-file pair error:
// connectors.yaml's file, key and line, then visibility.yaml's as the
// pair fields, its message the shared formatter's text.
func pairProblemOf(e *config.ConfigPairError) *availability.ConfigProblem {
	return &availability.ConfigProblem{
		File:     e.ConnectorsPath,
		Problem:  config.ConfigPairProblemCode,
		Key:      config.ConfigPairConnectorsKey,
		Line:     e.ConnectorsLine,
		PairFile: e.VisibilityPath,
		PairKey:  config.ConfigPairVisibilityKey,
		PairLine: e.VisibilityLine,
		Message:  config.FormatConfigPairError(e),
	}
}

// TestStatusJSON_DeploymentFieldsOnlyWhenSet pins the top-level key
// set, the mode value, the mode warnings and the config_problem key set
// for open mode, an enforced and a disabled connector deployment, the
// "visibility config missing" condition and each config-problem shape
// (connectors.yaml, visibility.yaml, the cross-file pair with and
// without each line), and that each status round-trips through JSON
// unchanged.
func TestStatusJSON_DeploymentFieldsOnlyWhenSet(t *testing.T) {
	dir := t.TempDir()
	path := config.ConnectorsConfigPath(dir)
	visPath := config.VisibilityConfigPath(dir)
	up := availability.PathStatus{State: availability.StateOperational}
	pair := func(connLine, visLine int) *availability.ConfigProblem {
		return pairProblemOf(&config.ConfigPairError{ConnectorsPath: path, ConnectorsLine: connLine, VisibilityPath: visPath, VisibilityLine: visLine})
	}
	cases := []struct {
		name        string
		mode        availability.DeploymentMode
		warnings    []string
		problem     *availability.ConfigProblem
		wantKeys    []string
		wantMode    string
		problemKeys []string
	}{
		{name: "open", wantKeys: testkit.StatusTopLevelKeysNoUpgrade},
		{
			name: "connector_deployment", mode: availability.ModeEnforced,
			wantKeys: testkit.StatusTopLevelKeysConnectorDeployment, wantMode: testkit.StatusModeEnforced,
		},
		{
			name: "disabled_mode", mode: availability.ModeDisabled, warnings: []string{core.DisabledModeWarning},
			wantKeys: testkit.StatusTopLevelKeysDisabled,
			wantMode: testkit.StatusModeDisabled,
		},
		{
			name: "visibility_config_missing", mode: availability.ModeEnforced,
			problem: &availability.ConfigProblem{
				File: visPath, Problem: availability.ConfigProblemVisibilityConfigMissing, Message: core.RefusalVisibilityConfigMissing,
			},
			wantKeys: testkit.StatusTopLevelKeysConfigProblem, wantMode: testkit.StatusModeEnforced,
			problemKeys: testkit.ConfigProblemKeysVisibilityConfigMissing,
		},
		{
			name: "config_problem_key_and_line", mode: availability.ModeUndetermined,
			problem:  configProblemOf(&config.ConnectorsConfigError{Path: path, Problem: config.ConnectorsConfigNonPositiveDuration, Key: "backfill_budget", Line: 3}),
			wantKeys: testkit.StatusTopLevelKeysConfigProblem, wantMode: testkit.StatusModeUndetermined,
			problemKeys: testkit.ConfigProblemKeysKeyAndLine,
		},
		{
			name: "config_problem_line_only", mode: availability.ModeUndetermined,
			problem:  configProblemOf(&config.ConnectorsConfigError{Path: path, Problem: config.ConnectorsConfigUnparsable, Line: 5}),
			wantKeys: testkit.StatusTopLevelKeysConfigProblem, wantMode: testkit.StatusModeUndetermined,
			problemKeys: testkit.ConfigProblemKeysLineOnly,
		},
		{
			name: "config_problem_file_only", mode: availability.ModeUndetermined,
			problem:  configProblemOf(&config.ConnectorsConfigError{Path: path, Problem: config.ConnectorsConfigFileUnreadable}),
			wantKeys: testkit.StatusTopLevelKeysConfigProblem, wantMode: testkit.StatusModeUndetermined,
			problemKeys: testkit.ConfigProblemKeysFileOnly,
		},
		{
			name: "config_problem_instance_omitted", mode: availability.ModeUndetermined,
			problem:  configProblemOf(&config.ConnectorsConfigError{Path: path, Problem: config.ConnectorsConfigInstanceOmitted, Instance: testkit.ConnectorsInstanceWork}),
			wantKeys: testkit.StatusTopLevelKeysConfigProblem, wantMode: testkit.StatusModeUndetermined,
			problemKeys: testkit.ConfigProblemKeysInstance,
		},
		{
			name: "visibility_config_problem_key_and_line", mode: availability.ModeUndetermined,
			problem: visibilityProblemOf(&config.VisibilityConfigError{
				Path: visPath, Problem: config.VisibilityConfigMalformedPosterID, Key: "grants", Line: 2,
			}),
			wantKeys: testkit.StatusTopLevelKeysConfigProblem, wantMode: testkit.StatusModeUndetermined,
			problemKeys: testkit.ConfigProblemKeysKeyAndLine,
		},
		{
			name: "visibility_config_problem_file_only", mode: availability.ModeUndetermined,
			problem:  visibilityProblemOf(&config.VisibilityConfigError{Path: visPath, Problem: config.VisibilityConfigFileUnreadable}),
			wantKeys: testkit.StatusTopLevelKeysConfigProblem, wantMode: testkit.StatusModeUndetermined,
			problemKeys: testkit.ConfigProblemKeysFileOnly,
		},
		{
			name: "config_pair_both_lines", mode: availability.ModeUndetermined, problem: pair(4, 2),
			wantKeys: testkit.StatusTopLevelKeysConfigProblem, wantMode: testkit.StatusModeUndetermined,
			problemKeys: testkit.ConfigProblemKeysPairLines(true, true),
		},
		{
			name: "config_pair_cycle_line_only", mode: availability.ModeUndetermined, problem: pair(4, 0),
			wantKeys: testkit.StatusTopLevelKeysConfigProblem, wantMode: testkit.StatusModeUndetermined,
			problemKeys: testkit.ConfigProblemKeysPairLines(true, false),
		},
		{
			name: "config_pair_max_age_line_only", mode: availability.ModeUndetermined, problem: pair(0, 2),
			wantKeys: testkit.StatusTopLevelKeysConfigProblem, wantMode: testkit.StatusModeUndetermined,
			problemKeys: testkit.ConfigProblemKeysPairLines(false, true),
		},
		{
			name: "config_pair_both_defaults", mode: availability.ModeUndetermined, problem: pair(0, 0),
			wantKeys: testkit.StatusTopLevelKeysConfigProblem, wantMode: testkit.StatusModeUndetermined,
			problemKeys: testkit.ConfigProblemKeysPairLines(false, false),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := availability.Status{Query: up, Ingest: up, Mode: tc.mode, ModeWarnings: tc.warnings, ConfigProblem: tc.problem}
			raw, m := decode(t, s)
			assertKeySet(t, "Status", m, tc.wantKeys)
			if tc.wantMode == "" {
				for _, k := range []string{testkit.StatusFieldMode, testkit.StatusFieldModeWarnings, testkit.StatusFieldConfigProblem} {
					if strings.Contains(raw, `"`+k+`"`) {
						t.Fatalf("open-mode Status emits %q: raw=%s", k, raw)
					}
				}
			} else if got := mustString(t, "Status", m, testkit.StatusFieldMode); got != tc.wantMode {
				t.Fatalf("Status.%s = %q, want %q", testkit.StatusFieldMode, got, tc.wantMode)
			}
			if tc.warnings != nil {
				got, ok := m[testkit.StatusFieldModeWarnings].([]any)
				if !ok || len(got) != len(tc.warnings) {
					t.Fatalf("Status.%s = %v, want the list %q", testkit.StatusFieldModeWarnings, m[testkit.StatusFieldModeWarnings], tc.warnings)
				}
				for i, w := range tc.warnings {
					if got[i] != w {
						t.Fatalf("Status.%s[%d] = %v, want %q", testkit.StatusFieldModeWarnings, i, got[i], w)
					}
				}
			}
			if p := tc.problem; p != nil {
				label := "Status." + testkit.StatusFieldConfigProblem
				cp := mustPath(t, "Status", m, testkit.StatusFieldConfigProblem)
				assertKeySet(t, label, cp, tc.problemKeys)
				strs := map[string]string{
					testkit.ConfigProblemFieldFile:    p.File,
					testkit.ConfigProblemFieldProblem: p.Problem,
					testkit.ConfigProblemFieldMessage: p.Message,
				}
				if p.PairFile != "" {
					strs[testkit.ConfigProblemFieldKey] = p.Key
					strs[testkit.ConfigProblemFieldPairFile] = p.PairFile
					strs[testkit.ConfigProblemFieldPairKey] = p.PairKey
				}
				for field, want := range strs {
					if got := mustString(t, label, cp, field); got != want {
						t.Fatalf("%s.%s = %q, want %q", label, field, got, want)
					}
				}
				for field, want := range map[string]int{testkit.ConfigProblemFieldLine: p.Line, testkit.ConfigProblemFieldPairLine: p.PairLine} {
					if want == 0 {
						continue
					}
					if got, ok := cp[field].(float64); !ok || int(got) != want {
						t.Fatalf("%s.%s = %v, want the number %d", label, field, cp[field], want)
					}
				}
			}
			var back availability.Status
			if err := json.Unmarshal([]byte(raw), &back); err != nil {
				t.Fatalf("json.Unmarshal back into Status: %v", err)
			}
			if !reflect.DeepEqual(back, s) {
				t.Fatalf("Status did not round-trip\nwant: %+v\n got: %+v\nraw: %s", s, back, raw)
			}
		})
	}
}

// TestStatusJSON_ConfigProblemJSONTagsMatchTestkit guards the
// config_problem keys against the struct tags: ConfigProblem's json
// tags are exactly the testkit field constants, so it has no field that
// could carry a value from the file, and a field added without a
// testkit constant fails here.
func TestStatusJSON_ConfigProblemJSONTagsMatchTestkit(t *testing.T) {
	var got []string
	typ := reflect.TypeOf(availability.ConfigProblem{})
	for i := 0; i < typ.NumField(); i++ {
		got = append(got, strings.Split(typ.Field(i).Tag.Get("json"), ",")[0])
	}
	want := []string{
		testkit.ConfigProblemFieldFile,
		testkit.ConfigProblemFieldProblem,
		testkit.ConfigProblemFieldKey,
		testkit.ConfigProblemFieldLine,
		testkit.ConfigProblemFieldInstance,
		testkit.ConfigProblemFieldPairFile,
		testkit.ConfigProblemFieldPairKey,
		testkit.ConfigProblemFieldPairLine,
		testkit.ConfigProblemFieldMessage,
	}
	sort.Strings(got)
	sort.Strings(want)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("ConfigProblem json keys = %v, want %v", got, want)
	}
}

// TestStatusJSON_DeploymentModeWireValuesMatchTestkit guards the
// testkit mode spellings against the production ones.
func TestStatusJSON_DeploymentModeWireValuesMatchTestkit(t *testing.T) {
	for mode, want := range map[availability.DeploymentMode]string{
		availability.ModeEnforced:     testkit.StatusModeEnforced,
		availability.ModeDisabled:     testkit.StatusModeDisabled,
		availability.ModeUndetermined: testkit.StatusModeUndetermined,
	} {
		if mode.String() != want {
			t.Fatalf("mode %q has testkit spelling %q", mode, want)
		}
	}
}

// TestStatusJSON_ConfigProblemCodesMatchTestkit guards the testkit
// spellings of the two config_problem codes no config problem kind
// carries: the cross-file pair's and the "visibility config missing"
// condition's.
func TestStatusJSON_ConfigProblemCodesMatchTestkit(t *testing.T) {
	for code, want := range map[string]string{
		config.ConfigPairProblemCode:                      testkit.StatusConfigProblemPair,
		availability.ConfigProblemVisibilityConfigMissing: testkit.StatusConfigProblemVisibilityConfigMissing,
	} {
		if code != want {
			t.Fatalf("config_problem code %q has testkit spelling %q", code, want)
		}
	}
}

// Connector health block (SR-14.3). The block is the omitempty
// `connectors` list, built by AggregateConnectors from the enabled
// instances' health records; it appears only in a connector deployment
// with an enabled instance.

// serConnectorCycleAt is the fixed last-successful-cycle instant the
// block tests record.
var serConnectorCycleAt = time.Date(2026, 10, 5, 9, 30, 15, 0, time.UTC)

// serConnectorStatus applies AggregateConnectors to a connector
// deployment's status with both paths up, judging records at a time just
// after serConnectorCycleAt.
func serConnectorStatus(records ...availability.ConnectorHealthRecord) availability.Status {
	up := availability.PathStatus{State: availability.StateOperational}
	base := availability.Status{Query: up, Ingest: up, Mode: availability.ModeEnforced}
	return availability.AggregateConnectors(base, availability.ConnectorProbeResult{
		Records: records,
		Now:     serConnectorCycleAt.Add(time.Minute),
	})
}

// TestStatusJSON_ConnectorHealthBlockShape pins each entry shape of the
// block: its key set (testkit), name, state, the line only for a
// malformed_source state that carries one, and the last successful
// cycle as UTC. The status carries the testkit top-level key set and
// round-trips through JSON; all entries together keep their name order.
func TestStatusJSON_ConnectorHealthBlockShape(t *testing.T) {
	malformed := string(ingest.ClassMalformedSource)
	elsewhere := time.FixedZone("UTC+2", 2*60*60)
	withLine := func(keys []string) []string {
		return append(append([]string(nil), keys...), testkit.ConnectorFieldLine)
	}
	cases := []struct {
		name     string
		rec      availability.ConnectorHealthRecord
		wantKeys []string
		// wantLine is the line the entry must carry, 0 for no line key.
		wantLine int
	}{
		{
			name:     "ok",
			rec:      availability.ConnectorHealthRecord{Recorded: true, State: availability.ConnectorStateOK, LastSuccessfulCycleAt: serConnectorCycleAt},
			wantKeys: testkit.ConnectorKeysSucceeded,
		},
		{
			name:     "backfilling",
			rec:      availability.ConnectorHealthRecord{Recorded: true, State: availability.ConnectorStateBackfilling, LastSuccessfulCycleAt: serConnectorCycleAt},
			wantKeys: testkit.ConnectorKeysSucceeded,
		},
		{
			name:     "malformed_source_with_line_after_success",
			rec:      availability.ConnectorHealthRecord{Recorded: true, State: malformed, Line: 7, LastSuccessfulCycleAt: serConnectorCycleAt},
			wantKeys: testkit.ConnectorKeysMalformedLine,
			wantLine: 7,
		},
		{
			name:     "malformed_source_with_line_never_succeeded",
			rec:      availability.ConnectorHealthRecord{Recorded: true, State: malformed, Line: 1},
			wantKeys: withLine(testkit.ConnectorKeysNeverSucceeded),
			wantLine: 1,
		},
		{
			// The recorded detail carried no line.
			name:     "malformed_source_without_line",
			rec:      availability.ConnectorHealthRecord{Recorded: true, State: malformed, LastSuccessfulCycleAt: serConnectorCycleAt},
			wantKeys: testkit.ConnectorKeysSucceeded,
		},
		{
			// A line on any other state is never shown.
			name:     "other_error_class_line_dropped",
			rec:      availability.ConnectorHealthRecord{Recorded: true, State: string(ingest.ClassSourceUnavailable), Line: 9, LastSuccessfulCycleAt: serConnectorCycleAt},
			wantKeys: testkit.ConnectorKeysSucceeded,
		},
		{
			name:     "auth_never_succeeded",
			rec:      availability.ConnectorHealthRecord{Recorded: true, State: string(ingest.ClassAuth)},
			wantKeys: testkit.ConnectorKeysNeverSucceeded,
		},
		{
			name:     "no_recorded_health",
			rec:      availability.ConnectorHealthRecord{},
			wantKeys: testkit.ConnectorKeysUnrecorded,
		},
		{
			// A success recorded in another zone is reported in UTC.
			name:     "last_success_recorded_in_another_zone",
			rec:      availability.ConnectorHealthRecord{Recorded: true, State: availability.ConnectorStateOK, LastSuccessfulCycleAt: serConnectorCycleAt.In(elsewhere)},
			wantKeys: testkit.ConnectorKeysSucceeded,
		},
	}
	var all []availability.ConnectorHealthRecord
	for i, tc := range cases {
		rec := tc.rec
		rec.Name = fmt.Sprintf("%s-%02d", testkit.ConnectorsInstanceWork, i)
		all = append(all, rec)
		t.Run(tc.name, func(t *testing.T) {
			s := serConnectorStatus(rec)
			raw, m := decode(t, s)
			assertKeySet(t, "Status", m, testkit.StatusTopLevelKeysConnectorHealth)
			block := mustList(t, "Status", m, testkit.StatusFieldConnectors)
			if len(block) != 1 {
				t.Fatalf("Status.%s has %d entries, want 1: raw=%s", testkit.StatusFieldConnectors, len(block), raw)
			}
			label := "Status." + testkit.StatusFieldConnectors + "[0]"
			e, ok := block[0].(map[string]any)
			if !ok {
				t.Fatalf("%s: want JSON object, got %T", label, block[0])
			}
			assertKeySet(t, label, e, tc.wantKeys)
			if got := mustString(t, label, e, testkit.ConnectorFieldName); got != rec.Name {
				t.Fatalf("%s.%s = %q, want %q", label, testkit.ConnectorFieldName, got, rec.Name)
			}
			if rec.Recorded {
				if got := mustString(t, label, e, testkit.ConnectorFieldState); got != rec.State {
					t.Fatalf("%s.%s = %q, want %q", label, testkit.ConnectorFieldState, got, rec.State)
				}
			}
			if tc.wantLine > 0 {
				if got, ok := e[testkit.ConnectorFieldLine].(float64); !ok || int(got) != tc.wantLine {
					t.Fatalf("%s.%s = %v, want the number %d", label, testkit.ConnectorFieldLine, e[testkit.ConnectorFieldLine], tc.wantLine)
				}
			}
			if !rec.LastSuccessfulCycleAt.IsZero() {
				want := serConnectorCycleAt.Format(time.RFC3339Nano)
				if got := mustString(t, label, e, testkit.ConnectorFieldLastSuccessfulCycleAt); got != want {
					t.Fatalf("%s.%s = %q, want %q (UTC)", label, testkit.ConnectorFieldLastSuccessfulCycleAt, got, want)
				}
			}
			assertStatusRoundTrips(t, s, raw)
		})
	}

	s := serConnectorStatus(all...)
	raw, m := decode(t, s)
	block := mustList(t, "Status", m, testkit.StatusFieldConnectors)
	if len(block) != len(all) {
		t.Fatalf("Status.%s has %d entries, want %d: raw=%s", testkit.StatusFieldConnectors, len(block), len(all), raw)
	}
	for i, rec := range all {
		e, _ := block[i].(map[string]any)
		if got, _ := e[testkit.ConnectorFieldName].(string); got != rec.Name {
			t.Fatalf("Status.%s[%d].%s = %q, want %q (record order)", testkit.StatusFieldConnectors, i, testkit.ConnectorFieldName, got, rec.Name)
		}
	}
	assertStatusRoundTrips(t, s, raw)
}

// assertStatusRoundTrips decodes raw back into a Status and requires it
// to equal s.
func assertStatusRoundTrips(t *testing.T, s availability.Status, raw string) {
	t.Helper()
	var back availability.Status
	if err := json.Unmarshal([]byte(raw), &back); err != nil {
		t.Fatalf("json.Unmarshal back into Status: %v", err)
	}
	if !reflect.DeepEqual(back, s) {
		t.Fatalf("Status did not round-trip\nwant: %+v\n got: %+v\nraw: %s", s, back, raw)
	}
}

// TestStatusJSON_ConnectorBlockAbsentWithoutEnabledInstance pins SR-17
// and the block's presence rule: with no health records (open mode, a
// connector deployment with no enabled instance, a config problem) or a
// failed health read, AggregateConnectors adds no `connectors` key, and
// with no records the JSON is byte-identical to the status it was given.
// An empty, non-nil block emits no key either.
func TestStatusJSON_ConnectorBlockAbsentWithoutEnabledInstance(t *testing.T) {
	up := availability.PathStatus{State: availability.StateOperational}
	tailDown := availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonTailDown}
	prog := availability.UpgradeProgress{InProgress: true, Done: 1, Total: 4}
	progDown := availability.PathStatus{State: availability.StateNotOperational, Reason: availability.FormatUpgradeReason(prog)}
	beat := supervisorBlockTime
	problem := configProblemOf(&config.ConnectorsConfigError{
		Path: config.ConnectorsConfigPath(t.TempDir()), Problem: config.ConnectorsConfigUnparsable, Line: 2,
	})
	cases := []struct {
		name     string
		in       availability.Status
		probeErr bool
		wantKeys []string
	}{
		{name: "open", in: availability.Status{Query: up, Ingest: tailDown}, wantKeys: testkit.StatusTopLevelKeysNoUpgrade},
		{
			name:     "open_upgrade",
			in:       availability.Status{Query: progDown, Ingest: progDown, Upgrade: &prog},
			wantKeys: testkit.StatusTopLevelKeysWithUpgrade,
		},
		{
			name:     "open_supervisor",
			in:       availability.Status{Query: up, Ingest: tailDown, Supervisor: &availability.SupervisorStatus{Heartbeat: availability.SupervisorRunning, LastHeartbeatAt: &beat}},
			wantKeys: testkit.StatusTopLevelKeysWithSupervisor,
		},
		{
			name:     "connector_deployment_no_enabled_instance",
			in:       availability.Status{Query: up, Ingest: up, Mode: availability.ModeEnforced},
			wantKeys: testkit.StatusTopLevelKeysConnectorDeployment,
		},
		{
			name:     "config_problem",
			in:       availability.Status{Query: up, Ingest: up, Mode: availability.ModeUndetermined, ConfigProblem: problem},
			wantKeys: testkit.StatusTopLevelKeysConfigProblem,
		},
		{
			name:     "health_read_failed",
			in:       availability.Status{Query: up, Ingest: up, Mode: availability.ModeEnforced},
			probeErr: true,
			wantKeys: testkit.StatusTopLevelKeysConnectorDeployment,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := availability.ConnectorProbeResult{Now: serConnectorCycleAt}
			if tc.probeErr {
				r.Err = errSentinel("health read failed")
			}
			s := availability.AggregateConnectors(tc.in, r)
			raw, m := decode(t, s)
			assertKeySet(t, "Status", m, tc.wantKeys)
			if strings.Contains(raw, `"`+testkit.StatusFieldConnectors+`"`) {
				t.Fatalf("Status without an enabled instance's health emits %q: raw=%s", testkit.StatusFieldConnectors, raw)
			}
			if !tc.probeErr {
				before, _ := decode(t, tc.in)
				if raw != before {
					t.Fatalf("AggregateConnectors with no records changed the JSON\nbefore: %s\n after: %s", before, raw)
				}
			}
			assertStatusRoundTrips(t, s, raw)
		})
	}

	empty := availability.Status{Query: up, Ingest: up, Mode: availability.ModeEnforced, Connectors: []availability.ConnectorStatus{}}
	raw, m := decode(t, empty)
	assertKeySet(t, "Status(empty block)", m, testkit.StatusTopLevelKeysConnectorDeployment)
	if strings.Contains(raw, `"`+testkit.StatusFieldConnectors+`"`) {
		t.Fatalf("an empty block must elide the %q key: raw=%s", testkit.StatusFieldConnectors, raw)
	}
}

// TestStatusJSON_ConnectorJSONTagsAndWireValuesMatchTestkit guards the
// testkit spellings against the production ones: Status's block tag and
// ConnectorStatus's json tags are exactly the testkit field constants
// (so an entry has no field that could carry a conversation or the free
// detail), the ok / backfilling / auth states are the values the cycle
// runner records, and the connector reasons are the testkit texts.
func TestStatusJSON_ConnectorJSONTagsAndWireValuesMatchTestkit(t *testing.T) {
	field, ok := reflect.TypeOf(availability.Status{}).FieldByName("Connectors")
	if !ok {
		t.Fatalf("availability.Status has no Connectors field")
	}
	if got := strings.Split(field.Tag.Get("json"), ",")[0]; got != testkit.StatusFieldConnectors {
		t.Fatalf("Status.Connectors json key = %q, want %q", got, testkit.StatusFieldConnectors)
	}
	var got []string
	typ := reflect.TypeOf(availability.ConnectorStatus{})
	for i := 0; i < typ.NumField(); i++ {
		got = append(got, strings.Split(typ.Field(i).Tag.Get("json"), ",")[0])
	}
	want := []string{
		testkit.ConnectorFieldName,
		testkit.ConnectorFieldState,
		testkit.ConnectorFieldLine,
		testkit.ConnectorFieldLastSuccessfulCycleAt,
	}
	sort.Strings(got)
	sort.Strings(want)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("ConnectorStatus json keys = %v, want %v", got, want)
	}

	for _, c := range []struct{ name, availability, recorded, testkit string }{
		{"ok", availability.ConnectorStateOK, core.ConnectorStateOK, testkit.ConnectorStateOK},
		{"backfilling", availability.ConnectorStateBackfilling, core.ConnectorStateBackfilling, testkit.ConnectorStateBackfilling},
		{"auth", availability.ConnectorStateAuth, string(ingest.ClassAuth), string(ingest.ClassAuth)},
	} {
		if c.availability != c.recorded || c.availability != c.testkit {
			t.Fatalf("state %s: availability %q, recorded %q, testkit %q", c.name, c.availability, c.recorded, c.testkit)
		}
	}

	name := testkit.ConnectorsInstanceWork
	for _, c := range []struct{ name, got, want string }{
		{"auth", availability.FormatConnectorAuthReason(name), testkit.ConnectorReasonAuth(name)},
		{"stale_unrecorded", availability.FormatConnectorStaleReason(name, ""), testkit.ConnectorReasonStale(name, "")},
		{"stale_with_state", availability.FormatConnectorStaleReason(name, string(ingest.ClassMalformedSource)), testkit.ConnectorReasonStale(name, string(ingest.ClassMalformedSource))},
		{"health_unavailable", availability.ReasonConnectorHealthUnavailable, testkit.ConnectorReasonHealthUnavailable},
	} {
		if c.got != c.want {
			t.Fatalf("reason %s = %q, testkit %q", c.name, c.got, c.want)
		}
	}
}
