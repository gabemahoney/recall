package availability_test

// Shared status-struct serialization tests. The two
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
//   - Catch-Up omission, full/withheld forms, integer zero counts and
//     shared field order, including a reused object's redacted decode.
//   - Supervisor block presence only when set, its key sets
//     per verdict and per child (sidecar children, serve's
//     degraded-start keys, the embedder's selected device and the
//     chunker's device mode, alone on the CPU and with its device in a
//     GPU mode, included), and its wire values, including the four device
//     not_started reasons, the three chunker device reasons and the
//     device modes.
//   - Deployment fields: the `mode`,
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
//   - Connector health block: a connector deployment's
//     status, built from health records through AggregateConnectors,
//     emits the `connectors` block with the testkit key set for each
//     entry shape (the `line` key only for a malformed_source entry with
//     a line, the last successful cycle in UTC, the DM-list warning with
//     its count and poster IDs only when a bot is excluded); the block
//     is absent, and the JSON byte-identical to the status without it,
//     when there is no enabled instance, in open mode, under a config
//     problem and when the health read fails; such statuses round-trip
//     through JSON; the json tags and wire values match the testkit
//     constants. Which records make the ingest path not operational is
//     the aggregator tests' concern.
//   - Caller-scoped blocks: the `caller` block's key set per
//     state (the state alone, or an accepted caller's poster part, with
//     the warning only at zero visible conversations and a null name when
//     it has none); the `conversations` rows' key sets (every non-lag
//     column always present, null when unknown, and the admin-only `lag`
//     absent from non-admin rows, present with a value or present and
//     null for admin), each surviving a JSON round trip; the redacted
//     upgrade object (the in-progress flag alone, no done or total key)
//     beside the full one, zeros included; no caller-scoped key in a
//     status without the blocks (open mode); the json tags and wire
//     values match the testkit constants. Which audience gets which
//     block is core's status tests' concern.
//   - Served-modes element: a degraded connector
//     deployment's `query_modes_served` key per caller tier, with the
//     testkit degraded key sets and browse and lexical in that order,
//     each status round-tripping; no key (byte-identical JSON, an empty
//     element included) in a status without it; the embedder-only fact
//     never serialized; the json tag, the mode wire values and the
//     degraded list match the testkit constants and core's rule. Which
//     deployment and outage get the element is core's status tests'
// concern.
//   - Topic block: the `topics` key only when the block is set;
//     an owner's form carries exactly the five owner keys and admin's
//     exactly the three admin keys (no `reembed_phase`), every figure a
//     JSON integer, zeros present, neither form ever carrying the
//     other's keys; both forms round-trip, an all-zero one included; the
//     json tags match the testkit constants. Which audience gets which
//     form is core's status tests' concern.
//
// No inline JSON literals appear in test bodies — every expected field
// name, enum value, and key set is a testkit constant. If the wire
// contract changes, the diff lives in one place (testkit/status_shapes.go)
// rather than across each binding surface's own test files.

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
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
// shape with the chunker reason (the chunker and the ingest source
// gate ingest only).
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

// TestStatusJSON_IngestDown_NoIngestSourceReason exercises the second
// ingest-only reason branch so the (chunker vs ingest source)
// alternative surfaces under the same shape assertion.
func TestStatusJSON_IngestDown_NoIngestSourceReason(t *testing.T) {
	s := availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
	}
	_, m := decode(t, s)
	assertKeySet(t, "Status", m, testkit.StatusTopLevelKeysNoUpgrade)
	assertPathDown(t, "Status."+testkit.StatusFieldIngest, mustPath(t, "Status", m, testkit.StatusFieldIngest), availability.ReasonNoIngestSource)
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

// TestStatusJSON_BothDown_EmbedderQueryChunkerIngest exercises the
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
// with a Total>0 (the upgrade has counted the work). The upgrade sub-object
// carries all three keys, in_progress==true, done/total match the
// input, and the reason string on each path is exactly
// FormatUpgradeReason of the same UpgradeProgress. Precedence: an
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

// TestStatusJSON_UpgradeInProgress_TotalZero exercises the "not yet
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
			availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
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

// Supervisor block. The block is the omitempty `supervisor`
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
		Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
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
	migOne := 1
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
			// The chunker on the CPU: device_mode cpu and no device; the
			// embedder on its GPU carries no device_mode.
			name: "chunker_device_mode_cpu",
			block: availability.SupervisorStatus{
				Heartbeat:       availability.SupervisorRunning,
				LastHeartbeatAt: &beat,
				Children: []availability.SupervisorChild{
					{Name: supervise.ChildChunker, State: testkit.SupervisorChildRunning, DeviceMode: testkit.SupervisorDeviceModeCPU},
					{
						Name:   supervise.ChildEmbedder,
						State:  testkit.SupervisorChildRunning,
						Device: &availability.SupervisorChildDevice{UUID: testkit.SupervisorFixtureGPUDevice},
					},
				},
			},
			wantVerdict: testkit.SupervisorHeartbeatRunning,
			wantKeys:    testkit.SupervisorKeysWithChildren,
		},
		{
			// The chunker on a MIG device of its own (dedicated) after a
			// relaunch: device_mode and the device object together.
			name: "chunker_device_mode_dedicated_mig",
			block: availability.SupervisorStatus{
				Heartbeat:       availability.SupervisorRunning,
				LastHeartbeatAt: &beat,
				Children: []availability.SupervisorChild{
					{
						Name:             supervise.ChildChunker,
						State:            testkit.SupervisorChildRunning,
						RestartsLastHour: 1,
						LastExit:         &availability.SupervisorChildExit{At: beat.Add(-time.Minute), Code: &code, Description: "exit status 1"},
						DeviceMode:       testkit.SupervisorDeviceModeDedicated,
						Device:           &availability.SupervisorChildDevice{UUID: testkit.SupervisorFixtureChunkerDevice, MIGDeviceIndex: &migOne},
					},
					{
						Name:   supervise.ChildEmbedder,
						State:  testkit.SupervisorChildRunning,
						Device: &availability.SupervisorChildDevice{UUID: testkit.SupervisorFixtureMIGDevice, MIGDeviceIndex: &migZero},
					},
				},
			},
			wantVerdict: testkit.SupervisorHeartbeatRunning,
			wantKeys:    testkit.SupervisorKeysWithChildren,
		},
		{
			name: "chunker_device_mode_shared_gpu",
			block: availability.SupervisorStatus{
				Heartbeat:       availability.SupervisorRunning,
				LastHeartbeatAt: &beat,
				Children: []availability.SupervisorChild{
					{
						Name:       supervise.ChildChunker,
						State:      testkit.SupervisorChildWaiting,
						DeviceMode: testkit.SupervisorDeviceModeShared,
						Device:     &availability.SupervisorChildDevice{UUID: testkit.SupervisorFixtureGPUDevice},
					},
					{
						Name:   supervise.ChildEmbedder,
						State:  testkit.SupervisorChildRunning,
						Device: &availability.SupervisorChildDevice{UUID: testkit.SupervisorFixtureGPUDevice},
					},
				},
			},
			wantVerdict: testkit.SupervisorHeartbeatRunning,
			wantKeys:    testkit.SupervisorKeysWithChildren,
		},
		{
			// No device could be used for a GPU-mode chunker: not_started
			// with its reason, neither device_mode nor device; serve
			// degraded without it.
			name: "chunker_device_refused",
			block: availability.SupervisorStatus{
				Heartbeat:       availability.SupervisorRunning,
				LastHeartbeatAt: &beat,
				Children: []availability.SupervisorChild{
					{
						Name:    supervise.ChildChunker,
						State:   testkit.SupervisorChildNotStarted,
						Reason:  testkit.SupervisorReasonChunkerDeviceNoneSpare,
						Backoff: &availability.SupervisorChildBackoff{Delay: "1s", NextAttempt: beat.Add(time.Second)},
					},
					{
						Name:            supervise.ChildServe,
						State:           testkit.SupervisorChildRunning,
						StartedDegraded: true,
						MissingSidecars: []string{supervise.ChildChunker},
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
				Ingest:     availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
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
				switch {
				case want.DeviceMode != "" && want.Device != nil:
					keys = append([]string(nil), testkit.SupervisorChildKeysGPUChunker...)
				case want.DeviceMode != "":
					keys = append([]string(nil), testkit.SupervisorChildKeysCPUChunker...)
				case want.Device != nil:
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
				if want.DeviceMode != "" {
					if got := mustString(t, cl, c, testkit.SupervisorChildFieldDeviceMode); got != want.DeviceMode {
						t.Fatalf("%s.%s = %q, want %q", cl, testkit.SupervisorChildFieldDeviceMode, got, want.DeviceMode)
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
		testkit.SupervisorChildOff:          true,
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
	chunkerReasons := map[string]string{
		supervise.ReasonChunkerDeviceOverrideNotListed: testkit.SupervisorReasonChunkerDeviceOverrideNotListed,
		supervise.ReasonChunkerDeviceOverlapsEmbedder:  testkit.SupervisorReasonChunkerDeviceOverlapsEmbedder,
		supervise.ReasonChunkerDeviceNoneSpare:         testkit.SupervisorReasonChunkerDeviceNoneSpare,
	}
	if len(chunkerReasons) != len(testkit.SupervisorChunkerDeviceReasons) {
		t.Fatalf("supervise has %d distinct chunker device reasons, testkit lists %d", len(chunkerReasons), len(testkit.SupervisorChunkerDeviceReasons))
	}
	for got, want := range chunkerReasons {
		if got != want {
			t.Fatalf("supervise chunker device reason %q, want the status text %q", got, want)
		}
		if _, dup := reasons[got]; dup {
			t.Fatalf("chunker device reason %q is also an embedder device reason; status could not tell them apart", got)
		}
	}
	modes := config.ChunkerDeviceModes()
	if len(modes) != len(testkit.SupervisorDeviceModes) {
		t.Fatalf("config has %d chunker device modes, testkit lists %d", len(modes), len(testkit.SupervisorDeviceModes))
	}
	for i, m := range modes {
		if string(m) != testkit.SupervisorDeviceModes[i] {
			t.Fatalf("chunker device mode %d is %q, want the status text %q", i, m, testkit.SupervisorDeviceModes[i])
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
		DeviceMode:       testkit.SupervisorDeviceModeShared,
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
		testkit.SupervisorChildFieldDeviceMode,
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

// Deployment fields. Mode, ModeWarnings and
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

// Connector health block. The block is the omitempty
// `connectors` list, built by AggregateConnectors from the enabled
// instances' health records; it appears only in a connector deployment
// with an enabled instance.

// serConnectorCycleAt is the fixed last-successful-cycle instant the
// block tests record.
var serConnectorCycleAt = time.Date(2026, 10, 5, 9, 30, 15, 0, time.UTC)

// serDMListExcluded are the poster IDs behind the DM-list warning the
// block tests record, ascending as the store reads them.
var serDMListExcluded = []string{
	testkit.JSONLPosterID(testkit.JSONLBotOne), testkit.JSONLPosterID(testkit.JSONLBotTwo),
}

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
// malformed_source state that carries one, the last successful cycle as
// UTC, and the DM-list warning only for a record with at least
// one excluded poster ID, carrying the count and the IDs in record order
// (the IDs are withheld from non-admin callers by core's scoping, not
// here). The status carries the testkit top-level key set and
// round-trips through JSON; all entries together keep their name order.
func TestStatusJSON_ConnectorHealthBlockShape(t *testing.T) {
	malformed := string(ingest.ClassMalformedSource)
	elsewhere := time.FixedZone("UTC+2", 2*60*60)
	credentials := []availability.ConnectorCredentialStatus{
		{Key: testkit.SecretsTokenKeyOther, RequestCounts: []availability.ConnectorRequestCount{
			{Method: "test.history", Last60Minutes: 7, BusiestMinute: 3},
			{Method: "test.members", Last60Minutes: 2, BusiestMinute: 1},
		}},
		{Key: testkit.SecretsUnusedKey, RequestCounts: []availability.ConnectorRequestCount{}},
		{Key: testkit.SecretsTokenKey, RequestCounts: []availability.ConnectorRequestCount{
			{Method: "test.history", Last60Minutes: 11, BusiestMinute: 5},
		}},
	}
	credentialRecord := func(recorded bool) availability.ConnectorHealthRecord {
		r := availability.ConnectorHealthRecord{
			CutoverPurge:  &availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStatePending},
			Credentials:   &credentials,
			ThreadHorizon: testkit.ConnectorsSlackThreadHorizon, ThreadRereadWindow: testkit.ConnectorsSlackRereadWindow,
			RescanWindow: testkit.ConnectorsSlackRescanWindow, RescanPeriod: testkit.ConnectorsSlackRescanPeriod,
		}
		if recorded {
			r.Recorded, r.State, r.LastSuccessfulCycleAt = true, availability.ConnectorStateOK, serConnectorCycleAt
		}
		return r
	}
	withLine := func(keys []string) []string {
		return append(append([]string(nil), keys...), testkit.ConnectorFieldLine)
	}
	type connectorShapeCase struct {
		name     string
		rec      availability.ConnectorHealthRecord
		wantKeys []string
		// wantLine is the line the entry must carry, 0 for no line key.
		wantLine int
		// wantWarning are the poster IDs the entry's DM-list warning
		// must carry, nil for no warning key.
		wantWarning   []string
		wantPurgeKeys []string
	}
	cases := []connectorShapeCase{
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
			name:     "tenant_without_health_or_credentials",
			rec:      availability.ConnectorHealthRecord{TenantID: testkit.StatusTenantID},
			wantKeys: testkit.ConnectorKeysUnrecordedTenantAdmin,
		},
		{
			name:     "tenant_with_health_without_credentials",
			rec:      availability.ConnectorHealthRecord{Recorded: true, State: availability.ConnectorStateOK, LastSuccessfulCycleAt: serConnectorCycleAt, TenantID: testkit.StatusTenantOther},
			wantKeys: testkit.ConnectorKeysSucceededTenantAdmin,
		},
		{
			name:          "admin_credentials_with_recorded_health",
			rec:           credentialRecord(true),
			wantKeys:      testkit.ConnectorKeysSlackSucceededAdmin,
			wantPurgeKeys: testkit.CutoverPurgeKeysPending,
		},
		{
			name:          "admin_credentials_without_recorded_health",
			rec:           credentialRecord(false),
			wantKeys:      testkit.ConnectorKeysSlackUnrecordedAdmin,
			wantPurgeKeys: testkit.CutoverPurgeKeysPending,
		},
		{
			// A success recorded in another zone is reported in UTC.
			name:     "last_success_recorded_in_another_zone",
			rec:      availability.ConnectorHealthRecord{Recorded: true, State: availability.ConnectorStateOK, LastSuccessfulCycleAt: serConnectorCycleAt.In(elsewhere)},
			wantKeys: testkit.ConnectorKeysSucceeded,
		},
		{
			name: "dm_list_warning",
			rec: availability.ConnectorHealthRecord{Recorded: true, State: availability.ConnectorStateOK, LastSuccessfulCycleAt: serConnectorCycleAt,
				DMListExcluded: &serDMListExcluded},
			wantKeys:    testkit.StatusKeysWith(testkit.ConnectorKeysSucceeded, testkit.ConnectorFieldDMListWarning),
			wantWarning: serDMListExcluded,
		},
		{
			// No excluded bot, no warning: the entry is as before.
			name: "dm_list_excluded_empty",
			rec: availability.ConnectorHealthRecord{Recorded: true, State: availability.ConnectorStateOK, LastSuccessfulCycleAt: serConnectorCycleAt,
				DMListExcluded: &[]string{}},
			wantKeys: testkit.ConnectorKeysSucceeded,
		},
	}
	for _, purge := range []struct {
		name  string
		value availability.ConnectorCutoverPurgeStatus
		keys  []string
	}{
		{"pending", availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStatePending}, testkit.CutoverPurgeKeysPending},
		{"refused", availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStatePending, Note: "would delete all 3 stored conversations; check the Readers' workspace"}, testkit.CutoverPurgeKeysRefusedPending},
		{"running", availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStateRunning, Conversations: new(int64(3))}, testkit.CutoverPurgeKeysRunning},
		{"done", availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStateDone, Conversations: new(int64(3)), CompletedAt: &serConnectorCycleAt}, testkit.CutoverPurgeKeysDone},
		{"done_zero", availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStateDone, Conversations: new(int64(0)), CompletedAt: &serConnectorCycleAt}, testkit.CutoverPurgeKeysDone},
	} {
		cases = append(cases, connectorShapeCase{
			name:          "purge_" + purge.name + "_without_health",
			rec:           availability.ConnectorHealthRecord{CutoverPurge: &purge.value},
			wantKeys:      testkit.ConnectorKeysWithCutoverPurge(testkit.ConnectorKeysUnrecorded),
			wantPurgeKeys: purge.keys,
		})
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
			if rec.CutoverPurge != nil {
				p, ok := e[testkit.ConnectorFieldCutoverPurge].(map[string]any)
				if !ok {
					t.Fatalf("%s purge is %T, want object", label, e[testkit.ConnectorFieldCutoverPurge])
				}
				assertKeySet(t, label+".cutover_purge", p, tc.wantPurgeKeys)
				want := rec.CutoverPurge
				if p[testkit.CutoverPurgeFieldState] != want.State {
					t.Fatalf("purge state = %v, want %q", p[testkit.CutoverPurgeFieldState], want.State)
				}
				if want.Note != "" && p[testkit.CutoverPurgeFieldNote] != want.Note {
					t.Fatalf("purge note = %v, want %q", p[testkit.CutoverPurgeFieldNote], want.Note)
				}
				if want.Conversations != nil && p[testkit.CutoverPurgeFieldConversations] != float64(*want.Conversations) {
					t.Fatalf("purge conversations = %v, want %d", p[testkit.CutoverPurgeFieldConversations], *want.Conversations)
				}
				if want.CompletedAt != nil && p[testkit.CutoverPurgeFieldCompletedAt] != want.CompletedAt.Format(time.RFC3339Nano) {
					t.Fatalf("purge completion = %v, want %v", p[testkit.CutoverPurgeFieldCompletedAt], want.CompletedAt)
				}
			}
			if rec.TenantID != "" && mustString(t, label, e, testkit.ConnectorFieldTenantID) != rec.TenantID {
				t.Fatalf("%s: Tenant did not survive aggregation", label)
			}
			if _, legacy := e[testkit.ConnectorFieldRequestCounts]; legacy {
				t.Fatalf("%s has retired instance request_counts: %s", label, raw)
			}
			if rec.Credentials != nil {
				cs := mustList(t, label, e, testkit.ConnectorFieldCredentials)
				if len(cs) != len(*rec.Credentials) {
					t.Fatalf("%s Credentials length = %d, want %d", label, len(cs), len(*rec.Credentials))
				}
				for j, want := range *rec.Credentials {
					cl := fmt.Sprintf("%s.%s[%d]", label, testkit.ConnectorFieldCredentials, j)
					credential, ok := cs[j].(map[string]any)
					if !ok {
						t.Fatalf("%s is %T, want object", cl, cs[j])
					}
					assertKeySet(t, cl, credential, testkit.CredentialKeys)
					if key := mustString(t, cl, credential, testkit.CredentialFieldKey); key != want.Key {
						t.Fatalf("%s key = %q, want %q in configuration order", cl, key, want.Key)
					}
					counts := mustList(t, cl, credential, testkit.CredentialFieldRequestCounts)
					if len(counts) != len(want.RequestCounts) {
						t.Fatalf("%s counts length = %d, want %d", cl, len(counts), len(want.RequestCounts))
					}
					for k, wantCount := range want.RequestCounts {
						countLabel := fmt.Sprintf("%s.%s[%d]", cl, testkit.CredentialFieldRequestCounts, k)
						count, ok := counts[k].(map[string]any)
						if !ok {
							t.Fatalf("%s is %T, want object", countLabel, counts[k])
						}
						assertKeySet(t, countLabel, count, testkit.RequestCountKeys)
						if count[testkit.RequestCountFieldMethod] != wantCount.Method || count[testkit.RequestCountFieldLast60Minutes] != float64(wantCount.Last60Minutes) || count[testkit.RequestCountFieldBusiestMinute] != float64(wantCount.BusiestMinute) {
							t.Fatalf("%s = %v, want %+v", countLabel, count, wantCount)
						}
					}
				}
			}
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
			if tc.wantWarning != nil {
				w, ok := e[testkit.ConnectorFieldDMListWarning].(map[string]any)
				if !ok {
					t.Fatalf("%s.%s: want JSON object, got %T", label, testkit.ConnectorFieldDMListWarning, e[testkit.ConnectorFieldDMListWarning])
				}
				wl := label + "." + testkit.ConnectorFieldDMListWarning
				assertKeySet(t, wl, w, testkit.DMListWarningKeysAdmin)
				if got, ok := w[testkit.DMListWarningFieldBotCount].(float64); !ok || int(got) != len(tc.wantWarning) {
					t.Fatalf("%s.%s = %v, want the number %d", wl, testkit.DMListWarningFieldBotCount, w[testkit.DMListWarningFieldBotCount], len(tc.wantWarning))
				}
				ids := mustList(t, wl, w, testkit.DMListWarningFieldPosterIDs)
				if fmt.Sprint(ids) != fmt.Sprint(tc.wantWarning) {
					t.Fatalf("%s.%s = %v, want %v", wl, testkit.DMListWarningFieldPosterIDs, ids, tc.wantWarning)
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

// TestStatusJSON_ConnectorBlockAbsentWithoutEnabledInstance pins the
// block's presence rule: with no health records (open mode, a
// connector deployment with no enabled instance, a config problem) or a
// failed health read, AggregateConnectors adds no `connectors` key, and
// with no records the JSON is byte-identical to the status it was given.
// An empty, non-nil block emits no key either.
func TestStatusJSON_ConnectorBlockAbsentWithoutEnabledInstance(t *testing.T) {
	up := availability.PathStatus{State: availability.StateOperational}
	noSource := availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource}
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
		{name: "open", in: availability.Status{Query: up, Ingest: noSource}, wantKeys: testkit.StatusTopLevelKeysNoUpgrade},
		{
			name:     "open_upgrade",
			in:       availability.Status{Query: progDown, Ingest: progDown, Upgrade: &prog},
			wantKeys: testkit.StatusTopLevelKeysWithUpgrade,
		},
		{
			name:     "open_supervisor",
			in:       availability.Status{Query: up, Ingest: noSource, Supervisor: &availability.SupervisorStatus{Heartbeat: availability.SupervisorRunning, LastHeartbeatAt: &beat}},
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
// ConnectorStatus's, ConnectorRequestCount's and ConnectorDMListWarning's
// json tags are exactly the testkit field constants (so an entry has no
// field that could carry a conversation or the free detail, and a warning
// whose poster IDs are withheld serializes as the count alone), the ok /
// backfilling / auth states are the values the cycle runner records, and
// the connector reasons are the testkit texts.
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
		testkit.ConnectorFieldRateLimited,
		testkit.ConnectorFieldThreadHorizon,
		testkit.ConnectorFieldThreadRereadWindow,
		testkit.ConnectorFieldRescanWindow,
		testkit.ConnectorFieldRescanPeriod,
		testkit.ConnectorFieldCredentials,
		testkit.ConnectorFieldCredentialCount,
		testkit.ConnectorFieldCredentialsFailing,
		testkit.ConnectorFieldTenantID,
		testkit.ConnectorFieldDMListWarning,
		testkit.ConnectorFieldCutoverPurge,
	}
	sort.Strings(got)
	sort.Strings(want)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("ConnectorStatus json keys = %v, want %v", got, want)
	}
	got = nil
	typ = reflect.TypeOf(availability.ConnectorCutoverPurgeStatus{})
	for i := 0; i < typ.NumField(); i++ {
		got = append(got, strings.Split(typ.Field(i).Tag.Get("json"), ",")[0])
	}
	want = testkit.StatusKeysWith(testkit.CutoverPurgeKeysDone, testkit.CutoverPurgeFieldNote)
	sort.Strings(got)
	sort.Strings(want)
	if !slices.Equal(got, want) {
		t.Fatalf("ConnectorCutoverPurgeStatus json keys = %v, want %v", got, want)
	}
	got = nil
	typ = reflect.TypeOf(availability.ConnectorCredentialStatus{})
	for i := 0; i < typ.NumField(); i++ {
		got = append(got, strings.Split(typ.Field(i).Tag.Get("json"), ",")[0])
	}
	want = append([]string(nil), testkit.CredentialDetailKeys...)
	sort.Strings(got)
	sort.Strings(want)
	if !slices.Equal(got, want) {
		t.Fatalf("ConnectorCredentialStatus json keys = %v, want %v", got, want)
	}
	// The DM-list warning carries the count and the poster IDs, nothing
	// else; with the IDs withheld (every audience but admin) its JSON is
	// the count alone.
	got = nil
	typ = reflect.TypeOf(availability.ConnectorDMListWarning{})
	for i := 0; i < typ.NumField(); i++ {
		got = append(got, strings.Split(typ.Field(i).Tag.Get("json"), ",")[0])
	}
	want = append([]string(nil), testkit.DMListWarningKeysAdmin...)
	sort.Strings(got)
	sort.Strings(want)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("ConnectorDMListWarning json keys = %v, want %v", got, want)
	}
	for _, c := range []struct {
		name string
		w    availability.ConnectorDMListWarning
		want []string
	}{
		{"admin", availability.ConnectorDMListWarning{BotCount: len(serDMListExcluded), PosterIDs: serDMListExcluded}, testkit.DMListWarningKeysAdmin},
		{"every other caller", availability.ConnectorDMListWarning{BotCount: len(serDMListExcluded)}, testkit.DMListWarningKeys},
	} {
		b, err := json.Marshal(c.w)
		if err != nil {
			t.Fatalf("marshal %s DM-list warning: %v", c.name, err)
		}
		var m map[string]any
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatalf("decode %s DM-list warning: %v", c.name, err)
		}
		assertKeySet(t, c.name+" DM-list warning", m, c.want)
	}
	// A request-count entry carries the method and its two figures,
	// never a conversation.
	got = nil
	typ = reflect.TypeOf(availability.ConnectorRequestCount{})
	for i := 0; i < typ.NumField(); i++ {
		got = append(got, strings.Split(typ.Field(i).Tag.Get("json"), ",")[0])
	}
	want = append([]string(nil), testkit.RequestCountKeys...)
	sort.Strings(got)
	sort.Strings(want)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("ConnectorRequestCount json keys = %v, want %v", got, want)
	}

	for _, c := range []struct{ name, availability, recorded, testkit string }{
		{"ok", availability.ConnectorStateOK, core.ConnectorStateOK, testkit.ConnectorStateOK},
		{"backfilling", availability.ConnectorStateBackfilling, core.ConnectorStateBackfilling, testkit.ConnectorStateBackfilling},
		{"degraded", availability.ConnectorStateDegraded, core.ConnectorStateDegraded, testkit.ConnectorStateDegraded},
		{"auth", availability.ConnectorStateAuth, string(ingest.ClassAuth), string(ingest.ClassAuth)},
	} {
		if c.availability != c.recorded || c.availability != c.testkit {
			t.Fatalf("state %s: availability %q, recorded %q, testkit %q", c.name, c.availability, c.recorded, c.testkit)
		}
	}
	for _, c := range []struct {
		got  ingest.CredentialState
		want string
	}{
		{ingest.CredentialStateOK, testkit.CredentialStateOK},
		{ingest.CredentialStateRateLimited, testkit.CredentialStateRateLimited},
		{ingest.CredentialStateDuplicate, testkit.CredentialStateDuplicate},
		{ingest.CredentialStateAuth, testkit.CredentialStateAuth},
		{ingest.CredentialStateMissingScope, testkit.CredentialStateMissingScope},
		{ingest.CredentialStateTenantMismatch, testkit.CredentialStateTenantMismatch},
		{ingest.CredentialStateSourceUnavailable, testkit.CredentialStateSourceUnavailable},
		{ingest.CredentialStateMalformedSource, testkit.CredentialStateMalformedSource},
		{ingest.CredentialStateInternal, testkit.CredentialStateInternal},
	} {
		if string(c.got) != c.want {
			t.Errorf("Credential state = %q, testkit %q", c.got, c.want)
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

// The shared D-1 cases pin optional fields and numeric zero on raw JSON;
// the credential-free neighbour must retain precisely the old shape.
func TestStatusJSON_ConnectorCredentialReports(t *testing.T) {
	for _, f := range testkit.CredentialStatusFixtures() {
		for _, audience := range []struct {
			name            string
			admin, disabled bool
		}{
			{"admin", true, false}, {"non_admin", false, false}, {"disabled", false, true},
		} {
			t.Run(f.Name+"/"+audience.name, func(t *testing.T) {
				st := f.Status(audience.admin, audience.disabled)
				raw, m := decode(t, st)
				block := mustList(t, "Status", m, testkit.StatusFieldConnectors)
				home, work := block[0].(map[string]any), block[1].(map[string]any)
				assertKeySet(t, "JSONL", home, testkit.ConnectorKeysSucceeded)
				keys := testkit.StatusKeysWith(testkit.ConnectorKeysSucceeded, testkit.ConnectorKeysCredentialCounts...)
				if audience.admin {
					keys = testkit.ConnectorKeysWithTenant(testkit.StatusKeysWith(keys, testkit.ConnectorFieldCredentials))
				}
				assertKeySet(t, "Credential instance", work, keys)
				if work[testkit.ConnectorFieldCredentialCount] != float64(*f.Want.CredentialCount) || work[testkit.ConnectorFieldCredentialsFailing] != float64(*f.Want.CredentialsFailing) {
					t.Fatalf("aggregate counts lost or not numeric: %s", raw)
				}
				if audience.admin {
					if got := mustString(t, "connector", work, testkit.ConnectorFieldTenantID); got != testkit.StatusTenantID {
						t.Fatalf("Tenant = %q, want %q", got, testkit.StatusTenantID)
					}
					entries := mustList(t, "connector", work, testkit.ConnectorFieldCredentials)
					if len(entries) != len(f.DetailKeys) {
						t.Fatalf("%d Credential entries, want %d", len(entries), len(f.DetailKeys))
					}
					for i, entry := range entries {
						assertKeySet(t, "Credential", entry.(map[string]any), f.DetailKeys[i])
					}
				}
				assertStatusRoundTrips(t, st, raw)
			})
		}
	}
}

// Caller-scoped blocks. The cases below carry a caller block,
// conversation rows or a redacted upgrade object; every case above
// carries none, and their unchanged expectations pin that a status
// without them serializes exactly as before.

// scopedAt is the fixed instant the caller-scoped cases use.
var scopedAt = time.Date(2026, 10, 6, 8, 15, 30, 0, time.UTC)

// scopedRow returns a conversation row with every nullable column set:
// a failed last snapshot after an earlier complete success, a completed
// backfill with a sync error, and lag as given (nil: a non-admin row).
func scopedRow(lag *availability.ConversationLag) availability.ConversationStatus {
	name, class, snapClass := testkit.JSONLChannelOneName, string(ingest.ClassMalformedSource), string(ingest.ClassSourceUnavailable)
	complete := true
	age := int64(90)
	at := scopedAt
	return availability.ConversationStatus{
		Ref: testkit.JSONLConversationRef(testkit.JSONLChannelOne), Name: &name, Kind: string(ingest.ConversationPublicChannel),
		Snapshot: availability.ConversationSnapshot{
			Result: availability.SnapshotFailed, ErrorClass: &snapClass, LastAttemptAt: &at,
			LastSuccessfulAt: &at, Complete: &complete, AgeSeconds: &age,
		},
		Backfill: availability.BackfillComplete, LastSyncAt: &at, ErrorClass: &class,
		FetchedCount: 12, StoredCount: 11, Lag: lag,
	}
}

// scopedNullRow returns a never-snapshotted, never-synced row: every
// nullable column null.
func scopedNullRow(lag *availability.ConversationLag) availability.ConversationStatus {
	return availability.ConversationStatus{
		Ref: testkit.JSONLConversationRef(testkit.JSONLDM), Kind: string(ingest.ConversationDM),
		Snapshot: availability.ConversationSnapshot{Result: availability.SnapshotNever},
		Backfill: availability.BackfillInProgress, Lag: lag,
	}
}

// scopedStatus returns an enforced connector deployment's status with
// the admin-secret block, caller block c and rows.
func scopedStatus(c *availability.CallerStatus, rows ...availability.ConversationStatus) availability.Status {
	up := availability.PathStatus{State: availability.StateOperational}
	return availability.Status{
		Query: up, Ingest: up, Mode: availability.ModeEnforced,
		AdminSecret:   &availability.AdminSecretStatus{State: availability.AdminSecretPresent},
		Caller:        c,
		Conversations: rows,
	}
}

// acceptedCaller returns an accepted caller block seeing n
// conversations, named name (nil: no name), with the warning at zero.
func acceptedCaller(name *string, n int) *availability.CallerStatus {
	p := &availability.CallerPoster{PosterID: testkit.JSONLPosterID(testkit.JSONLBotOne), Name: name, VisibleConversations: n}
	if n == 0 {
		p.Warning = availability.ZeroVisibleConversationsWarning
	}
	return &availability.CallerStatus{State: availability.CallerAccepted, CallerPoster: p}
}

// TestStatusJSON_CallerBlockShape pins the caller block per state: the
// state alone for missing, not_recognized and admin; the poster part for
// an accepted caller, its name key present (null when it has none) and
// the warning only when it sees no conversation. The top-level set is
// the testkit tier set, and the status round-trips.
func TestStatusJSON_CallerBlockShape(t *testing.T) {
	name := testkit.JSONLBotOneName
	cases := []struct {
		name      string
		in        availability.Status
		wantTop   []string
		wantBlock []string
		wantState string
		wantName  any // the decoded name: string, or nil for null
	}{
		{
			name: "missing", in: scopedStatus(&availability.CallerStatus{State: availability.CallerMissing}),
			wantTop: testkit.StatusTopLevelKeysRefused, wantBlock: testkit.CallerKeysStateOnly, wantState: testkit.StatusCallerMissing,
		},
		{
			name: "not_recognized", in: scopedStatus(&availability.CallerStatus{State: availability.CallerNotRecognized}),
			wantTop: testkit.StatusTopLevelKeysRefused, wantBlock: testkit.CallerKeysStateOnly, wantState: testkit.StatusCallerNotRecognized,
		},
		{
			name: "admin", in: scopedStatus(&availability.CallerStatus{State: availability.CallerAdmin}, scopedRow(&availability.ConversationLag{})),
			wantTop: testkit.StatusTopLevelKeysAdmin, wantBlock: testkit.CallerKeysStateOnly, wantState: testkit.StatusCallerAdmin,
		},
		{
			name: "accepted", in: scopedStatus(acceptedCaller(&name, 1), scopedRow(nil)),
			wantTop: testkit.StatusTopLevelKeysAccepted, wantBlock: testkit.CallerKeysAccepted, wantState: testkit.StatusCallerAccepted,
			wantName: name,
		},
		{
			name: "accepted_no_name", in: scopedStatus(acceptedCaller(nil, 1), scopedRow(nil)),
			wantTop: testkit.StatusTopLevelKeysAccepted, wantBlock: testkit.CallerKeysAccepted, wantState: testkit.StatusCallerAccepted,
		},
		{
			name: "accepted_zero_visible", in: scopedStatus(acceptedCaller(&name, 0)),
			wantTop: testkit.StatusTopLevelKeysEveryCaller, wantBlock: testkit.CallerKeysAcceptedZeroVisible, wantState: testkit.StatusCallerAccepted,
			wantName: name,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, m := decode(t, tc.in)
			assertKeySet(t, "Status", m, tc.wantTop)
			c := mustPath(t, "Status", m, testkit.StatusFieldCaller)
			assertKeySet(t, "Status."+testkit.StatusFieldCaller, c, tc.wantBlock)
			if got := mustString(t, "Status."+testkit.StatusFieldCaller, c, testkit.CallerFieldState); got != tc.wantState {
				t.Fatalf("caller.%s = %q, want %q", testkit.CallerFieldState, got, tc.wantState)
			}
			if p := tc.in.Caller.CallerPoster; p != nil {
				if got := mustString(t, "caller", c, testkit.CallerFieldPosterID); got != p.PosterID {
					t.Fatalf("caller.%s = %q, want %q", testkit.CallerFieldPosterID, got, p.PosterID)
				}
				if got := c[testkit.CallerFieldName]; got != tc.wantName {
					t.Fatalf("caller.%s = %v, want %v", testkit.CallerFieldName, got, tc.wantName)
				}
				if got, _ := c[testkit.CallerFieldVisibleConversations].(float64); int(got) != p.VisibleConversations {
					t.Fatalf("caller.%s = %v, want %d", testkit.CallerFieldVisibleConversations, c[testkit.CallerFieldVisibleConversations], p.VisibleConversations)
				}
				if p.VisibleConversations == 0 {
					if got := mustString(t, "caller", c, testkit.CallerFieldWarning); got != testkit.StatusCallerZeroVisibleWarning {
						t.Fatalf("caller.%s = %q, want %q", testkit.CallerFieldWarning, got, testkit.StatusCallerZeroVisibleWarning)
					}
				}
			}
			assertStatusRoundTrips(t, tc.in, raw)
		})
	}
}

// TestStatusJSON_ConversationRowShape pins the row key sets: a
// non-admin row has every column but lag, nullable ones present as null
// when unknown; an admin row adds lag, a number of seconds or null when
// the conversation stores nothing. The snapshot object always has every
// key. Each status round-trips, a present null lag included.
func TestStatusJSON_ConversationRowShape(t *testing.T) {
	lag := int64(4_000_000_000)
	cases := []struct {
		name     string
		row      availability.ConversationStatus
		wantKeys []string
		wantLag  any // decoded lag when present: float64 seconds, or nil for null
	}{
		{name: "accepted_every_column_set", row: scopedRow(nil), wantKeys: testkit.ConversationKeysAccepted},
		{name: "accepted_every_nullable_null", row: scopedNullRow(nil), wantKeys: testkit.ConversationKeysAccepted},
		{
			name: "admin_lag_value_uncapped", row: scopedRow(&availability.ConversationLag{Seconds: &lag}),
			wantKeys: testkit.ConversationKeysAdmin, wantLag: float64(lag),
		},
		{name: "admin_lag_null_nothing_stored", row: scopedNullRow(&availability.ConversationLag{}), wantKeys: testkit.ConversationKeysAdmin},
	}
	nullable := []string{testkit.ConversationFieldName, testkit.ConversationFieldLastSyncAt, testkit.ConversationFieldErrorClass}
	snapNullable := []string{testkit.SnapshotFieldErrorClass, testkit.SnapshotFieldLastAttemptAt, testkit.SnapshotFieldLastSuccessfulAt,
		testkit.SnapshotFieldComplete, testkit.SnapshotFieldAgeSeconds}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := scopedStatus(&availability.CallerStatus{State: availability.CallerAdmin}, tc.row)
			raw, m := decode(t, in)
			rows := mustList(t, "Status", m, testkit.StatusFieldConversations)
			if len(rows) != 1 {
				t.Fatalf("%s: %d rows, want 1", testkit.StatusFieldConversations, len(rows))
			}
			row, ok := rows[0].(map[string]any)
			if !ok {
				t.Fatalf("%s[0] is %T, want an object", testkit.StatusFieldConversations, rows[0])
			}
			label := testkit.StatusFieldConversations + "[0]"
			assertKeySet(t, label, row, tc.wantKeys)
			snap := mustPath(t, label, row, testkit.ConversationFieldSnapshot)
			assertKeySet(t, label+"."+testkit.ConversationFieldSnapshot, snap, testkit.ConversationSnapshotKeys)
			if got := mustString(t, label, row, testkit.ConversationFieldRef); got != tc.row.Ref {
				t.Fatalf("%s.%s = %q, want %q", label, testkit.ConversationFieldRef, got, tc.row.Ref)
			}
			if got := mustString(t, label, snap, testkit.SnapshotFieldResult); got != tc.row.Snapshot.Result {
				t.Fatalf("%s.snapshot.%s = %q, want %q", label, testkit.SnapshotFieldResult, got, tc.row.Snapshot.Result)
			}
			if got := mustString(t, label, row, testkit.ConversationFieldBackfill); got != tc.row.Backfill {
				t.Fatalf("%s.%s = %q, want %q", label, testkit.ConversationFieldBackfill, got, tc.row.Backfill)
			}
			if got, _ := row[testkit.ConversationFieldStoredCount].(float64); int64(got) != tc.row.StoredCount {
				t.Fatalf("%s.%s = %v, want %d", label, testkit.ConversationFieldStoredCount, row[testkit.ConversationFieldStoredCount], tc.row.StoredCount)
			}
			if tc.row.Name == nil {
				for _, k := range nullable {
					if row[k] != nil {
						t.Fatalf("%s.%s = %v, want null", label, k, row[k])
					}
				}
				for _, k := range snapNullable {
					if snap[k] != nil {
						t.Fatalf("%s.snapshot.%s = %v, want null", label, k, snap[k])
					}
				}
			} else {
				if got, _ := snap[testkit.SnapshotFieldAgeSeconds].(float64); int64(got) != *tc.row.Snapshot.AgeSeconds {
					t.Fatalf("%s.snapshot.%s = %v, want %d", label, testkit.SnapshotFieldAgeSeconds, snap[testkit.SnapshotFieldAgeSeconds], *tc.row.Snapshot.AgeSeconds)
				}
				if got := mustString(t, label, row, testkit.ConversationFieldLastSyncAt); got != scopedAt.Format(time.RFC3339) {
					t.Fatalf("%s.%s = %q, want %q", label, testkit.ConversationFieldLastSyncAt, got, scopedAt.Format(time.RFC3339))
				}
			}
			if tc.row.Lag != nil {
				if got := row[testkit.ConversationFieldLag]; got != tc.wantLag {
					t.Fatalf("%s.%s = %v, want %v", label, testkit.ConversationFieldLag, got, tc.wantLag)
				}
			} else if strings.Contains(raw, `"`+testkit.ConversationFieldLag+`"`) {
				t.Fatalf("a non-admin row emits %q: raw=%s", testkit.ConversationFieldLag, raw)
			}
			assertStatusRoundTrips(t, in, raw)
		})
	}
}

// TestStatusJSON_UpgradeRedacted pins the upgrade object's two shapes:
// withheld counts serialize the in-progress flag alone (no done or total
// key, whatever the in-process values) and decode back as withheld; the
// full object keeps all three keys, zeros included, so open mode's shape
// is unchanged.
func TestStatusJSON_UpgradeRedacted(t *testing.T) {
	reason := availability.ReasonUpgradeInProgress
	down := availability.PathStatus{State: availability.StateNotOperational, Reason: reason}
	cases := []struct {
		name     string
		prog     availability.UpgradeProgress
		wantKeys []string
	}{
		{name: "withheld", prog: availability.UpgradeProgress{InProgress: true, CountsWithheld: true}, wantKeys: testkit.UpgradeProgressKeysRedacted},
		{name: "full_with_counts", prog: availability.UpgradeProgress{InProgress: true, Done: 5, Total: 8}, wantKeys: testkit.UpgradeProgressKeys},
		{name: "full_zero_counts", prog: availability.UpgradeProgress{InProgress: true}, wantKeys: testkit.UpgradeProgressKeys},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			prog := tc.prog
			in := scopedStatus(&availability.CallerStatus{State: availability.CallerMissing})
			in.Query, in.Ingest, in.Upgrade = down, down, &prog
			raw, m := decode(t, in)
			assertKeySet(t, "Status", m, testkit.StatusKeysWith(testkit.StatusTopLevelKeysRefused, testkit.StatusFieldUpgrade))
			up := mustPath(t, "Status", m, testkit.StatusFieldUpgrade)
			assertKeySet(t, "Status."+testkit.StatusFieldUpgrade, up, tc.wantKeys)
			if v, ok := up[testkit.StatusFieldInProgress].(bool); !ok || !v {
				t.Fatalf("upgrade.%s = %v, want true", testkit.StatusFieldInProgress, up[testkit.StatusFieldInProgress])
			}
			assertStatusRoundTrips(t, in, raw)
		})
	}

	// A withheld block never serializes counts it still carries in process.
	leaky := availability.UpgradeProgress{InProgress: true, Done: 5, Total: 8, CountsWithheld: true}
	b, err := json.Marshal(leaky)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var up map[string]any
	if err := json.Unmarshal(b, &up); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	assertKeySet(t, "withheld upgrade with in-process counts", up, testkit.UpgradeProgressKeysRedacted)
}

func TestStatusJSON_CatchUpFormsAndOrder(t *testing.T) {
	for _, tc := range []struct {
		name string
		prog *availability.CatchUpProgress
		keys []string
	}{
		{name: "absent"},
		{name: "full", prog: &availability.CatchUpProgress{InProgress: true, Done: 5, Total: 8}, keys: testkit.CatchUpProgressKeys},
		{name: "zero counts", prog: &availability.CatchUpProgress{InProgress: true}, keys: testkit.CatchUpProgressKeys},
		{name: "withheld", prog: &availability.CatchUpProgress{InProgress: true, CountsWithheld: true}, keys: testkit.CatchUpProgressKeysRedacted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := healthyStatus()
			in.CatchUp = tc.prog
			raw, m := decode(t, in)
			wantTop := testkit.StatusTopLevelKeysNoUpgrade
			if tc.prog != nil {
				wantTop = testkit.StatusTopLevelKeysWithCatchUp
				block := mustPath(t, "Status", m, testkit.StatusFieldCatchUp)
				assertKeySet(t, "Catch-Up", block, tc.keys)
				var blocks map[string]json.RawMessage
				if err := json.Unmarshal([]byte(raw), &blocks); err != nil {
					t.Fatal(err)
				}
				want := fmt.Sprintf(`{"%s":true}`, testkit.StatusFieldInProgress)
				if !tc.prog.CountsWithheld {
					want = fmt.Sprintf(`{"%s":true,"%s":%d,"%s":%d}`,
						testkit.StatusFieldInProgress, testkit.StatusFieldDone, tc.prog.Done, testkit.StatusFieldTotal, tc.prog.Total)
				}
				if got := string(blocks[testkit.StatusFieldCatchUp]); got != want {
					t.Fatalf("Catch-Up JSON = %s, want ordered integer fields %s", got, want)
				}
			}
			assertKeySet(t, "Status", m, wantTop)
			assertStatusRoundTrips(t, in, raw)
		})
	}

	// Decode into a reused full object too: withholding must erase old counts.
	progress := availability.CatchUpProgress{InProgress: true, Done: 5, Total: 8, CountsWithheld: true}
	raw, err := json.Marshal(progress)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &progress); err != nil {
		t.Fatal(err)
	}
	if progress != (availability.CatchUpProgress{InProgress: true, CountsWithheld: true}) {
		t.Fatalf("withheld round trip retained counts: %+v", progress)
	}

	// Off plus Catch-Up is a serialization-only fixture, never a provider state.
	for _, off := range []bool{false, true} {
		in := healthyStatus()
		in.CatchUp = &availability.CatchUpProgress{InProgress: true, Done: 2, Total: 7}
		in.Upgrade = &availability.UpgradeProgress{InProgress: true}
		in.Supervisor = &availability.SupervisorStatus{}
		in.Mode = availability.ModeEnforced
		order := []string{testkit.StatusFieldQuery, testkit.StatusFieldIngest}
		if off {
			in.SemanticSearch = &availability.SemanticSearchStatus{State: availability.SemanticSearchStateOff, Reason: availability.ReasonSemanticSearchOff}
			order = append(order, testkit.StatusFieldSemanticSearch)
		}
		order = append(order, testkit.StatusFieldCatchUp, testkit.StatusFieldUpgrade, testkit.StatusFieldSupervisor, testkit.StatusFieldMode)
		raw, m := decode(t, in)
		assertKeySet(t, "ordered status", m, testkit.StatusKeysWith(testkit.StatusTopLevelKeysNoUpgrade, order[2:]...))
		last := -1
		for _, key := range order {
			at := strings.Index(raw, `"`+key+`":`)
			if at <= last {
				t.Fatalf("key %q out of order %v in %s", key, order, raw)
			}
			last = at
		}
		assertStatusRoundTrips(t, in, raw)
	}
}

// TestStatusJSON_NoScopedKeysWithoutBlocks pins omission for the new
// blocks: a status without a caller block or rows (open mode) emits
// neither key, and an empty, non-nil row list serializes byte-identically
// to none.
func TestStatusJSON_NoScopedKeysWithoutBlocks(t *testing.T) {
	up := availability.PathStatus{State: availability.StateOperational}
	prog := availability.UpgradeProgress{InProgress: true, Done: 1, Total: 3}
	down := availability.PathStatus{State: availability.StateNotOperational, Reason: availability.FormatUpgradeReason(prog)}
	for name, s := range map[string]availability.Status{
		"open":         {Query: up, Ingest: up},
		"open_upgrade": {Query: down, Ingest: down, Upgrade: &prog},
	} {
		t.Run(name, func(t *testing.T) {
			raw, m := decode(t, s)
			for _, k := range testkit.StatusScopedKeys {
				if _, ok := m[k]; ok {
					t.Fatalf("a status without the blocks emits %q: raw=%s", k, raw)
				}
			}
			empty := s
			empty.Conversations = []availability.ConversationStatus{}
			if got, _ := decode(t, empty); got != raw {
				t.Fatalf("an empty row list changed the JSON\nwithout: %s\n   empty: %s", raw, got)
			}
		})
	}
}

// TestStatusJSON_ScopedJSONTagsAndWireValuesMatchTestkit guards the
// testkit spellings against the production ones: Status's caller and
// conversations tags, the json tags of the caller block, a row and its
// snapshot (so no block has a field beyond the testkit key sets), and
// the caller states, backfill states, snapshot results and the
// zero-visible warning.
func TestStatusJSON_ScopedJSONTagsAndWireValuesMatchTestkit(t *testing.T) {
	for field, want := range map[string]string{"Caller": testkit.StatusFieldCaller, "Conversations": testkit.StatusFieldConversations} {
		f, ok := reflect.TypeOf(availability.Status{}).FieldByName(field)
		if !ok {
			t.Fatalf("availability.Status has no %s field", field)
		}
		if got := strings.Split(f.Tag.Get("json"), ",")[0]; got != want {
			t.Fatalf("Status.%s json key = %q, want %q", field, got, want)
		}
	}
	tags := func(v any) []string {
		var out []string
		typ := reflect.TypeOf(v)
		for i := 0; i < typ.NumField(); i++ {
			if f := typ.Field(i); !f.Anonymous {
				out = append(out, strings.Split(f.Tag.Get("json"), ",")[0])
			}
		}
		sort.Strings(out)
		return out
	}
	sorted := func(s []string) []string {
		out := append([]string(nil), s...)
		sort.Strings(out)
		return out
	}
	for _, c := range []struct {
		name string
		got  []string
		want []string
	}{
		{"CallerStatus", tags(availability.CallerStatus{}), testkit.CallerKeysStateOnly},
		{"CallerStatus+CallerPoster", sorted(append(tags(availability.CallerStatus{}), tags(availability.CallerPoster{})...)), testkit.CallerKeysAcceptedZeroVisible},
		{"ConversationStatus", tags(availability.ConversationStatus{}), testkit.ConversationKeysAdmin},
		{"ConversationSnapshot", tags(availability.ConversationSnapshot{}), testkit.ConversationSnapshotKeys},
	} {
		if strings.Join(c.got, ",") != strings.Join(sorted(c.want), ",") {
			t.Fatalf("%s json keys = %v, want %v", c.name, c.got, sorted(c.want))
		}
	}

	for _, c := range []struct{ name, got, want string }{
		{"caller missing", availability.CallerMissing.String(), testkit.StatusCallerMissing},
		{"caller not_recognized", availability.CallerNotRecognized.String(), testkit.StatusCallerNotRecognized},
		{"caller accepted", availability.CallerAccepted.String(), testkit.StatusCallerAccepted},
		{"caller admin", availability.CallerAdmin.String(), testkit.StatusCallerAdmin},
		{"zero-visible warning", availability.ZeroVisibleConversationsWarning, testkit.StatusCallerZeroVisibleWarning},
		{"backfill in_progress", availability.BackfillInProgress, testkit.ConversationBackfillInProgress},
		{"backfill complete", availability.BackfillComplete, testkit.ConversationBackfillComplete},
		{"snapshot never", availability.SnapshotNever, testkit.SnapshotResultNever},
		{"snapshot ok", availability.SnapshotOK, testkit.SnapshotResultOK},
		{"snapshot failed", availability.SnapshotFailed, testkit.SnapshotResultFailed},
	} {
		if c.got != c.want {
			t.Fatalf("%s = %q, testkit %q", c.name, c.got, c.want)
		}
	}
	if len(testkit.StatusCallerStates) != 4 {
		t.Fatalf("testkit.StatusCallerStates lists %d states, want the 4 above", len(testkit.StatusCallerStates))
	}
}

// Served-modes element. The cases below carry the
// `query_modes_served` element a degraded connector deployment shows
// every caller; every case above carries none, and their unchanged
// expectations pin that a status without it serializes exactly as before.
// Which deployment and outage get the element is core's status tests'
// concern.

// servedEmbedderDown is both paths down with the embedder reason, as in
// an embedder-only outage.
var servedEmbedderDown = availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown}

// servedDegraded returns s in an embedder-only outage, carrying the
// element with the degraded modes.
func servedDegraded(s availability.Status) availability.Status {
	s.Query, s.Ingest = servedEmbedderDown, servedEmbedderDown
	s.QueryModesServed = append([]string(nil), testkit.StatusQueryModesServedDegraded...)
	return s
}

// TestStatusJSON_QueryModesServedShape pins the element per caller tier
// of a degraded deployment: the top-level key set is the testkit degraded
// set, the element lists exactly browse and lexical in that order, and the
// status round-trips.
func TestStatusJSON_QueryModesServedShape(t *testing.T) {
	name := testkit.JSONLBotOneName
	disabled := func(c *availability.CallerStatus, rows ...availability.ConversationStatus) availability.Status {
		s := scopedStatus(c, rows...)
		s.Mode, s.ModeWarnings = availability.ModeDisabled, []string{core.DisabledModeWarning}
		return s
	}
	cases := []struct {
		name     string
		in       availability.Status
		wantKeys []string
	}{
		{"refused", servedDegraded(scopedStatus(&availability.CallerStatus{State: availability.CallerNotRecognized})), testkit.StatusTopLevelKeysDegradedEveryCaller},
		{"accepted", servedDegraded(scopedStatus(acceptedCaller(&name, 1), scopedRow(nil))), testkit.StatusTopLevelKeysDegradedAccepted},
		{"admin", servedDegraded(scopedStatus(&availability.CallerStatus{State: availability.CallerAdmin}, scopedRow(&availability.ConversationLag{}))), testkit.StatusTopLevelKeysDegradedAccepted},
		{"disabled_no_rows", servedDegraded(disabled(&availability.CallerStatus{State: availability.CallerMissing})), testkit.StatusTopLevelKeysDegradedDisabledEveryCaller},
		{"disabled_rows", servedDegraded(disabled(&availability.CallerStatus{State: availability.CallerMissing}, scopedRow(nil))), testkit.StatusTopLevelKeysDegradedDisabledRows},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, m := decode(t, tc.in)
			assertKeySet(t, "Status", m, tc.wantKeys)
			modes := mustList(t, "Status", m, testkit.StatusFieldQueryModesServed)
			got := make([]string, 0, len(modes))
			for _, v := range modes {
				s, ok := v.(string)
				if !ok {
					t.Fatalf("Status.%s entry is %T, want a string", testkit.StatusFieldQueryModesServed, v)
				}
				got = append(got, s)
			}
			if !reflect.DeepEqual(got, testkit.StatusQueryModesServedDegraded) {
				t.Fatalf("Status.%s = %q, want %q", testkit.StatusFieldQueryModesServed, got, testkit.StatusQueryModesServedDegraded)
			}
			assertPathDown(t, "Status."+testkit.StatusFieldQuery, mustPath(t, "Status", m, testkit.StatusFieldQuery), availability.ReasonEmbedderDown)
			assertStatusRoundTrips(t, tc.in, raw)
		})
	}
}

// TestStatusJSON_QueryModesServedAbsentWhenUnset pins omission for the
// element: a status without it (open mode's embedder outage, a connector
// deployment that is not degraded) emits no key, an empty non-nil element
// serializes byte-identically to none, and the in-process embedder-only
// fact is never serialized.
func TestStatusJSON_QueryModesServedAbsentWhenUnset(t *testing.T) {
	for name, s := range map[string]availability.Status{
		"open_embedder_down":      {Query: servedEmbedderDown, Ingest: servedEmbedderDown},
		"connector_deployment_up": scopedStatus(&availability.CallerStatus{State: availability.CallerMissing}),
		"connector_deployment_db_down": func() availability.Status {
			s := scopedStatus(&availability.CallerStatus{State: availability.CallerMissing})
			down := availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable}
			s.Query, s.Ingest = down, down
			return s
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			raw, m := decode(t, s)
			if _, ok := m[testkit.StatusFieldQueryModesServed]; ok {
				t.Fatalf("a status without the element emits %q: raw=%s", testkit.StatusFieldQueryModesServed, raw)
			}
			empty := s
			empty.QueryModesServed = []string{}
			if got, _ := decode(t, empty); got != raw {
				t.Fatalf("an empty element changed the JSON\nwithout: %s\n  empty: %s", raw, got)
			}
			fact := s
			fact.EmbedderOnlyOutage = true
			if got, _ := decode(t, fact); got != raw {
				t.Fatalf("the embedder-only fact changed the JSON\nwithout: %s\n   with: %s", raw, got)
			}
		})
	}
}

// TestStatusJSON_QueryModesServedTagAndValuesMatchTestkit guards the
// testkit spellings against the production ones: the element's json key
// is the testkit key, the embedder-only fact has no json key, the testkit
// mode values are the retrieval modes' wire strings, and the testkit
// degraded list is what core's rule serves a connector deployment whose
// embedder alone is down.
func TestStatusJSON_QueryModesServedTagAndValuesMatchTestkit(t *testing.T) {
	for field, want := range map[string]string{"QueryModesServed": testkit.StatusFieldQueryModesServed, "EmbedderOnlyOutage": "-"} {
		f, ok := reflect.TypeOf(availability.Status{}).FieldByName(field)
		if !ok {
			t.Fatalf("availability.Status has no %s field", field)
		}
		if got := strings.Split(f.Tag.Get("json"), ",")[0]; got != want {
			t.Fatalf("Status.%s json key = %q, want %q", field, got, want)
		}
	}
	for _, c := range []struct {
		mode coretype.RetrievalMode
		want string
	}{
		{coretype.RetrievalModeBrowse, testkit.StatusQueryModeBrowse},
		{coretype.RetrievalModeLexical, testkit.StatusQueryModeLexical},
		{coretype.RetrievalModeSemantic, testkit.StatusQueryModeSemantic},
		{coretype.RetrievalModeHybrid, testkit.StatusQueryModeHybrid},
	} {
		if string(c.mode) != c.want {
			t.Fatalf("retrieval mode %q, testkit %q", c.mode, c.want)
		}
	}
	verdict := availability.QueryVerdictOf(availability.Aggregate(
		availability.ProbeResult{Up: true}, availability.ProbeResult{Reason: availability.ReasonEmbedderDown},
		availability.ProbeResult{Up: true}, availability.ProbeResult{Up: true}, availability.UpgradeProbeResult{}))
	var served []string
	for _, m := range core.ServedQueryModes(core.DeploymentConnector, verdict) {
		served = append(served, string(m))
	}
	if !reflect.DeepEqual(served, testkit.StatusQueryModesServedDegraded) {
		t.Fatalf("core serves %q in a degraded connector deployment, testkit %q", served, testkit.StatusQueryModesServedDegraded)
	}
}

// Topic block. Which audience gets which form is core's status
// tests' concern.

// topicsOwnerSerStatus and topicsAdminSerStatus are a status carrying an
// owner's and admin's Topic block.
func topicsOwnerSerStatus(o availability.TopicsOwnerStatus) availability.Status {
	s := scopedStatus(acceptedCaller(nil, 1), scopedRow(nil))
	s.Topics = &availability.TopicsStatus{Owner: &o}
	return s
}

func topicsAdminSerStatus(a availability.TopicsAdminStatus) availability.Status {
	s := scopedStatus(&availability.CallerStatus{State: availability.CallerAdmin}, scopedRow(&availability.ConversationLag{}))
	s.Topics = &availability.TopicsStatus{Admin: &a}
	return s
}

// assertTopicsSerIntegers fails unless every figure of the block is a JSON
// integer (no fraction, no string, no null).
func assertTopicsSerIntegers(t *testing.T, label, raw string, block map[string]any) {
	t.Helper()
	for k, v := range block {
		if nested, ok := v.(map[string]any); ok {
			assertTopicsSerIntegers(t, label+"."+k, raw, nested)
			continue
		}
		f, ok := v.(float64)
		if !ok || f != float64(int64(f)) {
			t.Fatalf("%s: %q = %#v, want a JSON integer\nraw: %s", label, k, v, raw)
		}
	}
}

// TestStatusJSON_TopicsBlockShape pins the block's two forms: exactly the
// testkit owner or admin key set, every figure an integer with zeros
// present, no key of the other form, and no `topics` key without a block.
func TestStatusJSON_TopicsBlockShape(t *testing.T) {
	for _, c := range []struct {
		name string
		s    availability.Status
		want []string
	}{
		{"owner", topicsOwnerSerStatus(availability.TopicsOwnerStatus{TopicsUsed: 1, ValuesUsed: 2, BytesUsed: 3, NotYetSearchable: 4, AwaitingReembed: 5}), testkit.TopicsStatusKeysOwner},
		{"owner all zero", topicsOwnerSerStatus(availability.TopicsOwnerStatus{}), testkit.TopicsStatusKeysOwner},
		{"admin", topicsAdminSerStatus(availability.TopicsAdminStatus{Pending: 1, Failed: 2, AwaitingReembed: 3}), testkit.TopicsStatusKeysAdmin},
		{"admin all zero", topicsAdminSerStatus(availability.TopicsAdminStatus{}), testkit.TopicsStatusKeysAdmin},
		{"admin phase", topicsAdminSerStatus(availability.TopicsAdminStatus{Pending: 1, Failed: 2, AwaitingReembed: 3, ReembedPhase: &availability.TopicsReembedPhase{ReEmbedded: 4, Awaiting: 5}}), testkit.TopicsStatusKeysAdminPhase},
		{"admin phase all zero", topicsAdminSerStatus(availability.TopicsAdminStatus{ReembedPhase: &availability.TopicsReembedPhase{}}), testkit.TopicsStatusKeysAdminPhase},
	} {
		t.Run(c.name, func(t *testing.T) {
			raw, m := decode(t, c.s)
			block := mustPath(t, c.name, m, testkit.StatusFieldTopics)
			assertKeySet(t, c.name+" topics", block, c.want)
			assertTopicsSerIntegers(t, c.name, raw, block)
			if c.s.Topics.Admin != nil && c.s.Topics.Admin.ReembedPhase != nil {
				assertKeySet(t, c.name+" phase", mustPath(t, c.name, block, testkit.TopicsFieldReembedPhase), testkit.TopicsReembedPhaseKeys)
			}
		})
	}

	t.Run("no block", func(t *testing.T) {
		for name, s := range map[string]availability.Status{
			"open":     {Query: availability.PathStatus{State: availability.StateOperational}, Ingest: availability.PathStatus{State: availability.StateOperational}},
			"accepted": scopedStatus(acceptedCaller(nil, 1), scopedRow(nil)),
			"empty":    {Topics: &availability.TopicsStatus{}},
		} {
			raw, m := decode(t, s)
			if s.Topics == nil {
				if _, ok := m[testkit.StatusFieldTopics]; ok {
					t.Fatalf("%s: a status without the block emits %q: raw=%s", name, testkit.StatusFieldTopics, raw)
				}
				continue
			}
			// A block holding neither form (core never builds one) is an
			// empty object, carrying no key of either form.
			assertKeySet(t, name+" topics", mustPath(t, name, m, testkit.StatusFieldTopics), nil)
		}
	})
}

// TestStatusJSON_TopicsBlockRoundTrips: both forms, zeros included, come
// back equal, and an owner never decodes as admin or the reverse.
func TestStatusJSON_TopicsBlockRoundTrips(t *testing.T) {
	for name, s := range map[string]availability.Status{
		"owner":                topicsOwnerSerStatus(availability.TopicsOwnerStatus{TopicsUsed: 1, ValuesUsed: 2, BytesUsed: 3, NotYetSearchable: 4, AwaitingReembed: 5}),
		"owner all zero":       topicsOwnerSerStatus(availability.TopicsOwnerStatus{}),
		"admin":                topicsAdminSerStatus(availability.TopicsAdminStatus{Pending: 1, Failed: 2, AwaitingReembed: 3}),
		"admin all zero":       topicsAdminSerStatus(availability.TopicsAdminStatus{}),
		"admin phase":          topicsAdminSerStatus(availability.TopicsAdminStatus{ReembedPhase: &availability.TopicsReembedPhase{ReEmbedded: 4, Awaiting: 5}}),
		"admin phase all zero": topicsAdminSerStatus(availability.TopicsAdminStatus{ReembedPhase: &availability.TopicsReembedPhase{}}),
	} {
		t.Run(name, func(t *testing.T) {
			raw, _ := decode(t, s)
			assertStatusRoundTrips(t, s, raw)
			var back availability.Status
			if err := json.Unmarshal([]byte(raw), &back); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if (back.Topics.Owner != nil) != (s.Topics.Owner != nil) || (back.Topics.Admin != nil) != (s.Topics.Admin != nil) {
				t.Fatalf("form changed in the round trip: %+v -> %+v", s.Topics, back.Topics)
			}
		})
	}
}

// TestStatusJSON_TopicsJSONTagsMatchTestkit guards the testkit spellings
// against the production ones: Status's topics tag (with omitempty, so a
// status without the block emits no key) and the json tags of the owner
// and admin forms, so neither has a field beyond its testkit key set.
func TestStatusJSON_TopicsJSONTagsMatchTestkit(t *testing.T) {
	f, ok := reflect.TypeOf(availability.Status{}).FieldByName("Topics")
	if !ok {
		t.Fatal("availability.Status has no Topics field")
	}
	if got, want := f.Tag.Get("json"), testkit.StatusFieldTopics+",omitempty"; got != want {
		t.Fatalf("Status.Topics json tag = %q, want %q", got, want)
	}
	phase, ok := reflect.TypeOf(availability.TopicsAdminStatus{}).FieldByName("ReembedPhase")
	if !ok || phase.Tag.Get("json") != testkit.TopicsFieldReembedPhase+",omitempty" {
		t.Fatalf("phase tag = %q, want optional progress", phase.Tag.Get("json"))
	}
	tags := func(v any) []string {
		var out []string
		typ := reflect.TypeOf(v)
		for i := 0; i < typ.NumField(); i++ {
			out = append(out, strings.Split(typ.Field(i).Tag.Get("json"), ",")[0])
		}
		sort.Strings(out)
		return out
	}
	sorted := func(s []string) []string {
		out := append([]string(nil), s...)
		sort.Strings(out)
		return out
	}
	for _, c := range []struct {
		name string
		got  []string
		want []string
	}{
		{"TopicsOwnerStatus", tags(availability.TopicsOwnerStatus{}), sorted(testkit.TopicsStatusKeysOwner)},
		{"TopicsAdminStatus", tags(availability.TopicsAdminStatus{}), sorted(testkit.TopicsStatusKeysAdminPhase)},
		{"TopicsReembedPhase", tags(availability.TopicsReembedPhase{}), sorted(testkit.TopicsReembedPhaseKeys)},
	} {
		if strings.Join(c.got, ",") != strings.Join(c.want, ",") {
			t.Fatalf("%s json keys = %v, want %v", c.name, c.got, c.want)
		}
	}
	if len(testkit.StatusScopedKeys) == 0 || !slices.Contains(testkit.StatusScopedKeys, testkit.StatusFieldTopics) {
		t.Fatalf("testkit.StatusScopedKeys %v lacks %q", testkit.StatusScopedKeys, testkit.StatusFieldTopics)
	}
}
