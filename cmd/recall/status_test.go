package main

// CLI `recall status` binding tests.
// Also exercises the real CLI's read-only WAL and initialization-refusal paths.
//
// The `recall status` subcommand is pure render-over-a-shared-struct
// Its RunE resolves the state dir, opens the
// one-shot availability provider via internal/serve, calls
// core.Status against that provider, and delegates the wire-shaping
// to renderStatusJSON / renderStatusTable. Every field name, every
// enum spelling, every reason string comes from the availability
// package — the binding must not recompute, rename, or reshape.
//
// This file pins that contract at the rendering seam. For each of the
// documented state combinations we synthesize an availability.Status
// (playing the role of "what a stubbed core.Status returned"), pipe
// it through the exported render functions, and assert:
//
//   - --json output round-trips into an availability.Status that is
//     reflect.DeepEqual to the input (no field is dropped, added,
//     or rewritten).
//   - human table output contains the exact state strings
//     ("operational" / "not_operational"), the reason on any down
//     path, and — during upgrade — a progress line whose counts
//     match the stubbed UpgradeProgress.
//   - with a supervisor block: --json carries it verbatim and adds
//     nothing else; the table prints its verdict line and child rows
//     after everything else. Cases cover the sidecar children
//     (embedder, chunker), a port conflict, the not_started reasons and
//     serve's degraded start (DETAIL "started degraded, not ready: ...",
//     between the reason and the backoff), and the embedder's selected
//     device (DETAIL "device <uuid> (GPU <i>[, MIG device <j>])", after
//     the degraded start and before the backoff) or the device reason it
//     was not started for; the chunker's device mode (DETAIL "cpu" in the
//     cpu mode; its device, in the same form, in the dedicated and shared
//     modes, the mode itself not shown) or the chunker device reason it
//     was not started for. One test pins the table's
//     exact bytes against the three table examples under "Supervisor
//     block" in docs/reference/surfaces.md (serve in backoff; the three
//     children with a port conflict and serve degraded; the three
//     children running with the embedder on a MIG device) and checks the
//     doc still carries them; the last one is also the healthy start
//     under "Health check" in docs/operator/setup.md (heartbeat time
//     shown as "<time>").
//
// Deployment fields: a status carrying the
// mode, disabled mode's warnings and a config problem (connectors.yaml,
// visibility.yaml, the "visibility config missing" condition, or the
// cross-file pair with its pair_file, pair_key and pair_line) round-trips
// through --json with exactly the testkit key sets, and the table adds
// only the "mode: " line, one "mode warning: " line per warning and the
// "config problem: " line, after the path table and any upgrade line
// and before the supervisor block. Every open-mode status (no mode, no
// warnings, no config problem) emits neither key nor line. The real `recall status`
// against a config-error state directory is covered in
// connectors_config_error_test.go.
//
// Admin-secret block: a connector-deployment status carrying
// each of the four states (absent, rejected, insecure, present)
// round-trips through --json with the testkit top-level key set and the
// testkit admin_secret key set and state spelling, and the table adds
// only the "admin secret: <state>" line, after the mode line and before
// the supervisor block (and, with an enabled instance, before the
// connector table). Open mode emits neither the key nor the line. The
// real readers, over a real serve and secrets file, are covered in
// test/acceptance/status_admin_secret_test.go.
//
// Connector health block: a status carrying the block
// round-trips through --json with the testkit top-level and per-entry
// key sets; the table adds only the connector table (header, then one
// row per instance with its state, line and last successful cycle, "-"
// where absent), after the deployment lines and before the supervisor
// block. A status without the block (every open-mode and config-problem
// case above) emits neither the key nor the table. `recall status
// --help` states the ingest-source rule and no longer mentions
// the removed legacy tail. A Slack
// entry's thread windows, rate-limited flag, admin request counts and
// DM-list warning add the table's extra columns and the admin-only
// request and DM-list tables (the warning's count for every caller, its
// poster IDs for admin only); its rescan window and period add the
// RESCAN_WINDOW and RESCAN_PERIOD columns ("-" for an entry without
// them; absent when no entry has them), and `recall status --help` the
// rescan sentence after the DM-list warning one.
//
// Caller-scoped blocks: a status carrying the caller block
// (each state, an accepted caller with and without a name and with no
// visible conversation), conversation rows (non-admin rows without lag,
// admin rows with a lag value or a null lag) and a withheld upgrade
// object round-trips through --json with exactly the testkit top-level,
// caller, row, snapshot and upgrade key sets; the table adds only the
// "caller: " line, the zero-visible "caller warning: " line and the
// conversation table (a LAG column only when the rows carry lag), after
// the connector table and before the supervisor block, and its upgrade
// line shows no progress fraction when the counts are withheld. The real
// `recall status` per caller is covered in
// test/acceptance/cross_surface_status_test.go.
//
// Topic block: an owner's or admin's block renders as exactly one
// table line built from the testkit formats, after the conversation rows
// (after the caller lines when there are none) and before the supervisor
// block; with no block there is no line and the table is unchanged;
// --json decodes to the same struct with the testkit block key sets.
//
// Served-modes element: a degraded connector-deployment status
// (the embedder alone down, plain or probe-timeout reason) carrying the
// element, for a refused, an accepted, an admin and a disabled-mode
// caller, round-trips through --json with the element intact and exactly
// the testkit degraded key sets; the table shows the query row
// not_operational with its reason and adds only the one
// "query modes served: browse, lexical" line, right after the path
// table. An open-mode embedder-down status has no served-modes line and
// names no mode.
//
// Structural render-only check: this file imports internal/availability
// only for the shared types (Status, PathStatus, UpgradeProgress,
// ConnectorStatus and their constants) that the wire contract requires,
// and internal/supervise only for the child names and recorded reason
// texts the supervisor writes, and internal/config only for the
// connectors, visibility and pair config errors and their formatters,
// which the config-problem cases build their status from, and
// internal/core only for the fixed disabled-mode warning and "visibility
// config missing" texts a status carries, and internal/ingest only for the error
// class names a connector state carries. It imports
// neither the aggregator entry points nor the probe fan-out (nothing
// under internal/availability that names Probe*, Aggregate*, or
// StatusProvider). A future refactor that pulls those symbols into
// this test breaks the render-only invariant.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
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

// The real CLI must preserve status on an existing, current read-only WAL DB.
func TestStatusCLI_ReadOnlyWAL(t *testing.T) {
	for _, episode := range []bool{false, true} {
		t.Run(fmt.Sprintf("episode=%v", episode), func(t *testing.T) {
			testkit.SkipIfRoot(t)
			isolate(t)
			h := testkit.Load(t)
			llama := testkit.StartFakeLlamaServer(t)
			t.Setenv(config.LLMEndpointEnvVar, llama.URL)
			want := availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
			}
			testkit.PrepareReadOnlyWAL(t, h, false, func() {
				if episode {
					if err := h.Store.RecordSemanticOffStart(t.Context()); err != nil {
						t.Fatal(err)
					}
					if err := h.Store.EnterSemanticCatchUp(t.Context()); err != nil {
						t.Fatal(err)
					}
					snap, err := h.Store.ReadSemanticCatchUp(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					if !snap.Record.CatchUp || snap.Remaining.Total() != snap.Record.Total || snap.Record.Total < 2 {
						t.Fatalf("premise: fresh outstanding episode: %+v", snap)
					}
					row, ok, err := h.Store.ClaimPending(t.Context(), coretype.PendingEmbed, nil)
					if err != nil || !ok {
						t.Fatalf("claim one completed job: ok=%v err=%v", ok, err)
					}
					if err := h.Store.CompletePending(t.Context(), row.ID); err != nil {
						t.Fatal(err)
					}
					want.CatchUp = &availability.CatchUpProgress{InProgress: true, Done: 1, Total: snap.Record.Total}
				} else {
					var tables int
					if err := h.Store.DB().QueryRowContext(t.Context(), "SELECT count(*) FROM sqlite_schema WHERE name='semantic_catch_up'").Scan(&tables); err != nil {
						t.Fatal(err)
					}
					if tables != 0 {
						t.Fatal("premise: record table must be missing in a current-schema database")
					}
				}
			})
			before := testkit.SnapshotDir(t, h.StateDir)
			for _, asJSON := range []bool{true, false} {
				args := []string{"--state-dir", h.StateDir, "status"}
				var expected bytes.Buffer
				var err error
				if asJSON {
					args = append(args, "--json")
					err = renderStatusJSON(&expected, want)
				} else {
					err = renderStatusTable(&expected, want)
				}
				if err != nil {
					t.Fatal(err)
				}
				code, out, diag := run(t, args...)
				if code != 0 || diag != "" || out != expected.String() {
					t.Errorf("read-only status json=%v: exit=%d stderr=%q stdout=%q; want exit=0 stderr empty stdout=%q", asJSON, code, diag, out, expected.String())
				}
			}
			if diff := before.Diff(testkit.SnapshotDir(t, h.StateDir)); len(diff) != 0 {
				t.Errorf("status changed read-only state: %v", diff)
			}
		})
	}
}

func TestStatusCLI_ReadOnlyRefusesInitialization(t *testing.T) {
	for _, kind := range []string{"missing directory", "missing database", "unmigrated database"} {
		t.Run(kind, func(t *testing.T) {
			testkit.SkipIfRoot(t)
			isolate(t)
			root := t.TempDir()
			dir := root
			var reason string
			switch kind {
			case "missing directory":
				dir = filepath.Join(root, "missing")
				reason = "directory does not exist"
				testkit.DenyStateWrites(t, root)
			case "missing database":
				reason = "recall.db does not exist"
				testkit.DenyStateWrites(t, root)
			case "unmigrated database":
				h := testkit.Load(t, testkit.Options{StateDir: root, Channels: []string{}})
				var required int
				testkit.PrepareReadOnlyWAL(t, h, false, func() {
					if err := h.Store.DB().QueryRowContext(t.Context(), "PRAGMA user_version").Scan(&required); err != nil {
						t.Fatal(err)
					}
					// Mark the existing schema as needing initialization; a read
					// must reject this version without running any migrations.
					if _, err := h.Store.DB().ExecContext(t.Context(), "PRAGMA user_version=0"); err != nil {
						t.Fatal(err)
					}
				})
				reason = fmt.Sprintf("schema 0 requires migration to %d", required)
			}
			before := testkit.SnapshotDir(t, root)
			code, out, diag := run(t, "--state-dir", dir, "status", "--json")
			if code != 1 || out != "" || !strings.Contains(diag, "read-only state directory") || !strings.Contains(diag, fmt.Sprintf("%q", dir)) || !strings.Contains(diag, reason) {
				t.Errorf("read-only status: exit=%d stdout=%q stderr=%q; want exit=1 stdout empty and read-only refusal naming %q with %q", code, out, diag, dir, reason)
			}
			if diff := before.Diff(testkit.SnapshotDir(t, root)); len(diff) != 0 {
				t.Errorf("refused status changed state: %v", diff)
			}
		})
	}
}

// wordRE returns a compiled regexp that matches s only as a
// whole word (\b boundaries). Used by the human-table forbid check
// so a `not_operational` substring cannot be misread as an
// `operational` match.
func wordRE(s string) *regexp.Regexp {
	return regexp.MustCompile(`\b` + regexp.QuoteMeta(s) + `\b`)
}

// statusCase names one state combination the binding must render
// faithfully. Every field of the input Status is set explicitly so
// there is no ambiguity between "field absent" and "field zero".
type statusCase struct {
	name string
	in   availability.Status
	// tableMust are substrings the human table output MUST include
	// (state words, reason strings, and — when upgrade is in
	// progress — the progress fragment). Every entry is a testkit
	// constant or a computed value derived from stubbed counts.
	tableMust []string
	// tableForbid are substrings the human table output MUST NOT
	// contain — used to prove no upgrade line appears when Upgrade
	// is nil, and no stray reason word leaks in the both-operational
	// case.
	tableForbid []string
}

// The stable open-mode bytes are shared with the served CLI/MCP goldens.
func TestStatusCLI_SemanticOffGolden(t *testing.T) {
	st := availability.Status{
		Query:            availability.PathStatus{State: availability.StateOperational},
		Ingest:           availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
		QueryModesServed: testkit.StatusQueryModesServedOff,
		SemanticSearch:   &availability.SemanticSearchStatus{State: availability.SemanticSearchStateOff, Reason: availability.ReasonSemanticSearchOff},
	}
	for _, surface := range []string{testkit.StatusGoldenCLIJSON, testkit.StatusGoldenCLITable} {
		var out bytes.Buffer
		var err error
		if surface == testkit.StatusGoldenCLIJSON {
			err = renderStatusJSON(&out, st)
		} else {
			err = renderStatusTable(&out, st)
		}
		if err != nil {
			t.Fatal(err)
		}
		want, err := testkit.StatusGolden(testkit.StatusScenarioSemanticOff, surface)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(out.Bytes(), want) {
			t.Fatalf("%s bytes:\n%s\nwant:\n%s", surface, &out, want)
		}
	}
	// Even when no mode is served, the reason must precede later blocks.
	st.QueryModesServed = nil
	st.Query = availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonUpgradeInProgress}
	st.Upgrade = &availability.UpgradeProgress{InProgress: true}
	var out bytes.Buffer
	if err := renderStatusTable(&out, st); err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(out.String(), availability.ReasonSemanticSearchOff+"\nupgrade: in progress\n") {
		t.Fatalf("off reason placement without modes:\n%s", &out)
	}
}

// Both bindings consume these independently specified bytes, including the
// withheld form's placement before deployment fields.
func TestStatusCLI_CatchUpGoldens(t *testing.T) {
	cases := statusCases()
	for _, tc := range scopedStatusCases() {
		cases = append(cases, statusCase{name: tc.name, in: tc.in})
	}
	for _, tc := range cases {
		if tc.in.CatchUp == nil {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			for _, surface := range []string{testkit.StatusGoldenCLIJSON, testkit.StatusGoldenCLITable} {
				var out bytes.Buffer
				var err error
				if surface == testkit.StatusGoldenCLIJSON {
					err = renderStatusJSON(&out, tc.in)
				} else {
					err = renderStatusTable(&out, tc.in)
				}
				if err != nil {
					t.Fatal(err)
				}
				want, err := testkit.StatusGolden(tc.name, surface)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(out.Bytes(), want) {
					t.Fatalf("%s bytes:\n%s\nwant:\n%s", surface, &out, want)
				}
			}
		})
	}
}

// Synthetic renderer input pins placement even when adjacent optional blocks
// coexist. Projection separately decides which blocks are eligible.
func TestStatusCLI_CatchUpZeroAndPlacement(t *testing.T) {
	st := availability.Status{
		Query:          availability.PathStatus{State: availability.StateOperational},
		Ingest:         availability.PathStatus{State: availability.StateOperational},
		SemanticSearch: &availability.SemanticSearchStatus{State: availability.SemanticSearchStateOff, Reason: availability.ReasonSemanticSearchOff},
		CatchUp:        &availability.CatchUpProgress{InProgress: true},
		Supervisor:     &availability.SupervisorStatus{Heartbeat: availability.SupervisorNotRunning},
		Mode:           availability.ModeEnforced,
	}
	wantJSON := "{\n  \"query\": {\n    \"state\": \"operational\"\n  },\n  \"ingest\": {\n    \"state\": \"operational\"\n  },\n  \"semantic_search\": {\n    \"state\": \"off\",\n    \"reason\": " + fmt.Sprintf("%q", availability.ReasonSemanticSearchOff) + "\n  },\n  \"catch_up\": {\n    \"in_progress\": true,\n    \"done\": 0,\n    \"total\": 0\n  },\n  \"supervisor\": {\n    \"heartbeat\": \"not_running\"\n  },\n  \"mode\": \"enforced\"\n}\n"
	wantTable := "PATH    STATE        REASON\nquery   operational  -\ningest  operational  -\n" + availability.ReasonSemanticSearchOff + "\n" + fmt.Sprintf(testkit.StatusTableCatchUpCountsFormat, 0, 0) + "\nmode: enforced\nsupervisor: not_running\n"
	var jsonOut, tableOut bytes.Buffer
	if err := renderStatusJSON(&jsonOut, st); err != nil {
		t.Fatal(err)
	}
	if err := renderStatusTable(&tableOut, st); err != nil {
		t.Fatal(err)
	}
	if jsonOut.String() != wantJSON {
		t.Fatalf("JSON bytes:\n%s\nwant:\n%s", &jsonOut, wantJSON)
	}
	if tableOut.String() != wantTable {
		t.Fatalf("table bytes:\n%s\nwant:\n%s", &tableOut, wantTable)
	}
}

// Serial: the actual command must preserve absent/on bytes and follow each
// file edit. The stable open-mode fixture needs no wall-clock normalization.
func TestStatusCLI_SemanticSwitchGoldenInvocations(t *testing.T) {
	isolate(t)
	h := testkit.Load(t, testkit.Options{Channels: []string{}})
	llama := testkit.StartFakeLlamaServer(t)
	t.Setenv(config.LLMEndpointEnvVar, llama.URL)
	for _, state := range []string{"off", "on", "absent"} {
		t.Run(state, func(t *testing.T) {
			if state == "absent" {
				testkit.WithMissingConfig(t, h.StateDir)
			} else {
				testkit.WithSemanticSearchConfig(t, h.StateDir, state, "")
			}
			scenario := testkit.StatusScenarioHealthy
			if state == "off" {
				scenario = testkit.StatusScenarioSemanticOff
			}
			for _, surface := range []string{testkit.StatusGoldenCLIJSON, testkit.StatusGoldenCLITable} {
				args := []string{"--state-dir", h.StateDir, "status"}
				if surface == testkit.StatusGoldenCLIJSON {
					args = append(args, "--json")
				}
				code, out, diag := run(t, args...)
				if code != 0 || diag != "" {
					t.Fatalf("%s/%s exit=%d stderr=%q", state, surface, code, diag)
				}
				want, err := testkit.StatusGolden(scenario, surface)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal([]byte(out), want) {
					t.Fatalf("%s/%s bytes:\n%s\nwant:\n%s", state, surface, out, want)
				}
			}
		})
	}
}

// statusCases enumerates the state combinations the binding renders.
// Each Status is a synthetic input; no probe fan-out is invoked.
func statusCases() []statusCase {
	return []statusCase{
		{
			name: testkit.StatusScenarioCatchUpFull,
			in: availability.Status{
				Query:   availability.PathStatus{State: availability.StateOperational},
				Ingest:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
				CatchUp: &availability.CatchUpProgress{InProgress: true, Done: 4, Total: 7},
			},
			tableMust: []string{fmt.Sprintf(testkit.StatusTableCatchUpCountsFormat, 4, 7)},
		},
		{
			name: "both_operational",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateOperational},
			},
			tableMust: []string{
				testkit.StatusStateOperational,
			},
			tableForbid: []string{
				testkit.StatusStateNotOperational,
				availability.ReasonDatabaseUnavailable,
				availability.ReasonEmbedderDown,
				availability.ReasonChunkerDown,
				availability.ReasonNoIngestSource,
				availability.ReasonUpgradeInProgress,
			},
		},
		{
			name: "query_down_database",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
				Ingest: availability.PathStatus{State: availability.StateOperational},
			},
			tableMust: []string{
				testkit.StatusStateOperational,
				testkit.StatusStateNotOperational,
				availability.ReasonDatabaseUnavailable,
			},
		},
		{
			name: "ingest_down_chunker",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonChunkerDown},
			},
			tableMust: []string{
				testkit.StatusStateOperational,
				testkit.StatusStateNotOperational,
				availability.ReasonChunkerDown,
			},
		},
		{
			name: "both_down_database",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
			},
			tableMust: []string{
				testkit.StatusStateNotOperational,
				availability.ReasonDatabaseUnavailable,
			},
			tableForbid: []string{
				testkit.StatusStateOperational,
			},
		},
		{
			name: "upgrade_in_progress_with_counts",
			in: func() availability.Status {
				p := availability.UpgradeProgress{InProgress: true, Done: 4, Total: 7}
				r := availability.FormatUpgradeReason(p)
				return availability.Status{
					Query:   availability.PathStatus{State: availability.StateNotOperational, Reason: r},
					Ingest:  availability.PathStatus{State: availability.StateNotOperational, Reason: r},
					Upgrade: &p,
				}
			}(),
			tableMust: []string{
				testkit.StatusStateNotOperational,
				availability.ReasonUpgradeInProgress,
				// The renderer writes "upgrade: re-embedded X of Y"
				// on the trailing line. Both counts must appear so a
				// silent zeroing (fmt string swap) trips the test.
				"re-embedded 4 of 7",
			},
		},
	}
}

// TestStatusCLI_JSONRoundTripsInput proves --json is a verbatim
// re-serialization of the input Status: for every state combination
// the emitted bytes decode back into a Status that is DeepEqual to
// the input. If the binding silently renamed a field, dropped a key,
// or transformed a value, this test would surface it as a mismatch.
func TestStatusCLI_JSONRoundTripsInput(t *testing.T) {
	for _, tc := range statusCases() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusJSON(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusJSON: %v", err)
			}
			var got availability.Status
			if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
				t.Fatalf("decode --json output: %v\n--- output ---\n%s", err, buf.String())
			}
			if !reflect.DeepEqual(got, tc.in) {
				t.Fatalf("--json did not round-trip stubbed Status\nwant: %+v\n got: %+v\nraw: %s",
					tc.in, got, buf.String())
			}
		})
	}
}

// TestStatusCLI_JSONWireKeysMatchTestkit pins the field-name contract
// from the CLI side using the testkit constants. Decoding into a
// map[string]any and asserting the key set (per Status.Upgrade nil /
// non-nil) removes any risk that a future struct-tag typo silently
// passes reflect.DeepEqual against the same-typo input.
func TestStatusCLI_JSONWireKeysMatchTestkit(t *testing.T) {
	for _, tc := range statusCases() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusJSON(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusJSON: %v", err)
			}
			var m map[string]any
			if err := json.Unmarshal(buf.Bytes(), &m); err != nil {
				t.Fatalf("decode --json into map: %v", err)
			}
			wantKeys := testkit.StatusTopLevelKeysNoUpgrade
			if tc.in.Upgrade != nil {
				wantKeys = testkit.StatusTopLevelKeysWithUpgrade
			}
			if tc.in.CatchUp != nil {
				wantKeys = testkit.StatusKeysWith(wantKeys, testkit.StatusFieldCatchUp)
				block, _ := m[testkit.StatusFieldCatchUp].(map[string]any)
				if !reflect.DeepEqual(sortedKeys(block), sortedCopy(testkit.CatchUpProgressKeys)) {
					t.Fatalf("Catch-Up keys: %v", sortedKeys(block))
				}
			}
			if !reflect.DeepEqual(sortedKeys(m), sortedCopy(wantKeys)) {
				t.Fatalf("top-level keys: %v; want %v", sortedKeys(m), sortedCopy(wantKeys))
			}
			for _, k := range wantKeys {
				if _, ok := m[k]; !ok {
					t.Fatalf("--json missing top-level key %q; got %v", k, keysOf(m))
				}
			}
			if tc.in.Upgrade == nil {
				if _, ok := m[testkit.StatusFieldUpgrade]; ok {
					t.Fatalf("nil Status.Upgrade must elide %q from --json output; got %v",
						testkit.StatusFieldUpgrade, keysOf(m))
				}
			}
		})
	}
}

// TestStatusCLI_HumanTableContainsStateAndReasons pins the human table
// mode. For every case: the state words listed in tableMust appear at
// least once, the reason for every down path appears verbatim, and
// forbidden substrings (state words / reasons that should not apply)
// are absent. Progress-line rendering during upgrade is checked here
// too — "re-embedded X of Y" with counts drawn from the stub.
func TestStatusCLI_HumanTableContainsStateAndReasons(t *testing.T) {
	for _, tc := range statusCases() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusTable(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusTable: %v", err)
			}
			out := buf.String()
			for _, need := range tc.tableMust {
				if !strings.Contains(out, need) {
					t.Fatalf("table output missing %q\n--- output ---\n%s", need, out)
				}
			}
			for _, forbid := range tc.tableForbid {
				if wordRE(forbid).MatchString(out) {
					t.Fatalf("table output contains forbidden word %q\n--- output ---\n%s", forbid, out)
				}
			}
			// Additional invariants derived directly from the input struct:
			// the reason for each down path must appear in the table.
			for _, side := range []struct {
				label string
				p     availability.PathStatus
			}{
				{testkit.StatusFieldQuery, tc.in.Query},
				{testkit.StatusFieldIngest, tc.in.Ingest},
			} {
				if side.p.State == availability.StateNotOperational {
					if side.p.Reason == "" {
						t.Fatalf("test case built a not-operational path with empty reason: %s", side.label)
					}
					if !strings.Contains(out, side.p.Reason) {
						t.Fatalf("table output missing reason %q for %s path\n--- output ---\n%s",
							side.p.Reason, side.label, out)
					}
				}
			}
			// Row labels — the render lists exactly one row per path.
			for _, row := range []string{testkit.StatusFieldQuery, testkit.StatusFieldIngest} {
				if !strings.Contains(out, row) {
					t.Fatalf("table output missing %q row label\n--- output ---\n%s", row, out)
				}
			}
			// Upgrade line: present iff Upgrade is in progress, and the
			// counts must be rendered when Total > 0.
			if tc.in.Upgrade != nil && tc.in.Upgrade.InProgress {
				want := fmt.Sprintf("re-embedded %d of %d", tc.in.Upgrade.Done, tc.in.Upgrade.Total)
				if !strings.Contains(out, want) {
					t.Fatalf("upgrade progress line missing %q\n--- output ---\n%s", want, out)
				}
			} else {
				if strings.Contains(out, "upgrade:") {
					t.Fatalf("no-upgrade Status must not emit an upgrade line\n--- output ---\n%s", out)
				}
			}
		})
	}
}

// TestStatusCLI_HumanTableEmptyReasonRendersDash proves the operator
// affordance: an operational path's empty Reason renders as "-" so
// columns stay aligned. The JSON path never emits that substitute —
// the round-trip test above is the JSON-side counterpart.
func TestStatusCLI_HumanTableEmptyReasonRendersDash(t *testing.T) {
	s := availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateOperational},
	}
	var buf bytes.Buffer
	if err := renderStatusTable(&buf, s); err != nil {
		t.Fatalf("renderStatusTable: %v", err)
	}
	out := buf.String()
	// A "-" placeholder must appear in the reason column at least
	// twice (one per path) — a future codec change that starts
	// emitting an empty column would break the alignment contract.
	if strings.Count(out, "-") < 2 {
		t.Fatalf("empty reasons must render as \"-\"; got:\n%s", out)
	}
}

// TestStatusCLI_UpgradeTotalZeroOmitsCounts covers the "not yet
// counted" branch: Upgrade.InProgress=true with Total=0. The
// renderer must NOT print "re-embedded 0 of 0" — it uses the bare
// "upgrade: in progress" wording so an operator does not read a
// misleading zero-of-zero line.
func TestStatusCLI_UpgradeTotalZeroOmitsCounts(t *testing.T) {
	p := availability.UpgradeProgress{InProgress: true, Done: 0, Total: 0}
	s := availability.Status{
		Query:   availability.PathStatus{State: availability.StateNotOperational, Reason: availability.FormatUpgradeReason(p)},
		Ingest:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.FormatUpgradeReason(p)},
		Upgrade: &p,
	}
	var buf bytes.Buffer
	if err := renderStatusTable(&buf, s); err != nil {
		t.Fatalf("renderStatusTable: %v", err)
	}
	out := buf.String()
	if strings.Contains(out, "re-embedded 0 of 0") {
		t.Fatalf("Total=0 must NOT render zero-of-zero counts:\n%s", out)
	}
	if !strings.Contains(out, "upgrade: in progress") {
		t.Fatalf("Total=0 upgrade must render the bare progress line:\n%s", out)
	}
}

// keysOf returns the sorted key list of a map, for readable failure
// messages when the expected key set does not match.
func keysOf(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// Supervisor block. The cases below carry a block; the cases
// above carry none, and their unchanged expectations pin that a status
// without a block renders exactly as before. Every block key, verdict
// and child state comes from testkit constants.

// supervisorBlockTime is the fixed instant the block cases use.
var supervisorBlockTime = time.Date(2026, 10, 3, 12, 0, 0, 0, time.UTC)

// supervisorTableCase is one block-bearing status plus the supervisor
// table the renderer must print for it.
type supervisorTableCase struct {
	name      string
	in        availability.Status
	wantTable testkit.SupervisorTable
}

func supervisorTableCases() []supervisorTableCase {
	beat := supervisorBlockTime
	stamp := func(t time.Time) string { return t.Format(time.RFC3339) }
	code := 1
	exitAt := beat.Add(-5 * time.Second)
	nextAt := beat.Add(3 * time.Second)
	migZero := 0
	migOne := 1
	prog := availability.UpgradeProgress{InProgress: true, Done: 2, Total: 5}
	progReason := availability.FormatUpgradeReason(prog)
	return []supervisorTableCase{
		{
			name: "stale_with_children",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
				Supervisor: &availability.SupervisorStatus{
					Heartbeat:       availability.SupervisorNotRunning,
					LastHeartbeatAt: &beat,
					Children: []availability.SupervisorChild{
						{Name: "embedder", State: testkit.SupervisorChildNotStarted, Reason: supervise.ReasonDeviceOverrideNotListed},
						{
							Name:             "serve",
							State:            testkit.SupervisorChildBackoff,
							Reason:           "port busy",
							RestartsLastHour: 3,
							LastExit:         &availability.SupervisorChildExit{At: exitAt, Code: &code, Description: "exit status 1"},
							Backoff:          &availability.SupervisorChildBackoff{Delay: "8s", NextAttempt: nextAt},
						},
					},
				},
			},
			wantTable: testkit.SupervisorTable{
				Verdict:       testkit.SupervisorHeartbeatNotRunning,
				LastHeartbeat: stamp(beat),
				Children: []testkit.SupervisorTableRow{
					{
						Child: "embedder", State: testkit.SupervisorChildNotStarted, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell, Detail: supervise.ReasonDeviceOverrideNotListed,
					},
					{
						Child: "serve", State: testkit.SupervisorChildBackoff, RestartsLastHour: "3",
						LastExit: fmt.Sprintf(testkit.SupervisorTableLastExitFormat, "exit status 1", stamp(exitAt)),
						Detail: "port busy" + testkit.SupervisorTableDetailSeparator +
							fmt.Sprintf(testkit.SupervisorTableBackoffFormat, "8s", stamp(nextAt)),
					},
				},
			},
		},
		{
			// readiness_bound expired with the embedder still loading:
			// serve runs degraded and names it; the chunker was ready.
			name: "serve_started_degraded_embedder_missing",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
				Supervisor: &availability.SupervisorStatus{
					Heartbeat:       availability.SupervisorRunning,
					LastHeartbeatAt: &beat,
					Children: []availability.SupervisorChild{
						{Name: supervise.ChildChunker, State: testkit.SupervisorChildRunning},
						{Name: supervise.ChildEmbedder, State: testkit.SupervisorChildWaiting},
						{
							Name: supervise.ChildServe, State: testkit.SupervisorChildRunning,
							StartedDegraded: true, MissingSidecars: []string{supervise.ChildEmbedder},
						},
					},
				},
			},
			wantTable: testkit.SupervisorTable{
				Verdict:       testkit.SupervisorHeartbeatRunning,
				LastHeartbeat: stamp(beat),
				Children: []testkit.SupervisorTableRow{
					{
						Child: supervise.ChildChunker, State: testkit.SupervisorChildRunning, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell, Detail: testkit.SupervisorTableEmptyCell,
					},
					{
						Child: supervise.ChildEmbedder, State: testkit.SupervisorChildWaiting, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell, Detail: testkit.SupervisorTableEmptyCell,
					},
					{
						Child: supervise.ChildServe, State: testkit.SupervisorChildRunning, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell,
						Detail:   testkit.SupervisorTableDegradedDetail(supervise.ChildEmbedder),
					},
				},
			},
		},
		{
			// An unknown process holds the embedder's port and the
			// chunker keeps crashing: serve started with both missing.
			name: "embedder_port_conflict_chunker_backoff_serve_degraded_both",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonChunkerDown},
				Supervisor: &availability.SupervisorStatus{
					Heartbeat:       availability.SupervisorRunning,
					LastHeartbeatAt: &beat,
					Children: []availability.SupervisorChild{
						{
							Name: supervise.ChildChunker, State: testkit.SupervisorChildBackoff, RestartsLastHour: 4,
							LastExit: &availability.SupervisorChildExit{At: exitAt, Code: &code, Description: "exit status 1"},
							Backoff:  &availability.SupervisorChildBackoff{Delay: "16s", NextAttempt: nextAt},
						},
						{
							Name: supervise.ChildEmbedder, State: testkit.SupervisorChildPortConflict,
							Reason:  supervise.PortConflictReason(41001),
							Backoff: &availability.SupervisorChildBackoff{Delay: "2s", NextAttempt: nextAt},
						},
						{
							Name: supervise.ChildServe, State: testkit.SupervisorChildRunning,
							StartedDegraded: true, MissingSidecars: []string{supervise.ChildEmbedder, supervise.ChildChunker},
						},
					},
				},
			},
			wantTable: testkit.SupervisorTable{
				Verdict:       testkit.SupervisorHeartbeatRunning,
				LastHeartbeat: stamp(beat),
				Children: []testkit.SupervisorTableRow{
					{
						Child: supervise.ChildChunker, State: testkit.SupervisorChildBackoff, RestartsLastHour: "4",
						LastExit: fmt.Sprintf(testkit.SupervisorTableLastExitFormat, "exit status 1", stamp(exitAt)),
						Detail:   fmt.Sprintf(testkit.SupervisorTableBackoffFormat, "16s", stamp(nextAt)),
					},
					{
						Child: supervise.ChildEmbedder, State: testkit.SupervisorChildPortConflict, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell,
						Detail: supervise.PortConflictReason(41001) + testkit.SupervisorTableDetailSeparator +
							fmt.Sprintf(testkit.SupervisorTableBackoffFormat, "2s", stamp(nextAt)),
					},
					{
						Child: supervise.ChildServe, State: testkit.SupervisorChildRunning, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell,
						Detail:   testkit.SupervisorTableDegradedDetail(supervise.ChildEmbedder, supervise.ChildChunker),
					},
				},
			},
		},
		{
			// The supervisor is still bringing children up: serve is
			// held for the sidecars, and each not_started child shows
			// its recorded reason.
			name: "not_started_reasons",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
				Supervisor: &availability.SupervisorStatus{
					Heartbeat:       availability.SupervisorRunning,
					LastHeartbeatAt: &beat,
					Children: []availability.SupervisorChild{
						{
							Name: supervise.ChildChunker, State: testkit.SupervisorChildNotStarted, Reason: supervise.ReasonLaunchFailed,
							Backoff: &availability.SupervisorChildBackoff{Delay: "1s", NextAttempt: nextAt},
						},
						{Name: supervise.ChildEmbedder, State: testkit.SupervisorChildNotStarted, Reason: supervise.ReasonSupervisorStarting},
						{Name: supervise.ChildServe, State: testkit.SupervisorChildNotStarted, Reason: supervise.ReasonAwaitingSidecars},
					},
				},
			},
			wantTable: testkit.SupervisorTable{
				Verdict:       testkit.SupervisorHeartbeatRunning,
				LastHeartbeat: stamp(beat),
				Children: []testkit.SupervisorTableRow{
					{
						Child: supervise.ChildChunker, State: testkit.SupervisorChildNotStarted, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell,
						Detail: supervise.ReasonLaunchFailed + testkit.SupervisorTableDetailSeparator +
							fmt.Sprintf(testkit.SupervisorTableBackoffFormat, "1s", stamp(nextAt)),
					},
					{
						Child: supervise.ChildEmbedder, State: testkit.SupervisorChildNotStarted, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell, Detail: supervise.ReasonSupervisorStarting,
					},
					{
						Child: supervise.ChildServe, State: testkit.SupervisorChildNotStarted, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell, Detail: supervise.ReasonAwaitingSidecars,
					},
				},
			},
		},
		{
			// The embedder runs on a whole GPU (index 0 shown, no MIG
			// part); serve and the chunker show no device.
			name: "embedder_device_gpu",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
				Supervisor: &availability.SupervisorStatus{
					Heartbeat:       availability.SupervisorRunning,
					LastHeartbeatAt: &beat,
					Children: []availability.SupervisorChild{
						{Name: supervise.ChildChunker, State: testkit.SupervisorChildRunning},
						{
							Name: supervise.ChildEmbedder, State: testkit.SupervisorChildRunning,
							Device: &availability.SupervisorChildDevice{UUID: testkit.SupervisorFixtureGPUDevice},
						},
						{Name: supervise.ChildServe, State: testkit.SupervisorChildRunning},
					},
				},
			},
			wantTable: testkit.SupervisorTable{
				Verdict:       testkit.SupervisorHeartbeatRunning,
				LastHeartbeat: stamp(beat),
				Children: []testkit.SupervisorTableRow{
					{
						Child: supervise.ChildChunker, State: testkit.SupervisorChildRunning, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell, Detail: testkit.SupervisorTableEmptyCell,
					},
					{
						Child: supervise.ChildEmbedder, State: testkit.SupervisorChildRunning, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell,
						Detail:   testkit.SupervisorTableDeviceDetail(testkit.SupervisorFixtureGPUDevice, 0, nil),
					},
					{
						Child: supervise.ChildServe, State: testkit.SupervisorChildRunning, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell, Detail: testkit.SupervisorTableEmptyCell,
					},
				},
			},
		},
		{
			// The chunker on the CPU, relaunched after an exit and waiting
			// for its health check: DETAIL "cpu"; the embedder shows its
			// MIG device.
			name: "chunker_device_mode_cpu",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
				Supervisor: &availability.SupervisorStatus{
					Heartbeat:       availability.SupervisorRunning,
					LastHeartbeatAt: &beat,
					Children: []availability.SupervisorChild{
						{
							Name: supervise.ChildChunker, State: testkit.SupervisorChildWaiting, RestartsLastHour: 1,
							LastExit:   &availability.SupervisorChildExit{At: exitAt, Code: &code, Description: "exit status 1"},
							DeviceMode: testkit.SupervisorDeviceModeCPU,
						},
						{
							Name: supervise.ChildEmbedder, State: testkit.SupervisorChildRunning,
							Device: &availability.SupervisorChildDevice{UUID: testkit.SupervisorFixtureMIGDevice, MIGDeviceIndex: &migZero},
						},
						{Name: supervise.ChildServe, State: testkit.SupervisorChildRunning},
					},
				},
			},
			wantTable: testkit.SupervisorTable{
				Verdict:       testkit.SupervisorHeartbeatRunning,
				LastHeartbeat: stamp(beat),
				Children: []testkit.SupervisorTableRow{
					{
						Child: supervise.ChildChunker, State: testkit.SupervisorChildWaiting, RestartsLastHour: "1",
						LastExit: fmt.Sprintf(testkit.SupervisorTableLastExitFormat, "exit status 1", stamp(exitAt)),
						Detail:   testkit.SupervisorTableCPU,
					},
					{
						Child: supervise.ChildEmbedder, State: testkit.SupervisorChildRunning, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell,
						Detail:   testkit.SupervisorTableDeviceDetail(testkit.SupervisorFixtureMIGDevice, 0, &migZero),
					},
					{
						Child: supervise.ChildServe, State: testkit.SupervisorChildRunning, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell, Detail: testkit.SupervisorTableEmptyCell,
					},
				},
			},
		},
		{
			// The chunker on a MIG device of its own (dedicated) beside the
			// embedder's: each shows its device, the mode not shown.
			name: "chunker_device_dedicated_mig",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
				Supervisor: &availability.SupervisorStatus{
					Heartbeat:       availability.SupervisorRunning,
					LastHeartbeatAt: &beat,
					Children: []availability.SupervisorChild{
						{
							Name: supervise.ChildChunker, State: testkit.SupervisorChildRunning, DeviceMode: testkit.SupervisorDeviceModeDedicated,
							Device: &availability.SupervisorChildDevice{UUID: testkit.SupervisorFixtureChunkerDevice, MIGDeviceIndex: &migOne},
						},
						{
							Name: supervise.ChildEmbedder, State: testkit.SupervisorChildRunning,
							Device: &availability.SupervisorChildDevice{UUID: testkit.SupervisorFixtureMIGDevice, MIGDeviceIndex: &migZero},
						},
					},
				},
			},
			wantTable: testkit.SupervisorTable{
				Verdict:       testkit.SupervisorHeartbeatRunning,
				LastHeartbeat: stamp(beat),
				Children: []testkit.SupervisorTableRow{
					{
						Child: supervise.ChildChunker, State: testkit.SupervisorChildRunning, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell,
						Detail:   testkit.SupervisorTableDeviceDetail(testkit.SupervisorFixtureChunkerDevice, 0, &migOne),
					},
					{
						Child: supervise.ChildEmbedder, State: testkit.SupervisorChildRunning, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell,
						Detail:   testkit.SupervisorTableDeviceDetail(testkit.SupervisorFixtureMIGDevice, 0, &migZero),
					},
				},
			},
		},
		{
			// The chunker sharing the embedder's whole GPU: both show the
			// same device.
			name: "chunker_device_shared_gpu",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
				Supervisor: &availability.SupervisorStatus{
					Heartbeat:       availability.SupervisorRunning,
					LastHeartbeatAt: &beat,
					Children: []availability.SupervisorChild{
						{
							Name: supervise.ChildChunker, State: testkit.SupervisorChildRunning, DeviceMode: testkit.SupervisorDeviceModeShared,
							Device: &availability.SupervisorChildDevice{UUID: testkit.SupervisorFixtureGPUDevice},
						},
						{
							Name: supervise.ChildEmbedder, State: testkit.SupervisorChildRunning,
							Device: &availability.SupervisorChildDevice{UUID: testkit.SupervisorFixtureGPUDevice},
						},
					},
				},
			},
			wantTable: testkit.SupervisorTable{
				Verdict:       testkit.SupervisorHeartbeatRunning,
				LastHeartbeat: stamp(beat),
				Children: []testkit.SupervisorTableRow{
					{
						Child: supervise.ChildChunker, State: testkit.SupervisorChildRunning, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell,
						Detail:   testkit.SupervisorTableDeviceDetail(testkit.SupervisorFixtureGPUDevice, 0, nil),
					},
					{
						Child: supervise.ChildEmbedder, State: testkit.SupervisorChildRunning, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell,
						Detail:   testkit.SupervisorTableDeviceDetail(testkit.SupervisorFixtureGPUDevice, 0, nil),
					},
				},
			},
		},
		{
			// A dedicated chunker with no spare device: its reason and
			// pending recheck, no mode, no device; serve started degraded
			// without it.
			name: "chunker_device_refused_serve_degraded",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
				Supervisor: &availability.SupervisorStatus{
					Heartbeat:       availability.SupervisorRunning,
					LastHeartbeatAt: &beat,
					Children: []availability.SupervisorChild{
						{
							Name: supervise.ChildChunker, State: testkit.SupervisorChildNotStarted,
							Reason:  testkit.SupervisorReasonChunkerDeviceNoneSpare,
							Backoff: &availability.SupervisorChildBackoff{Delay: "2s", NextAttempt: nextAt},
						},
						{
							Name: supervise.ChildServe, State: testkit.SupervisorChildRunning,
							StartedDegraded: true, MissingSidecars: []string{supervise.ChildChunker},
						},
					},
				},
			},
			wantTable: testkit.SupervisorTable{
				Verdict:       testkit.SupervisorHeartbeatRunning,
				LastHeartbeat: stamp(beat),
				Children: []testkit.SupervisorTableRow{
					{
						Child: supervise.ChildChunker, State: testkit.SupervisorChildNotStarted, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell,
						Detail: testkit.SupervisorReasonChunkerDeviceNoneSpare + testkit.SupervisorTableDetailSeparator +
							fmt.Sprintf(testkit.SupervisorTableBackoffFormat, "2s", stamp(nextAt)),
					},
					{
						Child: supervise.ChildServe, State: testkit.SupervisorChildRunning, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell,
						Detail:   testkit.SupervisorTableDegradedDetail(supervise.ChildChunker),
					},
				},
			},
		},
		{
			// No device could be used: the embedder shows its device
			// reason and pending recheck and no device; serve started
			// degraded without it.
			name: "embedder_device_refused_serve_degraded",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
				Supervisor: &availability.SupervisorStatus{
					Heartbeat:       availability.SupervisorRunning,
					LastHeartbeatAt: &beat,
					Children: []availability.SupervisorChild{
						{Name: supervise.ChildChunker, State: testkit.SupervisorChildRunning},
						{
							Name: supervise.ChildEmbedder, State: testkit.SupervisorChildNotStarted,
							Reason:  testkit.SupervisorReasonDeviceOverrideNotListed,
							Backoff: &availability.SupervisorChildBackoff{Delay: "2s", NextAttempt: nextAt},
						},
						{
							Name: supervise.ChildServe, State: testkit.SupervisorChildRunning,
							StartedDegraded: true, MissingSidecars: []string{supervise.ChildEmbedder},
						},
					},
				},
			},
			wantTable: testkit.SupervisorTable{
				Verdict:       testkit.SupervisorHeartbeatRunning,
				LastHeartbeat: stamp(beat),
				Children: []testkit.SupervisorTableRow{
					{
						Child: supervise.ChildChunker, State: testkit.SupervisorChildRunning, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell, Detail: testkit.SupervisorTableEmptyCell,
					},
					{
						Child: supervise.ChildEmbedder, State: testkit.SupervisorChildNotStarted, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell,
						Detail: testkit.SupervisorReasonDeviceOverrideNotListed + testkit.SupervisorTableDetailSeparator +
							fmt.Sprintf(testkit.SupervisorTableBackoffFormat, "2s", stamp(nextAt)),
					},
					{
						Child: supervise.ChildServe, State: testkit.SupervisorChildRunning, RestartsLastHour: "0",
						LastExit: testkit.SupervisorTableEmptyCell,
						Detail:   testkit.SupervisorTableDegradedDetail(supervise.ChildEmbedder),
					},
				},
			},
		},
		{
			// Render order of the DETAIL parts when a child carries all
			// four: reason, degraded start, device, backoff. The device is
			// a MIG device at index 0, which is shown.
			name: "detail_parts_in_order",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
				Supervisor: &availability.SupervisorStatus{
					Heartbeat:       availability.SupervisorRunning,
					LastHeartbeatAt: &beat,
					Children: []availability.SupervisorChild{{
						Name: supervise.ChildServe, State: testkit.SupervisorChildBackoff, Reason: "port busy",
						StartedDegraded: true, MissingSidecars: []string{supervise.ChildChunker},
						Device:  &availability.SupervisorChildDevice{UUID: testkit.SupervisorFixtureMIGDevice, GPUIndex: 2, MIGDeviceIndex: &migZero},
						Backoff: &availability.SupervisorChildBackoff{Delay: "8s", NextAttempt: nextAt},
					}},
				},
			},
			wantTable: testkit.SupervisorTable{
				Verdict:       testkit.SupervisorHeartbeatRunning,
				LastHeartbeat: stamp(beat),
				Children: []testkit.SupervisorTableRow{{
					Child: supervise.ChildServe, State: testkit.SupervisorChildBackoff, RestartsLastHour: "0",
					LastExit: testkit.SupervisorTableEmptyCell,
					Detail: strings.Join([]string{
						"port busy",
						testkit.SupervisorTableDegradedDetail(supervise.ChildChunker),
						testkit.SupervisorTableDeviceDetail(testkit.SupervisorFixtureMIGDevice, 2, &migZero),
						fmt.Sprintf(testkit.SupervisorTableBackoffFormat, "8s", stamp(nextAt)),
					}, testkit.SupervisorTableDetailSeparator),
				}},
			},
		},
		{
			name: "stopped_cleanly",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
				Supervisor: &availability.SupervisorStatus{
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
			},
			wantTable: testkit.SupervisorTable{
				Verdict:       testkit.SupervisorHeartbeatNotRunning,
				LastHeartbeat: stamp(beat),
				StoppedAt:     stamp(beat),
				Children: []testkit.SupervisorTableRow{
					{
						Child: "serve", State: testkit.SupervisorChildStopped, RestartsLastHour: "0",
						LastExit: fmt.Sprintf(testkit.SupervisorTableLastExitFormat, "signal: terminated", stamp(beat)),
						Detail:   testkit.SupervisorTableEmptyCell,
					},
				},
			},
		},
		{
			// The block follows the upgrade line; no children means
			// no child table.
			name: "running_no_children_during_upgrade",
			in: availability.Status{
				Query:      availability.PathStatus{State: availability.StateNotOperational, Reason: progReason},
				Ingest:     availability.PathStatus{State: availability.StateNotOperational, Reason: progReason},
				Upgrade:    &prog,
				Supervisor: &availability.SupervisorStatus{Heartbeat: availability.SupervisorRunning, LastHeartbeatAt: &beat},
			},
			wantTable: testkit.SupervisorTable{
				Verdict:       testkit.SupervisorHeartbeatRunning,
				LastHeartbeat: stamp(beat),
			},
		},
		{
			name: "state_unusable",
			in: availability.Status{
				Query:      availability.PathStatus{State: availability.StateOperational},
				Ingest:     availability.PathStatus{State: availability.StateOperational},
				Supervisor: &availability.SupervisorStatus{Heartbeat: availability.SupervisorUnreadable},
			},
			wantTable: testkit.SupervisorTable{Verdict: testkit.SupervisorHeartbeatUnreadable},
		},
	}
}

// withoutSupervisor returns s with its block removed.
func withoutSupervisor(s availability.Status) availability.Status {
	s.Supervisor = nil
	return s
}

// TestStatusCLI_SupervisorJSONRoundTripsAndOnlyAdds proves --json
// carries the block verbatim (round-trip DeepEqual, top-level keys
// exactly {query, ingest, [upgrade,] supervisor}) and that the block is
// the only addition: cutting it out at the byte level leaves exactly the
// bytes of the same status rendered without it.
func TestStatusCLI_SupervisorJSONRoundTripsAndOnlyAdds(t *testing.T) {
	for _, tc := range supervisorTableCases() {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusJSON(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusJSON: %v", err)
			}
			var got availability.Status
			if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
				t.Fatalf("decode --json output: %v\n--- output ---\n%s", err, buf.String())
			}
			if !reflect.DeepEqual(got, tc.in) {
				t.Fatalf("--json did not round-trip the block\nwant: %+v\n got: %+v\nraw: %s", tc.in, got, buf.String())
			}
			var m map[string]any
			if err := json.Unmarshal(buf.Bytes(), &m); err != nil {
				t.Fatalf("decode --json into map: %v", err)
			}
			wantKeys := testkit.StatusTopLevelKeysWithSupervisor
			if tc.in.Upgrade != nil {
				wantKeys = append(append([]string(nil), wantKeys...), testkit.StatusFieldUpgrade)
			}
			gotKeys := keysOf(m)
			sort.Strings(gotKeys)
			wantSorted := append([]string(nil), wantKeys...)
			sort.Strings(wantSorted)
			if !reflect.DeepEqual(gotKeys, wantSorted) {
				t.Fatalf("--json top-level keys = %v, want %v", gotKeys, wantSorted)
			}

			stripped, err := testkit.StripSupervisorJSON(buf.Bytes())
			if err != nil {
				t.Fatalf("StripSupervisorJSON: %v\n--- output ---\n%s", err, buf.String())
			}
			var plain bytes.Buffer
			if err := renderStatusJSON(&plain, withoutSupervisor(tc.in)); err != nil {
				t.Fatalf("renderStatusJSON(no block): %v", err)
			}
			if !bytes.Equal(stripped, plain.Bytes()) {
				t.Fatalf("--json differs beyond the block\n--- stripped ---\n%s\n--- without block ---\n%s", stripped, plain.Bytes())
			}
		})
	}
}

// TestStatusCLI_SupervisorTable pins the table's supervisor block: the
// verdict line with its recorded times, and one aligned row per child
// with its state, restart count, last exit and detail (or the dash
// placeholder). The block comes after everything else: cutting it off
// leaves exactly the table of the same status without a block.
func TestStatusCLI_SupervisorTable(t *testing.T) {
	for _, tc := range supervisorTableCases() {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusTable(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusTable: %v", err)
			}
			got, err := testkit.ParseSupervisorTable(buf.Bytes())
			if err != nil {
				t.Fatalf("ParseSupervisorTable: %v\n--- output ---\n%s", err, buf.String())
			}
			if !reflect.DeepEqual(got, tc.wantTable) {
				t.Fatalf("supervisor table mismatch\nwant: %+v\n got: %+v\n--- output ---\n%s", tc.wantTable, got, buf.String())
			}

			stripped, err := testkit.StripSupervisorTable(buf.Bytes())
			if err != nil {
				t.Fatalf("StripSupervisorTable: %v", err)
			}
			var plain bytes.Buffer
			if err := renderStatusTable(&plain, withoutSupervisor(tc.in)); err != nil {
				t.Fatalf("renderStatusTable(no block): %v", err)
			}
			if !bytes.Equal(stripped, plain.Bytes()) {
				t.Fatalf("table differs beyond the block\n--- stripped ---\n%s\n--- without block ---\n%s", stripped, plain.Bytes())
			}
		})
	}
}

// TestStatusCLI_NoSupervisorBlockNoSupervisorLine pins that a status
// without a block prints no supervisor line in table mode.
func TestStatusCLI_NoSupervisorBlockNoSupervisorLine(t *testing.T) {
	for _, tc := range statusCases() {
		var buf bytes.Buffer
		if err := renderStatusTable(&buf, tc.in); err != nil {
			t.Fatalf("%s: renderStatusTable: %v", tc.name, err)
		}
		if _, err := testkit.ParseSupervisorTable(buf.Bytes()); err == nil {
			t.Fatalf("%s: table without a block has a supervisor line:\n%s", tc.name, buf.String())
		}
	}
}

// supervisorDocExampleTable is the table example under "Supervisor
// block" in docs/reference/surfaces.md, byte for byte: serve exited and
// waiting to be relaunched. The other table tests read the block back
// through testkit.ParseSupervisorTable; this and
// supervisorDocExampleSidecarsBlock are the places its layout (column
// order, padding, separators, time format) is pinned exactly.
const supervisorDocExampleTable = `PATH    STATE            REASON
query   operational      -
ingest  not_operational  no ingest source configured
supervisor: running, last heartbeat 2026-10-03T12:00:00Z
CHILD  STATE    RESTARTS_LAST_HOUR  LAST_EXIT                              DETAIL
serve  backoff  3                   exit status 1 at 2026-10-03T11:59:55Z  backoff 8s, next attempt at 2026-10-03T12:00:03Z
`

// supervisorDocExampleSidecarsBlock is the three-child example in the
// same section, byte for byte: the chunker running in cpu mode, the
// embedder's port held by another program and serve launched degraded
// without it. The doc shows the supervisor block alone (from its
// verdict line on).
const supervisorDocExampleSidecarsBlock = `supervisor: running, last heartbeat 2026-10-03T12:00:00Z
CHILD     STATE          RESTARTS_LAST_HOUR  LAST_EXIT  DETAIL
chunker   running        0                   -          cpu
embedder  port_conflict  0                   -          port 8080 is held by a process this supervisor did not start; backoff 8s, next attempt at 2026-10-03T12:00:03Z
serve     running        0                   -          started degraded, not ready: embedder
`

// supervisorDocExampleMIGBlock is the third table example in the same
// section, byte for byte: every child running, the chunker in cpu mode
// and the embedder launched on the first MIG device of GPU 0. The doc
// shows the supervisor block alone and the placeholder "MIG-<uuid>" as
// the device UUID.
const supervisorDocExampleMIGBlock = `supervisor: running, last heartbeat 2026-10-03T12:00:00Z
CHILD     STATE    RESTARTS_LAST_HOUR  LAST_EXIT  DETAIL
chunker   running  0                   -          cpu
embedder  running  0                   -          device MIG-<uuid> (GPU 0, MIG device 0)
serve     running  0                   -          -
`

// surfacesDocPath is docs/reference/surfaces.md relative to this
// package's directory (go test runs with the package dir as cwd).
const surfacesDocPath = "../../docs/reference/surfaces.md"

// setupDocPath is docs/operator/setup.md, relative like surfacesDocPath.
const setupDocPath = "../../docs/operator/setup.md"

// setupDocHeartbeatTime is the placeholder setup.md's healthy-start
// example shows in place of the heartbeat time.
const setupDocHeartbeatTime = "<time>"

// TestStatusCLI_SupervisorTableExactBytes renders the status behind each
// surfaces.md supervisor table example and requires the exact bytes of
// that example, then requires the doc to still carry those bytes, so
// neither the renderer nor a doc example can drift alone; the MIG
// example is also required in setup.md's "Health check". The statuses
// carry sub-second times, as a supervisor records them, to pin that the
// table prints whole seconds.
func TestStatusCLI_SupervisorTableExactBytes(t *testing.T) {
	beat := supervisorBlockTime.Add(123456789 * time.Nanosecond)
	exitAt := supervisorBlockTime.Add(-5*time.Second + 250*time.Millisecond)
	nextAt := supervisorBlockTime.Add(3*time.Second + 500*time.Millisecond)
	code := 1
	migDevice0 := 0
	paths := availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
	}
	cases := []struct {
		name     string
		children []availability.SupervisorChild
		// blockOnly: the example is the supervisor block alone, so only
		// the output from the verdict line on is compared.
		blockOnly bool
		want      string
		// inSetupDoc: setup.md's healthy start under "Health check" is
		// the same block with the heartbeat time shown as
		// setupDocHeartbeatTime.
		inSetupDoc bool
	}{
		{
			name: "serve in backoff",
			children: []availability.SupervisorChild{{
				Name:             "serve",
				State:            testkit.SupervisorChildBackoff,
				RestartsLastHour: 3,
				LastExit:         &availability.SupervisorChildExit{At: exitAt, Code: &code, Description: "exit status 1"},
				Backoff:          &availability.SupervisorChildBackoff{Delay: "8s", NextAttempt: nextAt},
			}},
			want: supervisorDocExampleTable,
		},
		{
			name: "embedder port conflict, serve degraded",
			children: []availability.SupervisorChild{
				{Name: "chunker", State: testkit.SupervisorChildRunning, DeviceMode: testkit.SupervisorDeviceModeCPU},
				{
					Name:    "embedder",
					State:   testkit.SupervisorChildPortConflict,
					Reason:  supervise.PortConflictReason(8080),
					Backoff: &availability.SupervisorChildBackoff{Delay: "8s", NextAttempt: nextAt},
				},
				{Name: "serve", State: testkit.SupervisorChildRunning, StartedDegraded: true, MissingSidecars: []string{"embedder"}},
			},
			blockOnly: true,
			want:      supervisorDocExampleSidecarsBlock,
		},
		{
			name: "all running, embedder on a MIG device",
			children: []availability.SupervisorChild{
				{Name: "chunker", State: testkit.SupervisorChildRunning, DeviceMode: testkit.SupervisorDeviceModeCPU},
				{
					Name:   "embedder",
					State:  testkit.SupervisorChildRunning,
					Device: &availability.SupervisorChildDevice{UUID: "MIG-<uuid>", GPUIndex: 0, MIGDeviceIndex: &migDevice0},
				},
				{Name: "serve", State: testkit.SupervisorChildRunning},
			},
			blockOnly:  true,
			want:       supervisorDocExampleMIGBlock,
			inSetupDoc: true,
		},
	}
	doc, err := os.ReadFile(surfacesDocPath)
	if err != nil {
		t.Fatalf("read %s: %v", surfacesDocPath, err)
	}
	setupDoc, err := os.ReadFile(setupDocPath)
	if err != nil {
		t.Fatalf("read %s: %v", setupDocPath, err)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := paths
			in.Supervisor = &availability.SupervisorStatus{
				Heartbeat:       availability.SupervisorRunning,
				LastHeartbeatAt: &beat,
				Children:        tc.children,
			}
			var buf bytes.Buffer
			if err := renderStatusTable(&buf, in); err != nil {
				t.Fatalf("renderStatusTable: %v", err)
			}
			got := buf.String()
			if tc.blockOnly {
				i := strings.Index(got, "\nsupervisor: ")
				if i < 0 {
					t.Fatalf("table has no supervisor block:\n%s", got)
				}
				got = got[i+1:]
			}
			if got != tc.want {
				t.Fatalf("table bytes mismatch\n--- want ---\n%q\n--- got ---\n%q", tc.want, got)
			}
			if !bytes.Contains(doc, []byte("```\n"+tc.want+"```\n")) {
				t.Fatalf("%s no longer carries this supervisor table example as a code block:\n%s", surfacesDocPath, tc.want)
			}
			if tc.inSetupDoc {
				setupWant := strings.Replace(tc.want, supervisorBlockTime.Format(time.RFC3339), setupDocHeartbeatTime, 1)
				if setupWant == tc.want {
					t.Fatalf("example has no heartbeat time %s to show as %s", supervisorBlockTime.Format(time.RFC3339), setupDocHeartbeatTime)
				}
				if !bytes.Contains(setupDoc, []byte("```\n"+setupWant+"```\n")) {
					t.Fatalf("%s no longer carries this healthy-start example as a code block:\n%s", setupDocPath, setupWant)
				}
			}
		})
	}
}

// Deployment fields. The cases below carry a mode and
// possibly a config problem; every case above is open mode and carries
// neither.

// deploymentStatusCase is one status with deployment fields, the
// top-level and config_problem key sets --json must emit for it, the
// admin-secret state spelling it must carry ("" when it has no block),
// and the deployment lines the table must print.
type deploymentStatusCase struct {
	name        string
	in          availability.Status
	wantKeys    []string
	problemKeys []string
	adminState  string
	wantLines   []string
}

// deploymentConfigProblem builds the status form of a config problem
// the way serve and the CLI do: the message is the formatter's text.
func deploymentConfigProblem(e *config.ConnectorsConfigError) *availability.ConfigProblem {
	return &availability.ConfigProblem{
		File:     e.Path,
		Problem:  e.Problem.Code(),
		Key:      e.Key,
		Line:     e.Line,
		Instance: e.Instance,
		Message:  config.FormatConnectorsConfigError(e),
	}
}

func deploymentStatusCases() []deploymentStatusCase {
	path := config.ConnectorsConfigPath(os.TempDir())
	keyLine := deploymentConfigProblem(&config.ConnectorsConfigError{
		Path: path, Problem: config.ConnectorsConfigMalformedDuration, Key: "cycle_interval", Line: 4,
	})
	lineOnly := deploymentConfigProblem(&config.ConnectorsConfigError{
		Path: path, Problem: config.ConnectorsConfigUnknownKey, Line: 7,
	})
	fileOnly := deploymentConfigProblem(&config.ConnectorsConfigError{
		Path: path, Problem: config.ConnectorsConfigFileUnreadable,
	})
	missing := deploymentConfigProblem(&config.ConnectorsConfigError{
		Path: path, Problem: config.ConnectorsConfigMissingWithInstanceData, Instance: testkit.ConnectorsInstanceWork,
	})
	up := availability.PathStatus{State: availability.StateOperational}
	prog := availability.UpgradeProgress{InProgress: true, Done: 2, Total: 5}
	progDown := availability.PathStatus{State: availability.StateNotOperational, Reason: availability.FormatUpgradeReason(prog)}
	beat := supervisorBlockTime
	sup := &availability.SupervisorStatus{
		Heartbeat:       availability.SupervisorRunning,
		LastHeartbeatAt: &beat,
		Children:        []availability.SupervisorChild{{Name: supervise.ChildServe, State: testkit.SupervisorChildRunning}},
	}
	modeLine := func(m string) string { return testkit.StatusTableModePrefix + m }
	problemLine := func(p *availability.ConfigProblem) string { return testkit.StatusTableConfigProblemPrefix + p.Message }
	adminLine := func(state string) string { return testkit.StatusTableAdminSecretPrefix + state }
	admin := func(state availability.AdminSecretState) *availability.AdminSecretStatus {
		return &availability.AdminSecretStatus{State: state}
	}
	withKeys := func(base []string, extra ...string) []string {
		return append(append([]string(nil), base...), extra...)
	}
	// One connector deployment per admin-secret state: the wire value
	// (availability) must render as the testkit spelling.
	adminStates := []struct {
		in   availability.AdminSecretState
		want string
	}{
		{availability.AdminSecretAbsent, testkit.StatusAdminSecretAbsent},
		{availability.AdminSecretRejected, testkit.StatusAdminSecretRejected},
		{availability.AdminSecretInsecure, testkit.StatusAdminSecretInsecure},
		{availability.AdminSecretPresent, testkit.StatusAdminSecretPresent},
	}
	var adminCases []deploymentStatusCase
	for _, a := range adminStates {
		adminCases = append(adminCases, deploymentStatusCase{
			name:       "connector_deployment_admin_secret_" + a.want,
			in:         availability.Status{Query: up, Ingest: up, Mode: availability.ModeEnforced, AdminSecret: admin(a.in)},
			wantKeys:   testkit.StatusTopLevelKeysConnectorDeploymentAdminSecret,
			adminState: a.want,
			wantLines:  []string{modeLine(testkit.StatusModeEnforced), adminLine(a.want)},
		})
	}
	adminCases = append(adminCases, deploymentStatusCase{
		name: "connector_deployment_admin_secret_upgrade_and_supervisor",
		in: availability.Status{
			Query: progDown, Ingest: progDown, Upgrade: &prog, Supervisor: sup, Mode: availability.ModeEnforced,
			AdminSecret: admin(availability.AdminSecretRejected),
		},
		wantKeys:   withKeys(testkit.StatusTopLevelKeysConnectorDeploymentAdminSecret, testkit.StatusFieldUpgrade, testkit.StatusFieldSupervisor),
		adminState: testkit.StatusAdminSecretRejected,
		wantLines:  []string{modeLine(testkit.StatusModeEnforced), adminLine(testkit.StatusAdminSecretRejected)},
	})
	// Under a config problem the admin-secret line follows the
	// config-problem line.
	adminCases = append(adminCases, deploymentStatusCase{
		name: "config_problem_admin_secret_insecure",
		in: availability.Status{
			Query: up, Ingest: up, Mode: availability.ModeUndetermined, ConfigProblem: keyLine,
			AdminSecret: admin(availability.AdminSecretInsecure),
		},
		wantKeys:    testkit.StatusTopLevelKeysConfigProblemAdminSecret,
		problemKeys: testkit.ConfigProblemKeysKeyAndLine,
		adminState:  testkit.StatusAdminSecretInsecure,
		wantLines:   []string{modeLine(testkit.StatusModeUndetermined), problemLine(keyLine), adminLine(testkit.StatusAdminSecretInsecure)},
	})
	// visibility.yaml: disabled mode carries its
	// warning, the "visibility config missing" condition keeps the mode
	// enforced, and an invalid file or pair leaves it undetermined.
	visPath := config.VisibilityConfigPath(os.TempDir())
	warningLine := func(w string) string { return testkit.StatusTableModeWarningPrefix + w }
	missingVis := &availability.ConfigProblem{
		File: visPath, Problem: availability.ConfigProblemVisibilityConfigMissing, Message: core.RefusalVisibilityConfigMissing,
	}
	visInvalid := &config.VisibilityConfigError{Path: visPath, Problem: config.VisibilityConfigMalformedDuration, Key: config.ConfigPairVisibilityKey, Line: 3}
	visKeyLine := &availability.ConfigProblem{
		File: visPath, Problem: visInvalid.Problem.Code(), Key: visInvalid.Key, Line: visInvalid.Line,
		Message: config.FormatVisibilityConfigError(visInvalid),
	}
	pairProblem := func(connLine, visLine int) *availability.ConfigProblem {
		e := &config.ConfigPairError{ConnectorsPath: path, ConnectorsLine: connLine, VisibilityPath: visPath, VisibilityLine: visLine}
		return &availability.ConfigProblem{
			File: path, Problem: config.ConfigPairProblemCode, Key: config.ConfigPairConnectorsKey, Line: connLine,
			PairFile: visPath, PairKey: config.ConfigPairVisibilityKey, PairLine: visLine,
			Message: config.FormatConfigPairError(e),
		}
	}
	pairLines, pairDefaults := pairProblem(4, 2), pairProblem(0, 0)
	adminCases = append(adminCases,
		deploymentStatusCase{
			name: "disabled_mode_admin_secret_present",
			in: availability.Status{
				Query: up, Ingest: up, Mode: availability.ModeDisabled, ModeWarnings: []string{core.DisabledModeWarning},
				AdminSecret: admin(availability.AdminSecretPresent),
			},
			wantKeys:   testkit.StatusTopLevelKeysDisabledAdminSecret,
			adminState: testkit.StatusAdminSecretPresent,
			wantLines: []string{
				modeLine(testkit.StatusModeDisabled), warningLine(core.DisabledModeWarning), adminLine(testkit.StatusAdminSecretPresent),
			},
		},
		deploymentStatusCase{
			name: "disabled_mode_upgrade_and_supervisor",
			in: availability.Status{
				Query: progDown, Ingest: progDown, Upgrade: &prog, Supervisor: sup,
				Mode: availability.ModeDisabled, ModeWarnings: []string{core.DisabledModeWarning},
				AdminSecret: admin(availability.AdminSecretAbsent),
			},
			wantKeys:   withKeys(testkit.StatusTopLevelKeysDisabledAdminSecret, testkit.StatusFieldUpgrade, testkit.StatusFieldSupervisor),
			adminState: testkit.StatusAdminSecretAbsent,
			wantLines: []string{
				modeLine(testkit.StatusModeDisabled), warningLine(core.DisabledModeWarning), adminLine(testkit.StatusAdminSecretAbsent),
			},
		},
		deploymentStatusCase{
			name: "visibility_config_missing_admin_secret_present",
			in: availability.Status{
				Query: up, Ingest: up, Mode: availability.ModeEnforced, ConfigProblem: missingVis,
				AdminSecret: admin(availability.AdminSecretPresent),
			},
			wantKeys:    testkit.StatusTopLevelKeysVisibilityConfigMissingAdminSecret,
			problemKeys: testkit.ConfigProblemKeysVisibilityConfigMissing,
			adminState:  testkit.StatusAdminSecretPresent,
			wantLines: []string{
				modeLine(testkit.StatusModeEnforced), problemLine(missingVis), adminLine(testkit.StatusAdminSecretPresent),
			},
		},
		deploymentStatusCase{
			name: "visibility_config_problem_admin_secret_absent",
			in: availability.Status{
				Query: up, Ingest: up, Mode: availability.ModeUndetermined, ConfigProblem: visKeyLine,
				AdminSecret: admin(availability.AdminSecretAbsent),
			},
			wantKeys:    testkit.StatusTopLevelKeysConfigProblemAdminSecret,
			problemKeys: testkit.ConfigProblemKeysKeyAndLine,
			adminState:  testkit.StatusAdminSecretAbsent,
			wantLines: []string{
				modeLine(testkit.StatusModeUndetermined), problemLine(visKeyLine), adminLine(testkit.StatusAdminSecretAbsent),
			},
		},
		deploymentStatusCase{
			name: "config_pair_both_lines_admin_secret_absent",
			in: availability.Status{
				Query: up, Ingest: up, Mode: availability.ModeUndetermined, ConfigProblem: pairLines,
				AdminSecret: admin(availability.AdminSecretAbsent),
			},
			wantKeys:    testkit.StatusTopLevelKeysConfigProblemAdminSecret,
			problemKeys: testkit.ConfigProblemKeysPairLines(true, true),
			adminState:  testkit.StatusAdminSecretAbsent,
			wantLines: []string{
				modeLine(testkit.StatusModeUndetermined), problemLine(pairLines), adminLine(testkit.StatusAdminSecretAbsent),
			},
		},
		deploymentStatusCase{
			name: "config_pair_both_defaults_admin_secret_absent",
			in: availability.Status{
				Query: up, Ingest: up, Mode: availability.ModeUndetermined, ConfigProblem: pairDefaults,
				AdminSecret: admin(availability.AdminSecretAbsent),
			},
			wantKeys:    testkit.StatusTopLevelKeysConfigProblemAdminSecret,
			problemKeys: testkit.ConfigProblemKeysPairLines(false, false),
			adminState:  testkit.StatusAdminSecretAbsent,
			wantLines: []string{
				modeLine(testkit.StatusModeUndetermined), problemLine(pairDefaults), adminLine(testkit.StatusAdminSecretAbsent),
			},
		},
	)
	return append([]deploymentStatusCase{
		{
			name:      "connector_deployment",
			in:        availability.Status{Query: up, Ingest: up, Mode: availability.ModeEnforced},
			wantKeys:  testkit.StatusTopLevelKeysConnectorDeployment,
			wantLines: []string{modeLine(testkit.StatusModeEnforced)},
		},
		{
			name: "connector_deployment_upgrade_and_supervisor",
			in: availability.Status{
				Query: progDown, Ingest: progDown, Upgrade: &prog, Supervisor: sup, Mode: availability.ModeEnforced,
			},
			wantKeys:  withKeys(testkit.StatusTopLevelKeysConnectorDeployment, testkit.StatusFieldUpgrade, testkit.StatusFieldSupervisor),
			wantLines: []string{modeLine(testkit.StatusModeEnforced)},
		},
		{
			name:        "config_problem_key_and_line",
			in:          availability.Status{Query: up, Ingest: up, Mode: availability.ModeUndetermined, ConfigProblem: keyLine},
			wantKeys:    testkit.StatusTopLevelKeysConfigProblem,
			problemKeys: testkit.ConfigProblemKeysKeyAndLine,
			wantLines:   []string{modeLine(testkit.StatusModeUndetermined), problemLine(keyLine)},
		},
		{
			name:        "config_problem_line_only",
			in:          availability.Status{Query: up, Ingest: up, Mode: availability.ModeUndetermined, ConfigProblem: lineOnly},
			wantKeys:    testkit.StatusTopLevelKeysConfigProblem,
			problemKeys: testkit.ConfigProblemKeysLineOnly,
			wantLines:   []string{modeLine(testkit.StatusModeUndetermined), problemLine(lineOnly)},
		},
		{
			name:        "config_problem_file_only",
			in:          availability.Status{Query: up, Ingest: up, Mode: availability.ModeUndetermined, ConfigProblem: fileOnly},
			wantKeys:    testkit.StatusTopLevelKeysConfigProblem,
			problemKeys: testkit.ConfigProblemKeysFileOnly,
			wantLines:   []string{modeLine(testkit.StatusModeUndetermined), problemLine(fileOnly)},
		},
		{
			name: "config_problem_instance_upgrade_and_supervisor",
			in: availability.Status{
				Query: progDown, Ingest: progDown, Upgrade: &prog, Supervisor: sup,
				Mode: availability.ModeUndetermined, ConfigProblem: missing,
			},
			wantKeys:    withKeys(testkit.StatusTopLevelKeysConfigProblem, testkit.StatusFieldUpgrade, testkit.StatusFieldSupervisor),
			problemKeys: testkit.ConfigProblemKeysInstance,
			wantLines:   []string{modeLine(testkit.StatusModeUndetermined), problemLine(missing)},
		},
	}, adminCases...)
}

// withoutDeployment returns s with its mode, mode warnings, config
// problem and admin-secret block removed: the open-mode status for the
// same service state.
func withoutDeployment(s availability.Status) availability.Status {
	s.Mode = ""
	s.ModeWarnings = nil
	s.ConfigProblem = nil
	s.AdminSecret = nil
	return s
}

// TestStatusCLI_DeploymentJSONRoundTripsWithTestkitKeys proves --json
// carries the mode, config problem and admin-secret block verbatim
// (round-trip DeepEqual), with exactly the testkit top-level,
// config_problem and admin_secret key sets and the testkit mode and
// admin-secret state spellings.
func TestStatusCLI_DeploymentJSONRoundTripsWithTestkitKeys(t *testing.T) {
	for _, tc := range deploymentStatusCases() {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusJSON(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusJSON: %v", err)
			}
			var got availability.Status
			if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
				t.Fatalf("decode --json output: %v\n%s", err, buf.String())
			}
			if !reflect.DeepEqual(got, tc.in) {
				t.Fatalf("--json did not round-trip\nwant: %+v\n got: %+v\nraw: %s", tc.in, got, buf.String())
			}
			var m map[string]any
			if err := json.Unmarshal(buf.Bytes(), &m); err != nil {
				t.Fatalf("decode --json into map: %v", err)
			}
			if gotKeys, want := sortedKeys(m), sortedCopy(tc.wantKeys); !reflect.DeepEqual(gotKeys, want) {
				t.Fatalf("--json top-level keys = %v, want %v", gotKeys, want)
			}
			if mode, _ := m[testkit.StatusFieldMode].(string); mode != tc.in.Mode.String() {
				t.Fatalf("--json %s = %q, want %q", testkit.StatusFieldMode, mode, tc.in.Mode)
			}
			if tc.adminState != "" {
				as, ok := m[testkit.StatusFieldAdminSecret].(map[string]any)
				if !ok {
					t.Fatalf("--json %s is %T, want an object", testkit.StatusFieldAdminSecret, m[testkit.StatusFieldAdminSecret])
				}
				if gotKeys, want := sortedKeys(as), sortedCopy(testkit.AdminSecretKeys); !reflect.DeepEqual(gotKeys, want) {
					t.Fatalf("--json %s keys = %v, want %v", testkit.StatusFieldAdminSecret, gotKeys, want)
				}
				if state, _ := as[testkit.AdminSecretFieldState].(string); state != tc.adminState {
					t.Fatalf("--json %s.%s = %q, want %q", testkit.StatusFieldAdminSecret, testkit.AdminSecretFieldState, state, tc.adminState)
				}
			}
			if tc.problemKeys == nil {
				return
			}
			cp, ok := m[testkit.StatusFieldConfigProblem].(map[string]any)
			if !ok {
				t.Fatalf("--json %s is %T, want an object", testkit.StatusFieldConfigProblem, m[testkit.StatusFieldConfigProblem])
			}
			if gotKeys, want := sortedKeys(cp), sortedCopy(tc.problemKeys); !reflect.DeepEqual(gotKeys, want) {
				t.Fatalf("--json %s keys = %v, want %v", testkit.StatusFieldConfigProblem, gotKeys, want)
			}
			if msg, _ := cp[testkit.ConfigProblemFieldMessage].(string); msg != tc.in.ConfigProblem.Message {
				t.Fatalf("--json %s.%s = %q, want %q", testkit.StatusFieldConfigProblem, testkit.ConfigProblemFieldMessage, msg, tc.in.ConfigProblem.Message)
			}
		})
	}
}

// TestStatusCLI_DeploymentTableLines pins the table's deployment lines:
// "mode: <mode>", then one "mode warning: <warning>" per mode warning
// (disabled mode), then under a config problem (or with visibility.yaml
// missing) "config problem:
// <message>", then in a connector deployment or under a config problem
// "admin secret: <state>", in that order, after the path table and any
// upgrade line and before the supervisor block. Removing them leaves exactly the open-mode table
// of the same service state, so they are the only addition.
func TestStatusCLI_DeploymentTableLines(t *testing.T) {
	for _, tc := range deploymentStatusCases() {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusTable(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusTable: %v", err)
			}
			var open bytes.Buffer
			if err := renderStatusTable(&open, withoutDeployment(tc.in)); err != nil {
				t.Fatalf("renderStatusTable(open): %v", err)
			}
			// The deployment lines sit where the supervisor block (or the
			// end) begins in the open-mode table.
			openOut := open.String()
			cut := len(openOut)
			if i := strings.Index(openOut, "\nsupervisor: "); i >= 0 {
				cut = i + 1
			}
			want := openOut[:cut] + strings.Join(tc.wantLines, "\n") + "\n" + openOut[cut:]
			if got := buf.String(); got != want {
				t.Fatalf("table mismatch\n--- want ---\n%s\n--- got ---\n%s", want, got)
			}
		})
	}
}

// TestStatusCLI_OpenModeHasNoDeploymentFields pins that an open-mode
// status (every case above: no mode, no mode warnings, no config
// problem, no admin-secret block, with or without an upgrade or a
// supervisor block) emits no
// deployment key in --json and no deployment line in the table.
func TestStatusCLI_OpenModeHasNoDeploymentFields(t *testing.T) {
	var open []availability.Status
	for _, tc := range statusCases() {
		open = append(open, tc.in)
	}
	for _, tc := range supervisorTableCases() {
		open = append(open, tc.in)
	}
	for i, s := range open {
		var js bytes.Buffer
		if err := renderStatusJSON(&js, s); err != nil {
			t.Fatalf("case %d: renderStatusJSON: %v", i, err)
		}
		var m map[string]any
		if err := json.Unmarshal(js.Bytes(), &m); err != nil {
			t.Fatalf("case %d: decode --json: %v", i, err)
		}
		for _, k := range []string{testkit.StatusFieldMode, testkit.StatusFieldModeWarnings, testkit.StatusFieldConfigProblem, testkit.StatusFieldAdminSecret} {
			if _, ok := m[k]; ok {
				t.Fatalf("case %d: open-mode --json has %q:\n%s", i, k, js.String())
			}
		}
		var tb bytes.Buffer
		if err := renderStatusTable(&tb, s); err != nil {
			t.Fatalf("case %d: renderStatusTable: %v", i, err)
		}
		for _, l := range strings.Split(tb.String(), "\n") {
			if strings.HasPrefix(l, testkit.StatusTableModePrefix) || strings.HasPrefix(l, testkit.StatusTableModeWarningPrefix) ||
				strings.HasPrefix(l, testkit.StatusTableConfigProblemPrefix) || strings.HasPrefix(l, testkit.StatusTableAdminSecretPrefix) {
				t.Fatalf("case %d: open-mode table has deployment line %q:\n%s", i, l, tb.String())
			}
		}
	}
}

// Connector health block. The cases below carry the block, as
// a connector deployment with an enabled instance does; every case above
// carries none.

// connectorCycleAt is the fixed last-successful-cycle instant the block
// cases use.
var connectorCycleAt = time.Date(2026, 10, 5, 9, 30, 15, 0, time.UTC)

// connectorStatusCase is one status with a connector block, the
// top-level and per-entry key sets --json must emit for it, and the
// connector table rows (cells in ConnectorTableColumns order) the table
// must print. wantBlock, when set, is the connector table's exact bytes.
type connectorStatusCase struct {
	name      string
	in        availability.Status
	wantKeys  []string
	entryKeys [][]string
	wantRows  [][]string
	wantBlock string
}

func connectorStatusCases() []connectorStatusCase {
	up := availability.PathStatus{State: availability.StateOperational}
	prog := availability.UpgradeProgress{InProgress: true, Done: 2, Total: 5}
	progDown := availability.PathStatus{State: availability.StateNotOperational, Reason: availability.FormatUpgradeReason(prog)}
	beat := supervisorBlockTime
	sup := &availability.SupervisorStatus{
		Heartbeat:       availability.SupervisorRunning,
		LastHeartbeatAt: &beat,
		Children:        []availability.SupervisorChild{{Name: supervise.ChildServe, State: testkit.SupervisorChildRunning}},
	}
	last := connectorCycleAt
	// A recorded instant with a fraction: the table shows whole seconds.
	lastFrac := connectorCycleAt.Add(250 * time.Millisecond)
	stamp := connectorCycleAt.Format(time.RFC3339)
	malformed := string(ingest.ClassMalformedSource)
	auth := string(ingest.ClassAuth)
	dash := testkit.ConnectorTableEmptyCell
	home, work, renamed := testkit.ConnectorsInstanceHome, testkit.ConnectorsInstanceWork, testkit.ConnectorsInstanceRenamed
	withKeys := func(base []string, extra ...string) []string {
		return append(append([]string(nil), base...), extra...)
	}
	return []connectorStatusCase{
		{
			name: "ok_malformed_with_line_and_unrecorded",
			in: availability.Status{
				Query:  up,
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.FormatConnectorStaleReason(renamed, "")},
				Mode:   availability.ModeEnforced,
				Connectors: []availability.ConnectorStatus{
					{Name: home, State: testkit.ConnectorStateOK, LastSuccessfulCycleAt: &last},
					{Name: work, State: malformed, Line: 12, LastSuccessfulCycleAt: &last},
					{Name: renamed},
				},
			},
			wantKeys:  testkit.StatusTopLevelKeysConnectorHealth,
			entryKeys: [][]string{testkit.ConnectorKeysSucceeded, testkit.ConnectorKeysMalformedLine, testkit.ConnectorKeysUnrecorded},
			wantRows: [][]string{
				{home, testkit.ConnectorStateOK, dash, stamp},
				{work, malformed, "12", stamp},
				{renamed, dash, dash, dash},
			},
			wantBlock: "CONNECTOR     STATE             LINE  LAST_SUCCESSFUL_CYCLE\n" +
				"home          ok                -     2026-10-05T09:30:15Z\n" +
				"work          malformed_source  12    2026-10-05T09:30:15Z\n" +
				"work-renamed  -                 -     -\n",
		},
		{
			name: "backfilling_and_auth_with_upgrade_and_supervisor",
			in: availability.Status{
				Query: progDown, Ingest: progDown, Upgrade: &prog, Supervisor: sup, Mode: availability.ModeEnforced,
				Connectors: []availability.ConnectorStatus{
					{Name: home, State: testkit.ConnectorStateBackfilling, LastSuccessfulCycleAt: &lastFrac},
					{Name: work, State: auth},
				},
			},
			wantKeys:  withKeys(testkit.StatusTopLevelKeysConnectorHealth, testkit.StatusFieldUpgrade, testkit.StatusFieldSupervisor),
			entryKeys: [][]string{testkit.ConnectorKeysSucceeded, testkit.ConnectorKeysNeverSucceeded},
			wantRows: [][]string{
				{home, testkit.ConnectorStateBackfilling, dash, stamp},
				{work, auth, dash, dash},
			},
		},
		{
			// As real serve and the CLI report a connector deployment: the
			// admin-secret line sits between the mode line and the table.
			name: "ok_with_admin_secret",
			in: availability.Status{
				Query: up, Ingest: up, Mode: availability.ModeEnforced,
				AdminSecret: &availability.AdminSecretStatus{State: availability.AdminSecretInsecure},
				Connectors:  []availability.ConnectorStatus{{Name: home, State: testkit.ConnectorStateOK, LastSuccessfulCycleAt: &last}},
			},
			wantKeys:  testkit.StatusTopLevelKeysConnectorHealthAdminSecret,
			entryKeys: [][]string{testkit.ConnectorKeysSucceeded},
			wantRows:  [][]string{{home, testkit.ConnectorStateOK, dash, stamp}},
		},
	}
}

// withoutConnectors returns s with its connector block removed.
func withoutConnectors(s availability.Status) availability.Status {
	s.Connectors = nil
	return s
}

// TestStatusCLI_ConnectorJSONRoundTripsWithTestkitKeys proves --json
// carries the block verbatim (round-trip DeepEqual), with exactly the
// testkit top-level key set and, per entry, the testkit key set, name,
// state and line.
func TestStatusCLI_ConnectorJSONRoundTripsWithTestkitKeys(t *testing.T) {
	for _, tc := range connectorStatusCases() {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusJSON(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusJSON: %v", err)
			}
			var got availability.Status
			if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
				t.Fatalf("decode --json output: %v\n%s", err, buf.String())
			}
			if !reflect.DeepEqual(got, tc.in) {
				t.Fatalf("--json did not round-trip\nwant: %+v\n got: %+v\nraw: %s", tc.in, got, buf.String())
			}
			var m map[string]any
			if err := json.Unmarshal(buf.Bytes(), &m); err != nil {
				t.Fatalf("decode --json into map: %v", err)
			}
			if gotKeys, want := sortedKeys(m), sortedCopy(tc.wantKeys); !reflect.DeepEqual(gotKeys, want) {
				t.Fatalf("--json top-level keys = %v, want %v", gotKeys, want)
			}
			block, ok := m[testkit.StatusFieldConnectors].([]any)
			if !ok || len(block) != len(tc.in.Connectors) {
				t.Fatalf("--json %s = %v, want %d entries", testkit.StatusFieldConnectors, m[testkit.StatusFieldConnectors], len(tc.in.Connectors))
			}
			for i, want := range tc.in.Connectors {
				label := fmt.Sprintf("--json %s[%d]", testkit.StatusFieldConnectors, i)
				e, ok := block[i].(map[string]any)
				if !ok {
					t.Fatalf("%s is %T, want an object", label, block[i])
				}
				if gotKeys, wantKeys := sortedKeys(e), sortedCopy(tc.entryKeys[i]); !reflect.DeepEqual(gotKeys, wantKeys) {
					t.Fatalf("%s keys = %v, want %v", label, gotKeys, wantKeys)
				}
				if name, _ := e[testkit.ConnectorFieldName].(string); name != want.Name {
					t.Fatalf("%s.%s = %q, want %q", label, testkit.ConnectorFieldName, name, want.Name)
				}
				if state, _ := e[testkit.ConnectorFieldState].(string); state != want.State {
					t.Fatalf("%s.%s = %q, want %q", label, testkit.ConnectorFieldState, state, want.State)
				}
				if line, _ := e[testkit.ConnectorFieldLine].(float64); int(line) != want.Line {
					t.Fatalf("%s.%s = %v, want %d", label, testkit.ConnectorFieldLine, e[testkit.ConnectorFieldLine], want.Line)
				}
			}
		})
	}
}

// connectorTableHeader reports whether line is the connector table's
// header row.
func connectorTableHeader(line string) bool {
	return reflect.DeepEqual(strings.Fields(line), testkit.ConnectorTableColumns)
}

// TestStatusCLI_ConnectorTable pins the table's connector block: the
// header, then one row per instance in block order with its state, line
// and last successful cycle (RFC 3339, whole seconds), "-" where absent.
// It follows the deployment lines and precedes the supervisor block, and
// cutting it out leaves exactly the table of the same status without a
// block.
func TestStatusCLI_ConnectorTable(t *testing.T) {
	for _, tc := range connectorStatusCases() {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusTable(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusTable: %v", err)
			}
			out := buf.String()
			lines := strings.SplitAfter(out, "\n")
			start := -1
			for i, l := range lines {
				if connectorTableHeader(l) {
					if start >= 0 {
						t.Fatalf("two connector table headers:\n%s", out)
					}
					start = i
				}
			}
			if start < 0 {
				t.Fatalf("no connector table header %v:\n%s", testkit.ConnectorTableColumns, out)
			}
			end := start + 1 + len(tc.wantRows)
			if end > len(lines) {
				t.Fatalf("connector table has fewer than %d rows:\n%s", len(tc.wantRows), out)
			}
			for i, want := range tc.wantRows {
				if got := strings.Fields(lines[start+1+i]); !reflect.DeepEqual(got, want) {
					t.Fatalf("connector row %d = %q, want %q\n%s", i, got, want, out)
				}
			}
			// The table follows the last deployment line: the admin-secret
			// line when the status carries the block, else the mode line.
			before := lines[start-1]
			if tc.in.AdminSecret != nil {
				if want := testkit.StatusTableAdminSecretPrefix + tc.in.AdminSecret.State.String() + "\n"; before != want {
					t.Fatalf("connector table does not follow the admin-secret line %q:\n%s", want, out)
				}
				before = lines[start-2]
			}
			if !strings.HasPrefix(before, testkit.StatusTableModePrefix) {
				t.Fatalf("connector table does not follow the deployment lines:\n%s", out)
			}
			if tc.in.Supervisor != nil && !strings.HasPrefix(lines[end], "supervisor: ") {
				t.Fatalf("connector table is not followed by the supervisor block:\n%s", out)
			}
			if tc.wantBlock != "" {
				if got := strings.Join(lines[start:end], ""); got != tc.wantBlock {
					t.Fatalf("connector table bytes mismatch\n--- want ---\n%q\n--- got ---\n%q", tc.wantBlock, got)
				}
			}

			var plain bytes.Buffer
			if err := renderStatusTable(&plain, withoutConnectors(tc.in)); err != nil {
				t.Fatalf("renderStatusTable(no block): %v", err)
			}
			if cut := strings.Join(lines[:start], "") + strings.Join(lines[end:], ""); cut != plain.String() {
				t.Fatalf("table differs beyond the connector block\n--- cut ---\n%s\n--- without block ---\n%s", cut, plain.String())
			}
		})
	}
}

// TestStatusCLI_NoConnectorBlockNoConnectorKeyOrTable pins every
// status above without a block (open mode, with or without an upgrade
// or a supervisor block, a connector deployment without an enabled
// instance and each config problem) emits no `connectors` key and no
// connector table, and an empty block renders byte-identically to none.
func TestStatusCLI_NoConnectorBlockNoConnectorKeyOrTable(t *testing.T) {
	var cases []availability.Status
	for _, tc := range statusCases() {
		cases = append(cases, tc.in)
	}
	for _, tc := range supervisorTableCases() {
		cases = append(cases, tc.in)
	}
	for _, tc := range deploymentStatusCases() {
		cases = append(cases, tc.in)
	}
	for i, s := range cases {
		var js bytes.Buffer
		if err := renderStatusJSON(&js, s); err != nil {
			t.Fatalf("case %d: renderStatusJSON: %v", i, err)
		}
		var m map[string]any
		if err := json.Unmarshal(js.Bytes(), &m); err != nil {
			t.Fatalf("case %d: decode --json: %v", i, err)
		}
		if _, ok := m[testkit.StatusFieldConnectors]; ok {
			t.Fatalf("case %d: --json without a block has %q:\n%s", i, testkit.StatusFieldConnectors, js.String())
		}
		var tb bytes.Buffer
		if err := renderStatusTable(&tb, s); err != nil {
			t.Fatalf("case %d: renderStatusTable: %v", i, err)
		}
		for _, l := range strings.Split(tb.String(), "\n") {
			if connectorTableHeader(l) {
				t.Fatalf("case %d: table without a block has a connector table:\n%s", i, tb.String())
			}
		}

		empty := s
		empty.Connectors = []availability.ConnectorStatus{}
		var ejs, etb bytes.Buffer
		if err := renderStatusJSON(&ejs, empty); err != nil {
			t.Fatalf("case %d: renderStatusJSON(empty block): %v", i, err)
		}
		if err := renderStatusTable(&etb, empty); err != nil {
			t.Fatalf("case %d: renderStatusTable(empty block): %v", i, err)
		}
		if !bytes.Equal(ejs.Bytes(), js.Bytes()) || !bytes.Equal(etb.Bytes(), tb.Bytes()) {
			t.Fatalf("case %d: an empty block changed the output\n--json:\n%s\nvs\n%s\ntable:\n%s\nvs\n%s", i, ejs.String(), js.String(), etb.String(), tb.String())
		}
	}
}

// statusHelpIngestSourceSentence is the ingest-source sentence of
// `recall status --help`. It replaced the three sentences about
// the removed legacy Slack tail, whose distinctive fragments are
// statusHelpRemovedTailFragments.
const statusHelpIngestSourceSentence = "When no connector instance is configured, or a recall config file is invalid, " +
	"the ingest row reports not_operational with the reason \"no ingest source configured\"."

var statusHelpRemovedTailFragments = []string{"ingest tail", "tail signal", "Slack tail"}

// TestStatusCLI_HelpStatesIngestSourceSentence pins that `recall status
// --help` carries the ingest-source sentence right after the
// upgrade-reason sentence, and no longer mentions the legacy tail.
func TestStatusCLI_HelpStatesIngestSourceSentence(t *testing.T) {
	isolate(t)
	code, stdout, stderr := run(t, "status", "--help")
	if code != 0 {
		t.Fatalf("recall status --help: exit %d, stderr %q", code, stderr)
	}
	if !strings.Contains(stdout, statusHelpUpgradeReasonSentence+" "+statusHelpIngestSourceSentence) {
		t.Fatalf("recall status --help lacks the ingest-source sentence right after the upgrade-reason sentence:\n%s", stdout)
	}
	for _, fragment := range statusHelpRemovedTailFragments {
		if strings.Contains(stdout, fragment) {
			t.Errorf("recall status --help still mentions the removed legacy tail (%q):\n%s", fragment, stdout)
		}
	}
}

// statusHelpCallerScopeSentence is the caller-scope text added
// to `recall status --help`, right after the ingest-source sentence.
const statusHelpCallerScopeSentence = "In a connector deployment, and whenever a recall config file is invalid, " +
	"what status shows depends on the caller (--principal or --principal-env): " +
	"every caller sees service-level health and a caller block; an accepted caller also sees " +
	"one row per conversation it can see (in disabled mode, every row); " +
	"admin sees every row with its lag, and the upgrade progress counts. " +
	"Status always exits 0, whoever the caller is."

// TestStatusCLI_HelpAddsCallerScopeSentence pins that `recall status
// --help` appends the caller-scope text right after the ingest-source
// sentence.
func TestStatusCLI_HelpAddsCallerScopeSentence(t *testing.T) {
	isolate(t)
	code, stdout, stderr := run(t, "status", "--help")
	if code != 0 {
		t.Fatalf("recall status --help: exit %d, stderr %q", code, stderr)
	}
	if !strings.Contains(stdout, statusHelpIngestSourceSentence+" "+statusHelpCallerScopeSentence) {
		t.Fatalf("recall status --help lacks the caller-scope text right after the ingest-source sentence:\n%s", stdout)
	}
}

// statusHelpUpgradeReasonSentence is how `recall status --help` words
// the upgrade reason: the progress fraction only in open mode and for
// admin, the bare reason for everyone else (count redaction).
const statusHelpUpgradeReasonSentence = "When an upgrade is in progress the reason includes the re-embed progress fraction " +
	"in open mode and for admin; any other caller in a connector deployment, or while a recall config file is invalid, " +
	"sees the bare \"upgrade in progress\" reason."

// TestStatusCLI_HelpScopesUpgradeReasonSentence pins the upgrade-reason
// sentence of `recall status --help`, so it states the redaction rather
// than promising the fraction to every caller.
func TestStatusCLI_HelpScopesUpgradeReasonSentence(t *testing.T) {
	isolate(t)
	code, stdout, stderr := run(t, "status", "--help")
	if code != 0 {
		t.Fatalf("recall status --help: exit %d, stderr %q", code, stderr)
	}
	if !strings.Contains(stdout, statusHelpUpgradeReasonSentence) {
		t.Fatalf("recall status --help lacks the scoped upgrade-reason sentence:\n%s", stdout)
	}
}

// statusHelpConnectorHealthSentence is the sentence the request
// accounting work appended to `recall status --help`.
const statusHelpConnectorHealthSentence = "For a connector instance that tracks thread replies within a horizon, " +
	"every caller sees that thread-reply horizon, its per-cycle re-read window and whether it is being rate limited; " +
	"admin also sees each configured credential key and, per key and source method, the requests in the last 60 minutes and the busiest single minute."

// statusHelpDMListWarningSentence is the sentence the DM-list warning
// It was appended after the connector-health one.
const statusHelpDMListWarningSentence = "When a configured DM list leaves out bots whose DM would otherwise be included, " +
	"every caller sees that instance's DM-list warning with the number of bots; only admin sees their poster IDs."

// TestStatusCLI_HelpAddsConnectorHealthSentence pins that `recall status
// --help` appends the thread-window, rate-limit and request-count
// sentence right after the caller-scope text, and the DM-list warning
// sentence right after it.
func TestStatusCLI_HelpAddsConnectorHealthSentence(t *testing.T) {
	isolate(t)
	code, stdout, stderr := run(t, "status", "--help")
	if code != 0 {
		t.Fatalf("recall status --help: exit %d, stderr %q", code, stderr)
	}
	if !strings.Contains(strings.Join(strings.Fields(stdout), " "),
		statusHelpCallerScopeSentence+" "+statusHelpConnectorHealthSentence+" "+statusHelpDMListWarningSentence) {
		t.Fatalf("recall status --help lacks the connector-health and DM-list warning sentences right after the caller-scope text:\n%s", stdout)
	}
}

// statusHelpRescanSentence is the sentence the trailing rescan appended after
// the DM-list warning one.
const statusHelpRescanSentence = "For a connector instance that runs a trailing rescan, every caller also sees its rescan window and period."

// TestStatusCLI_HelpAddsRescanSentence pins that `recall status --help`
// appends the rescan sentence right after the DM-list warning sentence,
// as the help's last sentence.
func TestStatusCLI_HelpAddsRescanSentence(t *testing.T) {
	isolate(t)
	code, stdout, stderr := run(t, "status", "--help")
	if code != 0 {
		t.Fatalf("recall status --help: exit %d, stderr %q", code, stderr)
	}
	flat := strings.Join(strings.Fields(stdout), " ")
	want := statusHelpDMListWarningSentence + " " + statusHelpRescanSentence
	if !strings.Contains(flat, want) {
		t.Fatalf("recall status --help lacks the rescan sentence right after the DM-list warning sentence:\n%s", stdout)
	}
	if strings.Count(flat, statusHelpRescanSentence) != 1 {
		t.Fatalf("recall status --help carries the rescan sentence %d times; want once:\n%s", strings.Count(flat, statusHelpRescanSentence), stdout)
	}
}

// TestStatusCLI_ConnectorTableThreadWindowsAndRequestCounts pins the
// table when an entry carries the thread windows or the rate-limited
// flag: the three extra columns for every row ("-" for an instance
// without windows, the flag as true or false), and, only when an entry
// carries Credentials (admin), the Reader table right after it, followed
// by the request table when some Credential has counts, one
// row per instance, Credential key and method in block order. Empty
// Credentials contribute no request row. When an entry carries a
// DM-list warning, a last DM_LIST_WARNING_BOTS column holds its
// bot count ("-" for an instance without one) for every caller, and only
// when the warning carries poster IDs (admin) does the DM-list table
// follow the request table, one row per instance and poster ID; without
// a warning neither appears. When an entry carries a rescan window and
// period, RESCAN_WINDOW and RESCAN_PERIOD sit between
// REREAD_WINDOW and RATE_LIMITED for every caller, "-" for an instance
// without them (a JSONL instance next to a Slack one); a block with no
// rescan value keeps the columns it had before them. Cutting the block
// out leaves the table of the same status without a block.
func TestStatusCLI_ConnectorTableThreadWindowsAndRequestCounts(t *testing.T) {
	last := connectorCycleAt
	count, failing := 3, 0
	home, work := testkit.ConnectorsInstanceHome, testkit.ConnectorsInstanceWork
	rateLimited := string(ingest.ClassRateLimited)
	const horizon, reread = "2160h0m0s", "720h0m0s"
	const rescanWindow, rescanPeriod = "72h0m0s", "10m0s"
	const firstKey, secondKey = "z_reader", "a_reader"
	excluded := []string{testkit.JSONLPosterID(testkit.JSONLBotTwo), testkit.JSONLPosterID(testkit.JSONLGoneBot)}
	entries := func(admin, warned, rescan bool) []availability.ConnectorStatus {
		conns := []availability.ConnectorStatus{
			{Name: home, State: testkit.ConnectorStateOK, LastSuccessfulCycleAt: &last},
			{Name: work, State: rateLimited, LastSuccessfulCycleAt: &last, RateLimited: true, ThreadHorizon: horizon, ThreadRereadWindow: reread, CredentialCount: &count, CredentialsFailing: &failing},
		}
		if rescan {
			conns[1].RescanWindow, conns[1].RescanPeriod = rescanWindow, rescanPeriod
		}
		if admin {
			conns[1].Credentials = []availability.ConnectorCredentialStatus{
				{Key: firstKey, RequestCounts: []availability.ConnectorRequestCount{
					{Method: "test.history", Last60Minutes: 120, BusiestMinute: 9},
					{Method: "test.members", Last60Minutes: 4, BusiestMinute: 2},
				}},
				{Key: testkit.SecretsUnusedKey, RequestCounts: []availability.ConnectorRequestCount{}},
				{Key: secondKey, RequestCounts: []availability.ConnectorRequestCount{
					{Method: "test.history", Last60Minutes: 7, BusiestMinute: 3},
				}},
			}
		}
		if warned {
			conns[1].DMListWarning = &availability.ConnectorDMListWarning{BotCount: len(excluded)}
			if admin {
				conns[1].DMListWarning.PosterIDs = excluded
			}
		}
		return conns
	}
	header := "CONNECTOR  STATE         LINE  LAST_SUCCESSFUL_CYCLE  THREAD_HORIZON  REREAD_WINDOW  RATE_LIMITED  CREDENTIALS  FAILING\n" +
		"home       ok            -     2026-10-05T09:30:15Z   -               -              false         -            -\n" +
		"work       rate_limited  -     2026-10-05T09:30:15Z   2160h0m0s       720h0m0s       true          3            0\n"
	warnedHeader := "CONNECTOR  STATE         LINE  LAST_SUCCESSFUL_CYCLE  THREAD_HORIZON  REREAD_WINDOW  RATE_LIMITED  DM_LIST_WARNING_BOTS  CREDENTIALS  FAILING\n" +
		"home       ok            -     2026-10-05T09:30:15Z   -               -              false         -                     -            -\n" +
		"work       rate_limited  -     2026-10-05T09:30:15Z   2160h0m0s       720h0m0s       true          2                     3            0\n"
	rescanHeader := "CONNECTOR  STATE         LINE  LAST_SUCCESSFUL_CYCLE  THREAD_HORIZON  REREAD_WINDOW  RESCAN_WINDOW  RESCAN_PERIOD  RATE_LIMITED  CREDENTIALS  FAILING\n" +
		"home       ok            -     2026-10-05T09:30:15Z   -               -              -              -              false         -            -\n" +
		"work       rate_limited  -     2026-10-05T09:30:15Z   2160h0m0s       720h0m0s       72h0m0s        10m0s          true          3            0\n"
	rescanWarnedHeader := "CONNECTOR  STATE         LINE  LAST_SUCCESSFUL_CYCLE  THREAD_HORIZON  REREAD_WINDOW  RESCAN_WINDOW  RESCAN_PERIOD  RATE_LIMITED  DM_LIST_WARNING_BOTS  CREDENTIALS  FAILING\n" +
		"home       ok            -     2026-10-05T09:30:15Z   -               -              -              -              false         -                     -            -\n" +
		"work       rate_limited  -     2026-10-05T09:30:15Z   2160h0m0s       720h0m0s       72h0m0s        10m0s          true          2                     3            0\n"
	readers := "CONNECTOR  KEY                 STATE  POSTER  NOTE\n" +
		"work       z_reader            -      -       -\n" +
		"work       " + testkit.SecretsUnusedKey + "  -      -       -\n" +
		"work       a_reader            -      -       -\n"
	requests := "CONNECTOR  KEY       METHOD        REQUESTS_LAST_60_MINUTES  BUSIEST_MINUTE\n" +
		"work       z_reader  test.history  120                       9\n" +
		"work       z_reader  test.members  4                         2\n" +
		"work       a_reader  test.history  7                         3\n"
	dmList := "CONNECTOR  DM_LIST_EXCLUDED_POSTER\n" +
		"work       " + excluded[0] + "\n" +
		"work       " + excluded[1] + "\n"
	cases := []struct {
		name                  string
		admin, warned, rescan bool
		columns               []string
		wantBlock             string
	}{
		{"every caller: windows and flag, no request table", false, false, false, testkit.ConnectorTableColumnsThreadWindows, header},
		{"admin: the request table follows", true, false, false, testkit.ConnectorTableColumnsThreadWindows, header + readers + requests},
		{"every caller with a DM-list warning: the count column, no ID", false, true, false, testkit.ConnectorTableColumnsDMListWarning, warnedHeader},
		{"admin with a DM-list warning: the DM-list table follows the request table", true, true, false, testkit.ConnectorTableColumnsDMListWarning, warnedHeader + readers + requests + dmList},
		{"every caller with rescan settings: the rescan columns, dashes for the instance without them", false, false, true, testkit.ConnectorTableColumnsRescan, rescanHeader},
		{"admin with rescan settings: the request table follows", true, false, true, testkit.ConnectorTableColumnsRescan, rescanHeader + readers + requests},
		{"every caller with rescan settings and a DM-list warning: the count column after the rescan ones", false, true, true, testkit.ConnectorTableColumnsRescanDMListWarning, rescanWarnedHeader},
		{"admin with rescan settings and a DM-list warning: both admin tables follow", true, true, true, testkit.ConnectorTableColumnsRescanDMListWarning, rescanWarnedHeader + readers + requests + dmList},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := availability.Status{
				Query:      availability.PathStatus{State: availability.StateOperational},
				Ingest:     availability.PathStatus{State: availability.StateOperational},
				Mode:       availability.ModeEnforced,
				Connectors: entries(tc.admin, tc.warned, tc.rescan),
			}
			var buf bytes.Buffer
			if err := renderStatusTable(&buf, in); err != nil {
				t.Fatalf("renderStatusTable: %v", err)
			}
			tc.columns = testkit.ConnectorTableWithCredentials(tc.columns)
			out := buf.String()
			lines := strings.SplitAfter(out, "\n")
			start := -1
			for i, l := range lines {
				if reflect.DeepEqual(strings.Fields(l), tc.columns) {
					start = i
					break
				}
			}
			if start < 0 {
				t.Fatalf("no connector table header %v:\n%s", tc.columns, out)
			}
			end := start + strings.Count(tc.wantBlock, "\n")
			if end > len(lines) {
				t.Fatalf("connector block shorter than wanted:\n%s", out)
			}
			if got := strings.Join(lines[start:end], ""); got != tc.wantBlock {
				t.Fatalf("connector block bytes mismatch\n--- want ---\n%s--- got ---\n%s", tc.wantBlock, got)
			}
			var plain bytes.Buffer
			if err := renderStatusTable(&plain, withoutConnectors(in)); err != nil {
				t.Fatalf("renderStatusTable(no block): %v", err)
			}
			if cut := strings.Join(lines[:start], "") + strings.Join(lines[end:], ""); cut != plain.String() {
				t.Fatalf("table differs beyond the connector block\n--- cut ---\n%s\n--- without block ---\n%s", cut, plain.String())
			}
			if !tc.admin {
				for _, key := range []string{firstKey, secondKey, testkit.SecretsUnusedKey, "REQUESTS_LAST_60_MINUTES"} {
					if strings.Contains(out, key) {
						t.Fatalf("a non-admin table exposes Credentials or request counts:\n%s", out)
					}
				}
				for _, id := range excluded {
					if strings.Contains(out, id) {
						t.Fatalf("a non-admin table names a DM-list poster ID:\n%s", out)
					}
				}
			}
		})
	}
}

// Shared D-1 status values exercise rendering only. The serve integration
// checks their durable join and core's matrix checks audience selection.
func TestStatusCLI_CredentialReports(t *testing.T) {
	for _, f := range testkit.CredentialStatusFixtures() {
		for _, audience := range []struct {
			name            string
			admin, disabled bool
		}{
			{"admin", true, false}, {"non_admin", false, false}, {"disabled", false, true}, {"disabled_admin", true, true},
		} {
			t.Run(f.Name+"/"+audience.name, func(t *testing.T) {
				st := f.Status(audience.admin, audience.disabled)
				var js, table bytes.Buffer
				if err := renderStatusJSON(&js, st); err != nil {
					t.Fatal(err)
				}
				var got availability.Status
				if err := json.Unmarshal(js.Bytes(), &got); err != nil || !reflect.DeepEqual(got, st) {
					t.Fatalf("JSON changed shared status: %s (err %v)", js.Bytes(), err)
				}
				expected, err := json.Marshal(st)
				if err != nil {
					t.Fatal(err)
				}
				var gotObject, expectedObject map[string]any
				if err := json.Unmarshal(js.Bytes(), &gotObject); err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal(expected, &expectedObject); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(gotObject, expectedObject) {
					t.Fatal("CLI JSON added or dropped a shared status field")
				}
				if err := renderConnectorTable(&table, st.Connectors); err != nil {
					t.Fatal(err)
				}
				want := [][]string{
					testkit.ConnectorTableWithCredentials(testkit.ConnectorTableColumns),
					{testkit.ConnectorsInstanceHome, testkit.ConnectorStateOK, "-", f.Want.LastSuccessfulCycleAt.Format(time.RFC3339), "-", "-"},
					{f.Want.Name, f.Want.State, "-", f.Want.LastSuccessfulCycleAt.Format(time.RFC3339), fmt.Sprint(*f.Want.CredentialCount), fmt.Sprint(*f.Want.CredentialsFailing)},
				}
				if audience.admin {
					want = append(want, testkit.ConnectorReaderTableColumns)
					for _, c := range f.Want.Credentials {
						cells := []string{f.Want.Name, c.Key, c.State, c.PosterID, c.DuplicateOf + c.NeededScope}
						for i := 2; i < len(cells); i++ {
							if cells[i] == "" {
								cells[i] = testkit.ConnectorTableEmptyCell
							}
						}
						want = append(want, cells)
					}
					want = append(want, testkit.ConnectorRequestTableColumns)
					for _, c := range f.Want.Credentials {
						for _, r := range c.RequestCounts {
							want = append(want, []string{f.Want.Name, c.Key, r.Method, fmt.Sprint(r.Last60Minutes), fmt.Sprint(r.BusiestMinute)})
						}
					}
					want = append(want, testkit.ConnectorInstanceTableColumns, []string{f.Want.Name, testkit.StatusTenantID, "-", "-", "-", "-"})
				}
				var rows [][]string
				for _, line := range strings.Split(strings.TrimSuffix(table.String(), "\n"), "\n") {
					rows = append(rows, strings.Fields(line))
				}
				if !reflect.DeepEqual(rows, want) {
					t.Fatalf("connector/Reader/request/Tenant tables\n got %v\nwant %v", rows, want)
				}
				if !audience.admin {
					if strings.Contains(js.String(), testkit.StatusTenantID) || strings.Contains(table.String(), testkit.StatusTenantID) {
						t.Fatal("non-admin CLI output leaked the Tenant")
					}
					for _, c := range f.Want.Credentials {
						for _, detail := range []string{c.Key, c.PosterID, c.DuplicateOf, c.NeededScope} {
							if detail != "" && (strings.Contains(js.String(), detail) || strings.Contains(table.String(), detail)) {
								t.Fatal("non-admin CLI output leaked a Credential detail")
							}
						}
					}
				}
			})
		}
	}
}

// Tenant rows keep the provider's order, omit unbound entries and need no
// Credentials. The integrated renderer must propagate failures in this table.
func TestStatusCLI_ConnectorTenantTable(t *testing.T) {
	conns := []availability.ConnectorStatus{
		{Name: testkit.ConnectorsInstanceHome, TenantID: testkit.StatusTenantOther},
		{Name: testkit.ConnectorsInstanceRenamed},
		{Name: testkit.ConnectorsInstanceWork, TenantID: testkit.StatusTenantID},
	}
	for _, tc := range []struct {
		name  string
		conns []availability.ConnectorStatus
		want  [][]string
	}{
		{name: "no connectors"},
		{name: "unbound only", conns: conns[1:2]},
		{name: "bound without Credentials", conns: conns, want: [][]string{
			testkit.ConnectorInstanceTableColumns,
			{testkit.ConnectorsInstanceHome, testkit.StatusTenantOther, "-", "-", "-", "-"},
			{testkit.ConnectorsInstanceWork, testkit.StatusTenantID, "-", "-", "-", "-"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			if err := renderConnectorInstanceTable(&out, tc.conns); err != nil {
				t.Fatal(err)
			}
			var rows [][]string
			for _, line := range strings.Split(out.String(), "\n") {
				if line != "" {
					rows = append(rows, strings.Fields(line))
				}
			}
			if !reflect.DeepEqual(rows, tc.want) {
				t.Fatalf("Tenant table rows = %v, want %v", rows, tc.want)
			}
		})
	}
	var all, prefix bytes.Buffer
	if err := renderConnectorTable(&all, conns); err != nil {
		t.Fatal(err)
	}
	unbound := slices.Clone(conns)
	for i := range unbound {
		unbound[i].TenantID = ""
	}
	if err := renderConnectorTable(&prefix, unbound); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("Tenant output unavailable")
	for _, limit := range []int{prefix.Len(), all.Len() - 1} {
		if err := renderConnectorTable(&fetchFailWriter{remaining: limit, err: failure}, conns); !errors.Is(err, failure) {
			t.Fatalf("Tenant table write failure at byte %d: %v", limit, err)
		}
	}
}

// Consume the same core-scoped lifecycle values as the MCP binding tests.
// Raw shapes distinguish absent optional fields from a fixed count of zero.
func TestStatusCLI_ConnectorPurgeJSONRoundTripsWithTestkitKeys(t *testing.T) {
	for _, f := range testkit.CutoverPurgeStatusFixtures() {
		for _, audience := range []struct {
			name            string
			admin, disabled bool
		}{
			{"admin", true, false}, {"non_admin", false, false},
			{"disabled", false, true}, {"disabled_admin", true, true},
		} {
			t.Run(f.Name+"/"+audience.name, func(t *testing.T) {
				st := f.Status(t, audience.admin, audience.disabled)
				var out bytes.Buffer
				if err := renderStatusJSON(&out, st); err != nil {
					t.Fatal(err)
				}
				var got availability.Status
				if err := json.Unmarshal(out.Bytes(), &got); err != nil || !reflect.DeepEqual(got, st) {
					t.Fatalf("JSON changed the core-scoped purge status (err %v)", err)
				}
				expected, err := json.Marshal(st)
				if err != nil {
					t.Fatal(err)
				}
				var wire, expectedWire any
				if err := json.Unmarshal(out.Bytes(), &wire); err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal(expected, &expectedWire); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(wire, expectedWire) {
					t.Fatal("JSON added or dropped a core-scoped status field")
				}
				var object struct {
					Connectors []map[string]any `json:"connectors"`
				}
				if err := json.Unmarshal(out.Bytes(), &object); err != nil || len(object.Connectors) != 2 {
					t.Fatalf("expected the shared fixture's two connectors (err %v)", err)
				}
				for i, entry := range object.Connectors {
					block, present := entry[testkit.ConnectorFieldCutoverPurge]
					wantPresent := audience.admin && entry[testkit.ConnectorFieldName] == testkit.ConnectorsInstanceWork
					if present != wantPresent {
						t.Fatalf("connector %d: purge present %t, want %t", i, present, wantPresent)
					}
					if !present {
						continue
					}
					purge, ok := block.(map[string]any)
					if !ok || !reflect.DeepEqual(sortedKeys(purge), sortedCopy(f.Keys)) {
						t.Fatalf("purge keys = %v, want %v", sortedKeys(purge), sortedCopy(f.Keys))
					}
					if !reflect.DeepEqual(got.Connectors[i].CutoverPurge, f.Want) {
						t.Fatal("JSON changed the expected purge values")
					}
				}
				if !audience.admin {
					if strings.Contains(out.String(), `"`+testkit.ConnectorFieldCutoverPurge+`"`) {
						t.Fatal("non-admin JSON contains the purge block")
					}
					var instance bytes.Buffer
					if err := renderConnectorInstanceTable(&instance, st.Connectors); err != nil {
						t.Fatal(err)
					}
					if instance.Len() != 0 {
						t.Fatal("scoped status produced an admin instance table")
					}
				}
			})
		}
	}
}

// Purge rows share the Tenant table and preserve optional zero values. The
// whole connector renderer must append that table after its request rows.
func TestStatusCLI_ConnectorPurgeTable(t *testing.T) {
	zero, count := int64(0), int64(23)
	at := time.Date(2026, 10, 5, 9, 30, 15, 123456789, time.UTC)
	note := "would delete all 23 stored conversations; check the Readers' workspace"
	for _, tc := range []struct {
		name  string
		purge availability.ConnectorCutoverPurgeStatus
		cells []string
	}{
		{"pending", availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStatePending}, []string{"pending", "-", "-", "-"}},
		{"refused", availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStatePending, Note: note}, []string{"pending", "-", "-", note}},
		{"running", availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStateRunning, Conversations: &count}, []string{"running", "23", "-", "-"}},
		{"running zero", availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStateRunning, Conversations: &zero}, []string{"running", "0", "-", "-"}},
		{"done", availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStateDone, Conversations: &count, CompletedAt: &at}, []string{"done", "23", "2026-10-05T09:30:15Z", "-"}},
		{"done zero", availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStateDone, Conversations: &zero, CompletedAt: &at}, []string{"done", "0", "2026-10-05T09:30:15Z", "-"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			both := testkit.CredentialStatusFixtures()[0].Want
			both.CutoverPurge = &tc.purge
			conns := []availability.ConnectorStatus{
				{Name: testkit.ConnectorsInstanceRenamed, CutoverPurge: &tc.purge},
				{Name: "unbound"},
				both,
				{Name: testkit.ConnectorsInstanceHome, TenantID: testkit.StatusTenantOther},
			}
			var instance, all, prefix bytes.Buffer
			if err := renderConnectorInstanceTable(&instance, conns); err != nil {
				t.Fatal(err)
			}
			want := [][]string{
				testkit.ConnectorInstanceTableColumns,
				append([]string{testkit.ConnectorsInstanceRenamed, "-"}, tc.cells...),
				append([]string{both.Name, testkit.StatusTenantID}, tc.cells...),
				{testkit.ConnectorsInstanceHome, testkit.StatusTenantOther, "-", "-", "-", "-"},
			}
			// Split on the tabwriter's padding, leaving the refusal note as
			// one complete cell (including its spaces and punctuation).
			var rows [][]string
			for _, line := range strings.Split(strings.TrimSuffix(instance.String(), "\n"), "\n") {
				rows = append(rows, regexp.MustCompile(` {2,}`).Split(line, -1))
			}
			if !reflect.DeepEqual(rows, want) {
				t.Fatalf("instance rows = %v, want %v", rows, want)
			}
			if err := renderConnectorTable(&all, conns); err != nil {
				t.Fatal(err)
			}
			without := slices.Clone(conns)
			for i := range without {
				without[i].TenantID = ""
				without[i].CutoverPurge = nil
			}
			if err := renderConnectorTable(&prefix, without); err != nil {
				t.Fatal(err)
			}
			if all.String() != prefix.String()+instance.String() {
				t.Fatal("instance table is not appended after the unchanged health/Reader/request tables")
			}
		})
	}
}

// Caller-scoped blocks. The cases below carry a caller block
// and, for an accepted caller, admin and a disabled-mode caller,
// conversation rows; an accepted caller's upgrade counts are withheld.
// Every case above carries neither block and renders exactly as before.

// scopedRenderAt is the fixed instant the caller-scoped cases use.
var scopedRenderAt = time.Date(2026, 10, 6, 8, 15, 30, 0, time.UTC)

// scopedStatusCase is one status with the caller-scoped blocks, the
// top-level key set --json must emit for it, and the row key set of its
// rows (nil when it has none).
type scopedStatusCase struct {
	name     string
	in       availability.Status
	wantKeys []string
	rowKeys  []string
}

// scopedRenderRow returns a conversation row: full has every nullable
// column set (a failed last snapshot after an earlier complete success,
// a sync error), otherwise every one is null; lag is admin's (nil for a
// non-admin row).
func scopedRenderRow(native string, full bool, lag *availability.ConversationLag) availability.ConversationStatus {
	r := availability.ConversationStatus{
		Ref: testkit.JSONLConversationRef(native), Kind: string(ingest.ConversationDM),
		Snapshot: availability.ConversationSnapshot{Result: testkit.SnapshotResultNever},
		Backfill: testkit.ConversationBackfillInProgress, Lag: lag,
	}
	if full {
		name, class, snapClass := testkit.JSONLChannelOneName, string(ingest.ClassMalformedSource), string(ingest.ClassSourceUnavailable)
		at, complete, age := scopedRenderAt, true, int64(95)
		r.Name, r.Kind = &name, string(ingest.ConversationPublicChannel)
		r.Snapshot = availability.ConversationSnapshot{
			Result: testkit.SnapshotResultFailed, ErrorClass: &snapClass, LastAttemptAt: &at,
			LastSuccessfulAt: &at, Complete: &complete, AgeSeconds: &age,
		}
		r.Backfill, r.LastSyncAt, r.ErrorClass = testkit.ConversationBackfillComplete, &at, &class
		r.FetchedCount, r.StoredCount = 14, 13
	}
	return r
}

// scopedRowCells is the conversation table row renderStatusTable must
// print for r: the cells in ConversationTableColumns order, plus the lag
// cell when withLag.
func scopedRowCells(r availability.ConversationStatus, withLag bool) []string {
	dash := testkit.ConversationTableEmptyCell
	str := func(s *string) string {
		if s == nil {
			return dash
		}
		return *s
	}
	at := func(t *time.Time) string {
		if t == nil {
			return dash
		}
		return t.Format(time.RFC3339)
	}
	secs := func(n *int64) string {
		if n == nil {
			return dash
		}
		return fmt.Sprint(*n) + testkit.ConversationTableSecondsSuffix
	}
	complete := dash
	if r.Snapshot.Complete != nil {
		complete = fmt.Sprint(*r.Snapshot.Complete)
	}
	cells := []string{
		r.Ref, str(r.Name), r.Kind, r.Snapshot.Result, str(r.Snapshot.ErrorClass), complete,
		at(r.Snapshot.LastSuccessfulAt), secs(r.Snapshot.AgeSeconds), r.Backfill, at(r.LastSyncAt),
		str(r.ErrorClass), fmt.Sprint(r.FetchedCount), fmt.Sprint(r.StoredCount),
	}
	if withLag {
		lag := dash
		if r.Lag != nil {
			lag = secs(r.Lag.Seconds)
		}
		cells = append(cells, lag)
	}
	return cells
}

func scopedStatusCases() []scopedStatusCase {
	up := availability.PathStatus{State: availability.StateOperational}
	bare := availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonUpgradeInProgress}
	prog := availability.UpgradeProgress{InProgress: true, Done: 5, Total: 8}
	counted := availability.PathStatus{State: availability.StateNotOperational, Reason: availability.FormatUpgradeReason(prog)}
	withheld := availability.UpgradeProgress{InProgress: true, CountsWithheld: true}
	present := &availability.AdminSecretStatus{State: availability.AdminSecretPresent}
	beat := supervisorBlockTime
	sup := &availability.SupervisorStatus{
		Heartbeat: availability.SupervisorRunning, LastHeartbeatAt: &beat,
		Children: []availability.SupervisorChild{{Name: supervise.ChildServe, State: testkit.SupervisorChildRunning}},
	}
	last := connectorCycleAt
	botName := testkit.JSONLBotOneName
	accepted := func(name *string, n int) *availability.CallerStatus {
		p := &availability.CallerPoster{PosterID: testkit.JSONLPosterID(testkit.JSONLBotOne), Name: name, VisibleConversations: n}
		if n == 0 {
			p.Warning = availability.ZeroVisibleConversationsWarning
		}
		return &availability.CallerStatus{State: availability.CallerAccepted, CallerPoster: p}
	}
	lagSecs := int64(3_000_000_000)
	return []scopedStatusCase{
		{
			name: testkit.StatusScenarioCatchUpWithheld,
			in: availability.Status{
				Query:   up,
				Ingest:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource},
				CatchUp: &availability.CatchUpProgress{InProgress: true, CountsWithheld: true},
				Mode:    availability.ModeEnforced, AdminSecret: present,
				Caller: &availability.CallerStatus{State: availability.CallerMissing},
			},
			wantKeys: testkit.StatusKeysWith(testkit.StatusTopLevelKeysRefused, testkit.StatusFieldCatchUp),
		},
		{
			name:     "refused_missing",
			in:       availability.Status{Query: up, Ingest: up, Mode: availability.ModeEnforced, AdminSecret: present, Caller: &availability.CallerStatus{State: availability.CallerMissing}},
			wantKeys: testkit.StatusTopLevelKeysRefused,
		},
		{
			name: "refused_not_recognized_upgrade_withheld",
			in: availability.Status{
				Query: bare, Ingest: bare, Upgrade: &withheld, Mode: availability.ModeEnforced, AdminSecret: present,
				Caller: &availability.CallerStatus{State: availability.CallerNotRecognized},
			},
			wantKeys: testkit.StatusKeysWith(testkit.StatusTopLevelKeysRefused, testkit.StatusFieldUpgrade),
		},
		{
			name: "accepted_rows_upgrade_withheld",
			in: availability.Status{
				Query: bare, Ingest: bare, Upgrade: &withheld, Mode: availability.ModeEnforced, AdminSecret: present,
				Caller:        accepted(&botName, 2),
				Conversations: []availability.ConversationStatus{scopedRenderRow(testkit.JSONLChannelOne, true, nil), scopedRenderRow(testkit.JSONLDM, false, nil)},
			},
			wantKeys: testkit.StatusKeysWith(testkit.StatusTopLevelKeysAccepted, testkit.StatusFieldUpgrade),
			rowKeys:  testkit.ConversationKeysAccepted,
		},
		{
			name: "accepted_no_name",
			in: availability.Status{
				Query: up, Ingest: up, Mode: availability.ModeEnforced, AdminSecret: present, Caller: accepted(nil, 1),
				Conversations: []availability.ConversationStatus{scopedRenderRow(testkit.JSONLDM, false, nil)},
			},
			wantKeys: testkit.StatusTopLevelKeysAccepted,
			rowKeys:  testkit.ConversationKeysAccepted,
		},
		{
			name:     "accepted_zero_visible",
			in:       availability.Status{Query: up, Ingest: up, Mode: availability.ModeEnforced, AdminSecret: present, Caller: accepted(&botName, 0)},
			wantKeys: testkit.StatusTopLevelKeysEveryCaller,
		},
		{
			// Admin with an enabled instance and a supervisor: the caller
			// lines follow the connector table and precede the block.
			name: "admin_rows_lag_counts_connectors_and_supervisor",
			in: availability.Status{
				Query: counted, Ingest: counted, Upgrade: &prog, Supervisor: sup, Mode: availability.ModeEnforced, AdminSecret: present,
				Connectors: []availability.ConnectorStatus{{Name: testkit.ConnectorsInstanceWork, State: testkit.ConnectorStateOK, LastSuccessfulCycleAt: &last}},
				Caller:     &availability.CallerStatus{State: availability.CallerAdmin},
				Conversations: []availability.ConversationStatus{
					scopedRenderRow(testkit.JSONLChannelOne, true, &availability.ConversationLag{Seconds: &lagSecs}),
					scopedRenderRow(testkit.JSONLDM, false, &availability.ConversationLag{}),
				},
			},
			wantKeys: testkit.StatusKeysWith(testkit.StatusTopLevelKeysAdmin, testkit.StatusFieldUpgrade, testkit.StatusFieldSupervisor, testkit.StatusFieldConnectors),
			rowKeys:  testkit.ConversationKeysAdmin,
		},
		{
			name: "disabled_mode_undeclared_every_row",
			in: availability.Status{
				Query: bare, Ingest: bare, Upgrade: &withheld, Mode: availability.ModeDisabled, ModeWarnings: []string{core.DisabledModeWarning},
				AdminSecret: present, Caller: &availability.CallerStatus{State: availability.CallerMissing},
				Conversations: []availability.ConversationStatus{scopedRenderRow(testkit.JSONLChannelOne, true, nil), scopedRenderRow(testkit.JSONLDM, false, nil)},
			},
			wantKeys: testkit.StatusKeysWith(testkit.StatusTopLevelKeysDisabledRows, testkit.StatusFieldUpgrade),
			rowKeys:  testkit.ConversationKeysAccepted,
		},
	}
}

// withoutScoped returns s without its caller block and rows.
func withoutScoped(s availability.Status) availability.Status {
	s.Caller = nil
	s.Conversations = nil
	return s
}

// TestStatusCLI_ScopedJSONRoundTripsWithTestkitKeys proves --json
// carries the caller block, the rows and a withheld upgrade object
// verbatim (round-trip DeepEqual, a present null lag included), with
// exactly the testkit top-level, caller, row, snapshot and upgrade key
// sets.
func TestStatusCLI_ScopedJSONRoundTripsWithTestkitKeys(t *testing.T) {
	for _, tc := range scopedStatusCases() {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusJSON(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusJSON: %v", err)
			}
			var got availability.Status
			if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
				t.Fatalf("decode --json output: %v\n%s", err, buf.String())
			}
			if !reflect.DeepEqual(got, tc.in) {
				t.Fatalf("--json did not round-trip\nwant: %+v\n got: %+v\nraw: %s", tc.in, got, buf.String())
			}
			var m map[string]any
			if err := json.Unmarshal(buf.Bytes(), &m); err != nil {
				t.Fatalf("decode --json into map: %v", err)
			}
			if gotKeys, want := sortedKeys(m), sortedCopy(tc.wantKeys); !reflect.DeepEqual(gotKeys, want) {
				t.Fatalf("--json top-level keys = %v, want %v", gotKeys, want)
			}
			if tc.in.CatchUp != nil {
				block, _ := m[testkit.StatusFieldCatchUp].(map[string]any)
				keys := testkit.CatchUpProgressKeys
				if tc.in.CatchUp.CountsWithheld {
					keys = testkit.CatchUpProgressKeysRedacted
				}
				if !reflect.DeepEqual(sortedKeys(block), sortedCopy(keys)) {
					t.Fatalf("Catch-Up keys: %v; want %v", sortedKeys(block), keys)
				}
			}
			caller, _ := m[testkit.StatusFieldCaller].(map[string]any)
			wantCaller := testkit.CallerKeysStateOnly
			if p := tc.in.Caller.CallerPoster; p != nil {
				wantCaller = testkit.CallerKeysAccepted
				if p.VisibleConversations == 0 {
					wantCaller = testkit.CallerKeysAcceptedZeroVisible
				}
			}
			if gotKeys, want := sortedKeys(caller), sortedCopy(wantCaller); !reflect.DeepEqual(gotKeys, want) {
				t.Fatalf("--json %s keys = %v, want %v", testkit.StatusFieldCaller, gotKeys, want)
			}
			if u := tc.in.Upgrade; u != nil {
				wantUp := testkit.UpgradeProgressKeys
				if u.CountsWithheld {
					wantUp = testkit.UpgradeProgressKeysRedacted
				}
				upm, _ := m[testkit.StatusFieldUpgrade].(map[string]any)
				if gotKeys, want := sortedKeys(upm), sortedCopy(wantUp); !reflect.DeepEqual(gotKeys, want) {
					t.Fatalf("--json %s keys = %v, want %v", testkit.StatusFieldUpgrade, gotKeys, want)
				}
			}
			rows, _ := m[testkit.StatusFieldConversations].([]any)
			if len(rows) != len(tc.in.Conversations) {
				t.Fatalf("--json %s has %d rows, want %d", testkit.StatusFieldConversations, len(rows), len(tc.in.Conversations))
			}
			for i, raw := range rows {
				row, _ := raw.(map[string]any)
				label := fmt.Sprintf("--json %s[%d]", testkit.StatusFieldConversations, i)
				if gotKeys, want := sortedKeys(row), sortedCopy(tc.rowKeys); !reflect.DeepEqual(gotKeys, want) {
					t.Fatalf("%s keys = %v, want %v", label, gotKeys, want)
				}
				snap, _ := row[testkit.ConversationFieldSnapshot].(map[string]any)
				if gotKeys, want := sortedKeys(snap), sortedCopy(testkit.ConversationSnapshotKeys); !reflect.DeepEqual(gotKeys, want) {
					t.Fatalf("%s.%s keys = %v, want %v", label, testkit.ConversationFieldSnapshot, gotKeys, want)
				}
			}
		})
	}
}

// TestStatusCLI_ScopedTable pins the table's caller-scoped lines: the
// caller line ("caller: <state>", with an accepted caller's poster ID,
// name ("-" when none) and count), the warning line only at zero visible
// conversations, then, with rows, the conversation table: its header
// (the LAG column only when the rows carry lag) and one row per
// conversation in block order. They follow everything before the
// supervisor block (the connector table included) and precede it, and
// cutting them out leaves exactly the table without the blocks. The
// upgrade line shows the counts only when they are not withheld.
func TestStatusCLI_ScopedTable(t *testing.T) {
	for _, tc := range scopedStatusCases() {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusTable(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusTable: %v", err)
			}
			out := buf.String()
			lines := strings.SplitAfter(out, "\n")

			c := tc.in.Caller
			callerLine := testkit.StatusTableCallerPrefix + c.State.String()
			var want []string
			if p := c.CallerPoster; p != nil {
				name := testkit.ConversationTableEmptyCell
				if p.Name != nil {
					name = *p.Name
				}
				callerLine += fmt.Sprintf(testkit.StatusTableCallerPosterFormat, p.PosterID, name, p.VisibleConversations)
			}
			start := slices.Index(lines, callerLine+"\n")
			if start < 0 {
				t.Fatalf("no caller line %q:\n%s", callerLine, out)
			}
			end := start + 1
			if p := c.CallerPoster; p != nil && p.Warning != "" {
				if lines[end] != testkit.StatusTableCallerWarningPrefix+testkit.StatusCallerZeroVisibleWarning+"\n" {
					t.Fatalf("caller line not followed by the zero-visible warning:\n%s", out)
				}
				end++
			}
			for _, l := range lines {
				if strings.HasPrefix(l, testkit.StatusTableCallerWarningPrefix) && (c.CallerPoster == nil || c.Warning == "") {
					t.Fatalf("warning line without a zero-visible accepted caller:\n%s", out)
				}
			}
			withLag := false
			for _, r := range tc.in.Conversations {
				withLag = withLag || r.Lag != nil
			}
			if len(tc.in.Conversations) > 0 {
				header := append([]string(nil), testkit.ConversationTableColumns...)
				if withLag {
					header = append(header, testkit.ConversationTableLagColumn)
				}
				if got := strings.Fields(lines[end]); !reflect.DeepEqual(got, header) {
					t.Fatalf("conversation header = %q, want %q\n%s", got, header, out)
				}
				end++
				for _, r := range tc.in.Conversations {
					if got, want := strings.Fields(lines[end]), scopedRowCells(r, withLag); !reflect.DeepEqual(got, want) {
						t.Fatalf("conversation row %s = %q, want %q\n%s", r.Ref, got, want, out)
					}
					end++
				}
			} else {
				for _, l := range lines {
					if strings.HasPrefix(l, testkit.ConversationTableColumns[0]) {
						t.Fatalf("a status without rows has a conversation table:\n%s", out)
					}
				}
			}
			want = lines[start:end]
			if tc.in.Supervisor != nil {
				if end >= len(lines) || !strings.HasPrefix(lines[end], testkit.SupervisorTableLinePrefix) {
					t.Fatalf("caller-scoped lines are not followed by the supervisor block:\n%s", out)
				}
			} else if end != len(lines)-1 || lines[end] != "" {
				t.Fatalf("caller-scoped lines %q are not the table's last lines:\n%s", want, out)
			}

			var plain bytes.Buffer
			if err := renderStatusTable(&plain, withoutScoped(tc.in)); err != nil {
				t.Fatalf("renderStatusTable(without blocks): %v", err)
			}
			if cut := strings.Join(lines[:start], "") + strings.Join(lines[end:], ""); cut != plain.String() {
				t.Fatalf("table differs beyond the caller-scoped lines\n--- cut ---\n%s\n--- without blocks ---\n%s", cut, plain.String())
			}

			if u := tc.in.Upgrade; u != nil {
				counts := fmt.Sprintf(testkit.StatusTableUpgradeCountsFormat, u.Done, u.Total) + "\n"
				if u.CountsWithheld {
					if !slices.Contains(lines, testkit.StatusTableUpgradeInProgress+"\n") || strings.Contains(out, "re-embedded") {
						t.Fatalf("withheld counts: want the bare %q line and no progress fraction:\n%s", testkit.StatusTableUpgradeInProgress, out)
					}
				} else if !slices.Contains(lines, counts) {
					t.Fatalf("counts shown: want the %q line:\n%s", strings.TrimSuffix(counts, "\n"), out)
				}
			}
		})
	}
}

// Served-modes element. The cases below are degraded connector
// deployments (the embedder alone down) carrying the element, for each
// caller tier; every case above carries none and renders exactly as
// before. Which deployment and outage get the element is core's concern.

// servedModesStatusCase is one degraded status and the top-level key set
// --json must emit for it.
type servedModesStatusCase struct {
	name     string
	in       availability.Status
	wantKeys []string
}

func servedModesStatusCases() []servedModesStatusCase {
	down := availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown}
	timeout := availability.PathStatus{State: availability.StateNotOperational,
		Reason: availability.FormatTimeoutReason(availability.ReasonEmbedderDown, time.Second)}
	present := &availability.AdminSecretStatus{State: availability.AdminSecretPresent}
	served := func() []string { return append([]string(nil), testkit.StatusQueryModesServedDegraded...) }
	beat := supervisorBlockTime
	last := connectorCycleAt
	lagSecs := int64(120)
	botName := testkit.JSONLBotOneName
	return []servedModesStatusCase{
		{
			name: "enforced_refused",
			in: availability.Status{Query: down, Ingest: down, QueryModesServed: served(), Mode: availability.ModeEnforced, AdminSecret: present,
				Caller: &availability.CallerStatus{State: availability.CallerNotRecognized}},
			wantKeys: testkit.StatusTopLevelKeysDegradedEveryCaller,
		},
		{
			name: "enforced_accepted_probe_timeout",
			in: availability.Status{Query: timeout, Ingest: timeout, QueryModesServed: served(), Mode: availability.ModeEnforced, AdminSecret: present,
				Caller: &availability.CallerStatus{State: availability.CallerAccepted, CallerPoster: &availability.CallerPoster{
					PosterID: testkit.JSONLPosterID(testkit.JSONLBotOne), Name: &botName, VisibleConversations: 1}},
				Conversations: []availability.ConversationStatus{scopedRenderRow(testkit.JSONLDM, false, nil)}},
			wantKeys: testkit.StatusTopLevelKeysDegradedAccepted,
		},
		{
			// Admin with an enabled instance and a supervisor: every later
			// block still follows the served-modes line.
			name: "admin_connectors_and_supervisor",
			in: availability.Status{Query: down, Ingest: down, QueryModesServed: served(), Mode: availability.ModeEnforced, AdminSecret: present,
				Supervisor: &availability.SupervisorStatus{Heartbeat: availability.SupervisorRunning, LastHeartbeatAt: &beat,
					Children: []availability.SupervisorChild{{Name: supervise.ChildServe, State: testkit.SupervisorChildRunning}}},
				Connectors:    []availability.ConnectorStatus{{Name: testkit.ConnectorsInstanceWork, State: testkit.ConnectorStateOK, LastSuccessfulCycleAt: &last}},
				Caller:        &availability.CallerStatus{State: availability.CallerAdmin},
				Conversations: []availability.ConversationStatus{scopedRenderRow(testkit.JSONLChannelOne, true, &availability.ConversationLag{Seconds: &lagSecs})}},
			wantKeys: testkit.StatusKeysWith(testkit.StatusTopLevelKeysDegradedAccepted, testkit.StatusFieldConnectors, testkit.StatusFieldSupervisor),
		},
		{
			name: "disabled_undeclared_rows",
			in: availability.Status{Query: down, Ingest: down, QueryModesServed: served(), Mode: availability.ModeDisabled,
				ModeWarnings: []string{core.DisabledModeWarning}, AdminSecret: present, Caller: &availability.CallerStatus{State: availability.CallerMissing},
				Conversations: []availability.ConversationStatus{scopedRenderRow(testkit.JSONLChannelOne, true, nil)}},
			wantKeys: testkit.StatusTopLevelKeysDegradedDisabledRows,
		},
	}
}

// withoutServedModes returns s without the served-modes element.
func withoutServedModes(s availability.Status) availability.Status {
	s.QueryModesServed = nil
	return s
}

// TestStatusCLI_ServedModesJSONRoundTripsWithTestkitKeys proves --json
// carries the element verbatim (round-trip DeepEqual), browse and
// lexical in that order, with exactly the testkit degraded top-level key
// set.
func TestStatusCLI_ServedModesJSONRoundTripsWithTestkitKeys(t *testing.T) {
	for _, tc := range servedModesStatusCases() {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusJSON(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusJSON: %v", err)
			}
			var got availability.Status
			if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
				t.Fatalf("decode --json output: %v\n%s", err, buf.String())
			}
			if !reflect.DeepEqual(got, tc.in) {
				t.Fatalf("--json did not round-trip\nwant: %+v\n got: %+v\nraw: %s", tc.in, got, buf.String())
			}
			if !reflect.DeepEqual(got.QueryModesServed, testkit.StatusQueryModesServedDegraded) {
				t.Fatalf("--json %s = %q, want %q", testkit.StatusFieldQueryModesServed, got.QueryModesServed, testkit.StatusQueryModesServedDegraded)
			}
			var m map[string]any
			if err := json.Unmarshal(buf.Bytes(), &m); err != nil {
				t.Fatalf("decode --json into map: %v", err)
			}
			if gotKeys, want := sortedKeys(m), sortedCopy(tc.wantKeys); !reflect.DeepEqual(gotKeys, want) {
				t.Fatalf("--json top-level keys = %v, want %v", gotKeys, want)
			}
		})
	}
}

// TestStatusCLI_ServedModesTable pins the table's served-modes line: the
// query row shows not_operational with its reason, and the one line
// "query modes served: browse, lexical" follows the path table directly;
// cutting it out leaves exactly the table without the element.
func TestStatusCLI_ServedModesTable(t *testing.T) {
	for _, tc := range servedModesStatusCases() {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusTable(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusTable: %v", err)
			}
			out := buf.String()
			lines := strings.SplitAfter(out, "\n")
			if len(lines) < 4 {
				t.Fatalf("table has %d lines, want the path table and the served-modes line:\n%s", len(lines), out)
			}
			query := lines[1]
			if f := strings.Fields(query); len(f) < 3 || f[0] != testkit.StatusFieldQuery || f[1] != testkit.StatusStateNotOperational ||
				!strings.Contains(query, tc.in.Query.Reason) {
				t.Fatalf("query row %q, want %s %s with reason %q:\n%s", query, testkit.StatusFieldQuery, testkit.StatusStateNotOperational, tc.in.Query.Reason, out)
			}
			if lines[3] != testkit.StatusTableQueryModesServedDegradedLine+"\n" {
				t.Fatalf("line after the path table = %q, want %q:\n%s", lines[3], testkit.StatusTableQueryModesServedDegradedLine, out)
			}
			if n := strings.Count(out, testkit.StatusTableQueryModesServedPrefix); n != 1 {
				t.Fatalf("table carries %d served-modes lines, want 1:\n%s", n, out)
			}
			var plain bytes.Buffer
			if err := renderStatusTable(&plain, withoutServedModes(tc.in)); err != nil {
				t.Fatalf("renderStatusTable(without element): %v", err)
			}
			if cut := strings.Join(lines[:3], "") + strings.Join(lines[4:], ""); cut != plain.String() {
				t.Fatalf("table differs beyond the served-modes line\n--- cut ---\n%s\n--- without element ---\n%s", cut, plain.String())
			}
		})
	}
}

// TestStatusCLI_OpenModeEmbedderDownNoServedModes pins for the
// table: an open-mode status with the embedder down (plain or
// probe-timeout reason, with or without a supervisor block) carries no
// served-modes line and names no served mode.
func TestStatusCLI_OpenModeEmbedderDownNoServedModes(t *testing.T) {
	down := availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonEmbedderDown}
	timeout := availability.PathStatus{State: availability.StateNotOperational,
		Reason: availability.FormatTimeoutReason(availability.ReasonEmbedderDown, time.Second)}
	beat := supervisorBlockTime
	for name, s := range map[string]availability.Status{
		"embedder_down":          {Query: down, Ingest: down},
		"embedder_probe_timeout": {Query: timeout, Ingest: timeout},
		"embedder_down_supervisor": {Query: down, Ingest: down, Supervisor: &availability.SupervisorStatus{
			Heartbeat: availability.SupervisorRunning, LastHeartbeatAt: &beat,
			Children: []availability.SupervisorChild{{Name: supervise.ChildServe, State: testkit.SupervisorChildRunning}}}},
	} {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusTable(&buf, s); err != nil {
				t.Fatalf("renderStatusTable: %v", err)
			}
			out := buf.String()
			if strings.Contains(out, testkit.StatusTableQueryModesServedPrefix) {
				t.Fatalf("open-mode table carries a served-modes line:\n%s", out)
			}
			for _, mode := range []string{testkit.StatusQueryModeBrowse, testkit.StatusQueryModeLexical, testkit.StatusQueryModeSemantic, testkit.StatusQueryModeHybrid} {
				if wordRE(mode).MatchString(out) {
					t.Fatalf("open-mode table names mode %q:\n%s", mode, out)
				}
			}
		})
	}
}

// statusHelpTopicsSentence is the sentence the Topic block appended to
// `recall status --help`.
const statusHelpTopicsSentence = "An accepted Topic owner, or admin, also sees a topics line: an owner sees its own Topic figures " +
	"(Topics, values and bytes used, not yet searchable, awaiting re-embedding), and admin sees the pending, failed " +
	"and awaiting re-embedding totals across every owner, with no limits shown. During a Topic re-embed phase, admin also sees its progress (re-embedded and awaiting). Open mode and a refused caller see none."

// TestStatusCLI_HelpAddsTopicsSentence pins that `recall status --help`
// appends the topics sentence right after the rescan sentence, once.
func TestStatusCLI_HelpAddsTopicsSentence(t *testing.T) {
	isolate(t)
	code, stdout, stderr := run(t, "status", "--help")
	if code != 0 {
		t.Fatalf("recall status --help: exit %d, stderr %q", code, stderr)
	}
	flat := strings.Join(strings.Fields(stdout), " ")
	if !strings.Contains(flat, statusHelpRescanSentence+" "+statusHelpTopicsSentence) {
		t.Fatalf("recall status --help lacks the topics sentence right after the rescan sentence:\n%s", stdout)
	}
	if strings.Count(flat, statusHelpTopicsSentence) != 1 {
		t.Fatalf("recall status --help carries the topics sentence %d times; want once:\n%s", strings.Count(flat, statusHelpTopicsSentence), stdout)
	}
}

// topicsStatusCase is one status with a Topic block (or none), the line
// the table must carry for it ("" for none) and the top-level and block
// key sets --json must emit.
type topicsStatusCase struct {
	name      string
	in        availability.Status
	wantLine  string
	phaseLine string
	wantKeys  []string
	blockKeys []string
}

func topicsStatusCases() []topicsStatusCase {
	up := availability.PathStatus{State: availability.StateOperational}
	bare := availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonUpgradeInProgress}
	prog := availability.UpgradeProgress{InProgress: true, Done: 5, Total: 8}
	counted := availability.PathStatus{State: availability.StateNotOperational, Reason: availability.FormatUpgradeReason(prog)}
	present := &availability.AdminSecretStatus{State: availability.AdminSecretPresent}
	beat := supervisorBlockTime
	last := connectorCycleAt
	sup := &availability.SupervisorStatus{
		Heartbeat: availability.SupervisorRunning, LastHeartbeatAt: &beat,
		Children: []availability.SupervisorChild{{Name: supervise.ChildServe, State: testkit.SupervisorChildRunning}},
	}
	botName := testkit.JSONLBotOneName
	owner := &availability.TopicsStatus{Owner: &availability.TopicsOwnerStatus{
		TopicsUsed: 1, ValuesUsed: 2, BytesUsed: 12345678901, NotYetSearchable: 2, AwaitingReembed: 0,
	}}
	ownerLine := fmt.Sprintf(testkit.StatusTableTopicsOwnerFormat, 1, 2, int64(12345678901), 2, 0)
	admin := &availability.TopicsStatus{Admin: &availability.TopicsAdminStatus{Pending: 7, Failed: 0, AwaitingReembed: 0}}
	adminLine := fmt.Sprintf(testkit.StatusTableTopicsAdminFormat, 7, 0, 0)
	acceptedCaller := func(n int) *availability.CallerStatus {
		p := &availability.CallerPoster{PosterID: testkit.JSONLPosterID(testkit.JSONLBotOne), Name: &botName, VisibleConversations: n}
		if n == 0 {
			p.Warning = availability.ZeroVisibleConversationsWarning
		}
		return &availability.CallerStatus{State: availability.CallerAccepted, CallerPoster: p}
	}
	lagSecs := int64(3_000_000_000)
	return []topicsStatusCase{
		{
			name: "owner_with_rows",
			in: availability.Status{
				Query: up, Ingest: up, Mode: availability.ModeEnforced, AdminSecret: present, Caller: acceptedCaller(1), Topics: owner,
				Conversations: []availability.ConversationStatus{scopedRenderRow(testkit.JSONLDM, false, nil)},
			},
			wantLine: ownerLine, wantKeys: testkit.StatusTopLevelKeysOwner, blockKeys: testkit.TopicsStatusKeysOwner,
		},
		{
			// No rows: the line follows the caller lines directly.
			name: "owner_zero_visible_caller_lines_only",
			in: availability.Status{
				Query: up, Ingest: up, Mode: availability.ModeEnforced, AdminSecret: present, Caller: acceptedCaller(0), Topics: owner,
			},
			wantLine: ownerLine, wantKeys: testkit.StatusTopLevelKeysOwnerNoRows, blockKeys: testkit.TopicsStatusKeysOwner,
		},
		{
			// An owner without visibility.yaml: not_recognized beside the block.
			name: "owner_beside_not_recognized_caller",
			in: availability.Status{
				Query: up, Ingest: up, Mode: availability.ModeUndetermined, AdminSecret: present,
				Caller: &availability.CallerStatus{State: availability.CallerNotRecognized}, Topics: owner,
			},
			wantLine: ownerLine, wantKeys: testkit.StatusTopLevelKeysOwnerNoRows, blockKeys: testkit.TopicsStatusKeysOwner,
		},
		{
			name: "owner_all_zero_still_a_line",
			in: availability.Status{
				Query: up, Ingest: up, Mode: availability.ModeEnforced, AdminSecret: present, Caller: acceptedCaller(0),
				Topics: &availability.TopicsStatus{Owner: &availability.TopicsOwnerStatus{}},
			},
			wantLine: fmt.Sprintf(testkit.StatusTableTopicsOwnerFormat, 0, 0, 0, 0, 0), wantKeys: testkit.StatusTopLevelKeysOwnerNoRows, blockKeys: testkit.TopicsStatusKeysOwner,
		},
		{
			name: "admin_no_rows",
			in: availability.Status{
				Query: up, Ingest: up, Mode: availability.ModeEnforced, AdminSecret: present,
				Caller: &availability.CallerStatus{State: availability.CallerAdmin}, Topics: admin,
			},
			wantLine: adminLine, wantKeys: testkit.StatusKeysWith(testkit.StatusTopLevelKeysEveryCaller, testkit.StatusFieldTopics), blockKeys: testkit.TopicsStatusKeysAdmin,
		},
		{
			// The order: block, rows, upgrade line, connector table and
			// supervisor block together; the line sits after the last row
			// and before the supervisor block.
			name: "admin_rows_upgrade_connectors_supervisor_together",
			in: availability.Status{
				Query: counted, Ingest: counted, Upgrade: &prog, Supervisor: sup, Mode: availability.ModeEnforced, AdminSecret: present,
				Connectors: []availability.ConnectorStatus{{Name: testkit.ConnectorsInstanceWork, State: testkit.ConnectorStateOK, LastSuccessfulCycleAt: &last}},
				Caller:     &availability.CallerStatus{State: availability.CallerAdmin}, Topics: admin,
				Conversations: []availability.ConversationStatus{
					scopedRenderRow(testkit.JSONLChannelOne, true, &availability.ConversationLag{Seconds: &lagSecs}),
					scopedRenderRow(testkit.JSONLDM, false, &availability.ConversationLag{}),
				},
			},
			wantLine:  adminLine,
			wantKeys:  testkit.StatusKeysWith(testkit.StatusTopLevelKeysAdminTopics, testkit.StatusFieldUpgrade, testkit.StatusFieldSupervisor, testkit.StatusFieldConnectors),
			blockKeys: testkit.TopicsStatusKeysAdmin,
		},
		{
			name: "admin_phase_zero", in: availability.Status{Query: up, Ingest: up, Mode: availability.ModeEnforced, AdminSecret: present,
				Caller: &availability.CallerStatus{State: availability.CallerAdmin}, Topics: &availability.TopicsStatus{Admin: &availability.TopicsAdminStatus{ReembedPhase: &availability.TopicsReembedPhase{}}}},
			wantLine: fmt.Sprintf(testkit.StatusTableTopicsAdminFormat, 0, 0, 0), phaseLine: fmt.Sprintf(testkit.StatusTableTopicsReembedPhaseFormat, 0, 0),
			wantKeys: testkit.StatusKeysWith(testkit.StatusTopLevelKeysEveryCaller, testkit.StatusFieldTopics), blockKeys: testkit.TopicsStatusKeysAdminPhase,
		},
		{
			name: "admin_phase_rows_upgrade_supervisor_combination",
			in: availability.Status{Query: counted, Ingest: counted, Upgrade: &prog, Supervisor: sup, Mode: availability.ModeEnforced, AdminSecret: present,
				Caller: &availability.CallerStatus{State: availability.CallerAdmin}, Conversations: []availability.ConversationStatus{scopedRenderRow(testkit.JSONLDM, false, &availability.ConversationLag{})},
				Topics: &availability.TopicsStatus{Admin: &availability.TopicsAdminStatus{Pending: 7, ReembedPhase: &availability.TopicsReembedPhase{ReEmbedded: 4, Awaiting: 5}}}},
			wantLine: adminLine, phaseLine: fmt.Sprintf(testkit.StatusTableTopicsReembedPhaseFormat, 4, 5),
			wantKeys: testkit.StatusKeysWith(testkit.StatusTopLevelKeysAdminTopics, testkit.StatusFieldUpgrade, testkit.StatusFieldSupervisor), blockKeys: testkit.TopicsStatusKeysAdminPhase,
		},
		{
			name: "owner_upgrade_withheld",
			in: availability.Status{
				Query: bare, Ingest: bare, Upgrade: &availability.UpgradeProgress{InProgress: true, CountsWithheld: true},
				Mode: availability.ModeEnforced, AdminSecret: present, Caller: acceptedCaller(1), Topics: owner,
				Conversations: []availability.ConversationStatus{scopedRenderRow(testkit.JSONLDM, false, nil)},
			},
			wantLine: ownerLine, wantKeys: testkit.StatusKeysWith(testkit.StatusTopLevelKeysOwner, testkit.StatusFieldUpgrade), blockKeys: testkit.TopicsStatusKeysOwner,
		},
		{
			// A refused caller, no block: no line and no key.
			name: "no_block_refused",
			in: availability.Status{
				Query: up, Ingest: up, Mode: availability.ModeEnforced, AdminSecret: present,
				Caller: &availability.CallerStatus{State: availability.CallerNotRecognized},
			},
			wantKeys: testkit.StatusTopLevelKeysRefused,
		},
		{
			// Open mode, no block: the plain table.
			name:     "no_block_open_mode",
			in:       availability.Status{Query: up, Ingest: up},
			wantKeys: testkit.StatusTopLevelKeysOpenMode,
		},
	}
}

// TestStatusCLI_TopicsJSONRoundTripsWithTestkitKeys proves --json carries
// the Topic block verbatim (round-trip DeepEqual) with exactly the testkit
// top-level and block key sets, and no key without a block.
func TestStatusCLI_TopicsJSONRoundTripsWithTestkitKeys(t *testing.T) {
	for _, tc := range topicsStatusCases() {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusJSON(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusJSON: %v", err)
			}
			var got availability.Status
			if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
				t.Fatalf("decode --json output: %v\n%s", err, buf.String())
			}
			if !reflect.DeepEqual(got, tc.in) {
				t.Fatalf("--json did not round-trip\nwant: %+v\n got: %+v\nraw: %s", tc.in, got, buf.String())
			}
			var m map[string]any
			if err := json.Unmarshal(buf.Bytes(), &m); err != nil {
				t.Fatalf("decode --json into map: %v", err)
			}
			if gotKeys, want := sortedKeys(m), sortedCopy(tc.wantKeys); !reflect.DeepEqual(gotKeys, want) {
				t.Fatalf("--json top-level keys = %v, want %v", gotKeys, want)
			}
			block, present := m[testkit.StatusFieldTopics].(map[string]any)
			if present != (tc.blockKeys != nil) {
				t.Fatalf("--json %s present = %v, want %v", testkit.StatusFieldTopics, present, tc.blockKeys != nil)
			}
			if present {
				if gotKeys, want := sortedKeys(block), sortedCopy(tc.blockKeys); !reflect.DeepEqual(gotKeys, want) {
					t.Fatalf("--json %s keys = %v, want %v", testkit.StatusFieldTopics, gotKeys, want)
				}
			}
		})
	}
}

// TestStatusCLI_TopicsTable pins the topics line: exactly one, the testkit
// format, directly after the last conversation row (or the caller lines
// without rows) and before the supervisor block when there is one, and the
// table is otherwise byte-identical to the same status without the block.
// A status without a block has no topics line at all.
func TestStatusCLI_TopicsTable(t *testing.T) {
	for _, tc := range topicsStatusCases() {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusTable(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusTable: %v", err)
			}
			out := buf.String()
			lines := strings.SplitAfter(out, "\n")
			var at []int
			for i, l := range lines {
				if strings.HasPrefix(l, testkit.StatusTableTopicsPrefix) {
					at = append(at, i)
				}
			}
			if tc.wantLine == "" {
				if len(at) != 0 {
					t.Fatalf("a status without the block has a topics line:\n%s", out)
				}
				return
			}
			if len(at) != 1 || lines[at[0]] != tc.wantLine+"\n" {
				t.Fatalf("want exactly one line %q, got lines %v:\n%s", tc.wantLine, at, out)
			}
			i := at[0]

			// After the last conversation row (or the caller lines).
			prev := strings.TrimSuffix(lines[i-1], "\n")
			if n := len(tc.in.Conversations); n > 0 {
				withLag := false
				for _, r := range tc.in.Conversations {
					withLag = withLag || r.Lag != nil
				}
				want := scopedRowCells(tc.in.Conversations[n-1], withLag)
				if got := strings.Fields(prev); !reflect.DeepEqual(got, want) {
					t.Fatalf("line before the topics line = %q, want the last conversation row %q:\n%s", got, want, out)
				}
			} else if !strings.HasPrefix(prev, testkit.StatusTableCallerPrefix) && !strings.HasPrefix(prev, testkit.StatusTableCallerWarningPrefix) {
				t.Fatalf("line before the topics line = %q, want a caller line:\n%s", prev, out)
			}
			next := i + 1
			if tc.phaseLine != "" {
				if lines[next] != tc.phaseLine+"\n" || strings.Count(out, testkit.StatusTableTopicsReembedPhasePrefix) != 1 {
					t.Fatalf("phase line not exactly once directly after topics: %s", out)
				}
				next++
			} else if strings.Contains(out, testkit.StatusTableTopicsReembedPhasePrefix) {
				t.Fatalf("unexpected phase line: %s", out)
			}
			// Before the supervisor block, or last.
			if tc.in.Supervisor != nil {
				if !strings.HasPrefix(lines[next], testkit.SupervisorTableLinePrefix) {
					t.Fatalf("line after the topics line = %q, want the supervisor block:\n%s", lines[next], out)
				}
			} else if next+1 != len(lines) || lines[next] != "" {
				t.Fatalf("the topics line is not the table's last line:\n%s", out)
			}

			noBlock := tc.in
			noBlock.Topics = nil
			var plain bytes.Buffer
			if err := renderStatusTable(&plain, noBlock); err != nil {
				t.Fatalf("renderStatusTable(without block): %v", err)
			}
			if cut := strings.Join(lines[:i], "") + strings.Join(lines[next:], ""); cut != plain.String() {
				t.Fatalf("table differs beyond the topics line\n--- cut ---\n%s\n--- without block ---\n%s", cut, plain.String())
			}
		})
	}
}
