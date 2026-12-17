package acceptance

// Cross-surface status equivalence acceptance. Drives one resident `recall serve` subprocess
// per scenario and calls testkit.Status to fan out `recall status
// --json` and MCP recall_status. Each response is decoded into the
// shared availability.Status struct and the two must be
// field-identical.
//
// Two scenarios:
//
//   (a) "healthy" — TEI + llama-server (chunker) health seams both
//       resolve to loopback httptest servers that answer the probes
//       the availability package hits (info + /embed for TEI, /health for llama-server). The query path must report
//       operational on every surface.
//
//   (b) "embedder down" — the TEI tier is selected with its endpoint
//       left on the harness's closed loopback pin
//       (testkit.ClosedSidecarEndpoint), so ProbeEmbedder returns down;
//       llama-server stays reachable. The query path must report
//       not_operational with reason ReasonEmbedderDown on every surface,
//       and the reason string must be BYTE-IDENTICAL across CLI / MCP.
//
// Byte identity: with no supervisor state, each
// scenario's CLI --json, CLI table and MCP text output are byte-identical
// to commit 237ea59's (testkit.StatusGolden). A third scenario writes a
// fresh supervisor heartbeat into the healthy setup's state directory:
// the supervisor block is then present and equal on both surfaces, and
// cutting it out leaves the healthy goldens byte for byte. The stale
// heartbeat, serve-down, sidecar, degraded-start and embedder device
// (selected device, device not_started reasons) cases live in
// status_supervisor_test.go.
//
// Open mode ignores every declaration: undeclared, a literal
// poster ID and the admin secret (through its named variable, with the
// secrets file holding it) each give the healthy goldens byte for byte on
// every surface, so none of the caller-scoped elements appears; so does a
// store that holds Topic rows (open mode refuses Topics, and its status
// carries no Topic block or line).
//
// Caller-scoped status, over the testkit status
// fixture (testkit.StartStatusDeployment: fresh, stale, never
// successfully snapshotted and empty conversations, its instance
// disabled so the state is static), one deployment per state: enforced,
// disabled, visibility.yaml missing (all three served), and an invalid
// visibility.yaml, an invalid connectors.yaml and connectors.yaml
// missing over the instance data (serve refuses to start, so the CLI
// alone). In each, every caller (undeclared, an unknown ID, a wrong
// admin secret, a gone bot, a non-allowlisted human, an accepted bot, an
// accepted bot that sees nothing, admin) gets status (exit 0, tool
// success), equal on both surfaces through CheckStatusEquivalence, with
// the testkit tier key sets: refused and undeclared callers see the
// every-caller elements and their caller block only; an accepted caller
// its block and its visible rows without lag; admin every row with lag;
// in disabled mode every caller every row, lag for admin only, with the
// identity enforced mode would give; under a config problem or with
// visibility.yaml missing, admin every row and everyone else none. A
// wrong admin secret's bytes equal an unknown ID's on each surface, and
// no refused or undeclared output names a fixture conversation. Which
// conversations each caller state sees across every read path is the
// visibility matrix's job; the audience rules case by case are core's.
//
// Topic block: bot one's one Topic of two values, added
// through core before each state's files change, shows as the owner block
// (1 Topic, 2 values, the values' and the key's bytes, both not yet
// searchable, none awaiting re-embedding) to each accepted bot, bot two's
// being all zero, and as admin's totals (2 pending, none failed or awaiting
// re-embedding) to admin: in enforced and disabled mode and with
// visibility.yaml missing for the bots (beside caller not_recognized in
// the last), and in every state for admin, under the
// tier key sets with the Topic block's own key set, equal on both surfaces
// and as a topics line in the CLI table; no other caller gets either.
//
// Durability: with the fixture's instance enabled, serve's
// first cycle writes the conversation state; admin's rows and Topic block
// are equal on both surfaces while serve runs, and after serve stops the
// one-shot CLI reports the same.
//
// Slack health: a served Slack
// instance pointed at the fake (testkit.StartSlackServe), held still in
// two states while it is read, rate limited (a cycle waiting out a long
// Retry-After, enforced mode) and auth (a revoked token found by a
// restarted serve's first cycle, disabled mode). Admin, the bot member
// (accepted), an undeclared caller and an unknown ID each get the
// instance's state, rate-limited flag and thread windows on CLI --json,
// MCP and the CLI table, equal across surfaces; the per-method request
// block reaches admin alone and equals the fake's counters (but for the
// waiting cycle's one 429, recorded when the cycle ends). In the auth
// state the ingest path is not operational with the fixed reason naming
// the instance. The JSONL-only and open-mode outputs above are unchanged
// (their goldens and key sets carry none of these fields).
//
// Rescan settings: in the same two states every
// caller above, declared non-admin (the bot member, an unknown ID) and
// undeclared alike, also sees the instance's trailing-rescan window and
// period, on CLI --json and MCP (equal through CheckStatusEquivalence)
// and in the CLI table's RESCAN_WINDOW and RESCAN_PERIOD columns: the
// documented defaults (7 days, 15 minutes) for the rate-limited instance,
// which leaves both keys out of connectors.yaml, and the configured
// values (testkit.SlackRescan) for the auth instance. Each field's JSON
// value is exactly its duration string, so it carries no conversation
// and no request figure. What the rescan does is the connector's tests'
// concern.
//
// D below the horizon (the capped-read fallback rule,
// status half): an instance whose thread_reread_window
// (testkit.ConnectorsSlackRereadWindow) is below its thread_horizon
// (fakeslack.Horizon), prepared in process until one rescan period has
// passed on the harness clock and the part of the horizon older than D
// has been re-read, then served. After serve's own cycle every caller
// above sees the configured D and the unchanged configured horizon as
// distinct values (the thread-window keys and table columns), the
// instance in state ok and the ingest path operational, equal on CLI
// --json and MCP: the fallback never blocks anything and relaxes nothing
// silently. What the re-read finds is the connector's tests' concern.
//
// Reader health: configured order, safe identity and failure notes, degraded
// ingest through healthy peers, and removal/restart across the status surfaces.
// Server errors in every Reader stop ingest even after a recent success, while
// the same stored public-channel items remain queryable through CLI and MCP.
// Raw connector samples reject the retired DM-list warning, including null or
// empty values, for every caller. The existing roster and bridge cases reuse
// these checks on CLI JSON and HTTP/stdio text and structured content; the CLI
// table has neither the retired count column nor the excluded-poster table.
//
// Exhaustive fault coverage (chunker down, DB down, upgrade in
// progress, etc.) is the cross-surface runner responsibility —
// this file only proves the surface parity criterion with two
// representative cases. Upgrade-count redaction per caller is in
// status_upgrade_redaction_test.go.
//
// Discipline (test coverage): uses only testkit helpers and constants
// plus availability's exported reason surface. The equivalence
// checker (testkit.CheckStatusEquivalence) lives in the same
// testkit/statusrunner.go the harness ships, so the acceptance
// assertion goes through the same first-diverging-field diagnostic an
// exhaustive fault sweep would use.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// startFakeLlamaServer returns a loopback httptest.Server that
// answers llm.HTTPClient.Health: GET /health with {"status":"ok"}.
// Same cleanup discipline as startFakeTEI.
func startFakeLlamaServer(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"status":"ok"}`)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// startStatusHarness prepares a state dir (fake embedder tier for the
// query worker, though this test never issues a query) and starts a
// `recall serve` subprocess wired via extraEnv appended AFTER the
// testkit's fake-tier defaults. Passing RECALL_EMBEDDER= (empty)
// overrides the default so the subprocess resolves the DEFAULT TEI
// tier — used by the embedder-down scenario to genuinely fail the
// TEI probe.
func startStatusHarness(t *testing.T, extraEnv []string) *testkit.ServeHarness {
	t.Helper()
	return startStatusHarnessSeeded(t, extraEnv, nil)
}

func TestStatus_CrossSurfaceSemanticOff(t *testing.T) {
	t.Parallel()
	t.Run("open bytes and declarations", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		testkit.WithSemanticSearchConfig(t, dir, "off", "")
		h, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: dir, Secrets: &testkit.SecretsFixture{}})
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range []testkit.SurfaceCaller{{}, testkit.CallerLiteral(testkit.CallerUnknownPosterID), placementAdmin(h.Secrets)} {
			st, err := statusUntilProbesAnswer(t, t.Context(), h, c)
			if err != nil {
				t.Fatal(err)
			}
			if err := testkit.CheckStatusEquivalence(st); err != nil {
				t.Fatal(err)
			}
			outs := captureStatusOutputsUntilProbesAnswer(t.Context(), t, h, c)
			assertStatusGoldens(t, testkit.StatusScenarioSemanticOff, outs, false)
			for _, surface := range []string{testkit.StatusGoldenCLIJSON, testkit.StatusGoldenMCPText} {
				assertJSONKeys(t, surface, outs[surface], "", testkit.StatusTopLevelKeysOpenSemanticOff)
				assertJSONKeys(t, surface, outs[surface], testkit.StatusFieldSemanticSearch, testkit.SemanticSearchKeys)
			}
		}
	})
	t.Run("connector audiences", func(t *testing.T) {
		t.Parallel()
		d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
		testkit.WithSemanticSearchConfig(t, d.StateDir, "off", "")
		d.Start(t)
		for _, c := range scopedCallers(d) {
			r := readScoped(t, t.Context(), d, c)
			v := scopedView{state: c.state, rows: c.rows, lag: c.admin, top: testkit.StatusTopLevelKeysEveryCaller}
			if c.admin {
				v.top, v.topics = testkit.StatusTopLevelKeysAdminTopics, &availability.TopicsStatus{Admin: &availability.TopicsAdminStatus{}}
			} else if c.state == testkit.StatusCallerAccepted {
				v.top, v.topics = testkit.StatusTopLevelKeysOwnerNoRows, &availability.TopicsStatus{Owner: &availability.TopicsOwnerStatus{}}
				if len(c.rows) > 0 {
					v.top = testkit.StatusTopLevelKeysOwner
				}
			}
			v.top = testkit.StatusKeysWith(v.top, testkit.StatusFieldQueryModesServed, testkit.StatusFieldSemanticSearch)
			for surface, raw := range r.raw {
				st := r.statuses[surface]
				assertScopedView(t, surface+"/"+c.name, raw, st, v)
				assertJSONKeys(t, surface, raw, testkit.StatusFieldSemanticSearch, testkit.SemanticSearchKeys)
				if st.SemanticSearch == nil || *st.SemanticSearch != (availability.SemanticSearchStatus{State: testkit.StatusSemanticSearchOff, Reason: availability.ReasonSemanticSearchOff}) || !slices.Equal(st.QueryModesServed, testkit.StatusQueryModesServedOff) {
					t.Fatalf("%s/%s off metadata: %+v", surface, c.name, st)
				}
				modesEnd := bytes.Index(raw, []byte("\n  ],\n  \""+testkit.StatusFieldSemanticSearch+"\":"))
				if modesEnd < bytes.Index(raw, []byte("\""+testkit.StatusFieldQueryModesServed+"\"")) {
					t.Fatalf("%s off block is not immediately after served modes", surface)
				}
				if len(c.rows) == 0 {
					assertNoneOf(t, surface, string(raw), testkit.StatusFixtureRefs)
				}
			}
			table, err := testkit.RunCLIStatusOutputCaller(t.Context(), d.CLI, false, c.caller)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Contains(table, []byte(testkit.StatusTableQueryModesServedOffLine+"\n"+availability.ReasonSemanticSearchOff+"\n")) {
				t.Fatalf("%s off table placement:\n%s", c.name, table)
			}
		}
	})
}

// A held second embed keeps this a status-contract test: one of two jobs is
// durably complete, health stays up, and no connector cycle changes the rows.
func TestStatus_CrossSurfaceCatchUp(t *testing.T) {
	t.Parallel()
	t.Run("open", func(t *testing.T) {
		t.Parallel()
		// Start from an empty store; Load's empty channel filter loads the
		// entire corpus, whose queued work would join this episode.
		dir := t.TempDir()
		seedStatusCatchUp(t, dir)
		hold := newUpgradeProgressHold(t, t.TempDir())
		llama := startFakeLlamaServer(t)
		srv, err := testkit.StartServe(t, testkit.ServeOptions{
			StateDir: dir, Env: append(hold.env(), config.LLMEndpointEnvVar+"="+llama.URL),
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), probeAnswerTimeout)
		defer cancel()
		hold.wait(t, ctx, nil, srv.Output)
		assertHeldStatusCatchUp(t, srv, scopedCaller{}, nil)
	})
	for _, state := range scopedStates()[:2] {
		t.Run(state.name, func(t *testing.T) {
			t.Parallel()
			d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
			if state.prepare != nil {
				state.prepare(t, d)
			}
			seedStatusCatchUp(t, d.StateDir)
			hold := newUpgradeProgressHold(t, t.TempDir())
			d.SetEnv(t, hold.env()...)
			d.Start(t)
			ctx, cancel := context.WithTimeout(t.Context(), probeAnswerTimeout)
			defer cancel()
			hold.wait(t, ctx, nil, d.Serve.Output)
			for _, c := range scopedCallers(d) {
				if !c.admin && !(state.name == "enforced" && c.name == "accepted bot") && !(state.name == "disabled" && c.name == "undeclared") {
					continue
				}
				v := state.view(c)
				// This fixture has no Topics; the caller's shape is unchanged.
				if c.admin {
					v.topics = &availability.TopicsStatus{Admin: &availability.TopicsAdminStatus{}}
				} else if v.topics != nil {
					v.topics = &availability.TopicsStatus{Owner: &availability.TopicsOwnerStatus{}}
				}
				v.top = testkit.StatusKeysWith(v.top, testkit.StatusFieldCatchUp)
				assertHeldStatusCatchUp(t, d.Serve, c, &v)
			}
		})
	}
}

// Seed through production item/queue and accounting APIs. The static status
// deployment has already drained its queues; the open fixture is empty.
func seedStatusCatchUp(t *testing.T, dir string) {
	t.Helper()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, it := range testkit.DefaultUpgradeCorpusItems()[:2] {
		payload, err := json.Marshal(map[string]string{"source": testkit.UpgradeCorpusSource, "external_id": it.ExternalID})
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.InsertItem(t.Context(), coretype.Item{
			Source: testkit.UpgradeCorpusSource, ExternalID: it.ExternalID,
			Scope: it.Scope, Text: it.Text, Timestamp: time.Unix(1, 0).UTC(),
		}, store.PendingWork{Kind: coretype.PendingEmbed, PayloadJSON: string(payload)})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := s.RecordSemanticOffStart(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := s.EnterSemanticCatchUp(t.Context()); err != nil {
		t.Fatal(err)
	}
	snap, err := s.ReadSemanticCatchUp(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !snap.Record.CatchUp || snap.Record.Total != 2 || snap.Remaining.MessageJobs != 2 || snap.Remaining.TopicValues != 0 {
		t.Fatalf("premise: exactly two counted embed jobs: %+v", snap)
	}
}

func assertHeldStatusCatchUp(t *testing.T, h *testkit.ServeHarness, c scopedCaller, view *scopedView) {
	t.Helper()
	wantIngest := availability.PathStatus{State: availability.StateOperational}
	if view == nil {
		wantIngest = availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource}
	}
	// The static deployment's disabled instance is still a configured ingest
	// source; disabling its cycles keeps fixture data still, not ingest down.
	want := availability.CatchUpProgress{InProgress: true, Done: 1, Total: 2}
	keys := testkit.CatchUpProgressKeys
	line := fmt.Sprintf(testkit.StatusTableCatchUpCountsFormat, want.Done, want.Total)
	if view != nil && !c.admin {
		want = availability.CatchUpProgress{InProgress: true, CountsWithheld: true}
		keys, line = testkit.CatchUpProgressKeysRedacted, testkit.StatusTableCatchUpInProgress
	}
	statuses := map[string]availability.Status{}
	for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
		raw, err := rawStatusUntilProbesAnswer(t, t.Context(), true, func() ([]byte, error) {
			var raw []byte
			var err error
			if surface == testkit.StatusSurfaceCLI {
				raw, err = testkit.RunCLIStatusOutputCaller(t.Context(), h, true, c.caller)
			} else {
				var text string
				text, err = testkit.RunMCPStatusTextCaller(t.Context(), h, c.caller)
				raw = []byte(text)
			}
			if err != nil {
				return raw, err
			}
			var st *availability.Status
			if err := json.Unmarshal(raw, &st); err != nil {
				return raw, err
			}
			if st == nil {
				return raw, fmt.Errorf("expected status object")
			}
			// Inspect every sample before timeout classification; withheld counts
			// must never appear even in an otherwise transient probe result.
			if st.CatchUp != nil {
				assertJSONKeys(t, surface, raw, testkit.StatusFieldCatchUp, keys)
				if *st.CatchUp != want {
					t.Fatalf("%s/%s Catch-Up=%+v; want %+v", surface, c.name, *st.CatchUp, want)
				}
			}
			return raw, nil
		}, func(raw []byte) string {
			var st availability.Status
			if err := json.Unmarshal(raw, &st); err != nil {
				t.Fatal(err)
			}
			if st.CatchUp == nil {
				return "known held Catch-Up block missing"
			}
			return ""
		})
		if err != nil {
			t.Fatal(err)
		}
		var st availability.Status
		if err := json.Unmarshal(raw, &st); err != nil {
			t.Fatal(err)
		}
		if st.CatchUp == nil || *st.CatchUp != want {
			t.Fatalf("%s missing held Catch-Up", surface)
		}
		if st.Query != (availability.PathStatus{State: availability.StateOperational}) || st.Ingest != wantIngest {
			t.Fatalf("%s changed path states or reasons: query=%+v ingest=%+v", surface, st.Query, st.Ingest)
		}
		if view == nil {
			assertJSONKeys(t, surface, raw, "", testkit.StatusTopLevelKeysWithCatchUp)
		} else {
			assertScopedView(t, surface, raw, st, *view)
		}
		statuses[surface] = st
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatal(err)
	}
	table, err := rawStatusUntilProbesAnswer(t, t.Context(), false, func() ([]byte, error) {
		raw, err := testkit.RunCLIStatusOutputCaller(t.Context(), h, false, c.caller)
		for _, got := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(got, "catch-up:") && got != line {
				t.Fatalf("%s table line=%q; want %q", c.name, got, line)
			}
		}
		return raw, err
	}, func(raw []byte) string {
		if !bytes.Contains(raw, []byte(line+"\n")) {
			return "known held Catch-Up table line missing"
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Count(table, []byte(line+"\n")) != 1 {
		t.Fatalf("expected exactly one %q line:\n%s", line, table)
	}
	if view == nil {
		base, err := testkit.StatusGolden(testkit.StatusScenarioHealthy, testkit.StatusGoldenCLITable)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(table, append(base, []byte(line+"\n")...)) {
			t.Fatalf("open table bytes:\n%s", table)
		}
	} else if !bytes.Contains(table, []byte(line+"\nmode: ")) {
		t.Fatalf("Catch-Up line must immediately precede deployment lines:\n%s", table)
	}
}

// startStatusHarnessSeeded is startStatusHarness with seed run on the
// state directory's open store before serve starts (nil for none).
func startStatusHarnessSeeded(t *testing.T, extraEnv []string, seed func(s *store.Store)) *testkit.ServeHarness {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("testkit.NewFakeConceptTable: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{
			Kind:         testkit.EmbedderFake,
			ConceptTable: ct,
		},
		Drain: &testkit.DrainOptions{Mode: testkit.DrainFull},
	})
	if err := h.Close(); err != nil {
		t.Fatalf("testkit.Handle.Close: %v", err)
	}
	stateDir := h.StateDir
	if seed != nil {
		s, err := store.Open(stateDir)
		if err != nil {
			t.Fatalf("store.Open: %v", err)
		}
		seed(s)
		if err := s.Close(); err != nil {
			t.Fatalf("store.Close: %v", err)
		}
	}

	harness, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir: stateDir,
		Env:      extraEnv,
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	return harness
}

// TestStatus_CrossSurfaceEquivalence_Healthy pins surface parity
// criterion in the "everything reachable" case: both surfaces
// return field-identical availability.Status structs, and the query
// path is operational on every surface. The serve runs in open mode,
// with no connector instance, so nothing ingests: every surface reports
// the ingest path not_operational with ReasonNoIngestSource (which took the
// removed legacy tail's slot).
func TestStatus_CrossSurfaceEquivalence_Healthy(t *testing.T) {
	t.Parallel()
	llmSrv := startFakeLlamaServer(t)
	// Fake tier is the sanitised-env default (testkit.sanitisedServeEnv
	// primes RECALL_EMBEDDER=fake + a valid concept table path so the
	// tier-aware embedder probe reports healthy in-process). We only
	// need to point RECALL_LLM_ENDPOINT at a live health seam so the
	// chunker probe agrees.
	h := startStatusHarness(t, []string{
		config.LLMEndpointEnvVar + "=" + llmSrv.URL,
	})

	ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
	defer cancel()

	// The real serve and CLI keep serve's probe deadline: every read here
	// is taken again while a probe shows its timeout result
	// (status_probe_deadline_test.go).
	statuses, err := statusUntilProbesAnswer(t, ctx, h, testkit.SurfaceCaller{})
	if err != nil {
		t.Fatalf("cross-surface Status: %v\n--- serve output ---\n%s", err, h.Output.String())
	}
	// The Status runner already invoked CheckStatusEquivalence; a
	// nil return means the two surfaces agreed. Re-check
	// explicitly so the acceptance test's own diagnostic surfaces on
	// a future refactor that stops calling the checker internally.
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatalf("cross-surface divergence: %v", err)
	}

	// Baseline the CLI surface — CheckStatusEquivalence picks a
	// deterministic baseline alphabetically (cli); asserting the
	// baseline's query state pins the "healthy query path" fact
	// once and every other surface follows by equivalence.
	baseline := statuses[testkit.StatusSurfaceCLI]
	if baseline.Query.State != availability.StateOperational {
		t.Fatalf("query path expected operational on healthy backends; got %+v\n--- serve output ---\n%s",
			baseline.Query, h.Output.String())
	}
	if baseline.Query.Reason != "" {
		t.Fatalf("operational query path must carry empty Reason; got %q", baseline.Query.Reason)
	}
	wantIngest := availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource}
	for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
		if got := statuses[surface].Ingest; got != wantIngest {
			t.Errorf("surface %q: open-mode ingest path %+v; want %+v (no connector instance, no ingest source)", surface, got, wantIngest)
		}
	}
	assertStatusGoldens(t, testkit.StatusScenarioHealthy, captureStatusOutputsUntilProbesAnswer(ctx, t, h, testkit.SurfaceCaller{}), false)
}

// TestStatus_CrossSurfaceEquivalence_EmbedderDown pins surface
// parity criterion under an injected fault: TEI is unreachable, so
// the query path is down with ReasonEmbedderDown, and every surface
// reports the SAME reason string (the identity property applied
// to cross-surface status rendering).
func TestStatus_CrossSurfaceEquivalence_EmbedderDown(t *testing.T) {
	// Force the default TEI tier by explicitly clearing
	// RECALL_EMBEDDER (later-wins overrides the sanitised env's fake
	// default). RECALL_TEI_ENDPOINT stays on the sanitised env's
	// closed pin (testkit.ClosedSidecarEndpoint), so the TEI probe
	// genuinely fails to dial. llama-server stays healthy so the
	// ingest-side chunker probe agrees across surfaces and the
	// failure is unambiguously the embedder.
	llmSrv := startFakeLlamaServer(t)
	h := startStatusHarness(t, []string{
		config.EmbedderEnvVar + "=", // clear fake-tier default
		config.LLMEndpointEnvVar + "=" + llmSrv.URL,
	})

	ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
	defer cancel()

	// The real serve and CLI keep serve's probe deadline: every read here
	// is taken again while a probe shows its timeout result, a database
	// timeout hiding the embedder included (status_probe_deadline_test.go).
	statuses, err := statusUntilProbesAnswer(t, ctx, h, testkit.SurfaceCaller{})
	if err != nil {
		t.Fatalf("cross-surface Status: %v\n--- serve output ---\n%s", err, h.Output.String())
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatalf("cross-surface divergence with embedder down: %v", err)
	}

	// Every surface must name the embedder as the failing dependency
	// with the ReasonEmbedderDown constant, bare or in its timeout form.
	// Iterating both surfaces (rather than just the baseline) makes the
	// "identical reason" property explicit in the failure diagnostic.
	for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
		s, ok := statuses[surface]
		if !ok {
			t.Fatalf("surface %q missing from Status runner output", surface)
		}
		if s.Query.State != availability.StateNotOperational {
			t.Fatalf("surface %q: query state = %q; want %q", surface, s.Query.State, availability.StateNotOperational)
		}
		if !reasonOrItsTimeout(s.Query.Reason, availability.ReasonEmbedderDown) {
			t.Fatalf("surface %q: query reason = %q; want %q, bare or in its timeout form (identity across surfaces)",
				surface, s.Query.Reason, availability.ReasonEmbedderDown)
		}
	}
	assertStatusGoldens(t, testkit.StatusScenarioEmbedderDown, captureStatusOutputsUntilProbesAnswer(ctx, t, h, testkit.SurfaceCaller{}), false)
}

// TestStatus_CrossSurfaceEquivalence_SupervisorBlock is the healthy
// scenario plus a fresh supervisor heartbeat with recorded children in
// the state directory. Both surfaces carry the block, equal field by
// field, with the running verdict and the children as recorded; with
// the block cut out, every output is still the healthy golden byte for
// byte.
func TestStatus_CrossSurfaceEquivalence_SupervisorBlock(t *testing.T) {
	t.Parallel()
	llmSrv := startFakeLlamaServer(t)
	h := startStatusHarness(t, []string{
		config.LLMEndpointEnvVar + "=" + llmSrv.URL,
	})
	written := testkit.WriteSupervisorState(t, h.StateDir, testkit.FreshSupervisorState(
		testkit.SupervisorChildFixture{Name: supervise.ChildServe, State: supervise.ChildRunning, RestartsLastHour: 1},
	))

	ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
	defer cancel()

	// Taken again while a probe shows its timeout result, an unreadable
	// supervisor block included: the state written here is readable
	// (status_probe_deadline_test.go).
	statuses, err := statusUntilProbesAnswer(t, ctx, h, testkit.SurfaceCaller{})
	if err != nil {
		t.Fatalf("cross-surface Status: %v\n--- serve output ---\n%s", err, h.Output.String())
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatalf("cross-surface divergence with supervisor state: %v", err)
	}
	for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
		sup := statuses[surface].Supervisor
		if sup == nil {
			t.Fatalf("surface %q: no supervisor block with supervisor state present", surface)
		}
		if sup.Heartbeat.String() != testkit.SupervisorHeartbeatRunning {
			t.Fatalf("surface %q: verdict %q, want %q", surface, sup.Heartbeat, testkit.SupervisorHeartbeatRunning)
		}
		if sup.LastHeartbeatAt == nil || !sup.LastHeartbeatAt.Equal(written.Heartbeat.BeatAt) {
			t.Fatalf("surface %q: last heartbeat %v, want %v", surface, sup.LastHeartbeatAt, written.Heartbeat.BeatAt)
		}
		serve := written.Children[supervise.ChildServe]
		if len(sup.Children) != 1 || sup.Children[0].Name != supervise.ChildServe ||
			sup.Children[0].State != string(serve.State) || sup.Children[0].RestartsLastHour != serve.RestartsLastHour {
			t.Fatalf("surface %q: children %+v, want one %q child as recorded (%+v)", surface, sup.Children, supervise.ChildServe, serve)
		}
	}
	assertStatusGoldens(t, testkit.StatusScenarioHealthy, captureStatusOutputsUntilProbesAnswer(ctx, t, h, testkit.SurfaceCaller{}), true)
}

// statusOutputs holds one scenario's raw status output per golden
// surface.
type statusOutputs map[string][]byte

// captureStatusOutputsUntilProbesAnswer is captureStatusOutputsCaller,
// taken again while any output shows a probe's timeout result
// (rawStatusSign), so a golden compares a read in which every probe
// answered within serve's deadline (status_probe_deadline_test.go).
func captureStatusOutputsUntilProbesAnswer(ctx context.Context, t *testing.T, h *testkit.ServeHarness, c testkit.SurfaceCaller) statusOutputs {
	t.Helper()
	outs, _ := untilProbesAnswer(t, ctx, func() (statusOutputs, error) {
		return captureStatusOutputsCaller(ctx, t, h, c), nil
	}, func(outs statusOutputs, _ error) string {
		for _, surface := range slices.Sorted(maps.Keys(outs)) {
			if s := rawStatusSign(outs[surface]); s != "" {
				return surface + ": " + s
			}
		}
		return ""
	})
	return outs
}

// captureStatusOutputsCaller reads the raw CLI --json, CLI table and MCP
// text status output from the harness, declaring c on every surface.
func captureStatusOutputsCaller(ctx context.Context, t *testing.T, h *testkit.ServeHarness, c testkit.SurfaceCaller) statusOutputs {
	t.Helper()
	cliJSON, err := testkit.RunCLIStatusOutputCaller(ctx, h, true, c)
	if err != nil {
		t.Fatalf("recall status --json (%s): %v", c, err)
	}
	cliTable, err := testkit.RunCLIStatusOutputCaller(ctx, h, false, c)
	if err != nil {
		t.Fatalf("recall status (%s): %v", c, err)
	}
	mcpText, err := testkit.RunMCPStatusTextCaller(ctx, h, c)
	if err != nil {
		t.Fatalf("recall_status (%s): %v", c, err)
	}
	return statusOutputs{
		testkit.StatusGoldenCLIJSON:  cliJSON,
		testkit.StatusGoldenCLITable: cliTable,
		testkit.StatusGoldenMCPText:  []byte(mcpText),
	}
}

// assertStatusGoldens compares each output with scenario's 237ea59
// golden byte for byte. With withBlock, each output must carry the
// supervisor block, which is cut out first; without it, the raw output
// is compared as is.
func assertStatusGoldens(t *testing.T, scenario string, outs statusOutputs, withBlock bool) {
	t.Helper()
	for _, surface := range []string{testkit.StatusGoldenCLIJSON, testkit.StatusGoldenCLITable, testkit.StatusGoldenMCPText} {
		got := outs[surface]
		if withBlock {
			var err error
			if surface == testkit.StatusGoldenCLITable {
				got, err = testkit.StripSupervisorTable(got)
			} else {
				got, err = testkit.StripSupervisorJSON(got)
			}
			if err != nil {
				t.Fatalf("%s/%s: %v\n--- output ---\n%s", scenario, surface, err, outs[surface])
			}
		}
		want, err := testkit.StatusGolden(scenario, surface)
		if err != nil {
			t.Fatalf("%v", err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%s/%s differs from the 237ea59 golden\n--- got ---\n%q\n--- golden ---\n%q", scenario, surface, got, want)
		}
	}
}

// Guardrail — assert testkit surface constants stay aligned. A rename
// on the runner side (say, "cli" → "cli_status") would silently break
// the acceptance's per-surface iteration above; pinning the map keys
// here catches such drift with a clear diagnostic.
func TestStatus_CrossSurface_RunnerSurfaceKeysStable(t *testing.T) {
	t.Parallel()
	want := map[string]string{
		"cli": testkit.StatusSurfaceCLI,
		"mcp": testkit.StatusSurfaceMCP,
	}
	for expected, got := range want {
		if got != expected {
			t.Fatalf("testkit surface constant drift: %s != %q", got, expected)
		}
	}
}

// Belt-and-braces — used only for a debug failure line so t.Logf
// stays readable during subprocess flake investigations.
func fmtStatusForLog(s availability.Status) string {
	return fmt.Sprintf("query=%s/%q ingest=%s/%q upgrade=%v",
		s.Query.State, s.Query.Reason, s.Ingest.State, s.Ingest.Reason, s.Upgrade)
}

var _ = fmtStatusForLog // suppress unused warning until a debug log needs it

// TestStatus_CrossSurfaceOpenModeIgnoresDeclaration: in open mode the
// status is not caller-scoped. Undeclared, a literal poster ID
// and the admin secret (through its named variable, the secrets file
// holding it) each give the healthy 237ea59 goldens byte for byte on the
// CLI (--json and table) and over MCP, so the outputs are identical to
// each other and carry no caller-scoped element.
func TestStatus_CrossSurfaceOpenModeIgnoresDeclaration(t *testing.T) {
	t.Parallel()
	llmSrv := startFakeLlamaServer(t)
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	h := startStatusHarness(t, append([]string{config.LLMEndpointEnvVar + "=" + llmSrv.URL}, w.Env...))

	for _, c := range []struct {
		name   string
		caller testkit.SurfaceCaller
	}{
		{"undeclared", testkit.SurfaceCaller{}},
		{"literal poster ID", testkit.CallerLiteral(testkit.JSONLPosterID(testkit.JSONLBotOne))},
		{"admin secret", testkit.CallerEnv(callerVarName(t), w.AdminSecret.Reveal())},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), probeAnswerTimeout)
			defer cancel()
			outs := captureStatusOutputsUntilProbesAnswer(ctx, t, h, c.caller)
			for surface, out := range outs {
				requireStatusNoSecrets(t, surface, out, w.AdminSecret)
			}
			assertStatusGoldens(t, testkit.StatusScenarioHealthy, outs, false)
			assertJSONKeys(t, "CLI status --json", outs[testkit.StatusGoldenCLIJSON], "", testkit.StatusTopLevelKeysOpenMode)
		})
	}
}

// TestStatus_CrossSurfaceOpenModeIgnoresTopicData: Topics are refused in
// open mode, but the store may hold Topic rows (a deployment that ran as a
// connector deployment first). Status there is still byte-identical to the
// healthy 237ea59 goldens for undeclared and admin callers on every
// surface, and carries no Topic block or line.
func TestStatus_CrossSurfaceOpenModeIgnoresTopicData(t *testing.T) {
	t.Parallel()
	llmSrv := startFakeLlamaServer(t)
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	h := startStatusHarnessSeeded(t, append([]string{config.LLMEndpointEnvVar + "=" + llmSrv.URL}, w.Env...), func(s *store.Store) {
		var vals []store.TopicSeedValue
		for _, v := range scopedSeedValues() {
			vals = append(vals, store.TopicSeedValue{Bytes: v})
		}
		if _, err := s.TestOnlySeedTopicValues(context.Background(), store.TopicSeed{
			Owner: testkit.JSONLPosterID(testkit.JSONLBotOne), Keys: []store.TopicSeedKey{testkit.TopicStoreKeys[0]}, Values: vals,
		}); err != nil {
			t.Fatalf("seed the Topic: %v", err)
		}
	})
	for _, c := range []struct {
		name   string
		caller testkit.SurfaceCaller
	}{
		{"undeclared", testkit.SurfaceCaller{}},
		{"bot one", testkit.CallerLiteral(testkit.JSONLPosterID(testkit.JSONLBotOne))},
		{"admin secret", testkit.CallerEnv(callerVarName(t), w.AdminSecret.Reveal())},
	} {
		t.Run(c.name, func(t *testing.T) {
			outs := captureStatusOutputsUntilProbesAnswer(t.Context(), t, h, c.caller)
			assertStatusGoldens(t, testkit.StatusScenarioHealthy, outs, false)
			assertJSONKeys(t, "CLI status --json", outs[testkit.StatusGoldenCLIJSON], "", testkit.StatusTopLevelKeysOpenMode)
		})
	}
}

// scopedCaller is one caller of the caller-scoped scenarios: its
// declaration and its enforced-mode view (caller state and rows).
type scopedCaller struct {
	name   string
	caller testkit.SurfaceCaller
	state  string
	rows   []string
	admin  bool
}

// scopedCallers are the callers every caller-scoped state is read by.
func scopedCallers(d *testkit.MatrixDeployment) []scopedCaller {
	lit := func(native string) testkit.SurfaceCaller { return testkit.CallerLiteral(testkit.JSONLPosterID(native)) }
	return []scopedCaller{
		{name: "undeclared", state: testkit.StatusCallerMissing},
		{name: "unknown ID", caller: testkit.CallerLiteral(testkit.CallerUnknownPosterID), state: testkit.StatusCallerNotRecognized},
		{name: "wrong admin secret", caller: d.WrongSecret(), state: testkit.StatusCallerNotRecognized},
		{name: "gone bot", caller: lit(testkit.JSONLGoneBot), state: testkit.StatusCallerNotRecognized},
		{name: "non-allowlisted human", caller: lit(testkit.JSONLHuman), state: testkit.StatusCallerNotRecognized},
		{name: "accepted bot", caller: lit(testkit.JSONLBotOne), state: testkit.StatusCallerAccepted, rows: testkit.StatusFixtureBotOneRefs},
		{name: "accepted bot seeing nothing", caller: lit(testkit.JSONLBotTwo), state: testkit.StatusCallerAccepted},
		{name: "admin", caller: d.Admin(), state: testkit.StatusCallerAdmin, rows: testkit.StatusFixtureRefs, admin: true},
	}
}

// scopedView is what one caller must see in one state.
type scopedView struct {
	state string
	rows  []string
	lag   bool
	top   []string
	// topics is the Topic block the caller must see, nil for none
	//
	topics *availability.TopicsStatus
}

// scopedSeedValues are the two values bot one's one Topic holds in every
// caller-scoped state, added through core before the state's files are
// changed.
func scopedSeedValues() [][]byte {
	return testkit.TopicStoreValues(2, testkit.TopicStoreValueMinSize)
}

// scopedTopics is the Topic block c sees where Topic callers get one:
// admin's totals over the seeded values, which are all pending (no model is
// recorded) and none failed or awaiting re-embedding; with owners, an
// accepted bot's own figures (bot one's Topic, bot two's none). Nil for
// every other caller.
func scopedTopics(c scopedCaller, owners bool) *availability.TopicsStatus {
	// bytes_used is the values' bytes plus the Topic's key.
	total := int64(len(testkit.TopicKeyPlaceholder))
	for _, v := range scopedSeedValues() {
		total += int64(len(v))
	}
	n := int64(len(scopedSeedValues()))
	switch {
	case c.admin:
		return &availability.TopicsStatus{Admin: &availability.TopicsAdminStatus{Pending: n}}
	case owners && c.state == testkit.StatusCallerAccepted && len(c.rows) > 0:
		return &availability.TopicsStatus{Owner: &availability.TopicsOwnerStatus{TopicsUsed: 1, ValuesUsed: n, BytesUsed: total, NotYetSearchable: n}}
	case owners && c.state == testkit.StatusCallerAccepted:
		return &availability.TopicsStatus{Owner: &availability.TopicsOwnerStatus{}}
	}
	return nil
}

// scopedTopicsLine is the CLI table line for t: the owner or admin line,
// "" for no block.
func scopedTopicsLine(t *availability.TopicsStatus) string {
	switch {
	case t == nil:
		return ""
	case t.Owner != nil:
		o := t.Owner
		return fmt.Sprintf(testkit.StatusTableTopicsOwnerFormat, o.TopicsUsed, o.ValuesUsed, o.BytesUsed, o.NotYetSearchable, o.AwaitingReembed)
	}
	a := t.Admin
	return fmt.Sprintf(testkit.StatusTableTopicsAdminFormat, a.Pending, a.Failed, a.AwaitingReembed)
}

// scopedState is one deployment state: how to prepare it, whether serve
// runs in it, and each caller's view.
type scopedState struct {
	name    string
	prepare func(t *testing.T, d *testkit.MatrixDeployment)
	served  bool
	view    func(c scopedCaller) scopedView
}

// refusedUnlessAdmin is the view under a config problem or with
// visibility.yaml missing: admin every row, every other declaration not
// recognized and nothing declared missing, no row. Admin carries the Topic
// block; where owners is set (visibility.yaml missing, a connector
// deployment with no human callers listed) so does each accepted bot, whose
// caller state there is not_recognized, beside it.
func refusedUnlessAdmin(top []string, owners bool) func(c scopedCaller) scopedView {
	return func(c scopedCaller) scopedView {
		t := scopedTopics(c, owners)
		keys := top
		if t != nil {
			keys = testkit.StatusKeysWith(top, testkit.StatusFieldTopics)
		}
		switch {
		case c.admin:
			return scopedView{state: testkit.StatusCallerAdmin, rows: testkit.StatusFixtureRefs, lag: true, top: testkit.StatusKeysWith(keys, testkit.StatusFieldConversations), topics: t}
		case c.caller.IsZero():
			return scopedView{state: testkit.StatusCallerMissing, top: top}
		}
		return scopedView{state: testkit.StatusCallerNotRecognized, top: keys, topics: t}
	}
}

func scopedStates() []scopedState {
	return []scopedState{
		{
			name: "enforced", served: true,
			view: func(c scopedCaller) scopedView {
				v := scopedView{state: c.state, rows: c.rows, lag: c.admin, top: testkit.StatusTopLevelKeysEveryCaller, topics: scopedTopics(c, true)}
				switch {
				case c.admin:
					v.top = testkit.StatusTopLevelKeysAdminTopics
				case v.topics != nil && len(c.rows) > 0:
					v.top = testkit.StatusTopLevelKeysOwner
				case v.topics != nil:
					v.top = testkit.StatusTopLevelKeysOwnerNoRows
				}
				return v
			},
		},
		{
			name: "disabled", served: true,
			prepare: func(t *testing.T, d *testkit.MatrixDeployment) { d.SetVisibility(t, testkit.VisibilityDisabled()) },
			view: func(c scopedCaller) scopedView {
				v := scopedView{state: c.state, rows: testkit.StatusFixtureRefs, lag: c.admin, top: testkit.StatusTopLevelKeysDisabledRows, topics: scopedTopics(c, true)}
				if v.topics != nil {
					v.top = testkit.StatusTopLevelKeysDisabledOwner
				}
				return v
			},
		},
		{
			name: "visibility.yaml missing", served: true,
			prepare: func(t *testing.T, d *testkit.MatrixDeployment) { d.SetVisibility(t, testkit.VisibilityAbsent()) },
			view:    refusedUnlessAdmin(testkit.StatusTopLevelKeysVisibilityConfigMissingCaller, true),
		},
		{
			name: "visibility.yaml invalid",
			prepare: func(t *testing.T, d *testkit.MatrixDeployment) {
				d.SetVisibility(t, testkit.VisibilityInvalidUnknownKey())
			},
			view: refusedUnlessAdmin(testkit.StatusTopLevelKeysConfigProblemCaller, false),
		},
		{
			name: "connectors.yaml invalid",
			prepare: func(t *testing.T, d *testkit.MatrixDeployment) {
				d.SetConnectors(t, testkit.ConnectorsInvalidUnknownKey())
			},
			view: refusedUnlessAdmin(testkit.StatusTopLevelKeysConfigProblemCaller, false),
		},
		{
			name:    "connectors.yaml missing over instance data",
			prepare: func(t *testing.T, d *testkit.MatrixDeployment) { d.SetConnectors(t, testkit.ConnectorsAbsent()) },
			view:    refusedUnlessAdmin(testkit.StatusTopLevelKeysConfigProblemCaller, false),
		},
	}
}

// scopedRead is one caller's status on each surface: the raw output
// (CLI --json, MCP text) and the decoded status, keyed by
// testkit.StatusSurfaceCLI and testkit.StatusSurfaceMCP (MCP only while
// serve runs).
type scopedRead struct {
	raw      map[string][]byte
	statuses map[string]availability.Status
}

// readScoped reads status declaring c through the testkit status
// runners on the CLI and, while serve runs, over MCP, and requires the
// surfaces to agree (CheckStatusEquivalence). The real serve and CLI
// keep serve's probe deadline, so both are read again while either shows
// a probe's timeout result (status_probe_deadline_test.go).
func readScoped(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, c scopedCaller) scopedRead {
	t.Helper()
	r, _ := untilProbesAnswer(t, ctx, func() (scopedRead, error) {
		return readScopedOnce(t, ctx, d, c), nil
	}, func(r scopedRead, _ error) string {
		return statusesSign(r.statuses)
	})
	if err := testkit.CheckStatusEquivalence(r.statuses); err != nil {
		t.Errorf("caller %s: %v", c.name, err)
	}
	return r
}

// readScopedOnce is one of readScoped's reads, with no comparison.
func readScopedOnce(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, c scopedCaller) scopedRead {
	t.Helper()
	r := scopedRead{raw: map[string][]byte{}, statuses: map[string]availability.Status{}}
	cli, err := testkit.RunCLIStatusOutputCaller(ctx, d.CLI, true, c.caller)
	if err != nil {
		t.Fatalf("recall status --json (%s): %v", c.name, err)
	}
	r.raw[testkit.StatusSurfaceCLI] = cli
	if d.Serve != nil {
		text, err := testkit.RunMCPStatusTextCaller(ctx, d.Serve, c.caller)
		if err != nil {
			t.Fatalf("recall_status (%s): %v", c.name, err)
		}
		r.raw[testkit.StatusSurfaceMCP] = []byte(text)
	}
	for surface, raw := range r.raw {
		var st availability.Status
		if err := json.Unmarshal(raw, &st); err != nil {
			t.Fatalf("%s status (%s): decode: %v\n%s", surface, c.name, err, raw)
		}
		r.statuses[surface] = st
	}
	return r
}

// assertScopedView checks one surface's raw status and decoded status
// against v: the top-level, caller and row key sets, the caller state
// (an accepted caller's poster, count and warning), the rows' references
// in order, and lag on admin rows only.
func assertScopedView(t *testing.T, what string, raw []byte, st availability.Status, v scopedView) {
	t.Helper()
	assertJSONKeys(t, what, raw, "", v.top)
	var top struct {
		Connectors []json.RawMessage `json:"connectors"`
	}
	if err := json.Unmarshal(raw, &top); err != nil {
		t.Fatalf("%s: decode connectors: %v", what, err)
	}
	for _, entry := range top.Connectors {
		// JSONL has no Credentials, for admin as well as all other tiers.
		assertCredentialJSON(t, what+" JSONL connector", entry, "", false)
	}
	assertStatusTenantSample(t, what, raw, false, "")
	callerKeys := testkit.CallerKeysStateOnly
	if v.state == testkit.StatusCallerAccepted {
		callerKeys = testkit.CallerKeysAccepted
		if len(v.rows) == 0 {
			callerKeys = testkit.CallerKeysAcceptedZeroVisible
		}
	}
	assertJSONKeys(t, what, raw, testkit.StatusFieldCaller, callerKeys)
	assertTopicsBlock(t, what, raw, st.Topics, v.topics)
	if st.Caller == nil || st.Caller.State.String() != v.state {
		t.Errorf("%s: %s %+v; want state %q", what, testkit.StatusFieldCaller, st.Caller, v.state)
		return
	}
	if p := st.Caller.CallerPoster; p != nil {
		if p.VisibleConversations != len(v.rows) || p.VisibleConversations != len(st.Conversations) {
			t.Errorf("%s: %s %d with %d rows; want %d", what, testkit.CallerFieldVisibleConversations, p.VisibleConversations, len(st.Conversations), len(v.rows))
		}
		if wantWarn := len(v.rows) == 0; (p.Warning == testkit.StatusCallerZeroVisibleWarning) != wantWarn {
			t.Errorf("%s: %s %q; want it only at zero visible conversations", what, testkit.CallerFieldWarning, p.Warning)
		}
	}
	var refs []string
	for _, r := range st.Conversations {
		refs = append(refs, r.Ref)
		if (r.Lag != nil) != v.lag {
			t.Errorf("%s: row %s lag present %v; want %v", what, r.Ref, r.Lag != nil, v.lag)
		}
	}
	if !slices.Equal(refs, v.rows) {
		t.Errorf("%s: rows %v; want %v", what, refs, v.rows)
	}
	var rows []json.RawMessage
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err == nil && m[testkit.StatusFieldConversations] != nil {
		if err := json.Unmarshal(m[testkit.StatusFieldConversations], &rows); err != nil {
			t.Fatalf("%s: %s is not a list: %v", what, testkit.StatusFieldConversations, err)
		}
	}
	rowKeys := testkit.ConversationKeysAccepted
	if v.lag {
		rowKeys = testkit.ConversationKeysAdmin
	}
	for i, row := range rows {
		assertJSONKeys(t, fmt.Sprintf("%s %s[%d]", what, testkit.StatusFieldConversations, i), row, "", rowKeys)
		assertJSONKeys(t, fmt.Sprintf("%s %s[%d]", what, testkit.StatusFieldConversations, i), row, testkit.ConversationFieldSnapshot, testkit.ConversationSnapshotKeys)
	}
}

// assertTopicsBlock checks that one surface's raw status and decoded
// status hold exactly the Topic block want (nil for none): the block's key
// set is its tier's and its figures are want's.
func assertTopicsBlock(t *testing.T, what string, raw []byte, got, want *availability.TopicsStatus) {
	t.Helper()
	switch {
	case want == nil:
		if got != nil {
			t.Errorf("%s: %s %+v; want none", what, testkit.StatusFieldTopics, got)
		}
		return
	case want.Owner != nil:
		assertJSONKeys(t, what, raw, testkit.StatusFieldTopics, testkit.TopicsStatusKeysOwner)
	default:
		assertJSONKeys(t, what, raw, testkit.StatusFieldTopics, testkit.TopicsStatusKeysAdmin)
	}
	if got == nil || !reflect.DeepEqual(*got, *want) {
		t.Errorf("%s: %s %s; want %s", what, testkit.StatusFieldTopics, scopedTopicsLine(got), scopedTopicsLine(want))
	}
}

// assertFixtureRows checks admin's rows hold the fixture's states: fresh
// and stale snapshot ages on either side of the fixture's default max age, the
// never-snapshotted conversation's failed attempt and no success, and the
// empty conversation's zero stored count and null lag; every other row
// stores items, so its lag is a value. This checks the prepared snapshot
// shape, not effective visibility policy: scopedStates may replace the config.
func assertFixtureRows(t *testing.T, what string, rows []availability.ConversationStatus) {
	t.Helper()
	maxAge := int64(testkit.StatusFixtureMembershipMaxAge / time.Second)
	never := testkit.JSONLConversationRef(testkit.JSONLNeverSnapshottedConversation)
	empty := testkit.JSONLConversationRef(testkit.StatusFixtureEmptyConversation)
	for _, r := range rows {
		snap := r.Snapshot
		switch {
		case slices.Contains(testkit.StatusFixtureFreshRefs, r.Ref):
			if snap.Result != testkit.SnapshotResultOK || snap.AgeSeconds == nil || *snap.AgeSeconds >= maxAge {
				t.Errorf("%s: fresh row %s snapshot %s age %v; want ok and under %ds", what, r.Ref, snap.Result, snap.AgeSeconds, maxAge)
			}
		case slices.Contains(testkit.StatusFixtureStaleRefs, r.Ref):
			if snap.Result != testkit.SnapshotResultOK || snap.AgeSeconds == nil || *snap.AgeSeconds <= maxAge {
				t.Errorf("%s: stale row %s snapshot %s age %v; want ok and over %ds", what, r.Ref, snap.Result, snap.AgeSeconds, maxAge)
			}
		case r.Ref == never:
			if snap.Result != testkit.SnapshotResultFailed || snap.LastSuccessfulAt != nil || snap.AgeSeconds != nil ||
				snap.ErrorClass == nil || *snap.ErrorClass != string(testkit.JSONLNeverSnapshottedClass) {
				t.Errorf("%s: never-snapshotted row %s snapshot %+v; want one failed attempt and no success", what, r.Ref, snap)
			}
		}
		if r.Ref == empty {
			if r.StoredCount != 0 || r.Lag == nil || r.Lag.Seconds != nil {
				t.Errorf("%s: empty row %s stored %d lag %+v; want 0 and a null lag", what, r.Ref, r.StoredCount, r.Lag)
			}
		} else if r.StoredCount == 0 || r.Lag == nil || r.Lag.Seconds == nil || *r.Lag.Seconds <= 0 {
			t.Errorf("%s: row %s stored %d lag %+v; want items and a positive lag", what, r.Ref, r.StoredCount, r.Lag)
		}
	}
}

// TestStatus_CrossSurfaceCallerScoped reads status as every caller in
// every deployment state (see the file comment): status always answers,
// both surfaces agree, each caller gets its tier's shape and rows, a
// wrong admin secret is byte-identical to an unknown ID, and no refused
// or undeclared output names a fixture conversation. No output of any
// caller (JSON on both surfaces, the CLI table) holds the seeded Topic's key
// or values.
func TestStatus_CrossSurfaceCallerScoped(t *testing.T) {
	t.Parallel()
	for _, sc := range scopedStates() {
		t.Run(sc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
			defer cancel()
			d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
			// Bot one's one Topic, added in the fixture's own connector
			// deployment, before the state's files change.
			d.SeedTopics(t, testkit.TopicsConfigDefaults(), testkit.TopicOwnerSeed{
				Owner: testkit.JSONLPosterID(testkit.JSONLBotOne),
				Seeds: []testkit.TopicCoreSeed{{Key: testkit.TopicKeyPlaceholder, Values: scopedSeedValues()}},
			})
			if sc.prepare != nil {
				sc.prepare(t, d)
			}
			if sc.served {
				d.Start(t)
				testkit.WaitTopicEmbedded(t, d.StateDir)
			}
			secrets := []testkit.TestSecret{d.Secrets.AdminSecret, d.WrongSecretValue()}
			forbidden := append(append([]string(nil), testkit.StatusFixtureRefs...), testkit.StatusFixtureConversationNames...)
			// The seeded Topic's key and values appear in no output of any
			// caller, whether or not it sees rows.
			topicLeaks := []string{testkit.TopicKeyPlaceholder}
			for _, v := range scopedSeedValues() {
				topicLeaks = append(topicLeaks, string(v))
			}
			reads := map[string]scopedRead{}
			for _, c := range scopedCallers(d) {
				r := readScoped(t, ctx, d, c)
				reads[c.name] = r
				v := sc.view(c)
				if sc.served {
					v.topics = scopedDrainedTopics(v.topics)
				}
				for surface, raw := range r.raw {
					what := fmt.Sprintf("%s status (%s)", surface, c.name)
					requireStatusNoSecrets(t, what, raw, secrets...)
					assertNoneOf(t, what, string(raw), topicLeaks)
					assertScopedView(t, what, raw, r.statuses[surface], v)
					if len(v.rows) == 0 {
						assertNoneOf(t, what, string(raw), forbidden)
					}
					if c.admin {
						assertFixtureRows(t, what, r.statuses[surface].Conversations)
					}
				}
				assertTopicsTableLine(t, ctx, d, c, v.topics, topicLeaks)
			}
			if sc.name != "disabled" {
				// No rows on either side, so no now-relative value: the
				// bytes compare exactly.
				unknown, wrong := reads["unknown ID"], reads["wrong admin secret"]
				for surface, raw := range unknown.raw {
					if !bytes.Equal(raw, wrong.raw[surface]) {
						t.Errorf("%s: a wrong admin secret's status differs from an unknown ID's:\n%s\nvs\n%s", surface, wrong.raw[surface], raw)
					}
				}
				table, err := testkit.RunCLIStatusOutputCaller(ctx, d.CLI, false, testkit.SurfaceCaller{})
				if err != nil {
					t.Fatalf("recall status (undeclared): %v", err)
				}
				assertNoneOf(t, "CLI status table (undeclared)", string(table), forbidden)
				if line := testkit.StatusTableCallerPrefix + testkit.StatusCallerMissing; countLines(string(table), line) != 1 {
					t.Errorf("CLI status table (undeclared) lacks one %q line:\n%s", line, table)
				}
			}
			t.Logf("%s: %d callers read on %d surface(s)", sc.name, len(reads), len(reads["undeclared"].raw))
		})
	}
}

// assertTopicsTableLine checks the CLI table c reads holds the Topic line
// of want (nil for none) exactly once, between the conversation table and
// the supervisor table, and no other line of either form. The table also
// holds none of leaks.
func assertTopicsTableLine(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, c scopedCaller, want *availability.TopicsStatus, leaks []string) {
	t.Helper()
	table, err := testkit.RunCLIStatusOutputCaller(ctx, d.CLI, false, c.caller)
	if err != nil {
		t.Fatalf("recall status (%s): %v", c.name, err)
	}
	assertNoneOf(t, "CLI status table ("+c.name+")", string(table), leaks)
	for _, retired := range []string{"DM_LIST_WARNING_BOTS", "DM_LIST_EXCLUDED_POSTER"} {
		if bytes.Contains(table, []byte(retired)) {
			t.Errorf("CLI status table (%s) carries retired warning rendering %q", c.name, retired)
		}
	}
	got, wantN := 0, 0
	for _, l := range strings.Split(string(table), "\n") {
		if strings.HasPrefix(l, testkit.StatusTableTopicsPrefix) {
			got++
		}
	}
	if want != nil {
		wantN = 1
	}
	if got != wantN {
		t.Errorf("CLI status table (%s): %d topics lines; want %d:\n%s", c.name, got, wantN, table)
	}
	if line := scopedTopicsLine(want); line != "" && countLines(string(table), line) != 1 {
		t.Errorf("CLI status table (%s) lacks one %q line:\n%s", c.name, line, table)
	}
}

// TestStatus_CrossSurfaceConversationRowsDurable pins the
// conversation rows come from the durable state serve writes. With the
// status fixture's instance enabled, serve's first cycle re-snapshots the
// conversations its source declares and excludes the two it does not;
// admin's rows are equal on both surfaces while serve runs, and once
// serve has stopped the one-shot CLI reports the same rows.
func TestStatus_CrossSurfaceConversationRowsDurable(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	d.SeedTopics(t, testkit.TopicsConfigDefaults(), testkit.TopicOwnerSeed{
		Owner: testkit.JSONLPosterID(testkit.JSONLBotOne),
		Seeds: []testkit.TopicCoreSeed{{Key: testkit.TopicKeyPlaceholder, Values: scopedSeedValues()}},
	})
	// The default cycle interval: one cycle at start, the next minutes
	// later, so both surfaces read the state that cycle wrote.
	d.SetConnectors(t, testkit.ConnectorsSingle(d.SourcePath))
	started := time.Now().UTC().Truncate(time.Second)
	d.StartWithoutWait(t)
	waitConnectorStates(t, ctx, d.Serve, map[string]string{testkit.JSONLInstance: testkit.ConnectorStateOK})
	testkit.WaitTopicEmbedded(t, d.StateDir)

	// Both surfaces are compared, so status is read again while either
	// shows a probe's timeout result, the enabled instance's connector
	// block left out included (status_probe_deadline_test.go).
	running, err := statusUntilProbesAnswer(t, ctx, d.Serve, d.Admin(), connectorBlockMissing)
	if err != nil {
		t.Fatalf("admin status with serve running: %v", err)
	}
	rows := running[testkit.StatusSurfaceMCP].Conversations
	var refs []string
	for _, r := range rows {
		refs = append(refs, r.Ref)
		if at := r.Snapshot.LastSuccessfulAt; r.Snapshot.Result != testkit.SnapshotResultOK || at == nil || at.Before(started) {
			t.Errorf("row %s snapshot %s at %v; want the success serve's cycle wrote (at or after %s)", r.Ref, r.Snapshot.Result, at, started)
		}
	}
	want := slices.DeleteFunc(slices.Clone(testkit.StatusFixtureRefs), func(ref string) bool {
		return ref == testkit.JSONLConversationRef(testkit.JSONLNeverSnapshottedConversation) ||
			ref == testkit.JSONLConversationRef(testkit.StatusFixtureEmptyConversation)
	})
	if !slices.Equal(refs, want) {
		t.Fatalf("rows with serve running %v; want the source's conversations %v", refs, want)
	}

	d.Stop(t)
	after, err := testkit.RunCLIStatusCaller(ctx, d.CLI, d.Admin())
	if err != nil {
		t.Fatalf("CLI admin status with serve stopped: %v", err)
	}
	before := running[testkit.StatusSurfaceMCP]
	if err := testkit.CheckStatusEquivalence(map[string]availability.Status{
		testkit.StatusSurfaceCLI: {Caller: after.Caller, Conversations: after.Conversations, Topics: after.Topics},
		testkit.StatusSurfaceMCP: {Caller: before.Caller, Conversations: before.Conversations, Topics: before.Topics},
	}); err != nil {
		t.Fatalf("CLI rows and Topic block with serve stopped differ from what serve reported: %v", err)
	}
	if want := scopedDrainedTopics(scopedTopics(scopedCaller{admin: true}, false)); !reflect.DeepEqual(after.Topics, want) {
		t.Errorf("Topic block with serve stopped %s; want %s", scopedTopicsLine(after.Topics), scopedTopicsLine(want))
	}
	t.Logf("%d rows written by serve, equal on both surfaces and after serve stopped", len(rows))
}

// Slack health on the status surfaces (TestStatus_CrossSurfaceSlackHealth).
const (
	// slackStatusHorizon and slackStatusReread are the served instance's
	// thread windows, distinct so each is told apart in status.
	slackStatusHorizon = 10 * 24 * time.Hour
	slackStatusReread  = 2 * 24 * time.Hour

	// slackStatusDefaultRescanWindow and slackStatusDefaultRescanPeriod
	// are the documented rescan_window and rescan_period defaults (7 days,
	// 15 minutes) an instance shows when connectors.yaml leaves both keys
	// out.
	slackStatusDefaultRescanWindow = 7 * 24 * time.Hour
	slackStatusDefaultRescanPeriod = 15 * time.Minute

	// slackStatusRetryAfter holds the limited cycle in its Retry-After
	// wait for the whole test, so nothing moves while status is read.
	slackStatusRetryAfter = 3600
)

// slackStatusCaller is one caller of the Slack health cases.
type slackStatusCaller struct {
	name   string
	caller testkit.SurfaceCaller
	bridge bridgeDeclaration
	admin  bool
	state  availability.CallerState
	secret testkit.TestSecret
}

// slackStatusCallers are admin, the bot member of the public channel
// (accepted in enforced mode), an undeclared caller and an unknown ID.
func slackStatusCallers(t *testing.T, srv *testkit.SlackServe) []slackStatusCaller {
	t.Helper()
	bot, err := ident.PosterID(testkit.ConnectorsInstanceWork, fakeslack.UserBot)
	if err != nil {
		t.Fatalf("ident.PosterID: %v", err)
	}
	wrong := testkit.NewWrongSecret(t, srv.Secrets.AdminSecret)
	return []slackStatusCaller{
		{name: "admin", caller: testkit.CallerEnv(callerVarName(t), srv.Secrets.AdminSecret.Reveal()), bridge: declareNamedVar(srv.Secrets.AdminSecret.Reveal()), admin: true, state: availability.CallerAdmin},
		{name: "bot member", caller: testkit.CallerLiteral(bot), bridge: declareLiteral(bot), state: availability.CallerAccepted},
		{name: "undeclared", state: availability.CallerMissing},
		{name: "unknown ID", caller: testkit.CallerLiteral(testkit.CallerUnknownPosterID), bridge: declareLiteral(testkit.CallerUnknownPosterID), state: availability.CallerNotRecognized},
		{name: "wrong admin secret", caller: testkit.CallerLiteral(wrong.Reveal()), bridge: declareLiteral(wrong.Reveal()), secret: wrong, state: availability.CallerNotRecognized},
	}
}

func slackStatusSecrets(srv *testkit.SlackServe) []testkit.TestSecret {
	out := []testkit.TestSecret{srv.Secrets.AdminSecret}
	for _, token := range srv.ReaderTokens {
		out = append(out, token)
	}
	return out
}

// Stop before a predicate or diagnostic can print a secret-bearing sample.
func requireStatusNoSecrets(t *testing.T, location string, data []byte, secrets ...testkit.TestSecret) {
	t.Helper()
	if testkit.CountSecretMatches(data, secrets...) != 0 {
		testkit.AssertNoSecrets(t, location, data, secrets...)
		t.FailNow()
	}
}

// startSlackStatusServe serves the Slack instance with the test's thread
// windows under visibility v, optionally over a core-prepared durable Tenant.
func startSlackStatusServe(t *testing.T, env []string, v testkit.VisibilityFixture, tenant string, extra ...testkit.SlackInstanceOption) *testkit.SlackServe {
	t.Helper()
	dir := ""
	if tenant != "" {
		dir = t.TempDir()
		testkit.PrepareStatusTenant(t, dir, testkit.ConnectorsInstanceWork, tenant)
	}
	srv, err := testkit.StartSlackServe(t, testkit.SlackServeOptions{
		Serve: testkit.ServeOptions{StateDir: dir, Env: env, Visibility: &v},
		Instance: append([]testkit.SlackInstanceOption{
			testkit.SlackThreadHorizon(slackStatusHorizon), testkit.SlackThreadRereadWindow(slackStatusReread),
		}, extra...),
	})
	if err != nil {
		t.Fatalf("testkit.StartSlackServe: %v", err)
	}
	return srv
}

// Read the completed empty-set purge independently of every status surface.
// Fresh healthy fixtures have no prior conversations to delete; later failed
// cycles and serve restarts must retain this count and durable completion time.
func completedSlackStatusPurge(t *testing.T, dir string) *availability.ConnectorCutoverPurgeStatus {
	t.Helper()
	s := testkit.OpenStateForInspection(t, dir)
	defer func() {
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	p, err := s.GetConnectorPurge(t.Context(), testkit.ConnectorsInstanceWork)
	if err != nil || p.State != store.ConnectorPurgeStateDone || p.ConversationCount != 0 || p.CompletedAt.IsZero() {
		t.Fatalf("premise: want a durable completed purge of zero conversations: %+v (err %v)", p, err)
	}
	completed := p.CompletedAt.UTC()
	return &availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStateDone, Conversations: new(int64(0)), CompletedAt: &completed}
}

// Persist through core before serving. One synthetic conversation has no
// messages; the existing status population remains available for caller reads.
func seedStatusPurge(t *testing.T, dir string, refused bool) *availability.ConnectorCutoverPurgeStatus {
	t.Helper()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	testkit.RecordTopicTx(t, s)
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()
	at := time.Date(2025, 2, 3, 4, 5, 6, 0, time.UTC)
	clock := testkit.NewTestClock(at)
	s.SetClock(clock.Now)
	s.SetTopicSleep(func(ctx context.Context, d time.Duration) error {
		clock.Sleep(ctx, d)
		return ctx.Err()
	})
	cc, err := core.NewConnectorCore(core.NewIngestSink(s), core.WithConnectorClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	ci, err := cc.Instance(testkit.ConnectorsInstanceWork)
	if err != nil {
		t.Fatal(err)
	}
	existing, err := ci.Conversations(t.Context())
	if err != nil || len(existing) == 0 {
		t.Fatalf("purge premise: existing population missing (err %v)", err)
	}
	var keep []ingest.Conversation
	var ids []string
	for _, c := range existing {
		keep = append(keep, ingest.Conversation{ID: c.NativeID, Name: c.Name, Kind: ingest.ConversationKind(c.Kind)})
		ids = append(ids, c.NativeID)
	}
	const removed = int64(1)
	if err := ci.UpsertConversation(t.Context(), ingest.Conversation{ID: "purge-status-removed", Kind: ingest.ConversationPublicChannel}); err != nil {
		t.Fatal(err)
	}
	if _, err := ci.EnsurePurge(t.Context()); err != nil {
		t.Fatal(err)
	}
	listed, listingIDs := keep, ids
	if refused {
		listed, listingIDs = nil, nil
	}
	if err := ci.SyncConversations(t.Context(), listed); err != nil {
		t.Fatal(err)
	}
	p, err := ci.FixPurge(t.Context(), listingIDs)
	if err != nil {
		t.Fatal(err)
	}
	if refused {
		population := removed + int64(len(existing))
		if p.State != core.ConnectorPurgePending || p.RefusedPopulationSize != population {
			t.Fatalf("refusal premise: %+v", p)
		}
		// Restore ordinary visibility without re-evaluating the standing refusal.
		if err := ci.SyncConversations(t.Context(), keep); err != nil {
			t.Fatal(err)
		}
		return &availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStatePending,
			Note: fmt.Sprintf("would delete all %d stored conversations; check the Readers' workspace", population)}
	}
	if p.State != core.ConnectorPurgeRunning || p.ConversationCount != removed {
		t.Fatalf("fixed-set premise: %+v", p)
	}
	if err := ci.ResumePurge(t.Context()); err != nil {
		t.Fatal(err)
	}
	completed := clock.Now().UTC().Truncate(time.Second)
	p, found, err := ci.Purge(t.Context())
	if err != nil || !found || p.State != core.ConnectorPurgeDone || p.ConversationCount != removed || !p.CompletedAt.Equal(completed) {
		t.Fatalf("completed purge premise: %+v, found %t (err %v)", p, found, err)
	}
	count := removed
	return &availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStateDone, Conversations: &count, CompletedAt: &completed}
}

// Reuse the configured status population for caller classification. The
// existing Slack harness's missing-token option prevents any listing, so a
// seeded refusal remains stable even after Slack implements ExhaustiveLister.
func startPersistedPurgeStatusServe(t *testing.T, disabled, refused bool) (*testkit.SlackServe, []slackStatusCaller, *availability.ConnectorCutoverPurgeStatus) {
	t.Helper()
	humans := []string{testkit.JSONLPosterID(testkit.JSONLHuman), testkit.JSONLPosterID(testkit.JSONLAuthorOnlyPoster)}
	v := testkit.VisibilityPresent("purge status callers", testkit.VisibilitySpec{
		Enforce:      testkit.JSONLBool(!disabled),
		HumanCallers: humans,
	})
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true, Visibility: &v})
	purge := seedStatusPurge(t, d.StateDir, refused)
	testkit.PrepareStatusTenant(t, d.StateDir, testkit.ConnectorsInstanceWork, testkit.StatusTenantID)
	srv, err := testkit.StartSlackServe(t, testkit.SlackServeOptions{
		Serve:    testkit.ServeOptions{StateDir: d.StateDir, Env: connectorServeEnv(t), Visibility: &v},
		Readers:  []testkit.SlackReaderOptions{{Key: testkit.SecretsTokenKey, NoToken: true}},
		Instance: []testkit.SlackInstanceOption{testkit.SlackThreadHorizon(slackStatusHorizon), testkit.SlackThreadRereadWindow(slackStatusReread), testkit.SlackCycleInterval(dmListWarningCycleInterval)},
	})
	if err != nil {
		t.Fatal(err)
	}
	d.Secrets = srv.Secrets
	var callers []slackStatusCaller
	// The visibility matrix owns each roster member's visible-set semantics;
	// this binding check sends every roster declaration through all surfaces.
	for _, e := range append(slices.Clone(testkit.CallerRoster), testkit.CallerRosterNotRecognized...) {
		c := slackStatusCaller{name: e.Name, caller: d.Caller(e), admin: e.Admin(), state: availability.CallerNotRecognized}
		switch e.Declares {
		case testkit.RosterDeclaresNothing:
			c.state = availability.CallerMissing
		case testkit.RosterDeclaresAdmin:
			c.state = availability.CallerAdmin
			c.bridge = declareNamedVar(d.Secrets.AdminSecret.Reveal())
		case testkit.RosterDeclaresWrongSecret:
			c.secret = d.WrongSecretValue()
			c.bridge = declareLiteral(c.secret.Reveal())
		case testkit.RosterDeclaresPoster:
			c.bridge = declareLiteral(e.Poster)
			// Classify against this fixture's one fixed allowlist, not each
			// roster entry's alternate visibility config or display name.
			for _, poster := range testkit.JSONLExpectedPosters {
				if e.Poster == testkit.JSONLPosterID(poster.ID) && (poster.Gone == nil || !*poster.Gone) &&
					((poster.IsBot != nil && *poster.IsBot) || slices.Contains(humans, e.Poster)) {
					c.state = availability.CallerAccepted
				}
			}
		}
		callers = append(callers, c)
	}
	last := callers[0]
	last.name = "admin after all other callers"
	callers = append(callers, last)
	return srv, callers, purge
}

// waitSlackEntry polls admin's CLI status until the instance's entry
// satisfies ok, for up to slackCycleWaitTimeout. It fails naming what
// ended the wait: its own timeout, or ctx ending first.
func waitSlackEntry(t *testing.T, ctx context.Context, srv *testkit.SlackServe, admin testkit.SurfaceCaller, what string, ok func(availability.ConnectorStatus) bool) {
	t.Helper()
	waitSlackEntryWithSecrets(t, ctx, srv, admin, what, ok)
}

// waitSlackEntryWithSecrets also scans malformed, rotated and other test-owned
// values absent from ReaderTokens. Every stdout/stderr sample, runner/decode
// error and serve-output snapshot is checked before decoding, predicate
// evaluation or diagnostics, including output from unsuccessful commands.
// what must be a non-secret test label. Failure messages omit observed values.
func waitSlackEntryWithSecrets(t *testing.T, ctx context.Context, srv *testkit.SlackServe, admin testkit.SurfaceCaller, what string, ok func(availability.ConnectorStatus) bool, extraSecrets ...testkit.TestSecret) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, slackCycleWaitTimeout)
	defer cancel()
	deadline := time.Now().Add(slackCycleWaitTimeout)
	for {
		secrets := append(slackStatusSecrets(srv), extraSecrets...)
		out, err := testkit.RunCLICommandOutcome(ctx, srv.ServeHarness, admin, "status", "--json")
		requireStatusNoSecrets(t, "Slack status wait stdout", []byte(out.Stdout), secrets...)
		requireStatusNoSecrets(t, "Slack status wait stderr", []byte(out.Stderr), secrets...)
		if err != nil {
			requireStatusNoSecrets(t, "Slack status runner error", []byte(err.Error()), secrets...)
		}
		requireStatusNoSecrets(t, "Slack serve output", []byte(srv.Output.String()), secrets...)
		if err != nil || out.ExitCode != 0 {
			t.Fatalf("waiting for %s: read status failed; output and error omitted", what)
		}
		var st availability.Status
		if err := json.Unmarshal([]byte(out.Stdout), &st); err != nil {
			requireStatusNoSecrets(t, "Slack status decode error", []byte(err.Error()), secrets...)
			t.Fatalf("waiting for %s: decode status failed; output and error omitted", what)
		}
		e, found := connectorEntry(st, testkit.ConnectorsInstanceWork)
		if found && ok(e) {
			return
		}
		if ctx.Err() != nil {
			requireStatusNoSecrets(t, "Slack status context error", []byte(context.Cause(ctx).Error()), secrets...)
			t.Fatalf("waiting for %s: the test's context ended before it was reached; observed values omitted", what)
		}
		if time.Now().After(deadline) {
			t.Fatalf("waiting for %s: not reached within %s; observed values omitted", what, slackCycleWaitTimeout)
		}
		time.Sleep(connectorPollInterval)
	}
}

// slackStatusView is what one caller must see of the instance.
type slackStatusView struct {
	state       string
	rateLimited bool
	keys        []string
	tenantID    string                                   // stored binding; visible only to admin
	readers     []availability.ConnectorCredentialStatus // nil selects the healthy default Reader
	failing     int
	purge       *availability.ConnectorCutoverPurgeStatus // explicit fixture lifecycle expectation
	// Whole-output scans use deliberately seeded private values, distinct from
	// public zero Topic counts and ordinary cycle/snapshot timestamps.
	purgeLeakValues *availability.ConnectorCutoverPurgeStatus
	noRequests      bool // only the omitted-token fixture makes no requests
	// horizon and reread are the thread horizon and D the instance
	// shows.
	horizon, reread time.Duration
	// rescanWindow and rescanPeriod are the rescan settings the instance
	// shows.
	rescanWindow, rescanPeriod time.Duration
}

// assertSettingsJSON checks that one surface's raw connector entry holds
// thread_horizon, thread_reread_window, rescan_window and rescan_period
// with exactly the duration strings of v's settings, so none carries a
// conversation or a request figure.
func assertSettingsJSON(t *testing.T, what string, entry json.RawMessage, v slackStatusView) {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(entry, &fields); err != nil {
		t.Fatalf("%s: decode entry: %v\n%s", what, err, entry)
	}
	for _, f := range []struct {
		key  string
		want time.Duration
	}{
		{testkit.ConnectorFieldThreadHorizon, v.horizon},
		{testkit.ConnectorFieldThreadRereadWindow, v.reread},
		{testkit.ConnectorFieldRescanWindow, v.rescanWindow},
		{testkit.ConnectorFieldRescanPeriod, v.rescanPeriod},
	} {
		var got string
		if err := json.Unmarshal(fields[f.key], &got); err != nil || got != f.want.String() {
			t.Errorf("%s: %s = %s; want the duration string %q alone (err %v)", what, f.key, fields[f.key], f.want.String(), err)
		}
	}
}

// readJSONStatusUntilProbesAnswer reads status declaring c (named name
// in failures) from the served Slack deployment h as raw CLI --json and
// MCP text, keyed by testkit.StatusSurfaceCLI and StatusSurfaceMCP. The
// real serve and CLI keep serve's probe deadline, so both are read again
// while either shows a probe's timeout result, the instance's connector
// block left out included (status_probe_deadline_test.go). A read or
// decode error fails the test.
func readJSONStatusUntilProbesAnswer(t *testing.T, ctx context.Context, h *testkit.ServeHarness, c testkit.SurfaceCaller, name string, secrets ...testkit.TestSecret) map[string][]byte {
	t.Helper()
	return readJSONStatusChecked(t, ctx, h, c, name, nil, secrets...)
}

// readJSONStatusChecked checks every raw sample before timeout classification.
// The optional callback carries the test's expected audience, never an audience
// inferred from the output being checked.
func readJSONStatusChecked(t *testing.T, ctx context.Context, h *testkit.ServeHarness, c testkit.SurfaceCaller, name string, check func(string, []byte), secrets ...testkit.TestSecret) map[string][]byte {
	t.Helper()
	checkSample := func(surface string, b []byte) {
		var st *availability.Status
		if err := json.Unmarshal(b, &st); err != nil || st == nil {
			t.Fatalf("%s status (%s): expected a JSON object (err %v)", surface, name, err)
		}
		if check != nil {
			check(surface, b)
		}
	}
	raw, _ := untilProbesAnswer(t, ctx, func() (map[string][]byte, error) {
		cli, err := testkit.RunCLIStatusOutputCaller(ctx, h, true, c)
		requireStatusNoSecrets(t, "CLI status ("+name+")", cli, secrets...)
		if err != nil {
			requireStatusNoSecrets(t, "CLI status runner error", []byte(err.Error()), secrets...)
			t.Fatalf("recall status --json (%s) failed; output and error omitted", name)
		}
		// Validate the sample before the next bounded surface call ages it.
		checkSample(testkit.StatusSurfaceCLI, cli)
		text, err := testkit.RunMCPStatusTextCaller(ctx, h, c)
		requireStatusNoSecrets(t, "MCP status ("+name+")", []byte(text), secrets...)
		if err != nil {
			requireStatusNoSecrets(t, "MCP status runner error", []byte(err.Error()), secrets...)
			t.Fatalf("recall_status (%s) failed; output and error omitted", name)
		}
		checkSample(testkit.StatusSurfaceMCP, []byte(text))
		return map[string][]byte{testkit.StatusSurfaceCLI: cli, testkit.StatusSurfaceMCP: []byte(text)}, nil
	}, func(raw map[string][]byte, _ error) string {
		statuses := map[string]availability.Status{}
		for surface, b := range raw {
			var st availability.Status
			if err := json.Unmarshal(b, &st); err != nil {
				return ""
			}
			statuses[surface] = st
		}
		return statusesSign(statuses, connectorBlockMissing)
	})
	return raw
}

// assertCredentialJSON checks the raw boundary before typed decoding can
// discard a retired field: only admin sees the configured key and its ordered
// per-method counts, and no caller sees the DM-list warning. JSONL calls it
// with admin=false even for an admin caller.
func assertCredentialJSON(t *testing.T, what string, raw json.RawMessage, key string, admin bool) {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		t.Fatalf("%s: expected a connector object (err %v)", what, err)
	}
	if _, exists := fields[testkit.ConnectorFieldRequestCounts]; exists {
		t.Errorf("%s: retired instance-level request_counts present", what)
	}
	if _, exists := fields["dm_list_warning"]; exists {
		t.Errorf("%s: retired dm_list_warning present", what)
	}
	for _, field := range testkit.ConnectorKeysCredentialCounts {
		value, present := fields[field]
		if key == "" {
			if present {
				t.Errorf("%s: credential-free instance carries %s", what, field)
			}
			continue
		}
		want := "0"
		if field == testkit.ConnectorFieldCredentialCount {
			want = "1"
		}
		if string(value) != want {
			t.Errorf("%s: %s = %s, want numeric %s", what, field, value, want)
		}
	}
	credentials, exists := fields[testkit.ConnectorFieldCredentials]
	if !admin {
		if exists {
			t.Errorf("%s: credentials must be absent", what)
		}
		return
	}
	var entries []json.RawMessage
	if err := json.Unmarshal(credentials, &entries); err != nil || len(entries) != 1 {
		t.Fatalf("%s: expected one configured Credential, got %d (err %v)", what, len(entries), err)
	}
	var reported availability.ConnectorCredentialStatus
	if err := json.Unmarshal(entries[0], &reported); err != nil {
		t.Fatal(err)
	}
	assertJSONKeys(t, what+" Credential", entries[0], "", slackReaderKeys(reported))
	var credential struct {
		Key           string            `json:"key"`
		RequestCounts []json.RawMessage `json:"request_counts"`
	}
	if err := json.Unmarshal(entries[0], &credential); err != nil {
		t.Fatalf("%s: decode Credential: %v", what, err)
	}
	if credential.Key != key {
		t.Errorf("%s: Credential does not name the configured token key", what)
	}
	if credential.RequestCounts == nil {
		t.Errorf("%s: Credential request_counts must be an array", what)
	}
	previous := ""
	for _, count := range credential.RequestCounts {
		assertJSONKeys(t, what+" request count", count, "", testkit.RequestCountKeys)
		var rc availability.ConnectorRequestCount
		if err := json.Unmarshal(count, &rc); err != nil {
			t.Fatalf("%s: decode request count: %v", what, err)
		}
		if rc.Method <= previous {
			t.Errorf("%s: request methods must be unique and sorted", what)
		}
		previous = rc.Method
	}
}

func slackReaderKeys(c availability.ConnectorCredentialStatus) []string {
	keys := testkit.CredentialKeys
	if c.State != "" {
		keys = testkit.CredentialKeysRecorded
	}
	if c.State == testkit.CredentialStateDuplicate {
		keys = testkit.CredentialKeysDuplicate
	}
	if c.State == testkit.CredentialStateMissingScope {
		keys = testkit.CredentialKeysMissingScope
	}
	if c.PosterID != "" {
		keys = testkit.StatusKeysWith(keys, testkit.CredentialFieldPosterID)
	}
	return keys
}

// assertSlackReaderSample checks every raw sample against independently chosen
// Reader expectations; counts are checked against the fake after a settled cycle.
func assertSlackReaderSample(t *testing.T, what string, raw []byte, admin bool, want []availability.ConnectorCredentialStatus, failing int) {
	t.Helper()
	var top struct {
		Connectors []json.RawMessage `json:"connectors"`
	}
	if err := json.Unmarshal(raw, &top); err != nil {
		t.Fatal(err)
	}
	for _, entry := range top.Connectors {
		var e availability.ConnectorStatus
		if err := json.Unmarshal(entry, &e); err != nil {
			t.Fatal(err)
		}
		if e.CredentialCount == nil || *e.CredentialCount != len(want) || e.CredentialsFailing == nil || *e.CredentialsFailing != failing {
			t.Fatalf("%s: want %d configured Readers and %d failing", what, len(want), failing)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(entry, &fields); err != nil {
			t.Fatal(err)
		}
		if _, exists := fields[testkit.ConnectorFieldRequestCounts]; exists {
			t.Fatal("retired instance request_counts present")
		}
		if !admin {
			if _, exists := fields[testkit.ConnectorFieldCredentials]; exists {
				t.Fatalf("%s: non-admin credentials present", what)
			}
			for _, c := range want {
				assertNoneOf(t, what, string(raw), []string{c.Key})
			}
			continue
		}
		var entries []json.RawMessage
		if err := json.Unmarshal(fields[testkit.ConnectorFieldCredentials], &entries); err != nil || len(entries) != len(want) {
			t.Fatalf("%s: wrong Reader list length", what)
		}
		for i, expected := range want {
			assertJSONKeys(t, what+" Reader", entries[i], "", slackReaderKeys(expected))
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(entries[i], &fields); err != nil {
				t.Fatal(err)
			}
			var counts []json.RawMessage
			if err := json.Unmarshal(fields[testkit.CredentialFieldRequestCounts], &counts); err != nil {
				t.Fatal(err)
			}
			for _, count := range counts {
				assertJSONKeys(t, what+" Reader request count", count, "", testkit.RequestCountKeys)
			}
			got := e.Credentials[i]
			if got.RequestCounts == nil {
				t.Fatalf("%s: Reader counts must be an array", what)
			}
			previous := ""
			for _, count := range got.RequestCounts {
				if count.Method <= previous {
					t.Fatalf("%s: Reader methods must be unique and sorted", what)
				}
				previous = count.Method
			}
			got.RequestCounts, expected.RequestCounts = nil, nil
			if !reflect.DeepEqual(got, expected) {
				t.Fatalf("%s: Reader %d fields differ from expected state/identity/notes", what, i)
			}
		}
	}
	if !admin {
		assertNoneOf(t, what, string(raw), []string{
			`"` + testkit.CredentialFieldDuplicateOf + `"`, `"` + testkit.CredentialFieldNeededScope + `"`,
			`"` + testkit.CredentialFieldRequestCounts + `"`})
	}
}

// assertSlackCredentialSample checks details even on a sample retried for an
// unrelated probe timeout. A missing block may be retried by the caller, but a
// present block cannot leak details or omit its public aggregate counts.
func assertSlackCredentialSample(t *testing.T, what string, raw []byte, admin bool) {
	t.Helper()
	var top struct {
		Connectors []json.RawMessage `json:"connectors"`
	}
	if err := json.Unmarshal(raw, &top); err != nil {
		t.Fatal(err)
	}
	for _, entry := range top.Connectors {
		assertCredentialJSON(t, what, entry, testkit.SecretsTokenKey, admin)
	}
	if !admin {
		assertNoneOf(t, what, string(raw), []string{testkit.SecretsTokenKey,
			`"` + testkit.CredentialFieldDuplicateOf + `"`, `"` + testkit.CredentialFieldNeededScope + `"`,
			`"` + testkit.CredentialFieldRequestCounts + `"`})
	}
}

// readSlackCredentialStdio uses the shared raw MCP status reader on one bridge
// to the held Slack deployment, checking both forms before retry classification.
func readSlackCredentialStdio(t *testing.T, ctx context.Context, srv *testkit.SlackServe, c slackStatusCaller, v slackStatusView) map[string][]byte {
	t.Helper()
	bridge := spawnRawBridge(t, srv.StateDir, srv.MCPPort, c.bridge)
	defer func() { _ = bridge.conn.Close() }()
	return readRawMCPStatusUntilProbesAnswer(t, ctx, "stdio", func() (json.RawMessage, error) {
		return bridge.modernResult(t, "Credential status", "tools/call", map[string]any{"name": toolStatus, "arguments": map[string]any{}}), nil
	}, func(form string, raw []byte) {
		assertSlackReaderSample(t, form, raw, c.admin, v.readers, v.failing)
		assertStatusTenantSample(t, form, raw, c.admin, v.tenantID)
		assertStatusPurgeSample(t, form, raw, c.admin, v)
	}, append(slackStatusSecrets(srv), c.secret)...)
}

// Check presence on raw JSON before decoding can collapse null into absence.
// Every fixture supplies its lifecycle expectation, including pending.
func assertStatusPurgeSample(t *testing.T, what string, raw []byte, admin bool, v slackStatusView) {
	t.Helper()
	want := v.purge
	if want == nil {
		t.Fatal("missing fixture purge expectation")
	}
	var top struct {
		Connectors []map[string]json.RawMessage `json:"connectors"`
	}
	if err := json.Unmarshal(raw, &top); err != nil {
		t.Fatal(err)
	}
	for _, entry := range top.Connectors {
		value, present := entry[testkit.ConnectorFieldCutoverPurge]
		if present != admin {
			t.Fatalf("%s: purge key present %t, want %t", what, present, admin)
		}
		if !present {
			continue
		}
		keys := testkit.CutoverPurgeKeysPending
		switch {
		case want.CompletedAt != nil:
			keys = testkit.CutoverPurgeKeysDone
		case want.Conversations != nil:
			keys = testkit.CutoverPurgeKeysRunning
		case want.Note != "":
			keys = testkit.CutoverPurgeKeysRefusedPending
		}
		assertJSONKeys(t, what+" purge", value, "", keys)
		var got *availability.ConnectorCutoverPurgeStatus
		if err := json.Unmarshal(value, &got); err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: purge = %+v, want %+v (err %v)", what, got, want, err)
		}
	}
	if !admin {
		assertNoneOf(t, what, string(raw), []string{`"` + testkit.ConnectorFieldCutoverPurge + `"`})
		assertNoPurgeValues(t, what, raw, v)
	}
}

// Scan the whole response, leaving unknown fields and all free text intact.
// Public numeric fields are checked in their own locations before masking,
// because a snapshot age or public count can equal even a one-row purge.
func assertNoPurgeValues(t *testing.T, what string, raw []byte, v slackStatusView) {
	t.Helper()
	want := v.purgeLeakValues
	if want == nil {
		return
	}
	for _, value := range []string{want.Note, func() string {
		if want.CompletedAt != nil {
			return want.CompletedAt.Format(time.RFC3339)
		}
		return ""
	}()} {
		if value != "" {
			assertNoneOf(t, what, string(raw), []string{value})
		}
	}
	count := ""
	if want.Conversations != nil {
		count = strconv.FormatInt(*want.Conversations, 10)
	} else if want.Note != "" {
		// The refusal's persisted population is also private when echoed
		// outside the note. Its complete text was checked above.
		words := strings.Fields(want.Note)
		if len(words) > 3 {
			count = words[3]
		}
	}
	if count != "" {
		masked, err := purgeCountScanInput(raw, time.Now(), v)
		if err != nil {
			t.Fatalf("%s: public status fields: %v", what, err)
		}
		masked = redactionUnrelated[0].ReplaceAll(masked, []byte("#"))
		masked = regexp.MustCompile(regexp.QuoteMeta(os.TempDir())+`[^\s"']*`).ReplaceAll(masked, []byte("#"))
		// Match a complete numeric token, not a digit in an identity,
		// duration or larger number. Reasons and unknown numeric fields
		// still expose a standalone count in any part of the response.
		if regexp.MustCompile(`(^|[^[:alnum:]_])` + regexp.QuoteMeta(count) + `([^[:alnum:]_]|$)`).Match(masked) {
			t.Errorf("%s contains the private purge count outside public numeric fields", what)
		}
	}
}

func purgePublicCount(value string) (int64, error) {
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil || n < 0 || strconv.FormatInt(n, 10) != value {
		return 0, fmt.Errorf("invalid public count %q", value)
	}
	return n, nil
}

// Age must correspond to the row's successful snapshot within the bounded
// read's possible sampling interval; a null success has a null age.
func validatePurgePublicAge(age, successful string, now time.Time) error {
	if age == "" && successful == "" {
		return nil
	}
	n, err := purgePublicCount(age)
	if err != nil {
		return err
	}
	at, err := time.Parse(time.RFC3339Nano, successful)
	if err != nil {
		return fmt.Errorf("snapshot age without a valid success timestamp")
	}
	elapsed := max(int64(0), int64(now.Sub(at)/time.Second))
	if n > elapsed+1 || elapsed-n > int64(testkit.SurfaceCallTimeout/time.Second)+1 {
		return fmt.Errorf("snapshot age does not match its success timestamp")
	}
	return nil
}

// Only known public numeric positions are removed. Decoding into maps keeps
// unknown fields in the scan, unlike re-marshalling a typed Status.
func purgeCountScanInput(raw []byte, now time.Time, v slackStatusView) ([]byte, error) {
	if !bytes.HasPrefix(bytes.TrimSpace(raw), []byte("{")) {
		return purgeTableCountScanInput(raw, now, v)
	}
	var top map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&top); err != nil {
		return nil, err
	}
	mask := func(object map[string]any, key string) (int64, error) {
		value, ok := object[key].(json.Number)
		if !ok {
			return 0, fmt.Errorf("%s is not an integer", key)
		}
		n, err := purgePublicCount(string(value))
		if err == nil {
			object[key] = "#"
		}
		return n, err
	}
	connectors, _ := top[testkit.StatusFieldConnectors].([]any)
	for _, value := range connectors {
		entry, _ := value.(map[string]any)
		for key, want := range map[string]int64{testkit.ConnectorFieldCredentialCount: int64(len(v.readers)), testkit.ConnectorFieldCredentialsFailing: int64(v.failing)} {
			if n, err := mask(entry, key); err != nil || n != want {
				return nil, fmt.Errorf("unexpected public %s", key)
			}
		}
	}
	rows, _ := top[testkit.StatusFieldConversations].([]any)
	for _, value := range rows {
		row, _ := value.(map[string]any)
		for _, key := range []string{testkit.ConversationFieldFetchedCount, testkit.ConversationFieldStoredCount} {
			if _, err := mask(row, key); err != nil {
				return nil, err
			}
		}
		snap, ok := row[testkit.ConversationFieldSnapshot].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("missing snapshot object")
		}
		age, successful := "", ""
		if value := snap[testkit.SnapshotFieldAgeSeconds]; value != nil {
			number, ok := value.(json.Number)
			if !ok {
				return nil, fmt.Errorf("snapshot age is not an integer")
			}
			age = string(number)
		}
		if value := snap[testkit.SnapshotFieldLastSuccessfulAt]; value != nil {
			var ok bool
			successful, ok = value.(string)
			if !ok {
				return nil, fmt.Errorf("snapshot success is not a timestamp")
			}
		}
		if err := validatePurgePublicAge(age, successful, now); err != nil {
			return nil, err
		}
		if age != "" {
			snap[testkit.SnapshotFieldAgeSeconds] = "#"
		}
	}
	if caller, ok := top[testkit.StatusFieldCaller].(map[string]any); ok {
		if _, present := caller[testkit.CallerFieldVisibleConversations]; present {
			if n, err := mask(caller, testkit.CallerFieldVisibleConversations); err != nil || n != int64(len(rows)) {
				return nil, fmt.Errorf("visible conversation count differs from public rows")
			}
		}
	}
	return json.Marshal(top)
}

func purgeTableCountScanInput(raw []byte, now time.Time, v slackStatusView) ([]byte, error) {
	lines := strings.Split(string(raw), "\n")
	columns := []string(nil)
	publicRows := int64(0)
	visible := int64(-1)
	padding := regexp.MustCompile(`\t+| {2,}`)
	callerLine := regexp.MustCompile(`^caller: accepted, poster .+, name .+, visible conversations ([0-9]+)$`)
	for i, line := range lines {
		cells := padding.Split(line, -1)
		if slices.Equal(cells, testkit.ConversationTableColumns) || slices.Equal(cells, testkit.ConnectorTableWithCredentials(testkit.ConnectorTableColumnsRescan)) {
			columns = cells
			continue
		}
		if match := callerLine.FindStringSubmatch(line); match != nil {
			var err error
			visible, err = purgePublicCount(match[1])
			if err != nil {
				return nil, err
			}
			lines[i] = strings.TrimSuffix(line, match[1]) + "#"
		}
		if len(cells) != len(columns) || len(columns) == 0 {
			columns = nil
			continue
		}
		mask := func(column string) error {
			index := slices.Index(columns, column)
			if _, err := purgePublicCount(cells[index]); err != nil {
				return err
			}
			cells[index] = "#"
			return nil
		}
		switch columns[0] {
		case "CONNECTOR":
			if cells[0] != testkit.ConnectorsInstanceWork {
				continue
			}
			for column, want := range map[string]string{testkit.ConnectorTableColumnCredentials: strconv.Itoa(len(v.readers)), testkit.ConnectorTableColumnFailing: strconv.Itoa(v.failing)} {
				if cells[slices.Index(columns, column)] != want {
					return nil, fmt.Errorf("unexpected public %s cell", column)
				}
				if err := mask(column); err != nil {
					return nil, err
				}
			}
		case "CONVERSATION":
			if !strings.HasPrefix(cells[0], testkit.JSONLInstance+":") {
				continue
			}
			publicRows++
			ageIndex, successfulIndex := slices.Index(columns, "SNAPSHOT_AGE"), slices.Index(columns, "LAST_SNAPSHOT")
			age, successful := cells[ageIndex], cells[successfulIndex]
			if age == "-" {
				age = ""
			} else if !strings.HasSuffix(age, "s") {
				return nil, fmt.Errorf("snapshot age cell has no seconds suffix")
			} else {
				age = strings.TrimSuffix(age, "s")
			}
			if successful == "-" {
				successful = ""
			}
			if err := validatePurgePublicAge(age, successful, now); err != nil {
				return nil, err
			}
			cells[ageIndex] = "#"
			for _, column := range []string{"FETCHED", "STORED"} {
				if err := mask(column); err != nil {
					return nil, err
				}
			}
		}
		lines[i] = strings.Join(cells, "  ")
	}
	if visible >= 0 && visible != publicRows {
		return nil, fmt.Errorf("visible conversation count differs from table rows")
	}
	return []byte(strings.Join(lines, "\n")), nil
}

// Inspect raw objects before decoding can turn a forbidden present-but-empty
// Tenant into the same Go zero value as absence. Check every retried sample,
// also rejecting the retired warning for all callers, admin included. The
// existing roster and Slack readers use this boundary on both MCP wire forms.
func assertStatusTenantSample(t *testing.T, what string, raw []byte, admin bool, tenant string) {
	t.Helper()
	var top struct {
		Connectors []map[string]json.RawMessage `json:"connectors"`
	}
	if err := json.Unmarshal(raw, &top); err != nil {
		t.Fatal(err)
	}
	for _, entry := range top.Connectors {
		if _, present := entry["dm_list_warning"]; present {
			t.Fatalf("%s: retired dm_list_warning present", what)
		}
		value, present := entry[testkit.ConnectorFieldTenantID]
		wantPresent := admin && tenant != ""
		if present != wantPresent {
			t.Fatalf("%s: Tenant key present %t, want %t", what, present, wantPresent)
		}
		if present {
			var got string
			if err := json.Unmarshal(value, &got); err != nil || got != tenant {
				t.Fatalf("%s: Tenant = %s, want %q (err %v)", what, value, tenant, err)
			}
		}
	}
	if !admin {
		assertNoneOf(t, what, string(raw), []string{`"` + testkit.ConnectorFieldTenantID + `"`})
		if tenant != "" {
			assertNoneOf(t, what, string(raw), []string{tenant})
		}
	}
}

// slackStatusTableUntilProbesAnswer reads the CLI status table declaring
// c from the served Slack deployment h, again while it shows a probe's
// timeout result (cliStatusOutputUntilProbesAnswer) or has no row of the
// instance, which a connector health read past serve's deadline leaves
// out.
func slackStatusTableUntilProbesAnswer(t *testing.T, ctx context.Context, h *testkit.ServeHarness, c testkit.SurfaceCaller, checks ...func([]byte)) ([]byte, error) {
	t.Helper()
	return rawStatusUntilProbesAnswer(t, ctx, false, func() ([]byte, error) {
		table, err := testkit.RunCLIStatusOutputCaller(ctx, h, false, c)
		for _, check := range checks {
			check(table)
		}
		for _, retired := range []string{"DM_LIST_WARNING_BOTS", "DM_LIST_EXCLUDED_POSTER"} {
			if bytes.Contains(table, []byte(retired)) {
				t.Errorf("CLI status table carries retired warning rendering %q", retired)
			}
		}
		return table, err
	}, func(table []byte) string {
		for _, line := range strings.Split(string(table), "\n") {
			if f := strings.Fields(line); len(f) > 0 && f[0] == testkit.ConnectorsInstanceWork {
				return ""
			}
		}
		return "no connector row"
	})
}

// assertSlackStatus reads status declaring c on CLI --json, MCP HTTP text,
// raw stdio text/structured content and the CLI table, requires them to agree, and
// checks the instance's entry against v on each: its key set (the
// Credential list admin's alone), state, rate-limited flag, thread horizon
// and D, and rescan window and period; and the table's columns and
// instance row, with the request table required for admin unless the fixture
// deliberately omits its token and makes no requests. It returns the
// CLI status. Every read is taken again while it shows a probe's timeout
// result (readJSONStatusUntilProbesAnswer, slackStatusTableUntilProbesAnswer).
func assertSlackStatus(t *testing.T, ctx context.Context, srv *testkit.SlackServe, c slackStatusCaller, v slackStatusView) availability.Status {
	t.Helper()
	if v.readers == nil {
		v.readers = []availability.ConnectorCredentialStatus{{Key: testkit.SecretsTokenKey,
			State: testkit.CredentialStateOK, PosterID: testkit.SlackPosterID(fakeslack.UserBot)}}
	}
	secrets := append(slackStatusSecrets(srv), c.secret)
	raw := readJSONStatusChecked(t, ctx, srv.ServeHarness, c.caller, c.name, func(surface string, raw []byte) {
		assertSlackReaderSample(t, surface, raw, c.admin, v.readers, v.failing)
		assertStatusTenantSample(t, surface, raw, c.admin, v.tenantID)
		assertStatusPurgeSample(t, surface, raw, c.admin, v)
	}, secrets...)
	maps.Copy(raw, readSlackCredentialStdio(t, ctx, srv, c, v))
	statuses := map[string]availability.Status{}
	for surface, b := range raw {
		what := fmt.Sprintf("%s status (%s)", surface, c.name)
		var st availability.Status
		if err := json.Unmarshal(b, &st); err != nil {
			t.Fatalf("%s: decode: %v\n%s", what, err, b)
		}
		statuses[surface] = st
		var top struct {
			Connectors []json.RawMessage `json:"connectors"`
		}
		if err := json.Unmarshal(b, &top); err != nil || len(top.Connectors) != 1 {
			t.Fatalf("%s: connector block %s; want one entry (err %v)", what, b, err)
		}
		assertJSONKeys(t, what+" "+testkit.StatusFieldConnectors+"[0]", top.Connectors[0], "", v.keys)
		assertSettingsJSON(t, what+" "+testkit.StatusFieldConnectors+"[0]", top.Connectors[0], v)
		if c.state == "" {
			t.Fatal("missing fixture caller state")
		}
		if st.Caller == nil || st.Caller.State != c.state {
			t.Errorf("%s: caller block %+v; want %s", what, st.Caller, c.state)
		}
		e := st.Connectors[0]
		if c.admin {
			counts := 0
			for _, reader := range e.Credentials {
				counts += len(reader.RequestCounts)
			}
			if (counts == 0) != v.noRequests {
				t.Errorf("%s: request counts empty=%t, want %t from fixture", what, counts == 0, v.noRequests)
			}
		}
		if e.Name != testkit.ConnectorsInstanceWork || e.State != v.state || e.RateLimited != v.rateLimited ||
			e.ThreadHorizon != v.horizon.String() || e.ThreadRereadWindow != v.reread.String() ||
			e.RescanWindow != v.rescanWindow.String() || e.RescanPeriod != v.rescanPeriod.String() {
			t.Errorf("%s: entry %+v; want %s in state %q, rate limited %v, horizon %s, D %s, rescan window %s, period %s",
				what, e, testkit.ConnectorsInstanceWork, v.state, v.rateLimited, v.horizon, v.reread, v.rescanWindow, v.rescanPeriod)
		}
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Errorf("caller %s: %v", c.name, err)
	}

	table, err := slackStatusTableUntilProbesAnswer(t, ctx, srv.ServeHarness, c.caller, func(raw []byte) {
		requireStatusNoSecrets(t, "CLI status table", raw, secrets...)
		if !c.admin {
			assertNoPurgeValues(t, "non-admin CLI table", raw, v)
			assertNoneOf(t, "non-admin CLI table", string(raw), []string{"REQUESTS_LAST_60_MINUTES"})
			for _, r := range v.readers {
				assertNoneOf(t, "non-admin CLI table", string(raw), []string{r.Key})
			}
			if v.tenantID != "" {
				assertNoneOf(t, "non-admin CLI table", string(raw), []string{v.tenantID})
			}
			for _, line := range strings.Split(string(raw), "\n") {
				if slices.Equal(strings.Fields(line), testkit.ConnectorInstanceTableColumns) {
					t.Fatal("non-admin CLI table carries a Tenant header")
				}
			}
		}
	})
	if err != nil {
		requireStatusNoSecrets(t, "CLI status table runner error", []byte(err.Error()), secrets...)
		t.Fatalf("recall status (%s) failed; output and error omitted", c.name)
	}
	requireStatusNoSecrets(t, "CLI status table ("+c.name+")", table, secrets...)
	requireStatusNoSecrets(t, "serve output", []byte(srv.Output.String()), secrets...)
	columns := testkit.ConnectorTableWithCredentials(testkit.ConnectorTableColumnsRescan)
	cell := func(f []string, column string) string { return f[slices.Index(columns, column)] }
	var wantRows [][]string
	for _, credential := range statuses[testkit.StatusSurfaceCLI].Connectors[0].Credentials {
		for _, rc := range credential.RequestCounts {
			wantRows = append(wantRows, []string{testkit.ConnectorsInstanceWork, credential.Key, rc.Method,
				strconv.Itoa(rc.Last60Minutes), strconv.Itoa(rc.BusiestMinute)})
		}
	}
	wantRequests, wantReaderHeaders := 0, 0
	tenantAfter := "readers"
	if c.admin {
		wantReaderHeaders = 1
		if !v.noRequests {
			wantRequests = 1
			tenantAfter = "requests"
		}
	}
	var header, rows, requests, readers, tenants int
	var requestRows, readerRows, tenantRows [][]string
	section := ""
	for _, line := range strings.Split(string(table), "\n") {
		f := strings.Fields(line)
		switch {
		case slices.Equal(f, columns):
			header++
			section = "health"
		case slices.Equal(f, testkit.ConnectorReaderTableColumns):
			readers++
			if section != "health" {
				t.Error("Reader table does not follow connector health")
			}
			section = "readers"
		case slices.Equal(f, testkit.ConnectorRequestTableColumns):
			requests++
			if section != "readers" {
				t.Error("request table does not follow Reader table")
			}
			section = "requests"
		case slices.Equal(f, testkit.ConnectorInstanceTableColumns):
			tenants++
			if section != tenantAfter {
				t.Errorf("Tenant table follows %q; want %q", section, tenantAfter)
			}
			section = "tenants"
		case strings.HasPrefix(line, testkit.StatusTableCallerPrefix):
			section = ""
		case section == "tenants" && len(f) >= len(testkit.ConnectorInstanceTableColumns):
			tenantRows = append(tenantRows, append(f[:5], strings.Join(f[5:], " ")))
		case section == "readers" && len(f) == len(testkit.ConnectorReaderTableColumns) && f[0] == testkit.ConnectorsInstanceWork:
			readerRows = append(readerRows, f)
		case section == "requests" && len(f) == len(testkit.ConnectorRequestTableColumns) && f[0] == testkit.ConnectorsInstanceWork:
			requestRows = append(requestRows, f)
		case len(f) == len(columns) && f[0] == testkit.ConnectorsInstanceWork:
			rows++
			if f[1] != v.state || cell(f, testkit.ConnectorTableColumnThreadHorizon) != v.horizon.String() ||
				cell(f, testkit.ConnectorTableColumnRereadWindow) != v.reread.String() ||
				cell(f, testkit.ConnectorTableColumnRescanWindow) != v.rescanWindow.String() ||
				cell(f, testkit.ConnectorTableColumnRescanPeriod) != v.rescanPeriod.String() ||
				cell(f, testkit.ConnectorTableColumnRateLimited) != fmt.Sprint(v.rateLimited) ||
				cell(f, testkit.ConnectorTableColumnCredentials) != strconv.Itoa(len(v.readers)) || cell(f, testkit.ConnectorTableColumnFailing) != strconv.Itoa(v.failing) {
				t.Errorf("CLI status table (%s): instance row %q; want state %s, windows %s %s, rescan %s %s, rate limited %v",
					c.name, line, v.state, v.horizon, v.reread, v.rescanWindow, v.rescanPeriod, v.rateLimited)
			}
		}
	}
	if header != 1 || rows != 1 || requests != wantRequests || readers != wantReaderHeaders {
		t.Errorf("CLI status table (%s): %d connector headers %v, %d instance rows, %d request tables, %d Reader tables; want 1, 1, %d and %d:\n%s",
			c.name, header, columns, rows, requests, readers, wantRequests, wantReaderHeaders, table)
	}
	var wantReaders [][]string
	if c.admin {
		cell := func(s string) string {
			if s == "" {
				return "-"
			}
			return s
		}
		for _, r := range v.readers {
			note := r.DuplicateOf
			if note == "" {
				note = r.NeededScope
			}
			wantReaders = append(wantReaders, []string{testkit.ConnectorsInstanceWork, r.Key, cell(r.State), cell(r.PosterID), cell(note)})
		}
	}
	if !reflect.DeepEqual(readerRows, wantReaders) {
		t.Errorf("CLI Reader rows = %v, want %v", readerRows, wantReaders)
	}
	var wantTenants [][]string
	wantTenantHeaders := 0
	if c.admin {
		wantTenantHeaders = 1
		tenant := v.tenantID
		if tenant == "" {
			tenant = "-"
		}
		p := v.purge
		cells := []string{testkit.ConnectorsInstanceWork, tenant, p.State, "-", "-", "-"}
		if p.Conversations != nil {
			cells[3] = strconv.FormatInt(*p.Conversations, 10)
		}
		if p.CompletedAt != nil {
			cells[4] = p.CompletedAt.Format(time.RFC3339)
		}
		if p.Note != "" {
			cells[5] = p.Note
		}
		wantTenants = [][]string{cells}
	}
	if tenants != wantTenantHeaders || !reflect.DeepEqual(tenantRows, wantTenants) {
		t.Errorf("CLI Tenant table: %d headers, rows %v; want %d, %v", tenants, tenantRows, wantTenantHeaders, wantTenants)
	}
	if !reflect.DeepEqual(requestRows, wantRows) {
		t.Errorf("CLI status table (%s): request rows %v; want %v", c.name, requestRows, wantRows)
	}
	return statuses[testkit.StatusSurfaceCLI]
}

// slackBandCycleStep is the harness clock's step between two in-process
// cycles of the D-below-the-horizon preparation: serve's default
// cycle_interval.
const slackBandCycleStep = config.DefaultConnectorCycleInterval

// slackTSTime parses a Slack ts ("seconds.micros"); ok is false when ts
// is not one.
func slackTSTime(ts string) (at time.Time, ok bool) {
	sec, micros, found := strings.Cut(ts, ".")
	s, errS := strconv.ParseInt(sec, 10, 64)
	u, errU := strconv.ParseInt(micros, 10, 64)
	if !found || len(micros) != 6 || errS != nil || errU != nil {
		return time.Time{}, false
	}
	return time.Unix(s, u*int64(time.Microsecond/time.Nanosecond)), true
}

// bandHistoryRequests counts the conversations.history requests of reqs
// that read the part of the horizon older than D (the older fallback band): oldest
// is the start of the horizon and latest at or before the start of D, on
// the request's clock reading. The per-cycle pass's requests read up to
// the present, so none of them is counted.
func bandHistoryRequests(reqs []fakeslack.Request, horizon, reread time.Duration) int {
	n := 0
	for _, r := range reqs {
		oldest, okO := slackTSTime(r.Oldest)
		latest, okL := slackTSTime(r.Latest)
		if r.Method == fakeslack.MethodConversationsHistory && okO && okL &&
			oldest.Equal(r.At.Add(-horizon)) && !latest.After(r.At.Add(-reread)) {
			n++
		}
	}
	return n
}

// prepareSlackBandServe prepares in process, on a clock that ends at least one
// cycle step before the wall clock, an instance whose D
// (testkit.ConnectorsSlackRereadWindow) is below its horizon
// (fakeslack.Horizon), with the configured rescan settings: a backfill
// cycle, the first steady-state cycle (with the first rescan), then, one
// rescan period later, a cycle in which the rescan is due again and the
// band is re-read. Every cycle must succeed. It then serves that state in
// enforced mode and returns the serve and the last successful cycle the
// preparation recorded. Cycle times are stored to the second, so the
// step left before the wall clock keeps serve's first cycle, which can
// end within a second of the preparation, recorded after it.
func prepareSlackBandServe(t *testing.T, env []string) (*testkit.SlackServe, time.Time) {
	t.Helper()
	horizon, reread := fakeslack.Horizon, testkit.ConnectorsSlackRereadWindow
	// Reserve the cycle-step margin plus one final cap window. Earlier
	// pacing sleeps count toward the scheduled steps below.
	clock := testkit.SlackPrepareClock(3*slackBandCycleStep + testkit.ConnectorsSlackRescanPeriod + slackconn.RateWindow)
	start := clock.Now()
	next := start
	h := testkit.Load(t, testkit.Options{Slack: &testkit.SlackOptions{
		Instance: []testkit.SlackInstanceOption{
			testkit.SlackThreadHorizon(horizon), testkit.SlackThreadRereadWindow(reread),
			testkit.SlackRescan(testkit.ConnectorsSlackRescanWindow, testkit.ConnectorsSlackRescanPeriod),
			testkit.SlackCycleInterval(dmListWarningCycleInterval),
		},
		Clock: clock,
	}})
	sh := h.Slack
	var band int
	for _, step := range []time.Duration{slackBandCycleStep, slackBandCycleStep, testkit.ConnectorsSlackRescanPeriod} {
		next = next.Add(step)
		clock.Advance(max(0, next.Sub(clock.Now())))
		n := len(sh.Fake.Requests())
		if rep := sh.Cycle(t); rep.InstanceError != nil {
			t.Fatalf("premise: cycle at %s failed: %v", rep.Started, rep.InstanceError)
		}
		band = bandHistoryRequests(sh.Fake.Requests()[n:], horizon, reread)
	}
	if band == 0 {
		t.Fatalf("premise: the cycle one rescan period (%s) after the first rescan read no history older than D (%s) inside the horizon (%s)",
			testkit.ConnectorsSlackRescanPeriod, reread, horizon)
	}
	prepared, _ := connectorEntry(sh.AdminStatus(t), testkit.ConnectorsInstanceWork)
	if prepared.State != testkit.ConnectorStateOK || prepared.LastSuccessfulCycleAt == nil {
		t.Fatalf("premise: the prepared instance is not ok with a successful cycle: %+v", prepared)
	}
	if margin := time.Since(clock.Now()); margin < slackBandCycleStep {
		t.Fatalf("premise: prepared clock leaves %s before wall time; want at least one cycle step %s", margin, slackBandCycleStep)
	}
	t.Logf("prepared band advanced %s including pacing; wall-clock margin %s", clock.Now().Sub(start), time.Since(clock.Now()))
	srv, err := sh.ServeState(t, testkit.ServeOptions{Env: env})
	if err != nil {
		t.Fatalf("SlackHarness.ServeState: %v", err)
	}
	return srv, *prepared.LastSuccessfulCycleAt
}

// TestStatus_CrossSurfaceSlackHealth reads a served Slack instance's
// health as every caller (and 5 at the status surfaces), in three states that
// hold still while status is read:
//
//   - rate limited (enforced mode): a 429 with a long Retry-After holds a
//     cycle in its wait; every caller sees state rate_limited with the
//     flag and the thread windows, and admin alone the request block,
//     which holds every request but the waiting cycle's one 429 (counts
//     are recorded when a cycle ends);
//   - auth (disabled mode): the token revoked and serve restarted, so its
//     first cycle is refused and the next is minutes away; every caller
//     sees state auth with the windows, the ingest path not operational
//     with the fixed reason naming the instance and no conversation, and
//     admin alone the request block, equal to the fake's counters;
//   - D below the horizon (enforced mode): prepared in process with D
//     (testkit.ConnectorsSlackRereadWindow) below the horizon
//     (fakeslack.Horizon) and the configured rescan settings, through a
//     backfill, the first rescan and, one rescan period later, a cycle
//     that re-reads the horizon older than D (a premise read from the
//     fake's request log), then served; after serve's own cycle every
//     caller sees state ok, the ingest path operational and the configured
//     D and horizon, distinct, unchanged by the fallback (the contract’s capped-read fallback
//     rule).
//
// The rate-limited instance leaves rescan_window and rescan_period out
// of connectors.yaml, so every caller sees the defaults (7 days, 15
// minutes); the auth instance sets them (testkit.SlackRescan with
// testkit.ConnectorsSlackRescanWindow and ConnectorsSlackRescanPeriod),
// so every caller sees those values.
//
// Each read is equal on CLI --json and MCP, the request block's key is
// absent for every non-admin caller on both surfaces and in the CLI
// table, which shows the windows' and rescan settings' columns to
// everyone.
//
// Each case sets its own deadline once it runs: the cases are parallel
// subtests that wait for a free slot after this function returns, so a
// deadline set here would run down while they wait.
func TestStatus_CrossSurfaceSlackHealth(t *testing.T) {
	t.Parallel()
	env := connectorServeEnv(t)

	t.Run("rate limited, enforced", func(t *testing.T) {
		t.Parallel()
		srv := startSlackStatusServe(t, env, testkit.VisibilityEmpty(), "", testkit.SlackCycleInterval(config.MinConnectorCycleInterval))
		callers := slackStatusCallers(t, srv)
		admin := callers[0].caller
		waitSlackEntry(t, t.Context(), srv, admin, "state ok", func(e availability.ConnectorStatus) bool { return e.State == testkit.ConnectorStateOK })
		purge := completedSlackStatusPurge(t, srv.StateDir)
		// The next cycle starts with a complete Reader listing.
		srv.Fake.RateLimitNext(t, fakeslack.MethodUsersConversations, 1, slackStatusRetryAfter)
		waitSlackEntry(t, t.Context(), srv, admin, "state rate_limited", func(e availability.ConnectorStatus) bool {
			return e.State == string(ingest.ClassRateLimited) && e.RateLimited
		})

		ctx, cancel := context.WithTimeout(t.Context(), connectorServeTimeout)
		defer cancel()
		for _, c := range callers {
			v := slackStatusView{state: string(ingest.ClassRateLimited), rateLimited: true, keys: testkit.ConnectorKeysSlackRateLimited,
				tenantID: fakeslack.TeamID, purge: purge, horizon: slackStatusHorizon, reread: slackStatusReread,
				rescanWindow: slackStatusDefaultRescanWindow, rescanPeriod: slackStatusDefaultRescanPeriod}
			if c.admin {
				v.keys = testkit.ConnectorKeysWithTenant(testkit.ConnectorKeysSlackRateLimitedAdmin)
			}
			st := assertSlackStatus(t, ctx, srv, c, v)
			if !c.admin {
				continue
			}
			want := srv.Fake.TokenCounts(testkit.SecretsTokenKey)
			want[fakeslack.MethodUsersConversations]--
			if got := requestCountsOf(t, st, testkit.ConnectorsInstanceWork, testkit.SecretsTokenKey); !maps.Equal(got, want) {
				t.Errorf("admin request counts %v; want the fake's counters but the waiting 429, %v", got, want)
			}
		}
	})

	t.Run("auth after a revocation, disabled", func(t *testing.T) {
		t.Parallel()
		if testkit.ConnectorsSlackRescanWindow == slackStatusDefaultRescanWindow || testkit.ConnectorsSlackRescanPeriod == slackStatusDefaultRescanPeriod {
			t.Fatalf("premise: the configured rescan settings %s, %s equal a default", testkit.ConnectorsSlackRescanWindow, testkit.ConnectorsSlackRescanPeriod)
		}
		srv := startSlackStatusServe(t, env, testkit.VisibilityDisabled(), "",
			testkit.SlackRescan(testkit.ConnectorsSlackRescanWindow, testkit.ConnectorsSlackRescanPeriod))
		callers := slackStatusCallers(t, srv)
		admin := callers[0].caller
		waitSlackEntry(t, t.Context(), srv, admin, "state ok", func(e availability.ConnectorStatus) bool { return e.State == testkit.ConnectorStateOK })
		purge := completedSlackStatusPurge(t, srv.StateDir)
		srv.Fake.RevokeNamedToken(t, testkit.SecretsTokenKey)
		if err := srv.Restart(t); err != nil {
			t.Fatalf("restart serve: %v", err)
		}
		// The restarted serve authenticates at its first cycle; its
		// counts are recorded when that cycle ends.
		waitSlackEntry(t, t.Context(), srv, admin, "state auth with every request recorded", func(e availability.ConnectorStatus) bool {
			return e.State == string(ingest.ClassAuth) && maps.Equal(requestCountsOf(t, availability.Status{Connectors: []availability.ConnectorStatus{e}}, e.Name, testkit.SecretsTokenKey), srv.Fake.TokenCounts(testkit.SecretsTokenKey))
		})

		ctx, cancel := context.WithTimeout(t.Context(), connectorServeTimeout)
		defer cancel()
		for _, c := range callers {
			v := slackStatusView{state: string(ingest.ClassAuth), keys: testkit.ConnectorKeysSlackSucceeded,
				failing: 1, readers: []availability.ConnectorCredentialStatus{{Key: testkit.SecretsTokenKey, State: testkit.CredentialStateAuth}},
				tenantID: fakeslack.TeamID, purge: purge, horizon: slackStatusHorizon, reread: slackStatusReread,
				rescanWindow: testkit.ConnectorsSlackRescanWindow, rescanPeriod: testkit.ConnectorsSlackRescanPeriod}
			if c.admin {
				v.keys = testkit.ConnectorKeysWithTenant(testkit.ConnectorKeysSlackSucceededAdmin)
			}
			st := assertSlackStatus(t, ctx, srv, c, v)
			if st.Ingest.State != availability.StateNotOperational || st.Ingest.Reason != testkit.ConnectorReasonAuth(testkit.ConnectorsInstanceWork) {
				t.Errorf("%s: ingest path %+v; want not operational with %q", c.name, st.Ingest, testkit.ConnectorReasonAuth(testkit.ConnectorsInstanceWork))
			}
			assertNoneOf(t, c.name+" ingest reason", st.Ingest.Reason, []string{fakeslack.ChannelPublic, fakeslack.ChannelPrivate})
			if c.admin {
				if got, want := requestCountsOf(t, st, testkit.ConnectorsInstanceWork, testkit.SecretsTokenKey), srv.Fake.TokenCounts(testkit.SecretsTokenKey); !maps.Equal(got, want) {
					t.Errorf("admin request counts %v; want the fake's counters %v", got, want)
				}
			}
		}
	})

	t.Run("D below the horizon after a rescan period, enforced", func(t *testing.T) {
		t.Parallel()
		if testkit.ConnectorsSlackRereadWindow >= fakeslack.Horizon {
			t.Fatalf("premise: D %s is not below the horizon %s", testkit.ConnectorsSlackRereadWindow, fakeslack.Horizon)
		}
		srv, prepared := prepareSlackBandServe(t, env)
		callers := slackStatusCallers(t, srv)
		admin := callers[0].caller
		// Serve's own cycle re-snapshots the memberships the prepared
		// clock aged, so the bot member is accepted.
		waitSlackEntry(t, t.Context(), srv, admin, "a served cycle after the prepared ones, state ok", func(e availability.ConnectorStatus) bool {
			counts := requestCountsOf(t, availability.Status{Connectors: []availability.ConnectorStatus{e}}, e.Name, testkit.SecretsTokenKey)
			return e.State == testkit.ConnectorStateOK && e.LastSuccessfulCycleAt != nil && e.LastSuccessfulCycleAt.After(prepared) &&
				len(counts) > 0 && maps.Equal(counts, srv.Fake.TokenCounts(testkit.SecretsTokenKey))
		})
		purge := completedSlackStatusPurge(t, srv.StateDir)

		ctx, cancel := context.WithTimeout(t.Context(), connectorServeTimeout)
		defer cancel()
		for _, c := range callers {
			v := slackStatusView{state: testkit.ConnectorStateOK, keys: testkit.ConnectorKeysSlackSucceeded,
				tenantID: fakeslack.TeamID, purge: purge, horizon: fakeslack.Horizon, reread: testkit.ConnectorsSlackRereadWindow,
				rescanWindow: testkit.ConnectorsSlackRescanWindow, rescanPeriod: testkit.ConnectorsSlackRescanPeriod}
			if c.admin {
				v.keys = testkit.ConnectorKeysWithTenant(testkit.ConnectorKeysSlackSucceededAdmin)
			}
			st := assertSlackStatus(t, ctx, srv, c, v)
			if c.admin {
				if got := requestCountsOf(t, st, testkit.ConnectorsInstanceWork, testkit.SecretsTokenKey); !maps.Equal(got, srv.Fake.TokenCounts(testkit.SecretsTokenKey)) {
					t.Fatal("admin counts differ from the fake's independent request counters")
				}
			}
			if st.Ingest.State != availability.StateOperational || st.Ingest.Reason != "" {
				t.Errorf("%s: ingest path %+v; want operational with no reason", c.name, st.Ingest)
			}
		}
	})
}

// Retained for the shared stdio status case: a long interval keeps reads stable.
const dmListWarningCycleInterval = 10 * time.Minute

// Reader failures affect ingest health without disclosing credentials. A healthy
// peer keeps ingesting; server errors in every Reader stop ingest immediately but
// preserve stored-item queries. Reordering, disabled mode and removal retain the
// same status rules, including the auth verdict once only auth failures remain.
func TestStatus_CrossSurfaceSlackReaders(t *testing.T) {
	t.Parallel()
	const foreign = "foreign_reader"
	scenario := fakeslack.BotScenario()
	vis := testkit.VisibilityEmpty()
	h := testkit.Load(t, testkit.Options{Visibility: &vis, Slack: &testkit.SlackOptions{
		Readers: []testkit.SlackReaderOptions{
			{Key: testkit.SecretsTokenKeyOther, UserID: fakeslack.UserBot},
			{Key: testkit.SecretsTokenKey, UserID: fakeslack.UserDMBotPrivate},
			{Key: testkit.SecretsUnusedKey, UserID: fakeslack.UserBot},
			{Key: foreign, TeamID: fakeslack.BotTeamID, UserID: fakeslack.BotWorkspaceUser},
		},
		Fake:  fakeslack.Options{Scenario: &scenario},
		Clock: testkit.SlackPrepareClock(dmListWarningCycleInterval + 2*slackconn.RateWindow),
		Instance: []testkit.SlackInstanceOption{testkit.SlackCycleInterval(dmListWarningCycleInterval),
			testkit.SlackThreadHorizon(slackStatusHorizon), testkit.SlackThreadRereadWindow(slackStatusReread)},
	}})
	sh := h.Slack
	// A token-shaped Slack scope field must become the fixed safe fallback.
	sh.Fake.SetTokenFault(t, testkit.SecretsTokenKey, fakeslack.MethodAuthTest, "",
		fakeslack.TokenFault{Error: "missing_scope", Needed: sh.ReaderTokens[testkit.SecretsTokenKey].Reveal()})
	if report := sh.Cycle(t); report.InstanceError != nil || sh.StoredCount(t, fakeslack.ChannelPublic) == 0 {
		t.Fatal("healthy Reader did not ingest alongside failing Readers")
	}
	authCounts := func() map[string]int {
		out := map[string]int{}
		for key := range sh.ReaderTokens {
			out[key] = sh.Fake.TokenCount(key, fakeslack.MethodAuthTest)
		}
		return out
	}
	beforeAuth := authCounts()
	srv, err := sh.ServeState(t, testkit.ServeOptions{Env: connectorServeEnv(t)})
	if err != nil {
		t.Fatalf("serve prepared Reader state: %v", err)
	}
	callers := slackStatusCallers(t, srv)
	readers := []availability.ConnectorCredentialStatus{
		{Key: testkit.SecretsTokenKeyOther, State: testkit.CredentialStateOK, PosterID: testkit.SlackPosterID(fakeslack.UserBot)},
		{Key: testkit.SecretsTokenKey, State: testkit.CredentialStateMissingScope, NeededScope: "unrecognized"},
		{Key: testkit.SecretsUnusedKey, State: testkit.CredentialStateDuplicate, PosterID: testkit.SlackPosterID(fakeslack.UserBot), DuplicateOf: testkit.SecretsTokenKeyOther},
		{Key: foreign, State: testkit.CredentialStateTenantMismatch},
	}
	check := func(t *testing.T, state string, want []availability.ConnectorCredentialStatus, failing int, wantQuery, wantIngest availability.PathStatus) availability.ConnectorStatus {
		t.Helper()
		var entry availability.ConnectorStatus
		// Exact named counters prove the served cycle has finished writing
		// its reports/counts; the long interval then keeps every surface still.
		waitSlackEntry(t, t.Context(), srv, callers[0].caller, "settled Reader reports and counts", func(e availability.ConnectorStatus) bool {
			if e.State != state || len(e.Credentials) != len(want) {
				return false
			}
			for i, w := range want {
				if srv.Fake.TokenCount(w.Key, fakeslack.MethodAuthTest) <= beforeAuth[w.Key] {
					return false
				}
				if e.Credentials[i].Key != w.Key || e.Credentials[i].State != w.State {
					return false
				}
				if !maps.Equal(requestCountsOf(t, availability.Status{Connectors: []availability.ConnectorStatus{e}}, e.Name, w.Key), srv.Fake.TokenCounts(w.Key)) {
					return false
				}
			}
			return true
		})
		for _, c := range callers {
			t.Run(c.name, func(t *testing.T) {
				v := slackStatusView{state: state, keys: testkit.ConnectorKeysSlackSucceeded, tenantID: fakeslack.TeamID,
					readers: want, failing: failing, horizon: slackStatusHorizon, reread: slackStatusReread,
					purge:        &availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStatePending},
					rescanWindow: slackStatusDefaultRescanWindow, rescanPeriod: slackStatusDefaultRescanPeriod}
				if c.admin {
					v.keys = testkit.ConnectorKeysWithTenant(testkit.ConnectorKeysSlackSucceededAdmin)
				}
				st := assertSlackStatus(t, t.Context(), srv, c, v)
				if c.admin {
					entry = st.Connectors[0]
					for _, reader := range want {
						if counts := requestCountsOf(t, st, testkit.ConnectorsInstanceWork, reader.Key); !maps.Equal(counts, srv.Fake.TokenCounts(reader.Key)) {
							t.Fatalf("Reader %s counts differ from the named fake counters", reader.Key)
						}
					}
				}
				if st.Query != wantQuery {
					t.Fatalf("query = %+v, want %+v", st.Query, wantQuery)
				}
				if st.Ingest != wantIngest {
					t.Fatalf("ingest = %+v, want %+v", st.Ingest, wantIngest)
				}
			})
		}
		return entry
	}
	operational := availability.PathStatus{State: availability.StateOperational}
	var successful availability.ConnectorStatus
	t.Run("healthy peer keeps ingest operational", func(t *testing.T) {
		successful = check(t, testkit.ConnectorStateDegraded, readers, 2, operational, operational)
	})
	if successful.LastSuccessfulCycleAt == nil {
		t.Fatal("premise: the healthy peer recorded no successful cycle")
	}
	// Retain the exact population before the outage. Browse reads singleton
	// items, so background chunking and embedding cannot change these pages.
	wantItems := map[int64]string{}
	for _, item := range sh.Items(t) {
		if item.Scope == fakeslack.ChannelPublic {
			wantItems[item.ID] = item.Text
		}
	}
	if len(wantItems) == 0 {
		t.Fatal("premise: no stored public-channel items before the server errors")
	}
	browse := func(t *testing.T) {
		t.Helper()
		for _, c := range callers[:2] { // admin and the existing public-channel member
			req := testkit.SurfaceRequest{Mode: "browse", Source: testkit.ConnectorsInstanceWork,
				Scope: fakeslack.ChannelPublic, K: new(len(wantItems)), Caller: c.caller}
			// Reuse the Slack query walker on this same harness: the rendered
			// page-size cap may require cursors even when k covers every item.
			// It scans raw output/errors and checks parity on every page.
			pages := slackDMWalkBoth(t, t.Context(), &slackDMDeployment{sh: sh, srv: srv}, req)
			got := map[int64]string{}
			count := 0
			for _, page := range pages {
				for _, item := range page.Results {
					if item.Source != req.Source || item.Scope != req.Scope || len(item.Constituents) != 1 {
						t.Fatal("browse returned an item outside the stored public-channel population")
					}
					got[item.Constituents[0].ItemID] = item.Text
					count++
				}
			}
			if count != len(wantItems) || !maps.Equal(got, wantItems) || pages[len(pages)-1].NextCursor != nil {
				t.Fatalf("%s browse returned %d items across %d pages; want exactly the %d pre-outage items", c.name, count, len(pages), len(wantItems))
			}
			t.Logf("%s browse preserved %d existing items across %d CLI/MCP pages", c.name, count, len(pages))
		}
		testkit.RequireSlackNoSecrets(t, sh, "serve output after browse", srv.Output.String())
	}

	// Fail auth.test with HTTP server errors even for duplicate/foreign Readers:
	// each must acquire a recorded non-auth Failing state on the next restart.
	var failedReaders []availability.ConnectorCredentialStatus
	for _, reader := range readers {
		srv.Fake.SetTokenFault(t, reader.Key, fakeslack.MethodAuthTest, "",
			fakeslack.TokenFault{Status: http.StatusServiceUnavailable, Error: fakeslack.ErrInternal})
		failedReaders = append(failedReaders, availability.ConnectorCredentialStatus{
			Key: reader.Key, State: string(ingest.CredentialStateSourceUnavailable)})
	}
	beforeRequests := len(srv.Fake.Requests())
	beforeAuth = authCounts()
	if err := srv.Restart(t); err != nil {
		t.Fatal(err)
	}
	checkOutage := func(t *testing.T) {
		t.Helper()
		state := string(ingest.ClassSourceUnavailable)
		entry := check(t, state, failedReaders, len(failedReaders), operational, availability.PathStatus{
			State:  availability.StateNotOperational,
			Reason: availability.FormatConnectorAllCredentialsFailingReason(testkit.ConnectorsInstanceWork, state),
		})
		seen := map[string]int{}
		for _, request := range srv.Fake.Requests()[beforeRequests:] {
			if request.Method != fakeslack.MethodAuthTest || request.Status != http.StatusServiceUnavailable {
				t.Fatal("outage premise: every new Reader request must receive the server error")
			}
			seen[request.TokenName]++
		}
		if len(seen) != len(failedReaders) {
			t.Fatal("outage premise: not every configured Reader received a server error")
		}
		for _, reader := range failedReaders {
			if seen[reader.Key] == 0 || seen[reader.Key] != srv.Fake.TokenCount(reader.Key, fakeslack.MethodAuthTest)-beforeAuth[reader.Key] {
				t.Fatal("outage premise: server-error requests differ from named counters")
			}
		}
		browse(t)
		// Check after all status/query samples: the old stale-only rule must
		// not explain any verdict, and no failed cycle may replace success.
		if entry.LastSuccessfulCycleAt == nil || !entry.LastSuccessfulCycleAt.Equal(*successful.LastSuccessfulCycleAt) ||
			time.Since(*entry.LastSuccessfulCycleAt) < 0 || time.Since(*entry.LastSuccessfulCycleAt) >= availability.ConnectorStaleAfter {
			t.Fatal("outage premise: retained last success must still be less than five minutes old")
		}
	}
	t.Run("all Readers have server errors after a recent success", checkOutage)

	// Reorder Readers and disable visibility. Reader details remain admin-only,
	// and configuration order wins over report order after the restart.
	testkit.VisibilityDisabled().Write(t, srv.StateDir)
	beforeRequests = len(srv.Fake.Requests())
	beforeAuth = authCounts()
	if err := srv.RestartWithInstance(t, testkit.SlackReaders(foreign, testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther, testkit.SecretsUnusedKey),
		testkit.SlackCycleInterval(dmListWarningCycleInterval), testkit.SlackThreadHorizon(slackStatusHorizon), testkit.SlackThreadRereadWindow(slackStatusReread)); err != nil {
		t.Fatal(err)
	}
	readers = []availability.ConnectorCredentialStatus{readers[3], readers[1], readers[0], readers[2]}
	failedReaders = []availability.ConnectorCredentialStatus{failedReaders[3], failedReaders[1], failedReaders[0], failedReaders[2]}
	t.Run("server errors disabled and reordered", checkOutage)
	for _, reader := range readers {
		srv.Fake.ClearTokenFault(t, reader.Key, fakeslack.MethodAuthTest, "")
	}
	srv.Fake.SetTokenFault(t, testkit.SecretsTokenKey, fakeslack.MethodAuthTest, "",
		fakeslack.TokenFault{Error: "missing_scope", Needed: sh.ReaderTokens[testkit.SecretsTokenKey].Reveal()})
	beforeAuth = authCounts()
	if err := srv.Restart(t); err != nil {
		t.Fatal(err)
	}
	t.Run("disabled and reordered", func(t *testing.T) {
		check(t, testkit.ConnectorStateDegraded, readers, 2, operational, operational)
	})

	// Historical counts and reports for the removed healthy and duplicate keys
	// cannot add them back to the current configuration's list.
	beforeAuth = authCounts()
	if err := srv.RestartWithInstance(t, testkit.SlackReaders(testkit.SecretsTokenKey, foreign),
		testkit.SlackCycleInterval(dmListWarningCycleInterval), testkit.SlackThreadHorizon(slackStatusHorizon), testkit.SlackThreadRereadWindow(slackStatusReread)); err != nil {
		t.Fatal(err)
	}
	t.Run("all remaining Readers fail", func(t *testing.T) {
		check(t, string(ingest.ClassAuth), []availability.ConnectorCredentialStatus{readers[1], readers[0]}, 2, operational,
			availability.PathStatus{State: availability.StateNotOperational, Reason: testkit.ConnectorReasonAuth(testkit.ConnectorsInstanceWork)})
	})
}

// scopedDrainedTopics preserves usage and caller shape after the resident
// worker drains the same fixture a CLI-only state still reports pending.
func scopedDrainedTopics(in *availability.TopicsStatus) *availability.TopicsStatus {
	if in == nil {
		return nil
	}
	out := *in
	if in.Owner != nil {
		v := *in.Owner
		v.NotYetSearchable = 0
		out.Owner = &v
	}
	if in.Admin != nil {
		v := *in.Admin
		v.Pending = 0
		out.Admin = &v
	}
	return &out
}
