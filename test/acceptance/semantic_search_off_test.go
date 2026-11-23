package acceptance

// Semantic-off serve lifecycle: held startup choice, message pagination,
// pre-off cursors and retained chunks, plus actual JSONL ingestion into a fresh
// off database. A real supervised deployment additionally covers sidecar-free
// startup, status and message queries in open and fresh connector modes.
// Topic writes, lexical reads and semantic refusals share the same lifecycle,
// config fixture and standard serve/matrix launchers. The supervised baseline
// then hands its state to direct serve for held Catch-Up, stored-data retrieval,
// and JSONL-only completed/interrupted off/on episodes.

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

func TestSemanticSearchOff_SupervisedDeployment(t *testing.T) {
	t.Parallel()
	for _, connector := range []bool{false, true} {
		name := "open"
		if connector {
			name = "JSONL"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			var sourcePath string
			extByID := map[int64]string{}
			wantBrowse, wantLexical := testkit.AllItemExternalIDs, testkit.BeaconExpectedIDs
			text := testkit.TokenBeacon
			if connector {
				// Only configuration is written before launch: the connector is
				// the first and only producer of items in this state directory.
				sourcePath = writeSemanticOffConnectorConfig(t, dir)
				wantBrowse = nil
				for _, msg := range testkit.JSONLFixture(testkit.JSONLFixtureShrinkBefore).Messages() {
					wantBrowse = append(wantBrowse, testkit.JSONLExternalID(msg.Conversation, msg.ID))
				}
				text, wantLexical = testkit.JSONLTokenChannelOne, wantBrowse
			} else {
				// Off serve cannot drain this debt. Keep the same corpus and
				// baseline assertions, with real work left for its first turn-on.
				ct, err := testkit.NewFakeConceptTable()
				if err != nil {
					t.Fatal(err)
				}
				loaded := testkit.Load(t, testkit.Options{
					Embedder: &testkit.EmbedderOptions{Kind: testkit.EmbedderFake, ConceptTable: ct},
					Drain:    &testkit.DrainOptions{Mode: testkit.DrainNone},
					Chunker:  &testkit.ChunkerOptions{Kind: testkit.LLMFake},
				})
				testkit.DrainChunkQueue(t, loaded)
				testkit.DrainSummaryQueue(t, loaded)
				dir, extByID = loaded.StateDir, testkit.ExternalIDsByInternalID(loaded)
				if err := loaded.Close(); err != nil {
					t.Fatal(err)
				}
			}
			testkit.WithSemanticSearchConfig(t, dir, "off", "")
			sup := testkit.NewSupervisorHarness(t,
				testkit.WithSupervisorHarnessRealServe(),
				testkit.WithSupervisorHarnessVariant(testkit.SupervisorVariantServeOnly),
				testkit.WithSupervisorHarnessConfig(testkit.WithSupervisorStateDir(dir)),
			)
			secrets := testkit.WriteSecretsFile(t, testkit.SecretsFixture{ConfigHome: sup.Config.ConfigHome})
			h := sup.StartSupervisedServe(secrets)
			caller := placementAdmin(secrets)
			if connector {
				s := testkit.OpenStateForInspection(t, dir)
				waitSemanticOffConnector(t, h)
				rows, err := s.DB().QueryContext(t.Context(), "SELECT id, external_id FROM items")
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				for rows.Next() {
					var id int64
					var ext string
					if err := rows.Scan(&id, &ext); err != nil {
						t.Fatal(err)
					}
					extByID[id] = ext
				}
				if err := rows.Err(); err != nil {
					t.Fatal(err)
				}
				if err := rows.Close(); err != nil {
					t.Fatal(err)
				}
			}

			bridge := spawnBridgeDeclaring(t, dir, h.MCPPort, declareNamedVar(secrets.AdminSecret.Reveal()))
			// Compare one actual heartbeat generation. A beat between reads
			// restarts sampling, never widens timestamp tolerance or hides a
			// difference within a generation. Connector cycles stay an hour apart.
			ctx, cancel := context.WithTimeout(t.Context(), testkit.ProbeBackstopTimeout)
			defer cancel()
			var statuses map[string]availability.Status
			for {
				before, err := sup.ReadState()
				if err != nil {
					t.Fatal(err)
				}
				var statusErr error
				statuses, statusErr = statusUntilProbesAnswer(t, ctx, h, caller)
				if statuses == nil {
					t.Fatal(statusErr)
				}
				statuses["stdio"], err = untilProbesAnswer(t, ctx, func() (availability.Status, error) {
					return decodeStatus(t, callTool(t, bridge.Session, toolStatus, map[string]any{})), nil
				}, func(st availability.Status, _ error) string { return probeTimeoutSign(st) })
				if err != nil {
					t.Fatal(err)
				}
				after, err := sup.ReadState()
				if err != nil {
					t.Fatal(err)
				}
				if before.Heartbeat.BeatAt.Equal(after.Heartbeat.BeatAt) {
					if statusErr != nil {
						t.Fatal(statusErr)
					}
					if err := testkit.CheckStatusEquivalence(statuses); err != nil {
						t.Fatal(err)
					}
					break
				}
				if ctx.Err() != nil {
					t.Fatal("could not sample status within one supervisor heartbeat generation")
				}
			}
			wantChildren := supervise.State{Children: map[string]supervise.ChildState{
				supervise.ChildServe:    {State: supervise.ChildRunning},
				supervise.ChildEmbedder: {State: supervise.ChildOff, Reason: supervise.ReasonSemanticSearchOff},
				supervise.ChildChunker:  {State: supervise.ChildOff, Reason: supervise.ReasonSemanticSearchOff},
			}}
			wantIngest := availability.PathStatus{State: availability.StateOperational}
			if !connector {
				wantIngest = availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonNoIngestSource}
			}
			for surface, st := range statuses {
				if st.Query != (availability.PathStatus{State: availability.StateOperational}) || st.Ingest != wantIngest || !slices.Equal(st.QueryModesServed, testkit.StatusQueryModesServedOff) || st.SemanticSearch == nil || *st.SemanticSearch != (availability.SemanticSearchStatus{State: availability.SemanticSearchStateOff, Reason: availability.ReasonSemanticSearchOff}) {
					t.Fatalf("%s off availability: %+v", surface, st)
				}
				if st.Supervisor == nil || st.Supervisor.Heartbeat.String() != testkit.SupervisorHeartbeatRunning || st.Supervisor.LastHeartbeatAt == nil || st.Supervisor.StoppedAt != nil {
					t.Fatalf("%s supervisor is not live: %+v", surface, st.Supervisor)
				}
				assertSupervisorChildren(t, surface, st.Supervisor.Children, wantChildren)
			}
			raw, err := testkit.RunCLIStatusOutputCaller(t.Context(), h, false, caller)
			if err != nil {
				t.Fatal(err)
			}
			assertSupervisorTable(t, raw, testkit.SupervisorHeartbeatRunning, wantChildren)
			table, err := testkit.ParseSupervisorTable(raw)
			if err != nil {
				t.Fatal(err)
			}
			for _, child := range []string{supervise.ChildEmbedder, supervise.ChildChunker} {
				row, ok := table.Child(child)
				want := testkit.SupervisorTableRow{Child: child, State: testkit.SupervisorChildOff, RestartsLastHour: "0", LastExit: testkit.SupervisorTableEmptyCell, Detail: testkit.SupervisorReasonSemanticSearchOff}
				if !ok || row != want {
					t.Fatalf("%s table row: %+v, want %+v", child, row, want)
				}
			}
			for _, mode := range []string{"browse", "lexical"} {
				want := wantBrowse
				req := testkit.SurfaceRequest{Mode: mode, K: ptr(core.MaxK), Caller: caller}
				if mode == "lexical" {
					req.Text, want = text, wantLexical
				}
				pages := map[string]*core.Page{}
				chains := map[string][]*core.Page{}
				for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
					nextReq := req
					var got []string
					for {
						p := servedSurfacePage(t, t.Context(), h, surface, nextReq)
						chains[surface] = append(chains[surface], p)
						for _, e := range p.Results {
							got = append(got, testkit.EnvelopeExternalIDs(e, extByID)...)
						}
						if !p.HasMore {
							if p.NextCursor != nil {
								t.Fatalf("%s/%s terminal page has a cursor", surface, mode)
							}
							break
						}
						if p.NextCursor == nil || *p.NextCursor == "" || len(p.Results) == 0 || len(got) >= len(want) {
							t.Fatalf("%s/%s invalid continuation after %d fixture items: %+v", surface, mode, len(got), p)
						}
						nextReq = testkit.SurfaceRequest{Cursor: *p.NextCursor, Caller: caller}
					}
					slices.Sort(got)
					sortedWant := slices.Sorted(slices.Values(want))
					if !slices.Equal(got, sortedWant) {
						t.Fatalf("%s/%s population %v, want %v", surface, mode, got, sortedWant)
					}
					pages[surface] = chains[surface][0]
				}
				cli, mcp := chains[testkit.StatusSurfaceCLI], chains[testkit.StatusSurfaceMCP]
				if len(cli) != len(mcp) {
					t.Fatalf("%s page counts differ: CLI %d, MCP %d", mode, len(cli), len(mcp))
				}
				for i := range cli {
					if err := testkit.CheckEquivalence(map[string]*core.Page{testkit.StatusSurfaceCLI: cli[i], testkit.StatusSurfaceMCP: mcp[i]}, equivEpsilon); err != nil {
						t.Fatalf("%s page %d: %v", mode, i, err)
					}
				}
				first, next := map[string]*core.Page{}, map[string]*core.Page{}
				req.K = ptr(1)
				for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
					p := servedSurfacePage(t, t.Context(), h, surface, req)
					if !p.HasMore || p.NextCursor == nil || len(p.Results) != 1 {
						t.Fatalf("%s/%s missing first page or cursor: %+v", surface, mode, p)
					}
					first[surface] = p
					next[surface] = servedSurfacePage(t, t.Context(), h, surface, testkit.SurfaceRequest{Cursor: *p.NextCursor, Caller: caller})
					if len(next[surface].Results) != 1 || !slices.Equal(testkit.EnvelopeExternalIDs(p.Results[0], extByID), testkit.EnvelopeExternalIDs(pages[surface].Results[0], extByID)) || !slices.Equal(testkit.EnvelopeExternalIDs(next[surface].Results[0], extByID), testkit.EnvelopeExternalIDs(pages[surface].Results[1], extByID)) {
						t.Fatalf("%s/%s continuation differs from complete result", surface, mode)
					}
				}
				for _, pair := range []map[string]*core.Page{first, next} {
					if err := testkit.CheckEquivalence(pair, equivEpsilon); err != nil {
						t.Fatal(err)
					}
				}
			}
			// The bridge owns a child too; close and reap it before the
			// supervisor's identity-aware teardown releases the state directory.
			if err := bridge.Session.Close(); err != nil {
				t.Fatal(err)
			}
			runSemanticOffTurnOn(t, h, sup, connector, sourcePath, text, wantBrowse, extByID)
		})
	}
}

// runSemanticOffTurnOn continues the supervised baseline on the same durable
// state. Only the JSONL deployment repeats the completed/interrupted episodes.
// No-refetch evidence combines this lifecycle's unchanged cursor/backfill/fetched
// observations and message-row hashes with a newer successful connector cycle,
// plus TestConnector_ReReadFromTheStart's restarted-connector zero-redelivery
// case (internal/ingest/jsonl/connector_test.go) and TestCycle_CatchUpAfterRestart
// (internal/connector/runner_test.go), which checks the runner passes the stored
// cursor to Fetch after restart. The source stays unchanged across turn-on, so
// its cursor fingerprint matches; Catch-Up changes no connector resume code.
func runSemanticOffTurnOn(t *testing.T, off *testkit.ServeHarness, sup *testkit.SupervisorHarness, connector bool, sourcePath, text string, wantIDs []string, extByID map[int64]string) {
	t.Helper()
	dir := off.StateDir
	s := testkit.OpenStateForInspection(t, dir)
	owner, err := ident.PosterID(testkit.ConnectorsInstanceWork, testkit.JSONLBotOne)
	if err != nil {
		t.Fatal(err)
	}
	topicCaller := testkit.CallerLiteral(owner)
	values := []string{testkit.TopicAddValueFirst}
	addTopic := func(h *testkit.ServeHarness, value string) {
		t.Helper()
		r, err := testkit.RunTopic(t.Context(), h, topicAddReq(testkit.TopicKeyPlaceholder, value), topicCaller)
		if err != nil {
			t.Fatal(err)
		}
		if err := testkit.CheckTopicEquivalence(r); err != nil {
			t.Fatal(err)
		}
		for surface, result := range r {
			requireAddResult(t, surface, result, bulkAddWant(1))
		}
	}
	if connector {
		addTopic(off, values[0])
	} else {
		openTopicTarget(t, off).refusal(t, t.Context(), topicAddReq(testkit.TopicKeyPlaceholder, values[0]), topicCaller, core.RefusalAcceptedCallerIdentityRequired)
	}
	beforeItems := testkit.ReadStartupSnapshot(t, dir, "items").Rows["items"]
	var wantTotal int64
	for _, kind := range []coretype.PendingKind{coretype.PendingEmbed, coretype.PendingChunk, coretype.PendingEditPropagate, coretype.PendingDeletePropagate} {
		counts := countWork(t, s, kind)
		wantTotal += int64(counts.Pending + counts.InProgress)
	}
	if connector {
		wantTotal += int64(len(values))
	}
	if wantTotal == 0 {
		t.Fatal("off deployment has no unfinished stored work")
	}
	var beforeIngest store.IngestState
	var beforeCycle time.Time
	ref, err := ident.ConversationRef(testkit.ConnectorsInstanceWork, testkit.JSONLChannelOne)
	if err != nil {
		t.Fatal(err)
	}
	if connector {
		beforeIngest, err = s.GetIngestState(t.Context(), ref)
		if err != nil || beforeIngest.Cursor == "" || !beforeIngest.BackfillComplete || beforeIngest.FetchedCount != int64(len(wantIDs)) {
			t.Fatalf("off ingest state: %+v, %v", beforeIngest, err)
		}
		health, err := s.GetConnectorHealth(t.Context(), testkit.ConnectorsInstanceWork)
		if err != nil {
			t.Fatal(err)
		}
		beforeCycle = health.LastSuccessfulCycleAt
	}
	// ServeHarness.Close is metadata-only for a supervised serve. Reap owns
	// the guardian, lifetime pipe and process/start-identity checks.
	sup.Reap()
	model, ok := testkit.ReadActiveModelIDFromDB(t, s)
	if !ok {
		model = fake.ModelID
	}
	llama := testkit.StartFakeLlamaServer(t)
	secrets := testkit.SecretsFixture{ConfigHome: t.TempDir(), AdminSecret: off.Secrets.AdminSecret}
	baseEnv := []string{
		config.EmbedderEnvVar + "=" + config.EmbedderTierFake,
		config.FakeConceptTablePathEnvVar + "=" + testkit.WriteFakeConceptTableJSON(t),
		config.LLMEndpointEnvVar + "=" + llama.URL,
		fake.EnvFakeModelID + "=" + model,
	}
	start := func(on bool, pause *testkit.TopicEmbedPause) *testkit.ServeHarness {
		t.Helper()
		switchValue := "off"
		if on {
			switchValue = "on"
		}
		testkit.WithSemanticSearchConfig(t, dir, switchValue, model)
		env := slices.Clone(baseEnv)
		if pause != nil {
			env = append(env, pause.Env...)
		}
		h, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: dir, Secrets: &secrets, Env: env})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	closeServe := func(h *testkit.ServeHarness) {
		t.Helper()
		if err := h.Close(); err != nil {
			t.Fatal(err)
		}
	}
	waitCycle := func(h *testkit.ServeHarness, after time.Time, n int) store.IngestState {
		t.Helper()
		var state store.IngestState
		testkit.WaitTopicCondition(t, "successful JSONL cycle after restart", func() (bool, string) {
			health, err := s.GetConnectorHealth(t.Context(), testkit.ConnectorsInstanceWork)
			if err != nil {
				t.Fatal(err)
			}
			state, err = s.GetIngestState(t.Context(), ref)
			if err != nil {
				t.Fatal(err)
			}
			var count int
			if err := s.DB().QueryRowContext(t.Context(), "SELECT count(*) FROM items").Scan(&count); err != nil {
				t.Fatal(err)
			}
			return health.State == "ok" && health.LastSuccessfulCycleAt.After(after) && count == n && state.FetchedCount == int64(n), fmt.Sprintf("health=%+v ingest=%+v count=%d\n%s", health, state, count, h.Output.String())
		})
		return state
	}
	type embedOutcome struct {
		messages, chunks int
		topics           int64
	}
	readOutcome := func() embedOutcome {
		t.Helper()
		out := embedOutcome{messages: countWork(t, s, coretype.PendingEmbed).Done}
		if err := s.DB().QueryRowContext(t.Context(), "SELECT count(*) FROM chunks").Scan(&out.chunks); err != nil {
			t.Fatal(err)
		}
		out.topics = testkit.TopicVectorCount(t, dir, model)
		return out
	}
	waitHeld := func(pause *testkit.TopicEmbedPause, before embedOutcome) availability.CatchUpProgress {
		t.Helper()
		pause.Wait(t)
		// The pause signals a later call, not the allowed call's commit.
		// Await that call's durable outcome relative to before startup;
		// it may have completed before Catch-Up captured its entry total.
		testkit.WaitTopicCondition(t, "allowed embed call durably completed under hold", func() (bool, string) {
			after := readOutcome()
			chunks := countWork(t, s, coretype.PendingChunk)
			// A chunk write precedes its work completion. These fixtures
			// need at most one new chunk per launch, so if it took the
			// allowed call, await the resulting chunk/no-op queue drain too.
			committed := after.messages > before.messages || after.topics > before.topics ||
				(after.chunks > before.chunks && chunks.Pending == 0 && chunks.InProgress == 0)
			return committed, fmt.Sprintf("before=%+v after=%+v chunk work=%+v", before, after, chunks)
		})
		var snap store.SemanticCatchUpSnapshot
		testkit.WaitTopicCondition(t, "unfinished durable Catch-Up under embed hold", func() (bool, string) {
			var err error
			snap, err = s.ReadSemanticCatchUp(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			return snap.Record.CatchUp && snap.Remaining.Total() > 0, fmt.Sprintf("%+v", snap)
		})
		return availability.CatchUpProgress{InProgress: true, Done: snap.Record.Total - snap.Remaining.Total(), Total: snap.Record.Total}
	}
	drain := func(h *testkit.ServeHarness) {
		t.Helper()
		testkit.WaitTopicCondition(t, "all message work and Catch-Up drained", func() (bool, string) {
			for _, kind := range serveWorkKinds {
				c := countWork(t, s, kind)
				if c.Pending != 0 || c.InProgress != 0 || c.Failed != 0 {
					return false, fmt.Sprintf("%s: %+v\n%s", kind, c, h.Output.String())
				}
			}
			snap, err := s.ReadSemanticCatchUp(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			return !snap.Record.CatchUp && snap.Remaining.Total() == 0, fmt.Sprintf("%+v", snap)
		})
		if connector {
			testkit.WaitTopicEmbedded(t, dir)
		}
		statuses, err := statusUntilProbesAnswer(t, t.Context(), h, placementAdmin(h.Secrets))
		if err != nil {
			t.Fatal(err)
		}
		for surface, st := range statuses {
			if st.CatchUp != nil || st.Upgrade != nil || st.SemanticSearch != nil {
				t.Fatalf("%s finished turn-on status: %+v", surface, st)
			}
		}
	}
	pause := testkit.NewTopicEmbedPause(t)
	beforeOutcome := readOutcome()
	h := start(true, pause)
	progress := waitHeld(pause, beforeOutcome)
	if progress.Total > wantTotal {
		t.Fatalf("first turn-on total %d exceeds its %d existing jobs and Topic values", progress.Total, wantTotal)
	}
	if connector {
		after := waitCycle(h, beforeCycle, len(wantIDs))
		if after.Cursor != beforeIngest.Cursor || after.BackfillComplete != beforeIngest.BackfillComplete || after.FetchedCount != beforeIngest.FetchedCount || !after.LastSuccessfulSyncAt.After(beforeIngest.LastSuccessfulSyncAt) {
			t.Fatalf("turn-on reset or failed to poll stored source: before=%+v after=%+v", beforeIngest, after)
		}
	}
	assertSemanticTurnOnProgress(t, h, progress, connector, topicCaller)
	// The one-shot CLI constructs its own fake, so its first query Embed is
	// independent of the resident worker hold. HTTP queries share that held
	// fake; compare their ranked pages only after releasing it and settling.
	for _, mode := range []string{"semantic", "hybrid"} {
		servedSurfacePage(t, t.Context(), h, testkit.StatusSurfaceCLI, testkit.SurfaceRequest{Text: text, Mode: mode, Caller: placementAdmin(h.Secrets)})
	}
	assertSemanticTurnOnProgress(t, h, progress, connector, topicCaller)
	pause.Release(t)
	drain(h)
	if got := testkit.ReadStartupSnapshot(t, dir, "items").Rows["items"]; !slices.Equal(got, beforeItems) {
		t.Fatal("turn-on changed the stored message population or contents")
	}
	assertSemanticTurnOnPopulation(t, h, text, wantIDs, extByID)
	if !connector {
		return
	}
	assertSemanticTurnOnTopics(t, h, topicCaller, values)
	retained := testkit.ReadStartupSnapshot(t, dir, "items", "chunks", "embeddings", "topic_values", "pending_work")
	// These are distinct, existing fixture messages; append preserves the
	// JSONL prefix and its cursor fingerprint across each off interval.
	var newMessages []testkit.JSONLRecord
	for _, msg := range testkit.JSONLFixture(testkit.JSONLFixtureMain).Messages() {
		if msg.Conversation == testkit.JSONLChannelOne {
			newMessages = append(newMessages, msg)
		}
	}
	newValues := [][]string{
		{testkit.TopicAddValueSecond, testkit.TopicAddValueThird},
		{testkit.TopicSemanticMeaning, testkit.TopicSemanticBoth},
		{testkit.TopicSemanticNeither, testkit.TopicSemanticFirst},
	}
	var interrupted availability.CatchUpProgress
	for episode, additions := range newValues {
		closeServe(h)
		file, err := os.OpenFile(sourcePath, os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		messages := newMessages[2*episode : 2*episode+2]
		_, writeErr := file.Write(testkit.RenderJSONLRecords(messages...))
		closeErr := file.Close()
		if writeErr != nil || closeErr != nil {
			t.Fatalf("append JSONL record: %v %v", writeErr, closeErr)
		}
		for _, msg := range messages {
			wantIDs = append(slices.Clone(wantIDs), testkit.JSONLExternalID(msg.Conversation, msg.ID))
		}
		before, err := s.GetConnectorHealth(t.Context(), testkit.ConnectorsInstanceWork)
		if err != nil {
			t.Fatal(err)
		}
		h = start(false, nil)
		offState := waitCycle(h, before.LastSuccessfulCycleAt, len(wantIDs))
		offHealth, err := s.GetConnectorHealth(t.Context(), testkit.ConnectorsInstanceWork)
		if err != nil {
			t.Fatal(err)
		}
		for _, value := range additions {
			addTopic(h, value)
			values = append(values, value)
		}
		if episode == 2 {
			snap, err := s.ReadSemanticCatchUp(t.Context())
			if err != nil || !snap.Record.LastStartOff || !snap.Record.CatchUp || snap.Record.Total != interrupted.Total {
				t.Fatalf("off interval lost interrupted episode: %+v %v", snap, err)
			}
		}
		closeServe(h)
		pause = testkit.NewTopicEmbedPause(t)
		beforeOutcome = readOutcome()
		h = start(true, pause)
		progress = waitHeld(pause, beforeOutcome)
		postOn := waitCycle(h, offHealth.LastSuccessfulCycleAt, len(wantIDs))
		if postOn.Cursor != offState.Cursor || postOn.BackfillComplete != offState.BackfillComplete || postOn.FetchedCount != offState.FetchedCount || !postOn.LastSuccessfulSyncAt.After(offState.LastSuccessfulSyncAt) {
			t.Fatalf("on episode reset or failed to poll stored source: off=%+v on=%+v", offState, postOn)
		}
		// Workers run before entry too; a freshly captured total includes
		// only the new jobs/values still outstanding at that snapshot.
		newUnits := int64(2*len(messages) + len(additions))
		if episode < 2 && progress.Total > newUnits {
			t.Fatalf("fresh episode counts old debt: %+v; only %d new units were stored", progress, newUnits)
		}
		if episode == 2 && (progress.Total <= interrupted.Total || progress.Total > interrupted.Total+newUnits || progress.Done < interrupted.Done) {
			t.Fatalf("resume lost completed credit or new off-period work: prior=%+v now=%+v", interrupted, progress)
		}
		assertSemanticTurnOnProgress(t, h, progress, true, topicCaller)
		if episode == 1 {
			// Entry may follow the fake's first successful call. A same-on
			// restart retains these caps and total, so its successful call
			// necessarily earns credit inside the existing episode. Two new
			// messages plus the Topic batch leave another call to hold.
			closeServe(h)
			previous := progress
			pause = testkit.NewTopicEmbedPause(t)
			health, err := s.GetConnectorHealth(t.Context(), testkit.ConnectorsInstanceWork)
			if err != nil {
				t.Fatal(err)
			}
			beforeOutcome = readOutcome()
			h = start(true, pause)
			progress = waitHeld(pause, beforeOutcome)
			waitCycle(h, health.LastSuccessfulCycleAt, len(wantIDs))
			if progress.Total != previous.Total || progress.Done <= previous.Done {
				t.Fatalf("same-on restart did not retain caps and earn credit: before=%+v after=%+v", previous, progress)
			}
			assertSemanticTurnOnProgress(t, h, progress, true, topicCaller)
			interrupted = progress
			// Close cancels the held Embed and joins the resident before the
			// next off start; the pause never ignores cancellation.
			continue
		}
		pause.Release(t)
		drain(h)
	}
	rows, err := s.DB().QueryContext(t.Context(), "SELECT id, external_id FROM items")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id int64
		var external string
		if err := rows.Scan(&id, &external); err != nil {
			t.Fatal(err)
		}
		extByID[id] = external
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	after := testkit.ReadStartupSnapshot(t, dir, "items", "chunks", "embeddings", "topic_values", "pending_work")
	for table, oldRows := range retained.Rows {
		for _, row := range oldRows {
			if !slices.Contains(after.Rows[table], row) {
				t.Fatalf("off/on episodes changed or removed an earlier %s row", table)
			}
		}
	}
	assertSemanticTurnOnPopulation(t, h, text, wantIDs, extByID)
	assertSemanticTurnOnTopics(t, h, topicCaller, values)
}

func assertSemanticTurnOnProgress(t *testing.T, h *testkit.ServeHarness, want availability.CatchUpProgress, connector bool, topicCaller testkit.SurfaceCaller) {
	t.Helper()
	callers := []struct {
		caller   testkit.SurfaceCaller
		decl     bridgeDeclaration
		redacted bool
	}{{placementAdmin(h.Secrets), declareNamedVar(h.Secrets.AdminSecret.Reveal()), false}}
	if connector {
		owner, err := ident.PosterID(testkit.ConnectorsInstanceWork, testkit.JSONLBotOne)
		if err != nil {
			t.Fatal(err)
		}
		callers = append(callers, struct {
			caller   testkit.SurfaceCaller
			decl     bridgeDeclaration
			redacted bool
		}{topicCaller, declareLiteral(owner), true})
	}
	for _, c := range callers {
		expected, keys := want, testkit.CatchUpProgressKeys
		line := fmt.Sprintf(testkit.StatusTableCatchUpCountsFormat, want.Done, want.Total)
		if c.redacted {
			expected = availability.CatchUpProgress{InProgress: true, CountsWithheld: true}
			keys, line = testkit.CatchUpProgressKeysRedacted, testkit.StatusTableCatchUpInProgress
		}
		statuses := map[string]availability.Status{}
		check := func(surface string, raw []byte) {
			t.Helper()
			var st availability.Status
			if err := json.Unmarshal(raw, &st); err != nil {
				t.Fatal(err)
			}
			assertJSONKeys(t, surface, raw, testkit.StatusFieldCatchUp, keys)
			if st.CatchUp == nil || *st.CatchUp != expected || st.Upgrade != nil || st.SemanticSearch != nil || st.Query != (availability.PathStatus{State: availability.StateOperational}) {
				t.Fatalf("%s held turn-on status: %+v; want %+v", surface, st, expected)
			}
			statuses[surface] = st
		}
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
				if err == nil {
					// Check count withholding on every sample, before any retry.
					var st availability.Status
					if err := json.Unmarshal(raw, &st); err != nil {
						return raw, err
					}
					if st.CatchUp != nil {
						assertJSONKeys(t, surface, raw, testkit.StatusFieldCatchUp, keys)
						if *st.CatchUp != expected {
							t.Fatalf("%s Catch-Up changed under hold: %+v; want %+v", surface, st.CatchUp, expected)
						}
					}
				}
				return raw, err
			})
			if err != nil {
				t.Fatal(err)
			}
			check(surface, raw)
		}
		// The bridge uses this direct launch's port, backend and secrets pins.
		c.decl.Env = append(slices.Clone(h.Env), c.decl.Env...)
		bridge := spawnBridgeDeclaring(t, h.StateDir, h.MCPPort, c.decl)
		raw, err := rawStatusUntilProbesAnswer(t, t.Context(), true, func() ([]byte, error) {
			result := callTool(t, bridge.Session, toolStatus, map[string]any{})
			decodeStatus(t, result)
			raw := []byte(textOf(result))
			var st availability.Status
			if err := json.Unmarshal(raw, &st); err != nil {
				return raw, err
			}
			if st.CatchUp != nil {
				assertJSONKeys(t, "stdio", raw, testkit.StatusFieldCatchUp, keys)
				if *st.CatchUp != expected {
					t.Fatalf("stdio Catch-Up changed under hold: %+v; want %+v", st.CatchUp, expected)
				}
			}
			return raw, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		check("stdio", raw)
		if err := bridge.Session.Close(); err != nil {
			t.Fatal(err)
		}
		if err := testkit.CheckStatusEquivalence(statuses); err != nil {
			t.Fatal(err)
		}
		table, err := testkit.RunCLIStatusOutputCaller(t.Context(), h, false, c.caller)
		if err != nil {
			t.Fatal(err)
		}
		var lines []string
		for _, got := range strings.Split(string(table), "\n") {
			if strings.HasPrefix(got, "catch-up:") {
				lines = append(lines, got)
			}
		}
		if !slices.Equal(lines, []string{line}) {
			t.Fatalf("Catch-Up table lines %q; want %q", lines, line)
		}
	}
}

func assertSemanticTurnOnPopulation(t *testing.T, h *testkit.ServeHarness, text string, wantIDs []string, extByID map[int64]string) {
	t.Helper()
	for _, mode := range []string{"semantic", "hybrid"} {
		chains := map[string][]*core.Page{}
		for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
			req := testkit.SurfaceRequest{Text: text, Mode: mode, K: ptr(core.MaxK), Caller: placementAdmin(h.Secrets)}
			var got []string
			seen := map[string]bool{}
			for {
				p := servedSurfacePage(t, t.Context(), h, surface, req)
				chains[surface] = append(chains[surface], p)
				for _, e := range p.Results {
					got = append(got, testkit.EnvelopeExternalIDs(e, extByID)...)
				}
				if !p.HasMore {
					if p.NextCursor != nil {
						t.Fatal("terminal semantic page has a cursor")
					}
					break
				}
				if p.NextCursor == nil || *p.NextCursor == "" || seen[*p.NextCursor] || len(p.Results) == 0 || len(chains[surface]) > len(wantIDs) {
					t.Fatalf("%s/%s invalid cursor chain", surface, mode)
				}
				seen[*p.NextCursor] = true
				req = testkit.SurfaceRequest{Cursor: *p.NextCursor, Caller: placementAdmin(h.Secrets)}
			}
			slices.Sort(got)
			if want := slices.Sorted(slices.Values(wantIDs)); !slices.Equal(got, want) {
				t.Fatalf("%s/%s final population %v; want %v", surface, mode, got, want)
			}
		}
		cli, mcp := chains[testkit.StatusSurfaceCLI], chains[testkit.StatusSurfaceMCP]
		if len(cli) != len(mcp) {
			t.Fatalf("%s final page counts differ", mode)
		}
		for i := range cli {
			if err := testkit.CheckEquivalence(map[string]*core.Page{"cli": cli[i], "mcp": mcp[i]}, equivEpsilon); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func assertSemanticTurnOnTopics(t *testing.T, h *testkit.ServeHarness, caller testkit.SurfaceCaller, values []string) {
	t.Helper()
	d := &testkit.MatrixDeployment{CLI: h, Serve: h}
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		req := tsInMode(testkit.TopicAddValueFirst, testkit.TopicModeArg(mode))
		req.Key, req.K = ptr(testkit.TopicKeyPlaceholder), testkit.TopicKArg(1)
		var chains [][]testkit.TopicResult
		for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
			pages := d.TopicPages(t, t.Context(), req, caller, len(values)+1, surface)
			var got []string
			for _, page := range pages {
				if page.Rejected() || page.Search == nil {
					t.Fatalf("%s Topic %s: %+v", surface, mode, page)
				}
				for _, hit := range page.Search.Results {
					got = append(got, hit.Value)
				}
			}
			slices.Sort(got)
			if want := slices.Sorted(slices.Values(values)); !slices.Equal(got, want) {
				t.Fatalf("%s Topic %s population %v; want %v", surface, mode, got, want)
			}
			chains = append(chains, pages)
		}
		if len(chains[0]) != len(chains[1]) {
			t.Fatal("Topic page counts differ")
		}
		for i := range chains[0] {
			if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{"cli": chains[0][i], "mcp": chains[1][i]}); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestSemanticSearchOff_RestartAndMessageQueries(t *testing.T) {
	t.Parallel()
	for _, connector := range []bool{false, true} {
		name := "open"
		if connector {
			name = "JSONL"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var dir, text, lexicalText string
			var env []string
			var caller, topicCaller testkit.SurfaceCaller
			var wantLexical [][]string
			var extByID map[int64]string
			if connector {
				d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true, QueryLog: true})
				dir, env, caller = d.StateDir, d.Env, d.Admin()
				topicCaller = d.Caller(testkit.RosterBotFresh)
				d.SeedTopics(t, testkit.TopicsConfigDefaults(), testkit.TopicOwnerSeed{Owner: testkit.RosterBotFresh.Poster, Seeds: testkit.TopicSemanticSeeds()})
				text = testkit.JSONLTokenChannelOne
				// Chunk FTS matches any query token. Each conversation folds
				// into its own chunk, so two conversations yield two pages.
				lexicalText = testkit.JSONLTokenChannelOne + " " + testkit.JSONLTokenChannelTwo
				extByID = make(map[int64]string, len(d.Items))
				for ext, it := range d.Items {
					extByID[it.ID] = ext
				}
				for _, conversation := range []string{testkit.JSONLChannelOne, testkit.JSONLChannelTwo} {
					var constituents []string
					for _, it := range d.ConversationItems(conversation) {
						constituents = append(constituents, it.ExternalID)
					}
					wantLexical = append(wantLexical, constituents)
				}
			} else {
				topicCaller = testkit.CallerLiteral(testkit.RosterBotFresh.Poster)
				loaded := loadSettled(t)
				dir = loaded.StateDir
				text = testkit.TokenBeacon
				lexicalText = testkit.TokenChunkable
				extByID = testkit.ExternalIDsByInternalID(loaded)
				wantLexical = append(wantLexical, testkit.StandupChunkConstituentsInOrder)
				for _, singleton := range testkit.StandupSingletons {
					wantLexical = append(wantLexical, []string{singleton})
				}
				env = []string{config.QueryLogEnvVar + "=on"}
			}
			assertLexical := func(label string, p *core.Page) {
				t.Helper()
				if p.HasMore || p.NextCursor != nil || len(p.Results) != len(wantLexical) {
					t.Fatalf("%s lexical population: got %+v, want constituents %v", label, p, wantLexical)
				}
				for _, want := range wantLexical {
					found := false
					for _, e := range p.Results {
						if slices.Equal(testkit.EnvelopeExternalIDs(e, extByID), want) && testkit.IsChunkEnvelope(e) == (len(want) > 1) {
							found = true
						}
					}
					if !found {
						t.Fatalf("%s lexical population missing envelope %v: %+v", label, want, p.Results)
					}
				}
			}
			start := func() *testkit.ServeHarness {
				opts := testkit.ServeOptions{StateDir: dir, Env: env}
				if !connector {
					// openTopicTarget uses the same secrets fixture as the open Topic tests.
					opts.Secrets = &testkit.SecretsFixture{}
				}
				h, err := testkit.StartServe(t, opts)
				if err != nil {
					t.Fatal(err)
				}
				return h
			}
			h := start()
			topicCursors := map[string]string{}
			if connector {
				testkit.WaitTopicEmbedded(t, dir)
				for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
					req := tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode))
					req.K = testkit.TopicKArg(1)
					results, err := testkit.RunTopic(t.Context(), h, req, topicCaller)
					if err != nil {
						t.Fatal(err)
					}
					if err := testkit.CheckTopicEquivalence(results); err != nil {
						t.Fatal(err)
					}
					for surface, r := range results {
						if r.Rejected() || r.NextCursor() == "" {
							t.Fatalf("on Topic %s/%s needs a cursor: %+v", mode, surface, r)
						}
					}
					topicCursors[mode] = results[testkit.StatusSurfaceMCP].NextCursor()
				}
			}
			ctx := t.Context()
			k := 1
			maxK := core.MaxK
			lexicalReq := testkit.SurfaceRequest{Text: lexicalText, Mode: "lexical", K: &maxK, Caller: caller}
			lexicalPages := map[string]*core.Page{}
			// Establish the exact fixture population, including named chunks,
			// before switching off; the same population must survive restart.
			for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
				p := servedSurfacePage(t, ctx, h, surface, lexicalReq)
				assertLexical("on/"+surface, p)
				lexicalPages["on/"+surface] = p
			}
			chains := map[string]map[string]*core.Page{}
			for _, mode := range []string{"semantic", "hybrid"} {
				chains[mode] = map[string]*core.Page{}
				for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
					p := loggedSurfacePage(t, ctx, h, surface, testkit.SurfaceRequest{Text: text, Mode: mode, K: &k, Caller: caller}, true, "")
					if p.NextCursor == nil || !p.HasMore || len(p.Results) != 1 {
						t.Fatalf("%s/%s needs a real unfinished chain: %+v", surface, mode, p)
					}
					chains[mode][surface] = p
				}
			}
			// An edit affects the next CLI invocation, but resident MCP retains on.
			testkit.WithSemanticSearchConfig(t, dir, "off", "")
			if connector {
				req := tsInMode(testkit.TopicSemanticQuery, nil)
				r, err := testkit.RunCLITopic(t.Context(), h, req, topicCaller)
				if err != nil {
					t.Fatal(err)
				}
				amRefusedOn(t, "CLI Topic after edit", r, core.ErrTopicSemanticSearchOff)
				for _, cursor := range topicCursors {
					continued := testkit.TopicRequest{Op: testkit.TopicOpSearch, Cursor: testkit.TopicCursorArg(cursor)}
					r, err := testkit.RunMCPTopic(t.Context(), h, continued, topicCaller)
					if err != nil || r.Rejected() || r.Search == nil || len(r.Search.Results) != 1 {
						t.Fatalf("resident on Topic continuation: %+v %v", r, err)
					}
				}
			}
			cli, err := testkit.RunCLIStatusCaller(ctx, h, caller)
			if err != nil {
				t.Fatal(err)
			}
			resident, err := testkit.RunMCPStatusCaller(ctx, h, caller)
			if err != nil {
				t.Fatal(err)
			}
			if cli.SemanticSearch == nil || resident.SemanticSearch != nil {
				t.Fatalf("config edit: CLI off=%v, resident off=%v", cli.SemanticSearch, resident.SemanticSearch)
			}
			servedSurfacePage(t, ctx, h, testkit.StatusSurfaceMCP, testkit.SurfaceRequest{Text: text, Mode: "semantic", Caller: caller})
			assertSemanticOffRefusal(t, ctx, h, testkit.StatusSurfaceCLI, testkit.SurfaceRequest{Text: text, Caller: caller}, true, "")
			if err := h.Close(); err != nil {
				t.Fatal(err)
			}
			h = start()
			if connector {
				for _, cursor := range topicCursors {
					assertTopicSemanticOff(t, h, testkit.TopicRequest{Op: testkit.TopicOpSearch, Cursor: testkit.TopicCursorArg(cursor)}, topicCaller)
				}
				// The same caller can still write and search lexically.
				add := topicAddReq(testkit.TopicKeyPlaceholder, testkit.TopicAddValueFirst)
				writes, err := testkit.RunTopic(t.Context(), h, add, topicCaller)
				if err != nil {
					t.Fatal(err)
				}
				if err := testkit.CheckTopicEquivalence(writes); err != nil {
					t.Fatal(err)
				}
				for surface, r := range writes {
					requireAddResult(t, surface, r, bulkAddWant(1))
				}
				lexical := tsIn(tsLexical(testkit.TopicAddValueFirst), testkit.TopicKeyPlaceholder)
				results, err := testkit.RunTopic(t.Context(), h, lexical, topicCaller)
				if err != nil {
					t.Fatal(err)
				}
				if err := testkit.CheckTopicEquivalence(results); err != nil {
					t.Fatal(err)
				}
				for surface, r := range results {
					tsRequireHits(t, surface, r, true, kvHits(testkit.TopicKeyPlaceholder, testkit.TopicAddValueFirst))
				}
			}
			for _, mode := range []string{"", core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
				req := tsInMode(testkit.TopicSemanticQuery, nil)
				if mode != "" {
					req.Mode = testkit.TopicModeArg(mode)
				}
				if connector {
					assertTopicSemanticOff(t, h, req, topicCaller)
				} else {
					openTopicTarget(t, h).refusal(t, t.Context(), req, topicCaller, core.RefusalAcceptedCallerIdentityRequired)
				}
			}
			if connector {
				bridge := spawnBridgeDeclaring(t, dir, h.MCPPort, declareLiteral(testkit.RosterBotFresh.Poster))
				req := tsInMode(testkit.TopicSemanticQuery, nil)
				operation, _ := testkit.TopicOperationFor(req.Op)
				bridged := callBridgeRaw(t, topicStepCtx(t), bridge.Session, operation, testkit.TopicRawArgsOf(req))
				results, err := testkit.RunTopic(t.Context(), h, req, topicCaller)
				if err != nil {
					t.Fatal(err)
				}
				results["stdio"] = bridged
				if err := testkit.CheckTopicEquivalence(results); err != nil {
					t.Fatal(err)
				}
				if !bridged.Rejected() || bridged.ErrorText != core.TopicTextSemanticSearchOff {
					t.Fatalf("stdio Topic refusal: %+v", bridged)
				}
			}
			for mode, pages := range chains {
				for surface, page := range pages {
					t.Run(mode+" cursor/"+surface, func(t *testing.T) {
						assertSemanticOffRefusal(t, ctx, h, surface, testkit.SurfaceRequest{Cursor: *page.NextCursor, Caller: caller}, true, *page.RequestID)
					})
				}
			}
			for _, mode := range []string{"browse", "lexical"} {
				req := testkit.SurfaceRequest{Mode: mode, K: &k, Caller: caller}
				if mode == "lexical" {
					req.Text = lexicalText
				}
				first, second := map[string]*core.Page{}, map[string]*core.Page{}
				for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
					p := loggedSurfacePage(t, ctx, h, surface, req, true, "")
					if p.NextCursor == nil || !p.HasMore || len(p.Results) != 1 {
						t.Fatalf("%s off %s needs continuation: %+v", surface, mode, p)
					}
					first[surface] = p
					second[surface] = loggedSurfacePage(t, ctx, h, surface, testkit.SurfaceRequest{Cursor: *p.NextCursor, Caller: caller}, true, *p.RequestID)
					if len(second[surface].Results) != 1 {
						t.Fatalf("%s off %s empty continuation", surface, mode)
					}
				}
				for _, pages := range []map[string]*core.Page{first, second} {
					if err := testkit.CheckEquivalence(pages, equivEpsilon); err != nil {
						t.Fatal(err)
					}
				}
			}
			for _, mode := range []string{"semantic", "hybrid", ""} {
				for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
					assertSemanticOffRefusal(t, ctx, h, surface, testkit.SurfaceRequest{Text: text, Mode: mode, Caller: caller}, true, "")
				}
			}
			for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
				p := servedSurfacePage(t, ctx, h, surface, lexicalReq)
				assertLexical("off/"+surface, p)
				lexicalPages["off/"+surface] = p
			}
			if err := testkit.CheckEquivalence(lexicalPages, equivEpsilon); err != nil {
				t.Fatal(err)
			}
			// Editing back to on still does not reload an off resident.
			testkit.WithSemanticSearchConfig(t, dir, "on", testkit.TopicCurrentModel(t, dir))
			if connector {
				req := tsInMode(testkit.TopicSemanticQuery, nil)
				resident, err := testkit.RunMCPTopic(t.Context(), h, req, topicCaller)
				if err != nil || !resident.Rejected() || resident.ErrorText != core.TopicTextSemanticSearchOff {
					t.Fatalf("off resident Topic after on edit: %+v %v", resident, err)
				}
				cli, err := testkit.RunCLITopic(t.Context(), h, req, topicCaller)
				if err != nil || cli.Rejected() || cli.Search == nil || len(cli.Search.Results) == 0 {
					t.Fatalf("on CLI Topic after edit: %+v %v", cli, err)
				}
			}
			assertSemanticOffRefusal(t, ctx, h, testkit.StatusSurfaceMCP, testkit.SurfaceRequest{Text: text, Caller: caller}, true, "")
		})
	}
}

func TestSemanticSearchOff_FreshConnectorIngest(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testkit.WithSemanticSearchConfig(t, dir, "off", "")
	// No store or corpus loader runs before serve. Its first cycle is the
	// only producer of these messages; later cycles are kept outside the reads.
	writeSemanticOffConnectorConfig(t, dir)
	h, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir: dir,
		Secrets:  &testkit.SecretsFixture{},
		Env:      []string{config.EmbedderEnvVar + "=invalid-tier"},
	})
	if err != nil {
		t.Fatal(err)
	}
	waitSemanticOffConnector(t, h)
	s := testkit.OpenStateForInspection(t, dir)
	var storedID int64
	if err := s.DB().QueryRowContext(t.Context(), "SELECT id FROM items WHERE external_id = ?", testkit.JSONLExternalID(testkit.JSONLChannelOne, testkit.JSONLMsgShrinkKept)).Scan(&storedID); err != nil {
		t.Fatal(err)
	}
	pages := map[string]*core.Page{}
	for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
		pages[surface] = servedSurfacePage(t, t.Context(), h, surface, testkit.SurfaceRequest{Text: testkit.JSONLTokenChannelOne, Mode: "lexical"})
		found := false
		for _, e := range pages[surface].Results {
			if len(e.Constituents) != 1 {
				t.Fatalf("fresh off deployment created a chunk: %+v", e)
			}
			for _, c := range e.Constituents {
				found = found || c.ItemID == storedID
			}
		}
		if !found {
			t.Fatalf("%s did not find connector-ingested message", surface)
		}
	}
	if err := testkit.CheckEquivalence(pages, equivEpsilon); err != nil {
		t.Fatal(err)
	}
	statuses, err := statusUntilProbesAnswer(t, t.Context(), h, testkit.SurfaceCaller{})
	if err != nil {
		t.Fatal(err)
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatal(err)
	}
	for surface, st := range statuses {
		if st.Ingest != (availability.PathStatus{State: availability.StateOperational}) || st.SemanticSearch == nil || st.SemanticSearch.Reason != availability.ReasonSemanticSearchOff || !slices.Equal(st.QueryModesServed, testkit.StatusQueryModesServedOff) {
			t.Fatalf("%s fresh off status: %+v", surface, st)
		}
	}
}

// Both fresh deployments use the same files and observable completion rule;
// neither waits for embedding or chunk work while semantic search is off.
func writeSemanticOffConnectorConfig(t *testing.T, dir string) string {
	t.Helper()
	path := testkit.WriteJSONLSource(t, testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureShrinkBefore))
	const cycle = time.Hour
	testkit.ConfigPairFixture{
		Connectors: testkit.ConnectorsSingleCycle(path, cycle),
		Visibility: testkit.VisibilityPresent("semantic-off-cycle", testkit.VisibilitySpec{
			Enforce: testkit.JSONLBool(false), MembershipMaxAge: (2 * cycle).String(),
		}),
	}.Write(t, dir)
	return path
}

func waitSemanticOffConnector(t *testing.T, h *testkit.ServeHarness) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testkit.ProbeBackstopTimeout)
	defer cancel()
	s := testkit.OpenStateForInspection(t, h.StateDir)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var n int
		if err := s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM items").Scan(&n); err != nil {
			t.Fatal(err)
		}
		st, err := testkit.RunMCPStatusCaller(ctx, h, placementAdmin(h.Secrets))
		if err != nil {
			t.Fatal(err)
		}
		if n == len(testkit.JSONLFixture(testkit.JSONLFixtureShrinkBefore).Messages()) && len(st.Connectors) == 1 && st.Connectors[0].State == "ok" && st.Connectors[0].LastSuccessfulCycleAt != nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("connector did not commit its first off cycle: count=%d status=%+v", n, st.Connectors)
		case <-ticker.C:
		}
	}
}

func assertTopicSemanticOff(t *testing.T, h *testkit.ServeHarness, req testkit.TopicRequest, caller testkit.SurfaceCaller) {
	t.Helper()
	results, err := testkit.RunTopic(t.Context(), h, req, caller)
	if err != nil {
		t.Fatal(err)
	}
	if err := testkit.CheckTopicEquivalence(results); err != nil {
		t.Fatal(err)
	}
	for surface, r := range results {
		amRefusedOn(t, surface+" Topic off", r, core.ErrTopicSemanticSearchOff)
	}
}
