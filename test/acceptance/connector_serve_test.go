package acceptance

// Serve runs every enabled connector instance, and status reports
// their health (serve wiring).
// With semantic search off, inserts and propagated edits/deletes still land,
// leaving embed/chunk work durable without any sidecar requests.
//
// Covered here, through a real serve over two copies of the JSONL main
// fixture (instances ConnectorsInstanceWork and ConnectorsInstanceHome)
// and a third, disabled instance (ConnectorsInstanceDisabled) with its
// own copy:
//
//   - both enabled instances reach ok with a last successful cycle,
//     and their items are stored with source set to the instance (read
//     through the store, since message reads are refused), as are
//     their posters and each conversation's current members;
//   - the disabled instance has no items, posters, memberships or
//     health row, and no status entry;
//   - the ingest path is operational once the instances are ok, with no
//     "no ingest source configured" (a configured instance is an ingest
//     source);
//   - serve logs no line about Slack: the legacy Socket Mode tail and
//     its slackdump cold-start backfill, whose "slack cold-start backfill
//     skipped" line every start used to log, are gone;
//   - CLI and MCP status agree field for field, show the enforced mode
//     and the per-instance health, and neither JSON nor table output
//     holds a fixture conversation ID, name or token;
//   - at a 1s cycle_interval, a record appended after a cycle is
//     ingested on a following cycle;
//   - an instance whose source file goes missing reports
//     source_unavailable, keeping its last successful cycle, while the
//     other stays ok.
//
// Status parity is read at a quiescent point: the first serve runs the
// default 2m cycle_interval, so after both instances' first successful
// cycle no cycle completes before the two reads. The fast-cycle checks
// then restart serve with ConnectorsServeCycleInterval. Every wait is
// bounded polling on status or the store.
//
// Not covered here: the demo flow (connector_deployment_demo_test.go),
// refusals (connector_deployment_refusal_test.go,
// connector_config_refusal_test.go), the aggregation rules and the
// status shape (internal/availability, cmd/recall), and the scheduler's
// isolation and restart (internal/serve).

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

func TestConnectorServe_SemanticOffKeepsInsertAndEditWork(t *testing.T) {
	t.Parallel()
	var inserts, changes []testkit.JSONLRecord
	for _, r := range testkit.JSONLMainRecords {
		if r.Kind == jsonl.KindEdit || r.Kind == jsonl.KindDelete {
			changes = append(changes, r)
		} else {
			inserts = append(inserts, r)
		}
	}
	path := testkit.WriteJSONLSource(t, testkit.RenderJSONLFile(inserts...))
	dir := t.TempDir()
	testkit.WithSemanticSearchConfig(t, dir, "off", "")
	tei, llama := testkit.StartFakeTEIServer(t), testkit.StartFakeLlamaServer(t)
	srv, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:   dir,
		Env:        []string{config.EmbedderEnvVar + "=" + config.EmbedderTierTEI, config.TEIEndpointEnvVar + "=" + tei.URL, config.LLMEndpointEnvVar + "=" + llama.URL},
		Connectors: ptr(testkit.ConnectorsSingleCycle(path, testkit.ConnectorsServeCycleInterval)),
		Visibility: ptr(testkit.VisibilityEmpty()),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	instance := testkit.ConnectorsInstanceWork
	wantIDs := mainFixtureStoredIDs()
	deleted := testkit.JSONLExternalID(testkit.JSONLChannelOne, testkit.JSONLMsgDeleted)
	beforeIDs := slices.Clone(wantIDs)
	beforeIDs = append(beforeIDs, deleted)
	slices.Sort(beforeIDs)
	waitInstanceItems(t, ctx, dir, instance, func(ids []string) bool { return reflect.DeepEqual(ids, beforeIDs) }, "initial inserts")
	s, err := store.OpenReadOnly(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	count := func(kind coretype.PendingKind) store.PendingCounts {
		t.Helper()
		n, err := s.CountPending(ctx, kind)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	// Each insert queues one embed and one chunk job. JSONLMsgThreadRoot
	// precedes JSONLMsgThreadReply, whose late-root re-key adds one chunk
	// job and no embed job (ingester-chunk-worker.md, "Thread keys").
	insertWork := []struct {
		kind    coretype.PendingKind
		pending int
	}{
		{coretype.PendingEmbed, len(beforeIDs)},
		{coretype.PendingChunk, len(beforeIDs) + 1},
	}
	for _, want := range insertWork {
		if got := count(want.kind); got != (store.PendingCounts{Pending: want.pending}) {
			t.Fatalf("insert %s=%+v; want %d pending", want.kind, got, want.pending)
		}
	}
	// Appending the fixture's edit separately exposes its one additional
	// embed job and one additional chunk job from PropagateEdit.
	for _, r := range changes {
		if r.Kind == jsonl.KindEdit {
			testkit.AppendJSONLSource(t, path, r)
		}
	}
	editID := testkit.JSONLExternalID(testkit.JSONLChannelOne, testkit.JSONLMsgEdited)
	testkit.WaitTopicCondition(t, "served edit propagation", func() (bool, string) {
		it, err := s.LookupItemByExternalID(ctx, instance, editID)
		if err != nil {
			t.Fatal(err)
		}
		return it.Text == testkit.JSONLTextEditedFinal && count(coretype.PendingEditPropagate).Done == 1, it.Text
	})
	for _, want := range insertWork {
		if got := count(want.kind); got != (store.PendingCounts{Pending: want.pending + 1}) {
			t.Fatalf("edit %s=%+v; want %d pending", want.kind, got, want.pending+1)
		}
	}
	for _, r := range changes {
		if r.Kind == jsonl.KindDelete {
			testkit.AppendJSONLSource(t, path, r)
		}
	}
	waitInstanceItems(t, ctx, dir, instance, func(ids []string) bool { return reflect.DeepEqual(ids, wantIDs) }, "delete propagation")
	testkit.WaitTopicCondition(t, "delete queue completion", func() (bool, string) {
		n := count(coretype.PendingDeletePropagate)
		return n == (store.PendingCounts{Done: 1}), fmt.Sprint(n)
	})
	semanticOffResidentCalls(t, srv)
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.LookupItemByExternalID(ctx, instance, deleted); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("deleted item remains: %v", err)
	}
	// PropagateDelete adds a chunk job only for survivors of a dissolved
	// chunk. No chunks were built while off, so both counts stay unchanged.
	for _, want := range insertWork {
		if got := count(want.kind); got != (store.PendingCounts{Pending: want.pending + 1}) {
			t.Errorf("work not durable at shutdown: %s=%+v; want %d pending", want.kind, got, want.pending+1)
		}
	}
	if tei.Requests() != 0 || llama.Requests() != 0 {
		t.Fatalf("connector off requests: TEI=%d LLM=%d", tei.Requests(), llama.Requests())
	}
}

const (
	// connectorServeTimeout bounds one connector serve test.
	connectorServeTimeout = 3 * time.Minute

	// connectorWaitTimeout bounds one wait for a status or store state.
	connectorWaitTimeout = 45 * time.Second

	// slackCycleWaitTimeout covers a real client's creation wait and a
	// generous margin for its cycle, persistence and status polling.
	// Ordinary JSONL waits retain connectorWaitTimeout.
	slackCycleWaitTimeout = slackconn.RateWindow + 2*time.Minute

	// connectorPollInterval is the pause between two polls.
	connectorPollInterval = 100 * time.Millisecond
)

// connectorServeEnv is the env of a connector serve and its CLI calls:
// the chunker probe and chunk worker point at a fake llama-server. The
// embedder is the harness's fake tier.
//
// It also resolves the harness's shared serve env, whose first call in
// a process waits on a cross-process build lock (see
// runServeExpectingExit), so a caller that takes the env before
// starting its deadline keeps that wait out of the deadline.
func connectorServeEnv(t *testing.T) []string {
	t.Helper()
	_ = serveEnv()
	llama := testkit.StartFakeLlamaServer(t)
	return []string{config.LLMEndpointEnvVar + "=" + llama.URL}
}

// TestConnectorServe_RunsEveryEnabledInstance runs the multi-instance
// file first at the default cycle interval (health, items, ingest path,
// parity), then at 1s (an append, a missing source).
func TestConnectorServe_RunsEveryEnabledInstance(t *testing.T) {
	t.Parallel()
	env := connectorServeEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), connectorServeTimeout)
	defer cancel()

	mainBytes := testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMain)
	workPath := testkit.WriteJSONLSource(t, mainBytes)
	homePath := testkit.WriteJSONLSource(t, mainBytes)
	disabledPath := testkit.WriteJSONLSource(t, mainBytes)
	stateDir := t.TempDir()

	srv, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:   stateDir,
		Env:        env,
		Connectors: ptr(testkit.ConnectorsMulti(workPath, homePath, disabledPath)),
		Visibility: ptr(testkit.VisibilityEmpty()),
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	bothOK := map[string]string{
		testkit.ConnectorsInstanceWork: testkit.ConnectorStateOK,
		testkit.ConnectorsInstanceHome: testkit.ConnectorStateOK,
	}
	waitConnectorStates(t, ctx, srv, bothOK)

	// The quiescent read: the next cycle is a full cycle_interval away.
	// The real serve and CLI keep serve's probe deadline, so status is
	// read again while a probe shows its timeout result, which would put
	// a timeout reason on the ingest path or leave out the connector
	// block (status_probe_deadline_test.go).
	statuses, err := statusUntilProbesAnswer(t, ctx, srv, testkit.SurfaceCaller{}, connectorBlockMissing)
	if err != nil {
		t.Fatalf("cross-surface status: %v\n--- serve output ---\n%s", err, srv.Output.String())
	}
	st := statuses[testkit.StatusSurfaceCLI]
	firstCycle := map[string]time.Time{}

	t.Run("every enabled instance is ok and the disabled one is not shown", func(t *testing.T) {
		assertConnectorEntries(t, st, bothOK)
		for _, c := range st.Connectors {
			if c.LastSuccessfulCycleAt == nil {
				t.Errorf("instance %q has no last successful cycle", c.Name)
				continue
			}
			firstCycle[c.Name] = *c.LastSuccessfulCycleAt
		}
	})

	t.Run("status shows the mode and the ingest path is operational", func(t *testing.T) {
		if st.Mode.String() != testkit.StatusModeEnforced {
			t.Errorf("mode = %q; want %q", st.Mode, testkit.StatusModeEnforced)
		}
		if st.Ingest.State != availability.StateOperational || st.Ingest.Reason != "" {
			t.Errorf("ingest = %+v; want operational with no reason (not %q)", st.Ingest, availability.ReasonNoIngestSource)
		}
	})

	t.Run("serve logs no legacy Slack line", func(t *testing.T) {
		for i, line := range strings.Split(srv.Output.String(), "\n") {
			if strings.Contains(strings.ToLower(line), "slack") {
				t.Errorf("serve output line %d mentions Slack, from the removed legacy path: %q", i+1, line)
			}
		}
	})

	t.Run("status output holds no conversation identity", func(t *testing.T) {
		assertNoConversationIdentity(t, ctx, srv)
	})

	t.Run("items are stored under each enabled instance", func(t *testing.T) {
		want := mainFixtureStoredIDs()
		for _, inst := range []string{testkit.ConnectorsInstanceWork, testkit.ConnectorsInstanceHome} {
			waitInstanceItems(t, ctx, stateDir, inst, func(got []string) bool { return reflect.DeepEqual(got, want) },
				"the main fixture's messages, the deleted one propagated away")
		}
	})

	t.Run("posters and memberships are stored under each enabled instance only", func(t *testing.T) {
		s := openStore(t, stateDir)
		defer func() { _ = s.Close() }()
		var wantPosters []string
		for _, p := range testkit.JSONLExpectedPosters {
			wantPosters = append(wantPosters, p.ID)
		}
		sort.Strings(wantPosters)
		for _, inst := range []string{testkit.ConnectorsInstanceWork, testkit.ConnectorsInstanceHome} {
			if got := instancePosters(t, ctx, s, inst); !reflect.DeepEqual(got, wantPosters) {
				t.Errorf("instance %q posters = %v; want %v", inst, got, wantPosters)
			}
			for _, conv := range testkit.JSONLExpectedConversations {
				want := slices.Sorted(slices.Values(conv.Members))
				if got := currentMembers(t, ctx, s, inst, conv.ID); !reflect.DeepEqual(got, want) {
					t.Errorf("instance %q conversation %q current members = %v; want %v", inst, conv.ID, got, want)
				}
			}
		}
		disabled := testkit.ConnectorsInstanceDisabled
		if got := instancePosters(t, ctx, s, disabled); len(got) != 0 {
			t.Errorf("disabled instance %q holds posters %v; want none", disabled, got)
		}
		for _, conv := range testkit.JSONLExpectedConversations {
			if got := currentMembers(t, ctx, s, disabled, conv.ID); len(got) != 0 {
				t.Errorf("disabled instance %q conversation %q holds members %v; want none", disabled, conv.ID, got)
			}
		}
	})

	if err := srv.Close(); err != nil {
		t.Fatalf("stop serve: %v", err)
	}
	srv, err = testkit.StartServe(t, testkit.ServeOptions{
		StateDir: stateDir,
		Env:      env,
		Connectors: ptr(testkit.ConnectorsMultiCycle(workPath, homePath, disabledPath,
			testkit.ConnectorsServeCycleInterval)),
		Visibility: ptr(testkit.VisibilityEmpty()),
	})
	if err != nil {
		t.Fatalf("testkit.StartServe (1s cycle): %v", err)
	}

	t.Run("a record appended after a cycle is ingested on a following cycle", func(t *testing.T) {
		// A cycle of this serve has completed once work's last
		// successful cycle (to the second) passes the first serve's.
		waitConnectors(t, ctx, srv, "a cycle of the restarted serve", func(st availability.Status) bool {
			c, ok := connectorEntry(st, testkit.ConnectorsInstanceWork)
			return ok && c.State == testkit.ConnectorStateOK && c.LastSuccessfulCycleAt != nil &&
				c.LastSuccessfulCycleAt.After(firstCycle[testkit.ConnectorsInstanceWork])
		})
		testkit.AppendJSONLSource(t, workPath, testkit.JSONLScriptLateRootReply.Records...)
		reply := testkit.JSONLExternalID(testkit.JSONLChannelOne, testkit.JSONLMsgLateRootReply)
		waitInstanceItems(t, ctx, stateDir, testkit.ConnectorsInstanceWork,
			func(got []string) bool { return slices.Contains(got, reply) }, "the appended reply")
		s := openStore(t, stateDir)
		defer func() { _ = s.Close() }()
		if got := instanceExternalIDs(t, ctx, s, testkit.ConnectorsInstanceHome); slices.Contains(got, reply) {
			t.Errorf("instance %q holds the reply appended to %q's source only", testkit.ConnectorsInstanceHome, testkit.ConnectorsInstanceWork)
		}
	})

	t.Run("a missing source is source_unavailable while the other instance stays ok", func(t *testing.T) {
		if err := os.Remove(homePath); err != nil {
			t.Fatalf("remove %s source: %v", testkit.ConnectorsInstanceHome, err)
		}
		st := waitConnectorStates(t, ctx, srv, map[string]string{
			testkit.ConnectorsInstanceWork: testkit.ConnectorStateOK,
			testkit.ConnectorsInstanceHome: string(ingest.ClassSourceUnavailable),
		})
		home, _ := connectorEntry(st, testkit.ConnectorsInstanceHome)
		if home.LastSuccessfulCycleAt == nil || home.Line != 0 {
			t.Errorf("instance %q = %+v; want its last successful cycle kept and no line", home.Name, home)
		}
	})

	t.Run("the disabled instance never cycled", func(t *testing.T) {
		s := openStore(t, stateDir)
		defer func() { _ = s.Close() }()
		if got := instanceExternalIDs(t, ctx, s, testkit.ConnectorsInstanceDisabled); len(got) != 0 {
			t.Errorf("disabled instance %q holds %d items; want none", testkit.ConnectorsInstanceDisabled, len(got))
		}
		rows, err := s.ListConnectorHealth(ctx)
		if err != nil {
			t.Fatalf("store.ListConnectorHealth: %v", err)
		}
		for _, r := range rows {
			if r.Instance == testkit.ConnectorsInstanceDisabled {
				t.Errorf("disabled instance %q has a health row: %+v", r.Instance, r)
			}
		}
	})
}

// mainFixtureStoredIDs returns the external IDs the main fixture leaves
// stored once its delete has propagated, sorted.
func mainFixtureStoredIDs() []string {
	var out []string
	for _, it := range testkit.JSONLExpectedItems {
		if it.ID != testkit.JSONLMsgDeleted {
			out = append(out, testkit.JSONLExternalID(it.Conversation, it.ID))
		}
	}
	sort.Strings(out)
	return out
}

// assertNoConversationIdentity fetches the CLI JSON, CLI table and MCP
// status outputs and fails if any holds a JSONL fixture conversation or
// poster ID, a name, a token or the message-ID prefix.
func assertNoConversationIdentity(t *testing.T, ctx context.Context, h *testkit.ServeHarness) {
	t.Helper()
	outputs := map[string]string{}
	for _, asJSON := range []bool{true, false} {
		out, err := testkit.RunCLIStatusOutput(ctx, h, asJSON)
		if err != nil {
			t.Fatalf("recall status (json=%v): %v", asJSON, err)
		}
		if asJSON {
			outputs["cli json"] = string(out)
		} else {
			outputs["cli table"] = string(out)
		}
	}
	mcpText, err := testkit.RunMCPStatusText(ctx, h)
	if err != nil {
		t.Fatalf("recall_status: %v", err)
	}
	outputs["mcp"] = mcpText
	for surface, out := range outputs {
		for _, lit := range append(append([]string(nil), testkit.AllJSONLIDLiterals...), testkit.AllJSONLTextLiterals...) {
			if strings.Contains(out, lit) {
				t.Errorf("%s status output holds fixture identity %q:\n%s", surface, lit, out)
			}
		}
	}
}

// waitConnectors polls CLI status until ok(status) holds, and returns
// that status. It fails t after connectorWaitTimeout.
func waitConnectors(t *testing.T, ctx context.Context, h *testkit.ServeHarness, what string, ok func(availability.Status) bool) availability.Status {
	t.Helper()
	deadline := time.Now().Add(connectorWaitTimeout)
	var last availability.Status
	var lastErr error
	for {
		last, lastErr = testkit.RunCLIStatus(ctx, h)
		if lastErr == nil && ok(last) {
			return last
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			t.Fatalf("waiting for %s: not reached within %s; last status %+v (err %v)\n--- serve output ---\n%s",
				what, connectorWaitTimeout, last, lastErr, h.Output.String())
		}
		time.Sleep(connectorPollInterval)
	}
}

// waitConnectorStates waits until status lists exactly the instances of
// want, each in its wanted state.
func waitConnectorStates(t *testing.T, ctx context.Context, h *testkit.ServeHarness, want map[string]string) availability.Status {
	t.Helper()
	return waitConnectors(t, ctx, h, fmt.Sprint("connector states ", want), func(st availability.Status) bool {
		return reflect.DeepEqual(connectorStates(st), want)
	})
}

// assertConnectorEntries fails unless st lists exactly the instances of
// want, sorted by name, each in its wanted state with a last successful
// cycle.
func assertConnectorEntries(t *testing.T, st availability.Status, want map[string]string) {
	t.Helper()
	if got := connectorStates(st); !reflect.DeepEqual(got, want) {
		t.Errorf("connector states = %v; want %v", got, want)
	}
	if !sort.SliceIsSorted(st.Connectors, func(i, j int) bool { return st.Connectors[i].Name < st.Connectors[j].Name }) {
		t.Errorf("connector entries not sorted by name: %+v", st.Connectors)
	}
}

// connectorStates maps each status entry's name to its state.
func connectorStates(st availability.Status) map[string]string {
	out := map[string]string{}
	for _, c := range st.Connectors {
		out[c.Name] = c.State
	}
	return out
}

// connectorEntry returns the status entry of instance name.
func connectorEntry(st availability.Status, name string) (availability.ConnectorStatus, bool) {
	for _, c := range st.Connectors {
		if c.Name == name {
			return c, true
		}
	}
	return availability.ConnectorStatus{}, false
}

// waitInstanceItems polls the store until the sorted external IDs of
// instance's items satisfy ok. It fails t after connectorWaitTimeout.
func waitInstanceItems(t *testing.T, ctx context.Context, stateDir, instance string, ok func([]string) bool, what string) {
	t.Helper()
	s := openStore(t, stateDir)
	defer func() { _ = s.Close() }()
	deadline := time.Now().Add(connectorWaitTimeout)
	for {
		got := instanceExternalIDs(t, ctx, s, instance)
		if ok(got) {
			return
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			t.Fatalf("instance %q items: %s not reached within %s; last %v", instance, what, connectorWaitTimeout, got)
		}
		time.Sleep(connectorPollInterval)
	}
}

// instanceExternalIDs returns the sorted external IDs of the items
// stored with source instance, read through the store.
func instanceExternalIDs(t *testing.T, ctx context.Context, s *store.Store, instance string) []string {
	t.Helper()
	items, err := s.ListItems(ctx, store.ListFilter{Source: instance})
	if err != nil {
		t.Fatalf("store.ListItems: %v", err)
	}
	out := make([]string, 0, len(items))
	for _, it := range items {
		out = append(out, it.ExternalID)
	}
	sort.Strings(out)
	return out
}

// instancePosters returns the native IDs of instance's posters, sorted,
// read through the store. It fails t on an ID outside the instance.
func instancePosters(t *testing.T, ctx context.Context, s *store.Store, instance string) []string {
	t.Helper()
	ids, err := s.ListPosterIDs(ctx, instance)
	if err != nil {
		t.Fatalf("store.ListPosterIDs: %v", err)
	}
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		ref, err := ident.ParsePosterID(id)
		if err != nil || ref.Instance != instance {
			t.Fatalf("instance %q poster ID %q is not under the instance (err %v)", instance, id, err)
		}
		out = append(out, ref.Native)
	}
	sort.Strings(out)
	return out
}

// currentMembers returns the native IDs of the current members of
// instance's conversation conversationID, sorted, read through the
// store. It fails t on a row outside the instance.
func currentMembers(t *testing.T, ctx context.Context, s *store.Store, instance, conversationID string) []string {
	t.Helper()
	ref, err := ident.ConversationRef(instance, conversationID)
	if err != nil {
		t.Fatalf("ident.ConversationRef(%q, %q): %v", instance, conversationID, err)
	}
	ms, err := s.ListConversationMemberships(ctx, ref)
	if err != nil {
		t.Fatalf("store.ListConversationMemberships: %v", err)
	}
	var out []string
	for _, m := range ms {
		poster, err := ident.ParsePosterID(m.PosterID)
		if err != nil || m.Instance != instance || poster.Instance != instance {
			t.Fatalf("instance %q membership %+v is not under the instance (err %v)", instance, m, err)
		}
		if m.IsCurrent {
			out = append(out, poster.Native)
		}
	}
	sort.Strings(out)
	return out
}

// openStore opens the store of stateDir, beside the running serve; the
// caller closes it.
func openStore(t *testing.T, stateDir string) *store.Store {
	t.Helper()
	s, err := store.Open(stateDir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	return s
}
