//go:build release

package acceptance

// Topics release-tier tests.
//
// Topic behaviour pinned against the real sidecars `make release-validate`
// names, never run by the untagged suite. Each test names the
// verified behaviour it pins; sizes, limits and endpoints come from
// testkit, never from literals here.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/tei"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/proctmp"
)

// Freshness uses the full seven-owner backlog in two deliberately separate
// windows. These real-backend measurements run only with the release tier.
func TestTopicsRelease_NewValueFreshness(t *testing.T) {
	for _, backfill := range []bool{false, true} {
		name, bound := "no message work", testkit.TopicReleaseFreshnessIdle
		if backfill {
			name, bound = "during message backfill", testkit.TopicReleaseFreshnessBackfill
		}
		t.Run(name, func(t *testing.T) {
			opts, admin := testkit.TopicReleaseDeployment(t)
			gatePath := embedGateLogPath(t)
			txPath := filepath.Join(t.TempDir(), store.TopicTxLogEnvVar)
			t.Cleanup(func() { trCheckTx(t, txPath) })
			opts.ExtraEnv = []string{embedgate.EnvLog + "=" + gatePath, store.TopicTxLogEnvVar + "=" + txPath}
			if backfill {
				prepare := opts.BeforeStart
				opts.BeforeStart = func(tb testing.TB, dir string) { prepare(tb, dir); testkit.SeedTopicReleaseMessageBackfill(tb, dir) }
			}
			h, err := testkit.StartReleaseServe(t, opts)
			if err != nil {
				t.Fatal(err)
			}
			insp := testkit.OpenStateForInspection(t, h.StateDir)
			if backfill {
				waitEmbedGateLog(t, h.ServeHarness, gatePath, "backfill message admission", func(rec testkit.GateRecord) bool {
					for _, b := range rec.Batches {
						if b.Kind == embedgate.KindMessage {
							return true
						}
					}
					return false
				})
			} else {
				// No message queue exists in a fresh connector deployment, but
				// observe the queue before starting the measured workload.
				for _, kind := range serveWorkKinds {
					c := countWork(t, insp, kind)
					if c.Pending != 0 || c.InProgress != 0 {
						t.Fatalf("message work before idle freshness: %s %+v", kind, c)
					}
				}
			}
			for _, req := range testkit.TopicReleaseBacklog(testkit.TopicReleaseBacklogSize - testkit.TopicEmbedSingle) {
				if len(req.Values) == 0 {
					continue
				}
				out, err := testkit.RunMCPTopic(t.Context(), h.ServeHarness, req, admin)
				if err != nil || out.Rejected() {
					t.Fatalf("backlog add: %v %s", err, out.ErrorText)
				}
			}
			owner, key, value := testkit.TopicReleaseOwners()[0], testkit.TopicReleaseKey(0), testkit.TopicReleaseValue(testkit.TopicReleaseBacklogSize)
			req := topicAddReq(key, value)
			req.Owner = testkit.TopicOwnerArg(owner)
			out, err := testkit.RunCLITopic(t.Context(), h.ServeHarness, req, admin)
			added := time.Now()
			if err != nil || out.Rejected() {
				t.Fatalf("measured add: %v %s", err, out.ErrorText)
			}
			elapsed := testkit.TopicTimeToSearchable(t, h.ServeHarness, owner, key, value, added, bound)
			found := added.Add(elapsed)
			if elapsed > bound {
				t.Fatalf("freshness %s exceeds %s", elapsed, bound)
			}
			if backfill {
				c := countWork(t, insp, coretype.PendingEmbed)
				if c.Pending+c.InProgress == 0 {
					t.Fatal("message backfill finished before measured value became searchable")
				}
				// Await a completion after the search; this closes the log's
				// observation window without waiting for the backfill to drain.
				waitEmbedGateLog(t, h.ServeHarness, gatePath, "message admission after searchable observation", func(rec testkit.GateRecord) bool {
					for _, b := range rec.Batches {
						if b.Kind == embedgate.KindMessage && !b.Admitted.Before(found) {
							return true
						}
					}
					return false
				})
			}
			if err := h.Close(); err != nil {
				t.Fatal(err)
			}
			rec, err := testkit.ReadGateLogFile(gatePath)
			if err != nil {
				t.Fatal(err)
			}
			testkit.CheckGate(t, rec, testkit.GateTopicChecks...)
			testkit.CheckGate(t, rec, testkit.GateTopicInputViolations)
			messages, before, after := 0, false, false
			for _, b := range rec.Batches {
				if b.Kind != embedgate.KindMessage {
					continue
				}
				before = before || !b.Admitted.After(added)
				after = after || !b.Admitted.Before(found)
				if !b.Completed.Before(added) && !b.Reached.After(found) {
					messages++
				}
			}
			if backfill {
				if messages == 0 || !before || !after {
					t.Fatalf("backfill did not span the complete freshness window: %s", embedGateLogSummary(rec))
				}
			} else {
				for _, stretch := range rec.Stretches {
					if !stretch.Start.After(found) && (stretch.Open() || !stretch.End.Before(added)) {
						t.Fatalf("message stretch appeared in idle freshness window: %+v", stretch)
					}
				}
				if messages != 0 {
					t.Fatalf("message batch appeared in idle freshness window: %s", embedGateLogSummary(rec))
				}
			}
			t.Logf("Topic freshness (%s): %s; gate: %s", name, elapsed, embedGateLogSummary(rec))
		})
	}
}

// The query names only the display key. Every target value precedes every
// unrelated control value after actual resident-worker embedding.
func TestTopicsRelease_DisplayKeySemanticRanking(t *testing.T) {
	opts, admin := testkit.TopicReleaseDeployment(t)
	gatePath := embedGateLogPath(t)
	txPath := filepath.Join(t.TempDir(), store.TopicTxLogEnvVar)
	t.Cleanup(func() { trCheckTx(t, txPath) })
	opts.ExtraEnv = []string{embedgate.EnvLog + "=" + gatePath, store.TopicTxLogEnvVar + "=" + txPath}
	h, err := testkit.StartReleaseServe(t, opts)
	if err != nil {
		t.Fatal(err)
	}
	f := testkit.TopicReleaseDisplayRanking()
	owner := testkit.TopicReleaseOwners()[0]
	adds := map[string]testkit.TopicResult{}
	for i, surface := range pgSurfaces {
		key, values := f.Key, f.Values
		if i != 0 {
			key, values = f.ControlKey, f.Controls
		}
		req := topicAddReq(key, values...)
		req.Owner = testkit.TopicOwnerArg(owner)
		if surface == testkit.StatusSurfaceCLI {
			adds[surface], err = testkit.RunCLITopic(t.Context(), h.ServeHarness, req, admin)
		} else {
			adds[surface], err = testkit.RunMCPTopic(t.Context(), h.ServeHarness, req, admin)
		}
		if err != nil || adds[surface].Rejected() {
			t.Fatalf("ranking add: %v %s", err, adds[surface].ErrorText)
		}
	}
	if err := testkit.CheckTopicEquivalence(adds); err != nil {
		t.Fatal(err)
	}
	testkit.WaitTopicEmbedded(t, h.StateDir)
	statuses, err := statusUntilProbesAnswer(t, t.Context(), h.ServeHarness, admin, func(st availability.Status) string {
		if st.Topics == nil || st.Topics.Admin == nil {
			return "no Topic admin counts"
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := testkit.CheckStatusEquivalence(statuses); err != nil {
		t.Fatal(err)
	}
	for surface, st := range statuses {
		if st.Topics.Admin.Pending != 0 {
			t.Fatalf("%s ranking pending=%d", surface, st.Topics.Admin.Pending)
		}
	}
	r := teSearch(t, h.ServeHarness, testkit.TopicRequest{Op: testkit.TopicOpSearch, Text: testkit.TopicTextArg(f.Query), Mode: testkit.TopicModeArg(core.TopicSearchModeSemantic), K: testkit.TopicKArg(int64(len(f.Values) + len(f.Controls))), MaxTotal: testkit.TopicMaxTotalArg(int64(len(f.Values) + len(f.Controls)))}, testkit.CallerLiteral(owner))
	if len(r.Search.Results) < len(f.Values) {
		t.Fatalf("only %d hits for %d target values", len(r.Search.Results), len(f.Values))
	}
	wanted := map[string]bool{}
	for _, v := range f.Values {
		wanted[v] = true
	}
	for i, hit := range r.Search.Results {
		if i < len(f.Values) {
			if hit.DisplayKey != f.Key || !wanted[hit.Value] {
				t.Fatalf("control or missing target at rank %d: %+v", i, hit)
			}
			delete(wanted, hit.Value)
		}
	}
	if len(wanted) != 0 {
		t.Fatalf("%d target values missing ahead of controls", len(wanted))
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
}

// Hold times are recorded as measurements; the release fairness/freshness
// assertions do not turn the contract’s separate p95 gate into a per-TX bound.
func trCheckTx(t *testing.T, path string) {
	t.Helper()
	recs, err := testkit.ReadTopicTxLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(testkit.CheckTopicTxLimits(recs), testkit.CheckTopicTxSpacing(recs)); err != nil {
		t.Fatal(err)
	}
	var longest time.Duration
	for _, rec := range recs {
		longest = max(longest, rec.LockHold)
	}
	t.Logf("Topic transaction records %d; maximum observed write-lock hold %s", len(recs), longest)
}

// TestTopicsRelease_TEINoTruncation pins the specification's verified behaviour
// "TEI truncation" (the contract’s refused-whole class) against this
// host's TEI, through the TEI client a Topic embed call uses:
//   - a no-truncation batch holding one over-limit input is refused whole
//     with 422, a message naming the per-input limit, and no vectors;
//   - the same batch with truncation allowed gets one vector per input;
//   - a single over-limit input with no truncation is refused with 422;
//   - a no-truncation batch of short inputs gets vectors, so the field
//     alone does not break a normal request.
//
// It logs the per-input limit TEI reports for the run record. An unset
// RECALL_TEI_ENDPOINT fails the test.
func TestTopicsRelease_TEINoTruncation(t *testing.T) {
	endpoint, err := testkit.ReleaseTEIEndpoint()
	if err != nil {
		t.Fatalf("%v", err)
	}
	client, err := tei.New(tei.Options{BaseURL: endpoint})
	if err != nil {
		t.Fatalf("tei.New(%s): %v", endpoint, err)
	}

	limitCtx, cancelLimit := context.WithTimeout(t.Context(), testkit.ReleaseTEICallTimeout)
	limit, err := testkit.ReleaseTEIMaxInputLength(limitCtx, endpoint)
	cancelLimit()
	if err != nil {
		t.Fatalf("%v", err)
	}
	probeCtx, cancelProbe := context.WithTimeout(t.Context(), testkit.ReleaseTEICallTimeout)
	served, err := client.Probe(probeCtx)
	cancelProbe()
	if err != nil {
		t.Fatalf("tei.Client.Probe: %v", err)
	}
	if served.Dim <= 0 {
		t.Fatalf("tei.Client.Probe: served dimension %d, want positive", served.Dim)
	}
	t.Logf("TEI at %s (model %s): per-input limit %d tokens (/info max_input_length), served dimension %d",
		endpoint, served.ModelID, limit, served.Dim)

	short := testkit.TEIShortInputs()
	overLimit := testkit.TEIOverLimitInput(limit)
	mixed := []string{short[0], overLimit}

	t.Run("no-truncation batch with an over-limit input is refused whole", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), testkit.ReleaseTEICallTimeout)
		defer cancel()
		vecs, err := client.Embed(core.WithNoTruncation(ctx), mixed)
		requireTEIRefusedWhole(t, vecs, err, limit)
	})

	t.Run("same batch with truncation allowed gets a vector per input", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), testkit.ReleaseTEICallTimeout)
		defer cancel()
		vecs, err := client.Embed(ctx, mixed)
		requireTEIVectors(t, vecs, err, len(mixed), served.Dim)
	})

	t.Run("single over-limit input with no truncation is refused", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), testkit.ReleaseTEICallTimeout)
		defer cancel()
		vecs, err := client.Embed(core.WithNoTruncation(ctx), []string{overLimit})
		requireTEIRefusedWhole(t, vecs, err, limit)
	})

	t.Run("no-truncation batch of short inputs gets vectors", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), testkit.ReleaseTEICallTimeout)
		defer cancel()
		vecs, err := client.Embed(core.WithNoTruncation(ctx), short)
		requireTEIVectors(t, vecs, err, len(short), served.Dim)
	})
}

// requireTEIRefusedWhole fails t unless an embed call was refused whole:
// a *core.BackendRejectedInputError with HTTP 422 whose message names the
// per-input limit, and no vectors at all. It logs TEI's message, which
// carries the limit TEI enforced.
func requireTEIRefusedWhole(t *testing.T, vecs [][]float32, err error, limit int) {
	t.Helper()
	if err == nil {
		t.Fatalf("embed succeeded with %d vectors, want a 422 refusal of the whole request", len(vecs))
	}
	var rejected *core.BackendRejectedInputError
	if !errors.As(err, &rejected) {
		t.Fatalf("embed error %v (%T), want *core.BackendRejectedInputError", err, err)
	}
	if rejected.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("embed refused with status %d (%v), want %d", rejected.StatusCode, err, http.StatusUnprocessableEntity)
	}
	if !strings.Contains(rejected.Err.Error(), strconv.Itoa(limit)) {
		t.Fatalf("422 message %q does not name the per-input limit %d", rejected.Err.Error(), limit)
	}
	if len(vecs) != 0 {
		t.Fatalf("refused request returned %d vectors, want none", len(vecs))
	}
	t.Logf("refused whole with 422: %v", rejected.Err)
}

// requireTEIVectors fails t unless an embed call returned want vectors,
// each of the served dimension dim.
func requireTEIVectors(t *testing.T, vecs [][]float32, err error, want, dim int) {
	t.Helper()
	if err != nil {
		t.Fatalf("embed: %v, want %d vectors", err, want)
	}
	if len(vecs) != want {
		t.Fatalf("embed returned %d vectors, want %d (one per input)", len(vecs), want)
	}
	for i, v := range vecs {
		if len(v) != dim {
			t.Fatalf("vector %d has dimension %d, want the served dimension %d", i, len(v), dim)
		}
	}
}

// Serial: the release upgrade owns the real sidecars for its complete
// message-work and phase windows. Merely compiling this code proves no target.
func TestTopicsRelease_ModelUpgradeFreshness(t *testing.T) {
	// Keep failed state and both residents' logs outside the process temp
	// reaper so an unresolved backlog stall remains inspectable after exit.
	fixtureDir, err := os.MkdirTemp(proctmp.Base(), "recall-topic-upgrade-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("failed upgrade fixture retained at %s (state, fake/upgrade gate logs and transactions); remove after investigation", fixtureDir)
			return
		}
		if err := os.RemoveAll(fixtureDir); err != nil {
			t.Error(err)
		}
	})
	opts, admin := testkit.TopicReleaseDeployment(t)
	opts.StateDir = filepath.Join(fixtureDir, "state")
	if err := os.Mkdir(opts.StateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	gatePath := filepath.Join(fixtureDir, "fake-gate.log")
	txPath := filepath.Join(fixtureDir, store.TopicTxLogEnvVar)
	t.Cleanup(func() { trCheckTx(t, txPath) })
	opts.ExtraEnv = []string{embedgate.EnvLog + "=" + gatePath, store.TopicTxLogEnvVar + "=" + txPath}
	prepare := opts.BeforeStart
	opts.BeforeStart = func(tb testing.TB, dir string) {
		prepare(tb, dir)
		testkit.SeedTopicReleaseUpgradeCorpus(tb, dir)
		testkit.SeedTopicReleaseUpgradeBacklog(tb, dir)
	}
	initial, err := testkit.StartReleaseFakeServe(t, opts)
	if err != nil {
		t.Fatal(err)
	}
	// EA-13 shares this upgrade run without reducing its original backlog.
	rankingFixture, rankingOwner := testkit.TopicReleaseAliasRanking(), testkit.TopicReleaseRankingOwner()
	trSeedRanking(t, initial, admin, rankingOwner, rankingFixture)
	trCall(t, initial, testkit.TopicRequest{Op: testkit.TopicOpAliasAdd, Owner: testkit.TopicOwnerArg(rankingOwner), Key: testkit.TopicKeyArg(rankingFixture.Into), Aliases: []string{rankingFixture.Alias}}, admin)
	testkit.WaitTopicEmbedded(t, initial.StateDir)
	testkit.WaitTopicAwaitingDrained(t, initial, admin)
	if err := initial.Close(); err != nil {
		t.Fatal(err)
	}
	owners := testkit.TopicReleaseOwners()
	pendingKey := testkit.TopicReleaseKey(len(owners))
	pendingValue := testkit.TopicReleaseValue(testkit.TopicReleaseUpgradeBacklog)
	req := topicAddReq(pendingKey, pendingValue)
	req.Owner = testkit.TopicOwnerArg(owners[0])
	result, err := testkit.RunCLITopic(t.Context(), initial, req, admin)
	if err != nil || result.Rejected() {
		t.Fatalf("pending before upgrade: %v %s", err, result.ErrorText)
	}
	// Each resident has its own sequence; the fake ranking setup now embeds
	// real Topic work, so its log must not share the upgrade sequence.
	gatePath = filepath.Join(fixtureDir, "upgrade-gate.log")
	opts.ExtraEnv = []string{embedgate.EnvLog + "=" + gatePath, store.TopicTxLogEnvVar + "=" + txPath}
	// Start before the launcher/probe: a conservative baseline includes the
	// complete interval during which pending work can first become eligible.
	started := time.Now()
	h, err := testkit.StartReleaseUpgrade(t, initial, opts)
	if err != nil {
		t.Fatal(err)
	}
	if h.StateDir != initial.StateDir {
		t.Fatal("upgrade discarded fake-model state")
	}
	// MCP readiness can precede the engine's asynchronous durable entry.
	testkit.WaitTopicMessageUpgrade(t, h.StateDir, h.TEIModelID)
	insp := testkit.OpenStateForInspection(t, h.StateDir)
	upgradeWaiting := func() {
		t.Helper()
		s := testkit.ReadUpgradeStateRow(t, insp.DB())
		if !s.InProgress || s.Done >= s.Total {
			t.Fatalf("message upgrade no longer has waiting work: %+v", s)
		}
		state := testkit.TopicEmbeddingSnapshot(t, h.StateDir)
		if state.Phase != store.TopicPhaseMessageUpgrade || state.CurrentModel != h.TEIModelID {
			t.Fatalf("real-model message phase %+v", state)
		}
	}
	upgradeWaiting()
	messageKey := testkit.TopicReleaseKey(len(owners) + testkit.TopicEmbedSingle)
	messageValue := testkit.TopicReleaseValue(testkit.TopicReleaseUpgradeBacklog + testkit.TopicEmbedSingle)
	req = topicAddReq(messageKey, messageValue)
	req.Owner = testkit.TopicOwnerArg(owners[1])
	result, err = testkit.RunMCPTopic(t.Context(), h.ServeHarness, req, admin)
	added := time.Now()
	if err != nil || result.Rejected() {
		t.Fatalf("during-upgrade add: %v %s", err, result.ErrorText)
	}
	pendingElapsed := testkit.TopicTimeToSearchable(t, h.ServeHarness, owners[0], pendingKey, pendingValue, started, testkit.TopicReleaseFreshnessBackfill)
	messageElapsed := testkit.TopicTimeToSearchable(t, h.ServeHarness, owners[1], messageKey, messageValue, added, testkit.TopicReleaseFreshnessBackfill)
	if pendingElapsed > testkit.TopicReleaseFreshnessBackfill || messageElapsed > testkit.TopicReleaseFreshnessBackfill {
		t.Fatalf("message freshness pending=%s added=%s", pendingElapsed, messageElapsed)
	}
	// Waiting work must span the whole 120s window, even if both values
	// become searchable early. No held flip is allowed to stand in for work.
	windowEnd := added.Add(testkit.TopicReleaseFreshnessBackfill)
	for {
		upgradeWaiting()
		if !time.Now().Before(windowEnd) {
			break
		}
		<-time.After(testkit.TopicReleaseWindowPoll)
	}
	deadline := time.Now().Add(testkit.TopicReleaseUpgradeWait)
	for {
		s := testkit.TopicEmbeddingSnapshot(t, h.StateDir)
		if s.Phase == store.TopicPhaseReembed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no Topic phase after message upgrade: %+v", s)
		}
		<-time.After(testkit.TopicReleaseWindowPoll)
	}
	phaseStart := time.Now()
	for _, kind := range serveWorkKinds {
		c := countWork(t, insp, kind)
		if c.Pending+c.InProgress != 0 {
			t.Fatalf("message queue during phase %s: %+v", kind, c)
		}
	}
	// Batch.Done writes the gate record only on completion. A phase flag
	// alone proves no backlog admission, and new Topic work has priority.
	// Establish actual old-value progress before introducing the measured add.
	backlogDeadline := time.Now().Add(testkit.TopicReleaseUpgradeWait)
	for {
		rec, readErr := testkit.ReadGateLogFile(gatePath)
		completed := false
		for _, b := range rec.Batches {
			completed = completed || (b.Kind == embedgate.KindBacklog && b.Inputs > 0 && !b.Completed.IsZero() && !b.Completed.Before(phaseStart))
		}
		if readErr == nil && completed {
			break
		}
		state := testkit.TopicEmbeddingSnapshot(t, h.StateDir)
		if state.Phase != store.TopicPhaseReembed || !time.Now().Before(backlogDeadline) {
			t.Errorf("no completed old-value backlog batch before foreground add: state=%+v gate=%s readErr=%v", state, embedGateLogSummary(rec), readErr)
			break // Retain the existing foreground and phase-drain diagnostics.
		}
		<-time.After(testkit.TopicReleaseWindowPoll)
	}
	phaseKey := testkit.TopicReleaseKey(len(owners) + testkit.TopicEmbedSingle + testkit.TopicEmbedSingle)
	phaseValue := testkit.TopicReleaseValue(testkit.TopicReleaseUpgradeBacklog + testkit.TopicEmbedSingle + testkit.TopicEmbedSingle)
	req = topicAddReq(phaseKey, phaseValue)
	req.Owner = testkit.TopicOwnerArg(owners[2])
	result, err = testkit.RunCLITopic(t.Context(), h.ServeHarness, req, admin)
	phaseAdded := time.Now()
	if err != nil || result.Rejected() {
		t.Fatalf("during-phase add: %v %s", err, result.ErrorText)
	}
	phaseElapsed := testkit.TopicTimeToSearchable(t, h.ServeHarness, owners[2], phaseKey, phaseValue, phaseAdded, testkit.TopicReleaseFreshnessIdle)
	phaseFound := phaseAdded.Add(phaseElapsed)
	if phaseElapsed > testkit.TopicReleaseFreshnessIdle {
		t.Fatalf("phase freshness %s", phaseElapsed)
	}
	if s := testkit.TopicEmbeddingSnapshot(t, h.StateDir); s.Phase != store.TopicPhaseReembed {
		t.Errorf("phase ended before measured value was searchable: %+v", s)
	}
	rec, err := testkit.ReadGateLogFile(gatePath)
	if err != nil {
		t.Error(err)
	}
	backlog, work := false, false
	for _, b := range rec.Batches {
		if b.Kind == embedgate.KindBacklog && !b.Completed.Before(phaseStart) && !b.Reached.After(phaseFound) {
			backlog = true
		}
		if b.Kind == embedgate.KindTopicWork && !b.Reached.Before(phaseStart) && !b.Admitted.After(phaseFound) {
			work = true
		}
		if b.Kind == embedgate.KindMessage && !b.Completed.Before(phaseStart) && !b.Reached.After(phaseFound) {
			t.Errorf("message batch overlaps no-message phase window: %+v", b)
		}
	}
	for _, stretch := range rec.Stretches {
		if !stretch.Start.After(phaseFound) && (stretch.Open() || !stretch.End.Before(phaseStart)) {
			t.Errorf("message stretch overlaps phase freshness: %+v", stretch)
		}
	}
	if !backlog || !work {
		t.Errorf("phase freshness lacks backlog/foreground evidence: %s", embedGateLogSummary(rec))
	}
	testkit.CheckGate(t, rec, testkit.GateTopicChecks...)
	testkit.CheckGate(t, rec, testkit.GateTopicInputViolations)
	phaseDeadline := time.Now().Add(testkit.TopicReleasePhaseDrainWait)
	for {
		state := testkit.TopicEmbeddingSnapshot(t, h.StateDir)
		if state.Phase == store.TopicPhaseSteady {
			break
		}
		if time.Now().After(phaseDeadline) {
			t.Fatalf("EA-13 phase did not finish: %+v", state)
		}
		<-time.After(testkit.TopicReleaseWindowPoll)
	}
	testkit.WaitTopicAwaitingDrained(t, h.ServeHarness, admin)
	if err := trRanking(t, h.ServeHarness, admin, rankingOwner, rankingFixture.Into, rankingFixture.Alias, rankingFixture.IntoValues, rankingFixture.Controls)(t.Context()); err != nil {
		t.Fatalf("EA-13 after-phase alias ranking; preserve fixture and escalate: %v", err)
	}
	t.Logf("EA-13 after-phase alias ranking: all %d targets before controls", len(rankingFixture.IntoValues))
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	rec, err = testkit.ReadGateLogFile(gatePath)
	if err != nil {
		t.Fatal(err)
	}
	testkit.CheckGate(t, rec, testkit.GateTopicChecks...)
	testkit.CheckGate(t, rec, testkit.GateTopicInputViolations)
	t.Logf("Topic upgrade freshness pending=%s message-upgrade=%s phase=%s; gate=%s", pendingElapsed, messageElapsed, phaseElapsed, embedGateLogSummary(rec))
}

// Every stage has its own gate log: sequence numbers restart with serve.
// Transaction logs may span stages because their records carry absolute times.
func trReleaseLogs(t *testing.T, opts *testkit.ReleaseHarnessOptions) (string, string) {
	t.Helper()
	gatePath := embedGateLogPath(t)
	txPath := filepath.Join(t.TempDir(), store.TopicTxLogEnvVar)
	opts.ExtraEnv = []string{embedgate.EnvLog + "=" + gatePath, store.TopicTxLogEnvVar + "=" + txPath}
	t.Cleanup(func() { trCheckTx(t, txPath) })
	return gatePath, txPath
}

func trCall(t *testing.T, h *testkit.ServeHarness, req testkit.TopicRequest, caller testkit.SurfaceCaller) testkit.TopicResult {
	t.Helper()
	r, err := testkit.RunCLITopic(t.Context(), h, req, caller)
	if err != nil || r.Rejected() {
		t.Fatalf("release Topic %s: err=%v rejected=%s", req.Op, err, r.ErrorText)
	}
	return r
}

func trAdminCounts(t *testing.T, h *testkit.ServeHarness, admin testkit.SurfaceCaller) *availability.TopicsAdminStatus {
	t.Helper()
	st, err := testkit.RunMCPStatusCaller(t.Context(), h, admin)
	if err != nil || st.Topics == nil || st.Topics.Admin == nil {
		t.Fatalf("release admin Topic status: %+v err=%v", st.Topics, err)
	}
	return st.Topics.Admin
}

func trRanking(t *testing.T, h *testkit.ServeHarness, admin testkit.SurfaceCaller, owner, key, query string, targets, controls []string) func(context.Context) error {
	t.Helper()
	return func(ctx context.Context) error {
		budget := int64(len(targets) + len(controls))
		req := testkit.TopicRequest{Op: testkit.TopicOpSearch, Owner: testkit.TopicOwnerArg(owner), Text: testkit.TopicTextArg(query), Mode: testkit.TopicModeArg(core.TopicSearchModeSemantic), K: testkit.TopicKArg(budget), MaxTotal: testkit.TopicMaxTotalArg(budget)}
		pair, err := testkit.RunTopic(ctx, h, req, admin)
		if err != nil {
			return err
		}
		if err := testkit.CheckTopicEquivalence(pair); err != nil {
			return err
		}
		for surface, result := range pair {
			if result.Rejected() {
				return fmt.Errorf("%s ranking refused: %s", surface, result.ErrorText)
			}
			if err := testkit.CheckTopicReleaseRanking(result.Search, key, targets); err != nil {
				return fmt.Errorf("%s query=%q: %w", surface, query, err)
			}
		}
		return nil
	}
}

func trSeedRanking(t *testing.T, h *testkit.ServeHarness, admin testkit.SurfaceCaller, owner string, f testkit.TopicReleaseKeyRanking) {
	t.Helper()
	for _, seed := range []struct {
		key    string
		values []string
	}{{f.Into, f.IntoValues}, {f.Control, f.Controls}} {
		req := topicAddReq(seed.key, seed.values...)
		req.Owner = testkit.TopicOwnerArg(owner)
		trCall(t, h, req, admin)
	}
}

// Key changes are measured only after ordinary pending work has drained. The
// alias touches 250 values, and the later merge touches 500, including the
// just-changed Topic. Both runs preserve the original 50,000-message workload.
func TestTopicsRelease_KeyChangeFreshnessAndRanking(t *testing.T) {
	for _, backfill := range []bool{false, true} {
		t.Run(fmt.Sprintf("backfill=%t", backfill), func(t *testing.T) {
			opts, admin := testkit.TopicReleaseDeployment(t)
			trReleaseLogs(t, &opts)
			initial, err := testkit.StartReleaseServe(t, opts)
			if err != nil {
				t.Fatal(err)
			}
			f, owner := testkit.TopicReleaseAliasRanking(), testkit.TopicReleaseOwners()[0]
			trSeedRanking(t, initial.ServeHarness, admin, owner, f)
			testkit.WaitTopicEmbedded(t, initial.StateDir)
			testkit.WaitTopicAwaitingDrained(t, initial.ServeHarness, admin)
			if err := initial.Close(); err != nil {
				t.Fatal(err)
			}
			if backfill {
				testkit.SeedTopicReleaseMessageBackfill(t, initial.StateDir)
			}
			gatePath, _ := trReleaseLogs(t, &opts)
			h, err := testkit.RestartTopicReleaseServe(t, initial, opts)
			if err != nil {
				t.Fatal(err)
			}
			insp := testkit.OpenStateForInspection(t, h.StateDir)
			bound := testkit.TopicReleaseFreshnessIdle
			if backfill {
				bound = testkit.TopicReleaseFreshnessBackfill
			}
			checkConditions := func() {
				t.Helper()
				counts := trAdminCounts(t, h.ServeHarness, admin)
				if counts.Pending > int64(testkit.TopicReleaseRankingCount) || counts.AwaitingReembed > int64(2*testkit.TopicReleaseRankingCount) || counts.Failed != 0 {
					t.Fatalf("key-change conditions exceeded: %+v", counts)
				}
				trMessageWindow(t, insp, backfill)
			}
			checkConditions()
			if backfill {
				trMessageAdmissionAfter(t, h.ServeHarness, gatePath, time.Time{})
			}
			trCall(t, h.ServeHarness, testkit.TopicRequest{Op: testkit.TopicOpAliasAdd, Owner: testkit.TopicOwnerArg(owner), Key: testkit.TopicKeyArg(f.Into), Aliases: []string{f.Alias}}, admin)
			aliasReturned := time.Now()
			aliasElapsed := testkit.TopicKeyChangeFreshness(t, h.ServeHarness, admin, aliasReturned, bound, trRanking(t, h.ServeHarness, admin, owner, f.Into, f.Alias, f.IntoValues, f.Controls))
			if backfill {
				trMessageAdmissionAfter(t, h.ServeHarness, gatePath, aliasReturned.Add(aliasElapsed))
			}
			checkConditions()
			// Introduce the second Topic only after alias ranking, so that run
			// contains precisely its target and unrelated control populations.
			from := topicAddReq(f.From, f.FromValues...)
			from.Owner = testkit.TopicOwnerArg(owner)
			trCall(t, h.ServeHarness, from, admin)
			trCall(t, h.ServeHarness, testkit.TopicRequest{Op: testkit.TopicOpAliasAdd, Owner: testkit.TopicOwnerArg(owner), Key: testkit.TopicKeyArg(f.From), Aliases: []string{f.FromAlias}}, admin)
			testkit.WaitTopicEmbedded(t, h.StateDir)
			testkit.WaitTopicAwaitingDrained(t, h.ServeHarness, admin)
			checkConditions()
			trCall(t, h.ServeHarness, testkit.TopicRequest{Op: testkit.TopicOpMerge, Owner: testkit.TopicOwnerArg(owner), IntoKey: testkit.TopicKeyArg(f.Into), FromKey: testkit.TopicKeyArg(f.From)}, admin)
			mergeReturned := time.Now()
			merged := append(append([]string{}, f.IntoValues...), f.FromValues...)
			mergeElapsed := testkit.TopicKeyChangeFreshness(t, h.ServeHarness, admin, mergeReturned, bound, func(ctx context.Context) error {
				for _, query := range []string{f.Into, f.From} {
					if err := trRanking(t, h.ServeHarness, admin, owner, f.Into, query, merged, f.Controls)(ctx); err != nil {
						return err
					}
				}
				return nil
			})
			checkConditions()
			if backfill {
				trMessageAdmissionAfter(t, h.ServeHarness, gatePath, mergeReturned.Add(mergeElapsed))
			}
			if err := h.Close(); err != nil {
				t.Fatal(err)
			}
			rec, err := testkit.ReadGateLogFile(gatePath)
			if err != nil {
				t.Fatal(err)
			}
			testkit.CheckGate(t, rec, testkit.GateTopicChecks...)
			testkit.CheckGate(t, rec, testkit.GateTopicInputViolations)
			if !backfill {
				trNoMessageWindow(t, rec, aliasReturned, mergeReturned.Add(mergeElapsed))
			} else {
				for _, interval := range [][2]time.Time{{aliasReturned, aliasReturned.Add(aliasElapsed)}, {mergeReturned, mergeReturned.Add(mergeElapsed)}} {
					if err := testkit.CheckGateMessageWindow(rec, interval[0], interval[1]); err != nil {
						t.Fatal(err)
					}
				}
			}
			t.Logf("key-change backfill=%t alias250=%s merge500(two queries)=%s bound=%s; gate=%s", backfill, aliasElapsed, mergeElapsed, bound, embedGateLogSummary(rec))
		})
	}
}

// Observe an admission after the measured interval before closing serve; the
// final immutable log then proves actual producer activity over that interval.
func trMessageAdmissionAfter(t *testing.T, h *testkit.ServeHarness, path string, after time.Time) {
	t.Helper()
	waitEmbedGateLog(t, h, path, "message admission after measured interval", func(rec testkit.GateRecord) bool {
		for _, b := range rec.Batches {
			if b.Kind == embedgate.KindMessage && !b.Admitted.Before(after) {
				return true
			}
		}
		return false
	})
}

func trMessageWindow(t *testing.T, insp *store.Store, waiting bool) {
	t.Helper()
	for _, kind := range serveWorkKinds {
		counts := countWork(t, insp, kind)
		if !waiting && counts.Pending+counts.InProgress != 0 {
			t.Fatalf("message work in idle window: %s %+v", kind, counts)
		}
		if waiting && kind == coretype.PendingEmbed && counts.Pending+counts.InProgress == 0 {
			t.Fatal("message backfill drained before measurement completed")
		}
	}
}

func trNoMessageWindow(t *testing.T, rec testkit.GateRecord, start, end time.Time) {
	t.Helper()
	for _, b := range rec.Batches {
		if b.Kind == embedgate.KindMessage && !b.Reached.After(end) && !b.Completed.Before(start) {
			t.Fatalf("message batch in no-message window: %+v", b)
		}
	}
	for _, s := range rec.Stretches {
		if !s.Start.After(end) && (s.Open() || !s.End.Before(start)) {
			t.Fatalf("message stretch in no-message window: %+v", s)
		}
	}
}

// Pending values must retain their foreground freshness while 20,000 old-key
// vectors compete. The backfill run requires qualified semantic and hybrid
// completions during freshness and the shared-work interval. A terminal query
// straddling drain remains unqualified; all Topic gate batches are checked
// through joined quiescence to prove query inputs stay outside the worker gate.
func TestTopicsRelease_AwaitingBacklogFreshnessAndGate(t *testing.T) {
	for _, backfill := range []bool{false, true} {
		t.Run(fmt.Sprintf("backfill=%t", backfill), func(t *testing.T) {
			opts, admin := testkit.TopicReleaseDeployment(t)
			trReleaseLogs(t, &opts)
			initial, err := testkit.StartReleaseServe(t, opts)
			if err != nil {
				t.Fatal(err)
			}
			if err := initial.Close(); err != nil {
				t.Fatal(err)
			}
			testkit.SeedTopicReleaseAwaiting(t, initial, admin)
			if backfill {
				testkit.SeedTopicReleaseMessageBackfill(t, initial.StateDir)
			}
			gatePath, txPath := trReleaseLogs(t, &opts)
			h, err := testkit.RestartTopicReleaseServe(t, initial, opts)
			if err != nil {
				t.Fatal(err)
			}
			insp := testkit.OpenStateForInspection(t, h.StateDir)
			counts := trAdminCounts(t, h.ServeHarness, admin)
			if counts.AwaitingReembed == 0 {
				t.Fatal("awaiting work drained before measurement")
			}
			trMessageWindow(t, insp, backfill)
			owner, queryKey := testkit.TopicReleaseOwners()[0], testkit.TopicReleaseKey(0)
			// The measured Topic has no old-key vectors: its parity page settles
			// independently while query probes keep using the awaiting Topic.
			key := testkit.TopicReleaseKey(testkit.TopicReleaseOwnerCount)
			value := testkit.TopicReleaseValue(testkit.TopicReleaseAwaitingCount)
			req := topicAddReq(key, value)
			req.Owner = testkit.TopicOwnerArg(owner)
			trCall(t, h.ServeHarness, req, admin)
			added := time.Now()
			bound := testkit.TopicReleaseFreshnessIdle
			var queries testkit.TopicQueryStreamResult
			var queryErr error
			var done chan struct{}
			if backfill {
				bound = testkit.TopicReleaseFreshnessBackfill
				ctx, cancel := context.WithTimeout(context.Background(), testkit.TopicReleaseUpgradeWait)
				done = make(chan struct{})
				go func() {
					defer close(done)
					queries, queryErr = trObserveAwaitingQueries(ctx, h.ServeHarness, insp, admin, owner, queryKey)
				}()
				// Freshness stays on this test goroutine; only error-returning
				// probes run in the background, and every exit cancels and joins.
				defer func() { cancel(); <-done }()
			}
			elapsed := testkit.TopicTimeToSearchable(t, h.ServeHarness, owner, key, value, added, bound)
			found := added.Add(elapsed)
			if trAdminCounts(t, h.ServeHarness, admin).AwaitingReembed == 0 {
				t.Fatal("awaiting work did not span new-value freshness")
			}
			trMessageWindow(t, insp, backfill)
			if backfill {
				<-done
				if queryErr != nil {
					t.Fatal(queryErr)
				}
				remaining := embedgate.SideMessage
				if queries.Remaining.Awaiting > 0 {
					remaining = embedgate.SideTopic
				}
				waitEmbedGateLog(t, h.ServeHarness, gatePath, "remaining side runs consecutive batches after observed drain", func(rec testkit.GateRecord) bool {
					for i := 1; i < len(rec.Batches); i++ {
						a, b := rec.Batches[i-1], rec.Batches[i]
						if a.Admitted.After(queries.Drained) && a.Side == remaining && b.Side == remaining && b.Seq == a.Seq+1 {
							return true
						}
					}
					return false
				})
				// Await durable worker outcomes before stopping/joining serve.
				// Close then flushes transaction and gate records, including the
				// final batch and a request straddling the observed drain.
				for {
					state := trAdminCounts(t, h.ServeHarness, admin)
					if state.Failed != 0 {
						t.Fatalf("Topic work failed before quiescence: %+v", state)
					}
					if state.Pending == 0 && state.AwaitingReembed == 0 {
						break
					}
					// Reuse the original overall drain bound; the 60/120s
					// freshness interval has already ended and is unchanged.
					if time.Now().After(added.Add(testkit.TopicReleaseUpgradeWait)) {
						t.Fatalf("Topic work did not quiesce: %+v", state)
					}
					<-time.After(testkit.TopicReleaseWindowPoll)
				}
			}

			if err := h.Close(); err != nil {
				t.Fatal(err)
			}
			quiesced := time.Now() // serve and all query probes have joined
			rec, err := testkit.ReadGateLogFile(gatePath)
			if err != nil {
				t.Fatal(err)
			}
			testkit.CheckGate(t, rec, testkit.GateTopicChecks...)
			testkit.CheckGate(t, rec, testkit.GateTopicInputViolations)
			if !backfill {
				trNoMessageWindow(t, rec, added, found)
			} else {
				if err := testkit.CheckGateMessageWindow(rec, added, found); err != nil {
					t.Fatal(err)
				}
				if err := testkit.CheckTopicQueryOverlap(queries, rec, added, found); err != nil {
					t.Fatalf("freshness query overlap: %v", err)
				}
				if err := testkit.CheckTopicQueryOverlap(queries, rec, added, queries.Drained); err != nil {
					t.Fatal(err)
				}
				window, start, err := testkit.GateTopicMeasurementWindow(rec, queries.Drained)
				if err != nil {
					t.Fatal(err)
				}
				testkit.CheckGate(t, window, testkit.GateTopicChecks...)
				testkit.CheckGate(t, window, testkit.GateTopicInputViolations, testkit.GateTopicWaitDurationViolations)
				trCorrelateWorkerGate(t, rec, txPath, time.Time{}, quiesced)
				maxInputs, maxWait := 0, time.Duration(0)
				for _, batch := range window.Batches {
					if batch.Side == embedgate.SideTopic {
						maxInputs = max(maxInputs, batch.Inputs)
					}
					if batch.Kind == embedgate.KindMessage {
						maxWait = max(maxWait, testkit.GateWaitBehindTopic(window, batch))
					}
				}
				t.Logf("20,000-awaiting shared gate window %s; maximum Topic inputs=%d; maximum message wait behind Topic work=%s; gate=%s", queries.Drained.Sub(start), maxInputs, maxWait, embedGateLogSummary(window))
			}
			t.Logf("new value with 20,000 awaiting: backfill=%t freshness=%s bound=%s", backfill, elapsed, bound)
		})
	}
}

// Background callbacks return structured observations and errors only. A
// terminal query crossing drain stays in the gate-correlation population but
// cannot count as successful overlap; no later mode is submitted after drain.
func trObserveAwaitingQueries(ctx context.Context, h *testkit.ServeHarness, insp *store.Store, admin testkit.SurfaceCaller, owner, key string) (testkit.TopicQueryStreamResult, error) {
	return testkit.ObserveTopicQueries(ctx, func(ctx context.Context) (testkit.TopicQueryWork, error) {
		st, err := testkit.RunMCPStatusCaller(ctx, h, admin)
		if err != nil {
			return testkit.TopicQueryWork{}, err
		}
		if st.Topics == nil || st.Topics.Admin == nil {
			return testkit.TopicQueryWork{}, fmt.Errorf("query observation missing admin Topic status")
		}
		messages, err := insp.CountPending(ctx, coretype.PendingEmbed)
		return testkit.TopicQueryWork{Awaiting: st.Topics.Admin.AwaitingReembed, Messages: int64(messages.Pending + messages.InProgress)}, err
	}, func(ctx context.Context, mode string) error {
		req := testkit.TopicRequest{Op: testkit.TopicOpSearch, Key: testkit.TopicKeyArg(key), Text: testkit.TopicTextArg(key), Mode: testkit.TopicModeArg(mode), K: testkit.TopicKArg(testkit.TopicEmbedSingle)}
		r, err := testkit.RunMCPTopic(ctx, h, req, testkit.CallerLiteral(owner))
		if err != nil {
			return err
		}
		if r.Rejected() || r.Search == nil || len(r.Search.Results) == 0 {
			return fmt.Errorf("%s probe refused or empty: %+v", mode, r)
		}
		return nil
	})
}

// Each successful worker batch writes precisely its input count after gate
// completion and before the next Topic admission (or joined quiescence). A
// query incorrectly routed through the gate would leave an unmatched batch. No values are changed or
// removed during this window, so discarded guards cannot explain a mismatch.
func trCorrelateWorkerGate(t *testing.T, rec testkit.GateRecord, txPath string, start, end time.Time) {
	t.Helper()
	txs, err := testkit.ReadTopicTxLog(txPath)
	if err != nil {
		t.Fatal(err)
	}
	matched, err := testkit.CheckTopicReleaseWorkerGate(rec, txs, start, end)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("query embeds outside gate: %d Topic batches matched worker outcome writes", matched)
}
