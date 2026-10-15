//go:build release

package acceptance

// Topics release-tier tests (SR-17.5).
//
// Topic behaviour pinned against the real sidecars `make release-validate`
// names, never run by the untagged suite. Each test names the SR or the
// SRD's verified behaviour it pins; sizes, limits and endpoints come from
// testkit, never from literals here.

import (
	"context"
	"errors"
	"net/http"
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
				out, err := testkit.RunMCPTopic(topicStepCtx(t), h.ServeHarness, req, admin)
				if err != nil || out.Rejected() {
					t.Fatalf("backlog add: %v %s", err, out.ErrorText)
				}
			}
			owner, key, value := testkit.TopicReleaseOwners()[0], testkit.TopicReleaseKey(0), testkit.TopicReleaseValue(testkit.TopicReleaseBacklogSize)
			req := topicAddReq(key, value)
			req.Owner = testkit.TopicOwnerArg(owner)
			out, err := testkit.RunCLITopic(topicStepCtx(t), h.ServeHarness, req, admin)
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
	txPath := filepath.Join(t.TempDir(), store.TopicTxLogEnvVar)
	t.Cleanup(func() { trCheckTx(t, txPath) })
	opts.ExtraEnv = []string{store.TopicTxLogEnvVar + "=" + txPath}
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
			adds[surface], err = testkit.RunCLITopic(topicStepCtx(t), h.ServeHarness, req, admin)
		} else {
			adds[surface], err = testkit.RunMCPTopic(topicStepCtx(t), h.ServeHarness, req, admin)
		}
		if err != nil || adds[surface].Rejected() {
			t.Fatalf("ranking add: %v %s", err, adds[surface].ErrorText)
		}
	}
	if err := testkit.CheckTopicEquivalence(adds); err != nil {
		t.Fatal(err)
	}
	testkit.WaitTopicEmbedded(t, h.StateDir)
	statuses, err := statusUntilProbesAnswer(t, topicStepCtx(t), h.ServeHarness, admin, func(st availability.Status) string {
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
// assertions do not turn SR-8.5's separate p95 gate into a per-TX bound.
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

// TestTopicsRelease_TEINoTruncation pins the SRD's verified behaviour
// "TEI truncation" (SR-10.8, SR-10.7's refused-whole class) against this
// host's TEI, through the TEI client a Topic embed call uses:
//   - a no-truncation batch holding one over-limit input is refused whole
//     with 422, a message naming the per-input limit, and no vectors;
//   - the same batch with truncation allowed gets one vector per input;
//   - a single over-limit input with no truncation is refused with 422;
//   - a no-truncation batch of short inputs gets vectors, so the field
//     alone does not break a normal request.
//
// It logs the per-input limit TEI reports so the agent can record it in
// the ticket. An unset RECALL_TEI_ENDPOINT fails the test.
func TestTopicsRelease_TEINoTruncation(t *testing.T) {
	endpoint, err := testkit.ReleaseTEIEndpoint()
	if err != nil {
		t.Fatalf("%v", err)
	}
	client, err := tei.New(tei.Options{BaseURL: endpoint})
	if err != nil {
		t.Fatalf("tei.New(%s): %v", endpoint, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), testkit.ReleaseTEICallTimeout)
	defer cancel()
	limit, err := testkit.ReleaseTEIMaxInputLength(ctx, endpoint)
	if err != nil {
		t.Fatalf("%v", err)
	}
	served, err := client.Probe(ctx)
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
	opts, admin := testkit.TopicReleaseDeployment(t)
	gatePath := embedGateLogPath(t)
	txPath := filepath.Join(t.TempDir(), store.TopicTxLogEnvVar)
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
	testkit.WaitTopicEmbedded(t, initial.StateDir)
	if err := initial.Close(); err != nil {
		t.Fatal(err)
	}
	owners := testkit.TopicReleaseOwners()
	pendingKey := testkit.TopicReleaseKey(len(owners))
	pendingValue := testkit.TopicReleaseValue(testkit.TopicReleaseUpgradeBacklog)
	req := topicAddReq(pendingKey, pendingValue)
	req.Owner = testkit.TopicOwnerArg(owners[0])
	result, err := testkit.RunCLITopic(topicStepCtx(t), initial, req, admin)
	if err != nil || result.Rejected() {
		t.Fatalf("pending before upgrade: %v %s", err, result.ErrorText)
	}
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
	result, err = testkit.RunMCPTopic(topicStepCtx(t), h.ServeHarness, req, admin)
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
	phaseKey := testkit.TopicReleaseKey(len(owners) + testkit.TopicEmbedSingle + testkit.TopicEmbedSingle)
	phaseValue := testkit.TopicReleaseValue(testkit.TopicReleaseUpgradeBacklog + testkit.TopicEmbedSingle + testkit.TopicEmbedSingle)
	req = topicAddReq(phaseKey, phaseValue)
	req.Owner = testkit.TopicOwnerArg(owners[2])
	result, err = testkit.RunCLITopic(topicStepCtx(t), h.ServeHarness, req, admin)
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
		t.Fatalf("phase ended before measured value was searchable: %+v", s)
	}
	rec, err := testkit.ReadGateLogFile(gatePath)
	if err != nil {
		t.Fatal(err)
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
			t.Fatalf("message batch overlaps no-message phase window: %+v", b)
		}
	}
	for _, stretch := range rec.Stretches {
		if !stretch.Start.After(phaseFound) && (stretch.Open() || !stretch.End.Before(phaseStart)) {
			t.Fatalf("message stretch overlaps phase freshness: %+v", stretch)
		}
	}
	if !backlog || !work {
		t.Fatalf("phase freshness lacks backlog/foreground evidence: %s", embedGateLogSummary(rec))
	}
	testkit.CheckGate(t, rec, testkit.GateTopicChecks...)
	testkit.CheckGate(t, rec, testkit.GateTopicInputViolations)
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("Topic upgrade freshness pending=%s message-upgrade=%s phase=%s; gate=%s", pendingElapsed, messageElapsed, phaseElapsed, embedGateLogSummary(rec))
}
