package acceptance

// Staged Topic adds across processes (Topics SRD SR-8.3, SR-7.5, SR-17.5;
// PRD sprint demo item 2; Epic 6b): an add of more than 500 distinct values
// is staged under the owner's write lease, and what happens to a stage whose
// writer dies, whose caller goes away or whose process crashes is observed
// through real processes and the real transports. This file is the staged
// add's cross-process file; later Epics add staged remove, merge and alias
// add here. Every deployment is a static connector deployment started with
// testkit.StartStatusDeployment, the caller is the roster's accepted bot, and
// every launched process records its Topic transactions
// (RECALL_TOPIC_TX_LOG), checked at cleanup for the row budget and the
// 150 ms spacing. Holds come from the pause seam
// (testkit.TopicPauseEnv), waits poll the stage and lease state
// (testkit/topic_state.go), and no test sleeps a fixed time.
//
// Covered here:
//
//   - TestTopicsBulk_StagedAddOverThresholdOnBothSurfaces: an add of
//     testkit.TopicStoreOverThreshold distinct values, on each surface in a
//     fresh deployment, gives the same bytes on both, equal to the
//     single-transaction expectation (every value added), through a
//     published stage; usage is exact; the repeat gives every value
//     already_present and changes nothing.
//   - TestTopicsBulk_KilledCLIStageLeavesItsLeaseToExpire: a CLI staged add
//     held by the pause seam and killed with SIGKILL before publish leaves
//     nothing visible and usage unchanged on both surfaces, and an unexpired
//     lease; the owner's next add, over MCP and from another CLI process,
//     waits for the lease's expiry and then succeeds; re-adding the held
//     values reports added.
//   - TestTopicsBulk_McpDisconnectAbandonsStageAtOnce: an MCP staged add held
//     before publish whose caller goes away (a real dropped TCP connection
//     to serve, the stdio bridge's client closing stdin, the bridge process
//     killed) has its stage abandoned and its lease released at once, under
//     a lease period no wait could outlast; nothing is visible and the
//     owner's next write proceeds without waiting.
//   - TestTopicsBulk_MessageSearchAnswersDuringHeldStage: while a stage is
//     held, message search answers on both surfaces as before.
//   - TestTopicsBulk_CrashAfterPublishKeepsEveryValue: once a held add
//     returns success after release, killing serve and starting it again
//     keeps every value; the values re-add as already_present.
//
//   - TestTopicsBulk_KilledCLIStageIsAbandonedAndCleanedAtServeStart: a CLI
//     staged add killed with SIGKILL, its lease left to expire, is abandoned
//     by the sweep serve runs at start; nothing of it was ever visible, its
//     rows are cleaned up once the clean-up hold file (the pause seam,
//     RECALL_TOPIC_CLEANUP_PAUSE) is created, and its key is free.
//   - TestTopicsBulk_KilledCLIStageIsAbandonedAndCleanedWhileServeRuns: the
//     same kill while serve runs, with no write after it: the periodic sweep
//     abandons the stage and clean-up removes its rows.
//   - TestTopicsBulk_KilledServeMidCleanupIsFinishedByTheNextServe: serve
//     killed after at least one clean-up batch and while clean-up is still
//     outstanding leaves every read unchanged; a restarted serve finishes
//     clean-up, with no orphan rows and usage equal to the stored data.
//   - TestTopicsBulk_UpgradeHoldsCleanupButNotTheSweep: a serve on the
//     message-upgrade route, parked before the flip, records no clean-up
//     batch, still abandons an expired stage, and cleans up once the upgrade
//     completes.
//   - TestTopicsBulk_CleanupHoldFileHoldsBatchesUntilItExists: with the
//     clean-up hold file absent, serve records no clean-up batch whatever is
//     outstanding; creating the file lets clean-up complete.
//
// Every process of these tests writes the Topic transaction record
// (RECALL_TOPIC_TX_LOG); the clean-up tests check the merged record against
// the limits and the 150 ms spacing across processes (the lock holds are
// logged, not asserted: the untagged tier asserts no latency). The waits
// are on the clean-up reads, the transaction record and the stage records
// only, and no test asserts what is inside a batch or the loop's schedule.
//
// Not covered here: the in-process visibility and waiting rules (core and
// store tests), the clean-up loop's own schedule and failure handling (the
// worker tests), the add's keys, values and caps (topics_keys_values_test.go,
// topics_caps_test.go), and staged remove and delete (a later Epic).

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/upgrade"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

// topicsBulkTimeout bounds one test's calls and waits.
const topicsBulkTimeout = 3 * time.Minute

func bulkCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), topicsBulkTimeout)
	t.Cleanup(cancel)
	return ctx
}

// startHeldDeployment is startUnseededTopicDeployment with serve's staged adds held
// before publish until the returned file exists, under lease period period.
// The hold is released at cleanup, before serve is stopped, so a call a
// failed test left held can end.
func startHeldDeployment(t *testing.T, period time.Duration) (*testkit.MatrixDeployment, string) {
	t.Helper()
	pause := testkit.TopicPauseFile(t)
	d := startUnseededTopicDeployment(t, nil, testkit.TopicPauseEnv(pause, period)...)
	t.Cleanup(func() { testkit.ReleaseTopicPause(t, pause) })
	return d, pause
}

// bulkAddWant is the add result of a call that created the Topic (or not)
// with n values, each with outcome.
func bulkAddWant(created bool, outcome string, n int) core.TopicAddResult {
	return core.TopicAddResult{Created: created, Outcomes: testkit.TopicOutcomes(outcome, n)}
}

// requireAddResult fails t unless r is a success whose canonical form is
// the bytes of want.
func requireAddResult(t *testing.T, what string, r testkit.TopicResult, want core.TopicAddResult) {
	t.Helper()
	encoded, err := core.EncodeTopicResult(want)
	if err != nil {
		t.Fatalf("core.EncodeTopicResult: %v", err)
	}
	text, rejected, _, err := testkit.TopicCanonical(r)
	if err != nil || rejected || text != string(encoded) {
		t.Fatalf("%s on %s: rejected %v, err %v, text %q; want %q", what, r.Surface, rejected, err, text, encoded)
	}
}

// requireUsage reads usage on both surfaces as c and requires exactly want.
func requireUsage(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, c testkit.SurfaceCaller, what string, want core.TopicUsageResult) {
	t.Helper()
	res := d.Topic(t, ctx, topicUsageReq(), c)
	if len(res) != 2 {
		t.Fatalf("%s: %d surface(s) answered usage; want 2", what, len(res))
	}
	if err := testkit.CheckTopicEquivalence(res); err != nil {
		t.Errorf("%s: %v", what, err)
	}
	for surface, r := range res {
		if r.Rejected() || r.Usage == nil || *r.Usage != want {
			t.Errorf("%s on %s: rejected %v (%q), usage %+v; want %+v", what, surface, r.Rejected(), r.ErrorText, r.Usage, want)
		}
	}
}

// requireBulkRecord reads the merged transaction record of every process of
// d and requires the launchers' checks to pass (row budget and the rest of
// the limits, 150 ms spacing), holds recorded on every committed
// transaction, and at least staging committed staging batches and one publish.
func requireBulkRecord(t *testing.T, d *testkit.MatrixDeployment, staging int) {
	t.Helper()
	path := testkit.TopicTxLogPath(d.Env)
	if path == "" {
		t.Fatalf("the deployment's environment names no Topic transaction record")
	}
	recs, err := testkit.ReadTopicTxLog(path)
	if err != nil {
		t.Fatalf("read the Topic transaction record: %v", err)
	}
	if err := testkit.CheckTopicTxLimits(recs); err != nil {
		t.Errorf("row budget and limits over the merged record: %v", err)
	}
	if err := testkit.CheckTopicTxSpacing(recs); err != nil {
		t.Errorf("batch spacing over the merged record: %v", err)
	}
	var batches, publishes int
	var maxHold time.Duration
	for _, rec := range recs {
		if rec.Committed && rec.LockHold > maxHold {
			maxHold = rec.LockHold
		}
		if rec.Committed && rec.LockHold <= 0 {
			t.Errorf("a committed %s transaction records no lock hold", rec.Kind)
		}
		if !rec.Committed {
			continue
		}
		switch rec.Kind {
		case store.TopicTxStaging:
			batches++
		case store.TopicTxPublish:
			publishes++
		}
	}
	// For information only: the untagged tier asserts no latency.
	minGap := time.Duration(-1)
	for _, g := range testkit.TopicTxCommitGaps(recs) {
		if minGap < 0 || g < minGap {
			minGap = g
		}
	}
	t.Logf("Topic transaction record: %d records, largest committed lock hold %v, smallest commit-to-begin batch gap %v, CheckTopicTxHolds: %v",
		len(recs), maxHold, minGap, testkit.CheckTopicTxHolds(recs))
	if batches < staging || publishes < 1 {
		t.Errorf("the merged record holds %d committed staging batches and %d publishes; want at least %d and 1", batches, publishes, staging)
	}
}

// bulkStages returns the stage states of d's database.
func bulkStages(t *testing.T, d *testkit.MatrixDeployment) []store.TopicStageRecord {
	t.Helper()
	return testkit.TopicStageStates(t, d.StateDir)
}

func TestTopicsBulk_StagedAddOverThresholdOnBothSurfaces(t *testing.T) {
	t.Parallel()
	key := testkit.TopicKeyPlaceholder
	vals := testkit.TopicStoreBulkValues(testkit.TopicStoreOverThreshold)
	caps := testkit.TopicsConfigDefaults()
	var mu sync.Mutex
	results := map[string]testkit.TopicResult{}
	t.Run("surfaces", func(t *testing.T) {
		for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
			t.Run(surface, func(t *testing.T) {
				t.Parallel()
				ctx := bulkCtx(t)
				d := startUnseededTopicDeployment(t, nil)
				bot := d.Caller(testkit.RosterBotFresh)
				req := topicAddReq(key, testkit.TopicItemStrings(vals)...)

				first := d.TopicOn(t, ctx, surface, req, bot)
				requireAddResult(t, "the staged add", first, bulkAddWant(true, core.TopicOutcomeAdded, len(vals)))
				mu.Lock()
				results[surface] = first
				mu.Unlock()
				stages := bulkStages(t, d)
				if len(stages) != 1 || stages[0].Kind != store.TopicStageAdd || stages[0].State != store.TopicStagePublished {
					t.Errorf("stages after the add: %+v; want exactly one published add stage", stages)
				}
				want := testkit.TopicBulkUsage(caps, testkit.TopicBulkAdd{Key: key, Values: vals})
				requireUsage(t, ctx, d, bot, "usage after the add", want)

				repeat := d.TopicOn(t, ctx, surface, req, bot)
				requireAddResult(t, "the repeat", repeat, bulkAddWant(false, core.TopicOutcomeAlreadyPresent, len(vals)))
				requireUsage(t, ctx, d, bot, "usage after the repeat", want)
			})
		}
	})
	if err := testkit.CheckTopicEquivalence(results); err != nil {
		t.Errorf("the staged add differs between the surfaces: %v", err)
	}
}

func TestTopicsBulk_KilledCLIStageLeavesItsLeaseToExpire(t *testing.T) {
	t.Parallel()
	ctx := bulkCtx(t)
	d := startUnseededTopicDeployment(t, nil)
	bot := d.Caller(testkit.RosterBotFresh)
	caps := testkit.TopicsConfigDefaults()
	keys := testkit.TopicAddKeys(3)
	held := testkit.TopicBulkValues(testkit.TopicStoreOverThreshold, 0)
	viaMCP := testkit.TopicBulkAdd{Key: keys[1], Values: testkit.TopicBulkValues(testkit.TopicStoreAtThreshold/100, 1)}
	viaCLI := testkit.TopicBulkAdd{Key: keys[2], Values: testkit.TopicBulkValues(testkit.TopicStoreAtThreshold/100, 2)}
	period := testkit.TopicBulkKilledLeasePeriod

	pause := testkit.TopicPauseFile(t)
	t.Cleanup(func() { testkit.ReleaseTopicPause(t, pause) })
	req := topicAddReq(keys[0], testkit.TopicItemStrings(nil)...)
	req.Values = nil
	req.Input = testkit.TopicInput{Mode: testkit.TopicInputStdin, Items: testkit.TopicItemStrings(held)}
	proc := testkit.StartTopicCLI(ctx, t, d.CLI, req, bot, testkit.TopicPauseEnv(pause, period))
	testkit.WaitTopicStageHeld(t, d.StateDir, testkit.TopicBulkBatches(len(held)), testkit.TopicTxLogSource(testkit.TopicTxLogPath(d.Env)))
	if !testkit.TopicLeaseUnexpired(t, d.StateDir, time.Now(), period) {
		t.Fatalf("a held stage's lease is not unexpired")
	}

	proc.Kill(t)
	killedAt := time.Now()
	if !testkit.TopicLeaseUnexpired(t, d.StateDir, time.Now(), period) {
		t.Errorf("the killed process's lease is already expired or released; want it left to expire")
	}
	if !testkit.TopicStagedWrite(t, d.StateDir) {
		t.Errorf("the killed process's stage is not still staging")
	}
	requireUsage(t, ctx, d, bot, "usage after the kill", testkit.TopicBulkUsage(caps))

	// The owner's next adds, from serve over MCP and from another CLI
	// process, wait for the lease to expire, then succeed.
	type outcome struct {
		res     testkit.TopicResult
		err     error
		elapsed time.Duration
	}
	run := func(call func() (testkit.TopicResult, error)) <-chan outcome {
		ch := make(chan outcome, 1)
		go func() {
			r, err := call()
			ch <- outcome{res: r, err: err, elapsed: time.Since(killedAt)}
		}()
		return ch
	}
	mcpCh := run(func() (testkit.TopicResult, error) {
		return testkit.RunMCPTopic(ctx, d.Serve, topicAddReq(viaMCP.Key, testkit.TopicItemStrings(viaMCP.Values)...), bot)
	})
	cliCh := run(func() (testkit.TopicResult, error) {
		return testkit.RunCLITopic(ctx, d.CLI, topicAddReq(viaCLI.Key, testkit.TopicItemStrings(viaCLI.Values)...), bot)
	})
	for name, ch := range map[string]<-chan outcome{testkit.StatusSurfaceMCP: mcpCh, testkit.StatusSurfaceCLI: cliCh} {
		out := <-ch
		if out.err != nil {
			t.Fatalf("the next add on %s: %v", name, out.err)
		}
		requireAddResult(t, "the next add", out.res, bulkAddWant(true, core.TopicOutcomeAdded, len(viaMCP.Values)))
		// The lease was last renewed no earlier than a renewal interval
		// before the kill, so it cannot expire sooner than this after it.
		if floor := period / 2; out.elapsed < floor {
			t.Errorf("the next add on %s returned %s after the kill; want it to wait at least %s for the lease to expire", name, out.elapsed, floor)
		}
	}
	requireUsage(t, ctx, d, bot, "usage after the next adds", testkit.TopicBulkUsage(caps, viaMCP, viaCLI))

	// The held values were never stored: adding them reports added, then
	// already_present.
	readd := topicAddReq(keys[0], testkit.TopicItemStrings(held)...)
	mcp, err := testkit.RunMCPTopic(ctx, d.Serve, readd, bot)
	if err != nil {
		t.Fatalf("re-adding the held values: %v", err)
	}
	requireAddResult(t, "re-adding the held values", mcp, bulkAddWant(true, core.TopicOutcomeAdded, len(held)))
	cli, err := testkit.RunCLITopic(ctx, d.CLI, readd, bot)
	if err != nil {
		t.Fatalf("repeating the held values: %v", err)
	}
	requireAddResult(t, "repeating the held values", cli, bulkAddWant(false, core.TopicOutcomeAlreadyPresent, len(held)))
	requireUsage(t, ctx, d, bot, "usage after the re-add", testkit.TopicBulkUsage(caps,
		testkit.TopicBulkAdd{Key: keys[0], Values: held}, viaMCP, viaCLI))
	requireBulkRecord(t, d, 2*testkit.TopicBulkBatches(len(held)))
}

// bulkStdioBridge is a `recall mcp-stdio` bridge whose stdin the test holds:
// the SDK's session Close waits for a pending call before it closes stdin,
// so a client "closing stdin mid-call" must close the pipe itself.
type bulkStdioBridge struct {
	session *sdk.ClientSession
	stdin   io.WriteCloser
	cmd     *exec.Cmd
}

// startBulkStdioBridge starts a bridge to d's serve declaring the roster
// bot's poster, connects an SDK client over pipes the test owns and, at
// cleanup, closes stdin and waits for the bridge to exit (killing it past
// testkit.TopicBulkProcessWait).
func startBulkStdioBridge(t *testing.T, d *testkit.MatrixDeployment) *bulkStdioBridge {
	t.Helper()
	cmd := bridgeCommand(t, d.StateDir, d.Serve.MCPPort, declareLiteral(testkit.RosterBotFresh.Poster), nil)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("bridge stdin: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("bridge stdout: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start the bridge: %v", err)
	}
	waited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(waited)
	}()
	t.Cleanup(func() {
		_ = stdin.Close()
		select {
		case <-waited:
		case <-time.After(testkit.TopicBulkProcessWait):
			_ = cmd.Process.Kill()
			<-waited
		}
	})
	client := sdk.NewClient(&sdk.Implementation{Name: "recall-acceptance-bulk-client", Version: "0.1.0"}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), bridgeDialTimeout)
	defer cancel()
	session, err := client.Connect(ctx, &sdk.IOTransport{Reader: stdout, Writer: stdin}, nil)
	if err != nil {
		t.Fatalf("connect to the bridge: %v", err)
	}
	return &bulkStdioBridge{session: session, stdin: stdin, cmd: cmd}
}

func TestTopicsBulk_McpDisconnectAbandonsStageAtOnce(t *testing.T) {
	t.Parallel()
	// start opens a session on d, starts the held add on it and returns the
	// call's channel and the way the caller goes away.
	type goesAway func(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, bot testkit.SurfaceCaller, req testkit.TopicRequest) (<-chan testkit.TopicCallOutcome, func())
	cases := []struct {
		name  string
		start goesAway
	}{
		{"dropped HTTP connection", func(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, bot testkit.SurfaceCaller, req testkit.TopicRequest) (<-chan testkit.TopicCallOutcome, func()) {
			s := testkit.DialTopicDroppable(ctx, t, d.Serve, bot)
			ch := testkit.StartTopicMCPCall(ctx, s.Session, req)
			testkit.WaitTopicStageHeld(t, d.StateDir, testkit.TopicBulkBatches(len(req.Values)), testkit.TopicTxLogSource(testkit.TopicTxLogPath(d.Env)))
			return ch, func() {
				if n := s.Drop(); n == 0 {
					t.Fatalf("the session had no connection to drop")
				}
			}
		}},
		{"bridge client closes stdin", func(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, bot testkit.SurfaceCaller, req testkit.TopicRequest) (<-chan testkit.TopicCallOutcome, func()) {
			b := startBulkStdioBridge(t, d)
			ch := testkit.StartTopicMCPCall(ctx, b.session, req)
			testkit.WaitTopicStageHeld(t, d.StateDir, testkit.TopicBulkBatches(len(req.Values)), testkit.TopicTxLogSource(testkit.TopicTxLogPath(d.Env)))
			return ch, func() {
				if err := b.stdin.Close(); err != nil {
					t.Fatalf("close the bridge's stdin: %v", err)
				}
			}
		}},
		{"bridge process killed", func(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, bot testkit.SurfaceCaller, req testkit.TopicRequest) (<-chan testkit.TopicCallOutcome, func()) {
			b := spawnBridgeDeclaring(t, d.StateDir, d.Serve.MCPPort, declareLiteral(testkit.RosterBotFresh.Poster))
			ch := testkit.StartTopicMCPCall(ctx, b.Session, req)
			testkit.WaitTopicStageHeld(t, d.StateDir, testkit.TopicBulkBatches(len(req.Values)), testkit.TopicTxLogSource(testkit.TopicTxLogPath(d.Env)))
			return ch, func() {
				if err := b.Cmd.Process.Kill(); err != nil {
					t.Fatalf("kill the bridge: %v", err)
				}
			}
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctx := bulkCtx(t)
			period := testkit.TopicBulkLongLeasePeriod
			d, _ := startHeldDeployment(t, period)
			bot := d.Caller(testkit.RosterBotFresh)
			caps := testkit.TopicsConfigDefaults()
			keys := testkit.TopicAddKeys(3)
			held := testkit.TopicBulkValues(testkit.TopicStoreOverThreshold, 0)
			next := testkit.TopicBulkAdd{Key: keys[1], Values: testkit.TopicBulkValues(testkit.TopicStoreAtThreshold/100, 1)}
			nextCLI := testkit.TopicBulkAdd{Key: keys[2], Values: testkit.TopicBulkValues(testkit.TopicStoreAtThreshold/100, 2)}

			call, goAway := c.start(t, ctx, d, bot, topicAddReq(keys[0], testkit.TopicItemStrings(held)...))
			if !testkit.TopicLeaseUnexpired(t, d.StateDir, time.Now(), period) {
				t.Fatalf("a held stage's lease is not unexpired before the caller goes away")
			}
			goAway()

			// Abandoned and released at once: the lease period is far past
			// the wait, so only a release could clear it in time.
			testkit.WaitTopicStageAbandoned(t, d.StateDir, period)
			stages := bulkStages(t, d)
			if len(stages) != 1 || stages[0].Kind != store.TopicStageAdd || stages[0].State != store.TopicStageAbandoned {
				t.Errorf("stages after the caller went away: %+v; want exactly one abandoned add stage", stages)
			}
			if out := testkit.WaitTopicCall(t, call); out.Err == nil && !out.Result.IsError {
				t.Errorf("the held add reported success to a caller that went away: %q", out.Result.Output)
			}
			requireUsage(t, ctx, d, bot, "usage after the caller went away", testkit.TopicBulkUsage(caps))

			// The owner's next writes proceed without waiting for a lease.
			nextCtx, cancel := context.WithTimeout(ctx, testkit.TopicPauseWaitDeadline)
			defer cancel()
			mcp, err := testkit.RunMCPTopic(nextCtx, d.Serve, topicAddReq(next.Key, testkit.TopicItemStrings(next.Values)...), bot)
			if err != nil {
				t.Fatalf("the owner's next add over MCP: %v", err)
			}
			requireAddResult(t, "the next add", mcp, bulkAddWant(true, core.TopicOutcomeAdded, len(next.Values)))
			cli, err := testkit.RunCLITopic(nextCtx, d.CLI, topicAddReq(nextCLI.Key, testkit.TopicItemStrings(nextCLI.Values)...), bot)
			if err != nil {
				t.Fatalf("the owner's next add from the CLI: %v", err)
			}
			requireAddResult(t, "the next add", cli, bulkAddWant(true, core.TopicOutcomeAdded, len(nextCLI.Values)))
			requireUsage(t, ctx, d, bot, "usage after the next adds", testkit.TopicBulkUsage(caps, next, nextCLI))
		})
	}
}

// bulkHold starts a held staged add of the values under key over MCP as bot
// and waits until its stage is held; it returns the call's channel.
func bulkHold(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, bot testkit.SurfaceCaller, key string, vals [][]byte) <-chan testkit.TopicCallOutcome {
	t.Helper()
	s, err := testkit.DialMCPHTTPCaller(ctx, d.Serve.MCPURL, bot)
	if err != nil {
		t.Fatalf("dial serve: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ch := testkit.StartTopicMCPCall(ctx, s.ClientSession, topicAddReq(key, testkit.TopicItemStrings(vals)...))
	testkit.WaitTopicStageHeld(t, d.StateDir, testkit.TopicBulkBatches(len(vals)), testkit.TopicTxLogSource(testkit.TopicTxLogPath(d.Env)))
	return ch
}

func TestTopicsBulk_MessageSearchAnswersDuringHeldStage(t *testing.T) {
	t.Parallel()
	ctx := bulkCtx(t)
	d, pause := startHeldDeployment(t, testkit.TopicBulkLongLeasePeriod)
	bot := d.Caller(testkit.RosterBotFresh)
	vals := testkit.TopicBulkValues(testkit.TopicStoreOverThreshold, 0)
	req := testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse), Caller: bot}

	pages := func(what string) map[string]int {
		t.Helper()
		out := map[string]int{}
		for surface, o := range d.Query(t, ctx, req) {
			if o.Refused || o.Page == nil {
				t.Fatalf("%s: message search on %s refused %q; want a page", what, surface, o.Text)
			}
			out[surface] = len(o.Page.Results)
		}
		if len(out) != 2 {
			t.Fatalf("%s: %d surface(s) answered message search; want 2", what, len(out))
		}
		return out
	}
	before := pages("before the hold")
	call := bulkHold(t, ctx, d, bot, testkit.TopicKeyPlaceholder, vals)
	during := pages("during the hold")
	for surface, n := range before {
		if during[surface] != n {
			t.Errorf("message search on %s returned %d results during the hold, %d before", surface, during[surface], n)
		}
	}

	testkit.ReleaseTopicPause(t, pause)
	out := testkit.WaitTopicCall(t, call)
	if out.Err != nil || out.Result.Rejected() {
		t.Fatalf("the held add after release: err %v, rejected %v (%q)", out.Err, out.Result.Rejected(), out.Result.ErrorText)
	}
	requireAddResult(t, "the held add", out.Result, bulkAddWant(true, core.TopicOutcomeAdded, len(vals)))
}

func TestTopicsBulk_CrashAfterPublishKeepsEveryValue(t *testing.T) {
	t.Parallel()
	ctx := bulkCtx(t)
	d, pause := startHeldDeployment(t, testkit.TopicBulkLongLeasePeriod)
	bot := d.Caller(testkit.RosterBotFresh)
	caps := testkit.TopicsConfigDefaults()
	key := testkit.TopicKeyPlaceholder
	vals := testkit.TopicBulkValues(testkit.TopicStoreOverThreshold, 0)

	call := bulkHold(t, ctx, d, bot, key, vals)
	testkit.ReleaseTopicPause(t, pause)
	out := testkit.WaitTopicCall(t, call)
	if out.Err != nil {
		t.Fatalf("the held add after release: %v", out.Err)
	}
	requireAddResult(t, "the held add", out.Result, bulkAddWant(true, core.TopicOutcomeAdded, len(vals)))

	// Kill serve (SIGKILL) after the add returned, and start it again.
	if err := d.Serve.Cmd.Process.Kill(); err != nil {
		t.Fatalf("kill serve: %v", err)
	}
	_ = d.Serve.Close()
	d.Serve = nil
	d.Start(t)

	requireUsage(t, ctx, d, bot, "usage after the crash", testkit.TopicBulkUsage(caps, testkit.TopicBulkAdd{Key: key, Values: vals}))
	res := d.Topic(t, ctx, topicAddReq(key, testkit.TopicItemStrings(vals)...), bot)
	if err := testkit.CheckTopicEquivalence(res); err != nil {
		t.Error(err)
	}
	for _, r := range res {
		requireAddResult(t, "re-adding after the crash", r, bulkAddWant(false, core.TopicOutcomeAlreadyPresent, len(vals)))
	}
	requireBulkRecord(t, d, testkit.TopicBulkBatches(len(vals)))
}

// ---------------------------------------------------------------------
// Abandonment and clean-up across processes (Epic 3)
// ---------------------------------------------------------------------

// bulkCleanupBatches is how many clean-up batches' worth of values the stage
// of the mid-clean-up test holds: enough that clean-up takes several spaced
// batches, so a kill can land between the first and the last.
const bulkCleanupBatches = 10

// bulkRecords reads the transaction record at path as it stands (nothing
// when the file does not exist yet).
func bulkRecords(path string) []store.TopicTxStats {
	return testkit.TopicTxLogSource(path)()
}

// bulkCommitted counts the committed records of kind in recs.
func bulkCommitted(recs []store.TopicTxStats, kind store.TopicTxKind) int {
	n := 0
	for _, rec := range recs {
		if rec.Kind == kind && rec.Committed {
			n++
		}
	}
	return n
}

// bulkWaitCommitted waits until the record at path holds at least n committed
// records of kind.
func bulkWaitCommitted(t *testing.T, path string, kind store.TopicTxKind, n int) {
	t.Helper()
	testkit.WaitTopicCondition(t, fmt.Sprintf("%d committed %s record(s)", n, kind), func() (bool, string) {
		got := bulkCommitted(bulkRecords(path), kind)
		return got >= n, fmt.Sprintf("%d committed", got)
	})
}

// bulkNoBatchFor fails t if the record at path gains a committed clean-up
// batch within window. The record is the only signal there is for "did not
// happen", so the check is a bounded observation: it polls until the window
// ends.
func bulkNoBatchFor(t *testing.T, path string, window time.Duration) {
	t.Helper()
	deadline := time.Now().Add(window)
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for time.Now().Before(deadline) {
		if n := bulkCommitted(bulkRecords(path), store.TopicTxCleanup); n != 0 {
			t.Fatalf("%d clean-up batch(es) committed while clean-up was held", n)
		}
		<-tick.C
	}
}

// bulkHoldWindow is how long a "held" observation lasts: past one idle poll
// of the clean-up loop and one batch spacing, so a loop that ignored its hold
// would have committed a batch inside it.
const bulkHoldWindow = worker.DefaultTopicCleanupPollInterval + store.TopicBatchSpacing

// bulkCheckRecord requires the row budget and the rest of the limits and the
// 150 ms spacing across every process to hold over recs. The write-lock hold
// is logged, not asserted: the untagged tier asserts no latency.
func bulkCheckRecord(t *testing.T, recs []store.TopicTxStats) {
	t.Helper()
	if err := testkit.CheckTopicTxLimits(recs); err != nil {
		t.Errorf("row budget and limits over the merged record: %v", err)
	}
	if err := testkit.CheckTopicTxSpacing(recs); err != nil {
		t.Errorf("batch spacing over the merged record: %v", err)
	}
	t.Logf("Topic transaction record: %d records, CheckTopicTxHolds: %v", len(recs), testkit.CheckTopicTxHolds(recs))
}

// requireCleanupRecord reads the merged record at path and requires the
// launchers' checks (limits and spacing across every process) to pass and
// at least sweeps committed expired-lease sweeps and one committed clean-up
// batch in it. It returns the record.
func requireCleanupRecord(t *testing.T, path string, sweeps int) []store.TopicTxStats {
	t.Helper()
	recs, err := testkit.ReadTopicTxLog(path)
	if err != nil {
		t.Fatalf("read the Topic transaction record: %v", err)
	}
	bulkCheckRecord(t, recs)
	if got := bulkCommitted(recs, store.TopicTxCleanup); got < 1 {
		t.Errorf("the merged record holds %d committed clean-up batches; want at least 1", got)
	}
	if got := bulkCommitted(recs, store.TopicTxLeaseSweep); got < sweeps {
		t.Errorf("the merged record holds %d committed expired-lease sweeps; want at least %d", got, sweeps)
	}
	return recs
}

// requireUsageOn reads usage on one surface as c and requires exactly want.
func requireUsageOn(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, surface string, c testkit.SurfaceCaller, what string, want core.TopicUsageResult) {
	t.Helper()
	r := d.TopicOn(t, ctx, surface, topicUsageReq(), c)
	if r.Rejected() || r.Usage == nil || *r.Usage != want {
		t.Errorf("%s on %s: rejected %v (%q), usage %+v; want %+v", what, surface, r.Rejected(), r.ErrorText, r.Usage, want)
	}
}

// requireNoStages requires that d's database holds no stage record.
func requireNoStages(t *testing.T, d *testkit.MatrixDeployment, what string) {
	t.Helper()
	if stages := bulkStages(t, d); len(stages) != 0 {
		t.Errorf("%s: stages %+v; want none", what, stages)
	}
}

// requireKeyFree requires that key can be created over MCP with a few values
// and that usage then equals exactly those values: nothing of a cleaned-up
// stage is left to collide with it or to count against the owner.
func requireKeyFree(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, bot testkit.SurfaceCaller, key string) {
	t.Helper()
	add := testkit.TopicBulkAdd{Key: key, Values: testkit.TopicBulkValues(testkit.TopicStoreAtThreshold/100, 1)}
	res := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, topicAddReq(add.Key, testkit.TopicItemStrings(add.Values)...), bot)
	requireAddResult(t, "the add of the freed key", res, bulkAddWant(true, core.TopicOutcomeAdded, len(add.Values)))
	requireUsage(t, ctx, d, bot, "usage after the add of the freed key", testkit.TopicBulkUsage(testkit.TopicsConfigDefaults(), add))
}

// bulkLeaseEnv is the entry that gives a process lease period period.
func bulkLeaseEnv(period time.Duration) string {
	return store.TopicLeaseTTLEnvVar + "=" + testkit.TopicStoreLeaseTTLValue(period)
}

// bulkKillCLIStage starts a CLI staged add of the held values under key
// held before its publish, waits for the stage, kills the process and
// requires that the stage is still staging and that nothing is visible.
func bulkKillCLIStage(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, bot testkit.SurfaceCaller, key string, period time.Duration) {
	t.Helper()
	held := testkit.TopicBulkValues(testkit.TopicStoreOverThreshold, 0)
	pause := testkit.TopicPauseFile(t)
	t.Cleanup(func() { testkit.ReleaseTopicPause(t, pause) })
	req := topicAddReq(key)
	req.Input = testkit.TopicInput{Mode: testkit.TopicInputStdin, Items: testkit.TopicItemStrings(held)}
	proc := testkit.StartTopicCLI(ctx, t, d.CLI, req, bot, testkit.TopicPauseEnv(pause, period))
	testkit.WaitTopicStageHeld(t, d.StateDir, testkit.TopicBulkBatches(len(held)), testkit.TopicTxLogSource(testkit.TopicTxLogPath(d.Env)))
	proc.Kill(t)
	if !testkit.TopicStagedWrite(t, d.StateDir) {
		t.Fatalf("the killed process's stage is not still staging")
	}
	requireUsageOn(t, ctx, d, testkit.StatusSurfaceCLI, bot, "usage after the kill", testkit.TopicBulkUsage(testkit.TopicsConfigDefaults()))
}

func TestTopicsBulk_KilledCLIStageIsAbandonedAndCleanedAtServeStart(t *testing.T) {
	t.Parallel()
	ctx := bulkCtx(t)
	period := testkit.TopicBulkKilledLeasePeriod
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	bot := d.Caller(testkit.RosterBotFresh)
	caps := testkit.TopicsConfigDefaults()
	key := testkit.TopicKeyPlaceholder

	bulkKillCLIStage(t, ctx, d, bot, key, period)
	testkit.WaitTopicCondition(t, "the killed stage's lease expired", func() (bool, string) {
		held := testkit.TopicLeaseUnexpired(t, d.StateDir, time.Now(), period)
		return !held, "the lease is still unexpired"
	})

	// Serve starts with its clean-up held, so the abandoned stage and the
	// work it leaves can be read before any of it is removed.
	hold := testkit.TopicCleanupHoldFile(t)
	t.Cleanup(func() { testkit.ReleaseTopicCleanupHold(t, hold) })
	d.SetEnv(t, bulkLeaseEnv(period), testkit.TopicCleanupHoldEnv(hold))
	d.Start(t)
	testkit.WaitTopicStageAbandoned(t, d.StateDir, period)
	stages := bulkStages(t, d)
	if len(stages) != 1 || stages[0].Kind != store.TopicStageAdd || stages[0].State != store.TopicStageAbandoned {
		t.Errorf("stages after serve started: %+v; want exactly one abandoned add stage", stages)
	}
	if _, outstanding := testkit.TopicCleanupOutstanding(t, d.StateDir); !outstanding {
		t.Errorf("no clean-up outstanding for the abandoned stage")
	}
	requireUsage(t, ctx, d, bot, "usage with the abandoned stage not yet cleaned up", testkit.TopicBulkUsage(caps))

	testkit.ReleaseTopicCleanupHold(t, hold)
	testkit.WaitTopicCleanupDone(t, d.StateDir)
	requireNoStages(t, d, "after clean-up")
	testkit.CheckTopicConsistency(t, d.StateDir)
	requireKeyFree(t, ctx, d, bot, key)
	requireCleanupRecord(t, testkit.TopicTxLogPath(d.Env), 1)
}

func TestTopicsBulk_KilledCLIStageIsAbandonedAndCleanedWhileServeRuns(t *testing.T) {
	t.Parallel()
	ctx := bulkCtx(t)
	period := testkit.TopicBulkKilledLeasePeriod
	d := startUnseededTopicDeployment(t, nil, bulkLeaseEnv(period))
	bot := d.Caller(testkit.RosterBotFresh)
	caps := testkit.TopicsConfigDefaults()
	key := testkit.TopicKeyPlaceholder

	bulkKillCLIStage(t, ctx, d, bot, key, period)

	// No write follows the kill: the sweep alone abandons the stage once its
	// lease expires, and clean-up removes the rows.
	testkit.WaitTopicCondition(t, "the killed stage swept and cleaned up", func() (bool, string) {
		stages := bulkStages(t, d)
		kind, outstanding := testkit.TopicCleanupOutstanding(t, d.StateDir)
		return len(stages) == 0 && !outstanding, fmt.Sprintf("stages %+v, clean-up outstanding %v (%q)", stages, outstanding, kind)
	})
	testkit.CheckTopicConsistency(t, d.StateDir)
	requireUsage(t, ctx, d, bot, "usage after clean-up", testkit.TopicBulkUsage(caps))
	requireKeyFree(t, ctx, d, bot, key)
	requireCleanupRecord(t, testkit.TopicTxLogPath(d.Env), 1)
}

func TestTopicsBulk_KilledServeMidCleanupIsFinishedByTheNextServe(t *testing.T) {
	t.Parallel()
	ctx := bulkCtx(t)
	period := testkit.TopicBulkLongLeasePeriod
	pause := testkit.TopicPauseFile(t)
	hold := testkit.TopicCleanupHoldFile(t)
	d := startUnseededTopicDeployment(t, nil, append(testkit.TopicPauseEnv(pause, period), testkit.TopicCleanupHoldEnv(hold))...)
	t.Cleanup(func() { testkit.ReleaseTopicPause(t, pause) })
	t.Cleanup(func() { testkit.ReleaseTopicCleanupHold(t, hold) })
	bot := d.Caller(testkit.RosterBotFresh)
	caps := testkit.TopicsConfigDefaults()
	key := testkit.TopicKeyPlaceholder
	vals := testkit.TopicBulkValues(bulkCleanupBatches*testkit.TopicStoreAtThreshold, 0)
	txLog := testkit.TopicTxLogPath(d.Env)

	// A stage big enough for several clean-up batches, abandoned at once by
	// its caller going away, with clean-up held until the test is ready.
	s := testkit.DialTopicDroppable(ctx, t, d.Serve, bot)
	call := testkit.StartTopicMCPCall(ctx, s.Session, topicAddReq(key, testkit.TopicItemStrings(vals)...))
	testkit.WaitTopicStageHeld(t, d.StateDir, testkit.TopicBulkBatches(len(vals)), testkit.TopicTxLogSource(txLog))
	if n := s.Drop(); n == 0 {
		t.Fatalf("the session had no connection to drop")
	}
	testkit.WaitTopicStageAbandoned(t, d.StateDir, period)
	_ = testkit.WaitTopicCall(t, call)
	want := testkit.TopicBulkUsage(caps)
	requireUsage(t, ctx, d, bot, "usage before clean-up", want)

	// Release clean-up and kill serve after its first batch, while work is
	// still outstanding.
	testkit.ReleaseTopicCleanupHold(t, hold)
	bulkWaitCommitted(t, txLog, store.TopicTxCleanup, 1)
	if err := d.Serve.Cmd.Process.Kill(); err != nil {
		t.Fatalf("kill serve: %v", err)
	}
	_ = d.Serve.Close()
	d.Serve = nil
	killedAfter := bulkCommitted(bulkRecords(txLog), store.TopicTxCleanup)
	if kind, outstanding := testkit.TopicCleanupOutstanding(t, d.StateDir); !outstanding {
		t.Fatalf("clean-up was already finished (%d batches) when serve was killed; the stage is too small for the kill to land mid-clean-up", killedAfter)
	} else {
		t.Logf("serve killed after %d clean-up batch(es), first outstanding kind %q", killedAfter, kind)
	}
	requireUsageOn(t, ctx, d, testkit.StatusSurfaceCLI, bot, "usage after the kill", want)

	// A restarted serve finishes the work from what the first one committed.
	d.Start(t)
	requireUsage(t, ctx, d, bot, "usage after the restart", want)
	testkit.WaitTopicCleanupDone(t, d.StateDir)
	requireNoStages(t, d, "after the restarted serve's clean-up")
	testkit.CheckTopicConsistency(t, d.StateDir)
	requireUsage(t, ctx, d, bot, "usage after clean-up", want)
	requireKeyFree(t, ctx, d, bot, key)
	recs := requireCleanupRecord(t, txLog, 0)
	if got := bulkCommitted(recs, store.TopicTxCleanup); got <= killedAfter {
		t.Errorf("the restarted serve committed no clean-up batch: %d in all, %d before the kill", got, killedAfter)
	}
}

func TestTopicsBulk_UpgradeHoldsCleanupButNotTheSweep(t *testing.T) {
	t.Parallel()
	const oldModel = testkit.UpgradeFakeModelIDAlpha
	const newModel = testkit.UpgradeFakeModelIDBeta
	const newSeed = testkit.UpgradeFakeSeedBeta
	expiredOwner := testkit.JSONLPosterID(testkit.JSONLBotTwo)

	dir := t.TempDir()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	testkit.WithActiveModelInDB(t, dir, oldModel)
	seed := testkit.SeedUpgradeCorpus(t, dir, ct, oldModel, buildDurableProgressCorpus(atomicFlipCorpusSize))
	wantTotal := seed.EmbeddingCount
	// Clean-up outstanding for one owner and an expired stage for another.
	testkit.SeedTopicBackgroundWork(t, dir)
	testkit.WithConfigModel(t, dir, newModel)
	llmSrv := startFakeLlamaServer(t)

	gate := filepath.Join(t.TempDir(), "pause-before-flip.gate")
	txLog := filepath.Join(t.TempDir(), "topic-tx.log")
	t.Cleanup(func() {
		recs, err := testkit.ReadTopicTxLog(txLog)
		if errors.Is(err, fs.ErrNotExist) {
			return
		}
		if err != nil {
			t.Errorf("Topic transaction record: %v", err)
			return
		}
		bulkCheckRecord(t, recs)
	})
	env := []string{
		fake.EnvFakeModelID + "=" + newModel,
		fake.EnvFakeBasisSeed + "=" + fmt.Sprintf("0x%016x", newSeed),
		upgrade.PauseBeforeFlipEnvVar + "=" + gate,
		config.LLMEndpointEnvVar + "=" + llmSrv.URL,
		store.TopicTxLogEnvVar + "=" + txLog,
	}
	runCtx, runCancel := context.WithTimeout(t.Context(), atomicFlipCompleteBudget)
	defer runCancel()
	cmd, buf, _, _ := startServe(t, runCtx, dir, env...)
	subprocessDone := make(chan error, 1)
	go func() { subprocessDone <- cmd.Wait() }()
	t.Cleanup(func() {
		runCancel()
		select {
		case <-subprocessDone:
		case <-time.After(5 * time.Second):
		}
	})
	insp := testkit.OpenStateForInspection(t, dir)

	// Parked before the flip: the upgrade is in progress and not finished.
	readyCtx, readyCancel := context.WithTimeout(runCtx, atomicFlipReadyBudget)
	defer readyCancel()
	waitForDurableDone(t, readyCtx, insp.DB(), wantTotal, wantTotal, subprocessDone, buf)

	// The sweep is not held: the expired stage is abandoned.
	testkit.WaitTopicStageAbandoned(t, dir, 0)
	bulkWaitCommitted(t, txLog, store.TopicTxLeaseSweep, 1)
	// Clean-up is: nothing outstanding is worked while the upgrade runs.
	bulkNoBatchFor(t, txLog, bulkHoldWindow)
	if row := testkit.ReadUpgradeStateRow(t, insp.DB()); !row.InProgress {
		t.Fatalf("the upgrade finished during the observation window: %+v; the hold was not observed", row)
	}
	if _, outstanding := testkit.TopicCleanupOutstanding(t, dir); !outstanding {
		t.Fatalf("no clean-up outstanding during the hold; the held work was not observed")
	}

	// The upgrade completes and clean-up with it.
	if err := os.WriteFile(gate, []byte("go\n"), 0o600); err != nil {
		t.Fatalf("create the pause-before-flip gate: %v", err)
	}
	testkit.WaitTopicCleanupDone(t, dir)
	if stages := testkit.TopicStageStates(t, dir); len(stages) != 0 {
		t.Errorf("stages after clean-up: %+v; want none", stages)
	}
	if n := testkit.TopicCountOf(t, dir, expiredOwner); n != 0 {
		t.Errorf("the owner of the abandoned stage has %d Topic(s); want none, so its key is free", n)
	}
	testkit.CheckTopicConsistency(t, dir)
	requireCleanupRecord(t, txLog, 1)
}

func TestTopicsBulk_CleanupHoldFileHoldsBatchesUntilItExists(t *testing.T) {
	t.Parallel()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	testkit.SeedTopicBackgroundWork(t, d.StateDir)
	hold := testkit.TopicCleanupHoldFile(t)
	t.Cleanup(func() { testkit.ReleaseTopicCleanupHold(t, hold) })
	d.SetEnv(t, testkit.TopicCleanupHoldEnv(hold))
	d.Start(t)
	txLog := testkit.TopicTxLogPath(d.Env)

	// The loop is up once it has swept the expired stage; held, it commits no
	// clean-up batch whatever is outstanding.
	bulkWaitCommitted(t, txLog, store.TopicTxLeaseSweep, 1)
	bulkNoBatchFor(t, txLog, bulkHoldWindow)
	if _, outstanding := testkit.TopicCleanupOutstanding(t, d.StateDir); !outstanding {
		t.Fatalf("no clean-up outstanding while held; the held work was not observed")
	}

	testkit.ReleaseTopicCleanupHold(t, hold)
	testkit.WaitTopicCleanupDone(t, d.StateDir)
	requireNoStages(t, d, "after clean-up")
	testkit.CheckTopicConsistency(t, d.StateDir)
	requireCleanupRecord(t, txLog, 1)
}
