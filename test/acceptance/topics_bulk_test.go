package acceptance

// Topic mutations across processes: permitted read-bound staged adds, removes
// and alias adds; killed CLI holders, dropped HTTP clients and stdio bridge
// disconnects; expiry, startup recovery and resident sweep; atomic publication,
// held-stage read/status invisibility and message isolation. Full large merge
// and delete workloads still exercise multiple cleanup batches and restarts.
//
// All populations are test-owned and successful public setup uses explicit
// bounded calls. Staging proofs observe real stages and leases for actual
// mutations, rather than treating independently committed chunks as staging.
// Every process records transaction limits and cross-process spacing; waits
// observe stage, lease, gate or cleanup state. Untagged lock holds are recorded
// without a latency assertion. No real sidecar is used.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
	"github.com/gabemahoney/recall/internal/upgrade"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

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

// bulkAddWant reports stored at all n supplied positions.
func bulkAddWant(n int) core.TopicAddResult {
	return core.TopicAddResult{Outcomes: testkit.TopicStoredOutcomes(n)}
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
// the limits, configured spacing), holds recorded on every committed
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
	if err := testkit.CheckTopicTxSpacing(recs, testkit.TopicBatchSpacingForEnv(d.Env)); err != nil {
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

func TestTopicsBulk_ReadBoundStagedAddOnBothSurfaces(t *testing.T) {
	t.Parallel()
	key := testkit.TopicKeyPlaceholder
	vals := testkit.TopicStoreBulkValues(testkit.TopicReadBoundMutationValues)
	caps := testkit.TopicsConfigDefaults()
	var mu sync.Mutex
	results := map[string]testkit.TopicResult{}
	t.Run("surfaces", func(t *testing.T) {
		for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
			t.Run(surface, func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				d := startUnseededTopicDeployment(t, nil)
				bot := d.Caller(testkit.RosterBotFresh)
				seed := bulkPrepareReadBound(t, d, key, nil, vals...)
				req := topicAddReq(key, testkit.TopicItemStrings(vals)...)

				first := d.TopicOn(t, ctx, surface, req, bot)
				requireAddResult(t, "the staged add", first, bulkAddWant(len(vals)))
				mu.Lock()
				results[surface] = first
				mu.Unlock()
				stages := bulkStages(t, d)
				if len(stages) != 1 || stages[0].Kind != store.TopicStageAdd || stages[0].State != store.TopicStagePublished {
					t.Errorf("stages after the add: %+v; want exactly one published add stage", stages)
				}
				want := testkit.TopicBulkUsage(caps, testkit.TopicBulkAdd{Key: key, Values: slices.Concat(seed, vals)})
				requireUsage(t, ctx, d, bot, "usage after the add", want)

				repeat := d.TopicOn(t, ctx, surface, req, bot)
				requireAddResult(t, "the repeat", repeat, bulkAddWant(len(vals)))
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
	ctx := t.Context()
	d := startUnseededTopicDeployment(t, nil)
	bot := d.Caller(testkit.RosterBotFresh)
	caps := testkit.TopicsConfigDefaults()
	keys := testkit.TopicAddKeys(3)
	held := testkit.TopicBulkValues(testkit.TopicReadBoundMutationValues, 0)
	seed := bulkPrepareReadBound(t, d, keys[0], nil, held...)
	baseline := testkit.TopicBulkAdd{Key: keys[0], Values: seed}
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
	requireUsage(t, ctx, d, bot, "usage after the kill", testkit.TopicBulkUsage(caps, baseline))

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
		requireAddResult(t, "the next add", out.res, bulkAddWant(len(viaMCP.Values)))
		// The lease was last renewed no earlier than a renewal interval
		// before the kill, so it cannot expire sooner than this after it.
		if floor := period / 2; out.elapsed < floor {
			t.Errorf("the next add on %s returned %s after the kill; want it to wait at least %s for the lease to expire", name, out.elapsed, floor)
		}
	}
	requireUsage(t, ctx, d, bot, "usage after the next adds", testkit.TopicBulkUsage(caps, baseline, viaMCP, viaCLI))

	// The held values were never stored. Adding them and repeating the call
	// both report stored at every position.
	readd := req
	mcp, err := testkit.RunMCPTopic(ctx, d.Serve, readd, bot)
	if err != nil {
		t.Fatalf("re-adding the held values: %v", err)
	}
	requireAddResult(t, "re-adding the held values", mcp, bulkAddWant(len(held)))
	cli, err := testkit.RunCLITopic(ctx, d.CLI, readd, bot)
	if err != nil {
		t.Fatalf("repeating the held values: %v", err)
	}
	requireAddResult(t, "repeating the held values", cli, bulkAddWant(len(held)))
	requireUsage(t, ctx, d, bot, "usage after the re-add", testkit.TopicBulkUsage(caps,
		testkit.TopicBulkAdd{Key: keys[0], Values: slices.Concat(seed, held)}, viaMCP, viaCLI))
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
			ctx := t.Context()
			period := testkit.TopicBulkLongLeasePeriod
			d, _ := startHeldDeployment(t, period)
			bot := d.Caller(testkit.RosterBotFresh)
			caps := testkit.TopicsConfigDefaults()
			keys := testkit.TopicAddKeys(3)
			held := testkit.TopicBulkValues(testkit.TopicReadBoundMutationValues, 0)
			seed := bulkPrepareReadBound(t, d, keys[0], nil, held...)
			baseline := testkit.TopicBulkAdd{Key: keys[0], Values: seed}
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
			requireUsage(t, ctx, d, bot, "usage after the caller went away", testkit.TopicBulkUsage(caps, baseline))

			// The owner's next writes proceed without waiting for a lease.
			mcp, err := testkit.RunMCPTopic(ctx, d.Serve, topicAddReq(next.Key, testkit.TopicItemStrings(next.Values)...), bot)
			if err != nil {
				t.Fatalf("the owner's next add over MCP: %v", err)
			}
			requireAddResult(t, "the next add", mcp, bulkAddWant(len(next.Values)))
			cli, err := testkit.RunCLITopic(ctx, d.CLI, topicAddReq(nextCLI.Key, testkit.TopicItemStrings(nextCLI.Values)...), bot)
			if err != nil {
				t.Fatalf("the owner's next add from the CLI: %v", err)
			}
			requireAddResult(t, "the next add", cli, bulkAddWant(len(nextCLI.Values)))
			requireUsage(t, ctx, d, bot, "usage after the next adds", testkit.TopicBulkUsage(caps, baseline, next, nextCLI))
		})
	}
}

// bulkHold starts a held staged add of the values under key over MCP as bot
// and waits until its stage is held; it returns the call's channel.
func bulkHold(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, bot testkit.SurfaceCaller, key string, vals [][]byte) (<-chan testkit.TopicCallOutcome, [][]byte) {
	t.Helper()
	seed := bulkPrepareReadBound(t, d, key, nil, vals...)
	s, err := testkit.DialMCPHTTPCaller(ctx, d.Serve.MCPURL, bot)
	if err != nil {
		t.Fatalf("dial serve: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ch := testkit.StartTopicMCPCall(ctx, s.ClientSession, topicAddReq(key, testkit.TopicItemStrings(vals)...))
	testkit.WaitTopicStageHeld(t, d.StateDir, testkit.TopicBulkBatches(len(vals)), testkit.TopicTxLogSource(testkit.TopicTxLogPath(d.Env)))
	return ch, seed
}

func TestTopicsBulk_MessageSearchAnswersDuringHeldStage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d, pause := startHeldDeployment(t, testkit.TopicBulkLongLeasePeriod)
	bot := d.Caller(testkit.RosterBotFresh)
	vals := testkit.TopicBulkValues(testkit.TopicReadBoundMutationValues, 0)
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
	call, _ := bulkHold(t, ctx, d, bot, testkit.TopicKeyPlaceholder, vals)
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
	requireAddResult(t, "the held add", out.Result, bulkAddWant(len(vals)))
}

func TestTopicsBulk_CrashAfterPublishKeepsEveryValue(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d, pause := startHeldDeployment(t, testkit.TopicBulkLongLeasePeriod)
	bot := d.Caller(testkit.RosterBotFresh)
	caps := testkit.TopicsConfigDefaults()
	key := testkit.TopicKeyPlaceholder
	vals := testkit.TopicBulkValues(testkit.TopicReadBoundMutationValues, 0)

	call, seed := bulkHold(t, ctx, d, bot, key, vals)
	testkit.ReleaseTopicPause(t, pause)
	out := testkit.WaitTopicCall(t, call)
	if out.Err != nil {
		t.Fatalf("the held add after release: %v", out.Err)
	}
	requireAddResult(t, "the held add", out.Result, bulkAddWant(len(vals)))

	// Kill serve (SIGKILL) after the add returned, and start it again.
	if err := d.Serve.Cmd.Process.Kill(); err != nil {
		t.Fatalf("kill serve: %v", err)
	}
	_ = d.Serve.Close()
	d.Serve = nil
	d.Start(t)

	requireUsage(t, ctx, d, bot, "usage after the crash", testkit.TopicBulkUsage(caps, testkit.TopicBulkAdd{Key: key, Values: slices.Concat(seed, vals)}))
	res := d.Topic(t, ctx, topicAddReq(key, testkit.TopicItemStrings(vals)...), bot)
	if err := testkit.CheckTopicEquivalence(res); err != nil {
		t.Error(err)
	}
	for _, r := range res {
		requireAddResult(t, "re-adding after the crash", r, bulkAddWant(len(vals)))
	}
	requireBulkRecord(t, d, testkit.TopicBulkBatches(len(vals)))
}

// ---------------------------------------------------------------------
// Abandonment and clean-up across processes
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
		recs := bulkRecords(path)
		for _, kind := range []store.TopicTxKind{store.TopicTxCleanup, store.TopicTxChunkDeletion, store.TopicTxCompaction} {
			if n := bulkCommitted(recs, kind); n != 0 {
				t.Fatalf("%d %s batch(es) committed while clean-up was held", n, kind)
			}
		}
		<-tick.C
	}
}

// bulkHoldWindow is how long a "held" observation lasts: past one idle poll
// of the clean-up loop and one batch spacing, so a loop that ignored its hold
// would have committed a batch inside it.
const bulkHoldWindow = worker.DefaultTopicCleanupPollInterval + store.TopicBatchSpacing

// bulkCheckRecord requires the row budget and the rest of the limits and the
// configured spacing (150 ms by default) across every process to hold over recs. The write-lock hold
// is logged, not asserted: the untagged tier asserts no latency.
func bulkCheckRecord(t *testing.T, recs []store.TopicTxStats, spacing ...time.Duration) {
	t.Helper()
	if err := testkit.CheckTopicTxLimits(recs); err != nil {
		t.Errorf("row budget and limits over the merged record: %v", err)
	}
	if err := testkit.CheckTopicTxSpacing(recs, spacing...); err != nil {
		t.Errorf("batch spacing over the merged record: %v", err)
	}
	t.Logf("Topic transaction record: %d records, CheckTopicTxHolds: %v", len(recs), testkit.CheckTopicTxHolds(recs))
}

// requireCleanupRecord reads the merged record at path and requires the
// launchers' checks (limits and spacing across every process) to pass and
// at least sweeps committed expired-lease sweeps and one committed clean-up
// batch in it. It returns the record.
func requireCleanupRecord(t *testing.T, path string, sweeps int, spacing ...time.Duration) []store.TopicTxStats {
	t.Helper()
	recs, err := testkit.ReadTopicTxLog(path)
	if err != nil {
		t.Fatalf("read the Topic transaction record: %v", err)
	}
	bulkCheckRecord(t, recs, spacing...)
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
	requireAddResult(t, "the add of the freed key", res, bulkAddWant(len(add.Values)))
	requireUsage(t, ctx, d, bot, "usage after the add of the freed key", testkit.TopicBulkUsage(testkit.TopicsConfigDefaults(), add))
}

// bulkLeaseEnv is the entry that gives a process lease period period.
func bulkLeaseEnv(period time.Duration) string {
	return store.TopicLeaseTTLEnvVar + "=" + testkit.TopicStoreLeaseTTLValue(period)
}

// bulkKillCLIStage starts a CLI staged add of the held values under key
// held before its publish, waits for the stage, kills the process and
// requires that the stage is still staging and that nothing is visible.
func bulkKillCLIStage(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, bot testkit.SurfaceCaller, key string, period time.Duration) [][]byte {
	t.Helper()
	held := testkit.TopicBulkValues(testkit.TopicReadBoundMutationValues, 0)
	seed := bulkPrepareReadBound(t, d, key, nil, held...)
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
	requireUsageOn(t, ctx, d, testkit.StatusSurfaceCLI, bot, "usage after the kill", testkit.TopicBulkUsage(testkit.TopicsConfigDefaults(), testkit.TopicBulkAdd{Key: key, Values: seed}))
	return seed
}

func TestTopicsBulk_KilledCLIStageIsAbandonedAndCleanedAtServeStart(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	period := testkit.TopicBulkKilledLeasePeriod
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	bot := d.Caller(testkit.RosterBotFresh)
	caps := testkit.TopicsConfigDefaults()
	key := testkit.TopicKeyPlaceholder

	seed := bulkKillCLIStage(t, ctx, d, bot, key, period)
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
	requireUsage(t, ctx, d, bot, "usage with the abandoned stage not yet cleaned up", testkit.TopicBulkUsage(caps, testkit.TopicBulkAdd{Key: key, Values: seed}))

	testkit.ReleaseTopicCleanupHold(t, hold)
	testkit.WaitTopicCleanupDone(t, d.StateDir)
	requireNoStages(t, d, "after clean-up")
	testkit.CheckTopicConsistency(t, d.StateDir)
	kvRequireItems(t, "seed survives reclamation", kvChain(t, ctx, d, kvGetReq(key), bot), testkit.TopicItemStrings(seed))
	requireCleanupRecord(t, testkit.TopicTxLogPath(d.Env), 1)
}

func TestTopicsBulk_KilledCLIStageIsAbandonedAndCleanedWhileServeRuns(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	period := testkit.TopicBulkKilledLeasePeriod
	d := startUnseededTopicDeployment(t, nil, bulkLeaseEnv(period))
	bot := d.Caller(testkit.RosterBotFresh)
	caps := testkit.TopicsConfigDefaults()
	key := testkit.TopicKeyPlaceholder

	seed := bulkKillCLIStage(t, ctx, d, bot, key, period)

	// No write follows the kill: the sweep alone abandons the stage once its
	// lease expires, and clean-up removes the rows.
	testkit.WaitTopicCondition(t, "the killed stage swept and cleaned up", func() (bool, string) {
		stages := bulkStages(t, d)
		kind, outstanding := testkit.TopicCleanupOutstanding(t, d.StateDir)
		return len(stages) == 0 && !outstanding, fmt.Sprintf("stages %+v, clean-up outstanding %v (%q)", stages, outstanding, kind)
	})
	testkit.CheckTopicConsistency(t, d.StateDir)
	requireUsage(t, ctx, d, bot, "usage after clean-up", testkit.TopicBulkUsage(caps, testkit.TopicBulkAdd{Key: key, Values: seed}))
	kvRequireItems(t, "seed survives reclamation", kvChain(t, ctx, d, kvGetReq(key), bot), testkit.TopicItemStrings(seed))
	requireCleanupRecord(t, testkit.TopicTxLogPath(d.Env), 1)
}

func TestTopicsBulk_KilledServeMidCleanupIsFinishedByTheNextServe(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	hold := testkit.TopicCleanupHoldFile(t)
	t.Cleanup(func() { testkit.ReleaseTopicCleanupHold(t, hold) })
	key := testkit.TopicKeyPlaceholder
	vals := testkit.TopicBulkValues(bulkCleanupBatches*testkit.TopicStoreAtThreshold, 0)
	d := bulkSeeded(t, []testkit.TopicCoreSeed{{Key: key, Values: vals}}, testkit.TopicCleanupHoldEnv(hold), testkit.TopicBatchSpacingEnv(testkit.TopicServedBatchSpacing))
	bot := d.Caller(testkit.RosterBotFresh)
	txLog := testkit.TopicTxLogPath(d.Env)
	res := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, topicDeleteReq(key), bot)
	requireCanonical(t, "large delete", res, core.TopicDeleteResult{State: core.TopicStateAbsent})
	want := testkit.TopicBulkUsage(testkit.TopicsConfigDefaults())
	requireUsage(t, ctx, d, bot, "usage before cleanup", want)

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
	recs := requireCleanupRecord(t, txLog, 0, testkit.TopicBatchSpacingForEnv(d.Env))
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
	// Keep serve alive across the independently bounded readiness, sweep and
	// clean-up waits below.
	runCtx, runCancel := context.WithCancel(t.Context())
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

// ---------------------------------------------------------------------
// Staged remove and deferred physical work
// ---------------------------------------------------------------------

// bulkAbsent is a value no Topic of these tests stores.
const bulkAbsent = "a value no Topic of these tests stores"

// bulkSeeded starts a deployment whose accepted bot already holds seeds,
// written through core while serve is stopped, with env in the environment of
// serve and of the CLI.
func bulkSeeded(t *testing.T, seeds []testkit.TopicCoreSeed, env ...string) *testkit.MatrixDeployment {
	t.Helper()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	d.SeedTopics(t, testkit.TopicsConfigDefaults(), testkit.TopicOwnerSeed{Owner: testkit.RosterBotFresh.Poster, Seeds: seeds})
	if len(env) > 0 {
		d.SetEnv(t, env...)
	}
	d.Start(t)
	return d
}

// bulkRemoveReq is a remove of vals from key, read by the CLI from a file and
// sent over MCP as array elements.
func bulkRemoveReq(key string, vals []string) testkit.TopicRequest {
	req := topicRemoveReq(key)
	req.Input = testkit.TopicInput{Mode: testkit.TopicInputFile, Items: vals}
	return req
}

// requireCanonical fails t unless r is a success whose canonical form is the
// bytes of want.
func requireCanonical(t *testing.T, what string, r testkit.TopicResult, want core.TopicResult) {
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

// bulkRemovedOf reports not_stored at all n supplied positions.
func bulkRemovedOf(n int) core.TopicRemoveResult {
	return core.TopicRemoveResult{Outcomes: testkit.TopicOutcomes(core.TopicOutcomeNotStored, n)}
}

// bulkSnapshot compares all items, with the largest pages and no chain budget:
// these are state-invariance checks, not default-page-size tests. The dedicated
// pagination tests cover short pages and cursor transitions. Both surfaces must
// still agree on every page, and every value remains in the snapshot.
func bulkSnapshot(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, bot testkit.SurfaceCaller, keys ...string) []string {
	t.Helper()
	return bulkObserve(t, ctx, d, bot, keys...).lines
}

type bulkObservation struct {
	lines []string
	gets  map[string][]testkit.TopicResult
	usage core.TopicUsageResult
}

// bulkObserve keeps the decoded reads beside their exact transcript so a
// held-state test can inspect the same samples without reopening the CLI.
func bulkObserve(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, bot testkit.SurfaceCaller, keys ...string) bulkObservation {
	t.Helper()
	var out []string
	observed := bulkObservation{gets: map[string][]testkit.TopicResult{}}
	add := func(what string, pages []testkit.TopicResult) {
		for i, p := range pages {
			text, rejected, _, err := testkit.TopicCanonical(p)
			if err != nil || rejected {
				t.Errorf("%s page %d: rejected %v, err %v, text %q", what, i+1, rejected, err, text)
			}
			out = append(out, fmt.Sprintf("%s page %d: %s", what, i+1, text))
		}
	}
	for _, k := range keys {
		pages := kvChain(t, ctx, d, bulkMergeGet(k), bot)
		observed.gets[k] = pages
		add("get "+k, pages)
	}
	list := testkit.TopicRequest{Op: testkit.TopicOpList, K: testkit.TopicKArg(core.MaxK), MaxTotal: testkit.TopicMaxTotalArg(math.MaxInt64)}
	add("list", kvChain(t, ctx, d, list, bot))
	usage := d.Topic(t, ctx, topicUsageReq(), bot)
	if err := testkit.CheckTopicEquivalence(usage); err != nil {
		t.Errorf("usage: %v", err)
	}
	add("usage", []testkit.TopicResult{usage[testkit.StatusSurfaceCLI]})
	if usage[testkit.StatusSurfaceCLI].Usage == nil {
		t.Fatal("snapshot usage has no result")
	}
	observed.usage = *usage[testkit.StatusSurfaceCLI].Usage
	observed.lines = out
	return observed
}

// requireSnapshot fails t unless got is exactly want.
func requireSnapshot(t *testing.T, what string, got, want []string) {
	t.Helper()
	if slices.Equal(got, want) {
		return
	}
	for i := range max(len(got), len(want)) {
		var g, w string
		if i < len(got) {
			g = got[i]
		}
		if i < len(want) {
			w = want[i]
		}
		if g != w {
			t.Errorf("%s: read %d differs (%d reads, want %d)\n got: %.300s\nwant: %.300s", what, i, len(got), len(want), g, w)
			return
		}
	}
}

// bulkOwnerStatus requires the bot's status Topics block on both surfaces to
// give want's three figures (Topics, values and bytes of the owner block).
func bulkOwnerStatus(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, bot testkit.SurfaceCaller, what string, want core.TopicUsageResult) {
	t.Helper()
	for surface, st := range d.Status(t, ctx, bot) {
		var o *availability.TopicsOwnerStatus
		if st.Topics != nil {
			o = st.Topics.Owner
		}
		if o == nil {
			t.Errorf("%s: status on %s has no owner Topics block (%+v)", what, surface, st.Topics)
			continue
		}
		if o.TopicsUsed != want.TopicsUsed || o.ValuesUsed != want.ValuesUsed || o.BytesUsed != want.BytesUsed {
			t.Errorf("%s: status on %s reads %d Topics, %d values, %d bytes; want %d, %d, %d", what, surface,
				o.TopicsUsed, o.ValuesUsed, o.BytesUsed, want.TopicsUsed, want.ValuesUsed, want.BytesUsed)
		}
	}
}

// bulkRead requires every read of the bot to be final at want: usage and the
// status block on both surfaces, and the list's Topics.
func bulkRead(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, bot testkit.SurfaceCaller, what string, want core.TopicUsageResult, list ...string) {
	t.Helper()
	requireUsage(t, ctx, d, bot, what+": usage", want)
	bulkOwnerStatus(t, ctx, d, bot, what, want)
	kvWantList(t, ctx, d, list...)
}

// bulkTxCounts is how many committed records of each kind the merged record
// at path holds, after the launchers' limit and spacing checks.
func bulkTxCounts(t *testing.T, path string) map[store.TopicTxKind]int {
	t.Helper()
	recs, err := testkit.ReadTopicTxLog(path)
	if err != nil {
		t.Fatalf("read the Topic transaction record: %v", err)
	}
	bulkCheckRecord(t, recs)
	counts := map[store.TopicTxKind]int{}
	for _, rec := range recs {
		if rec.Committed {
			counts[rec.Kind]++
		}
	}
	return counts
}

func TestTopicsBulk_RemoveMatchesSingleTransactionOnBothSurfaces(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		n      int
		staged bool
	}{
		{"just under the limit", core.TopicPerCallItemLimit - 2, false},
		{"at the limit", core.TopicPerCallItemLimit - 1, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			const kept = 5
			// n distinct values: n-1 stored ones, one absent, and a repeat of
			// the first, which is a duplicate and not a new distinct value.
			m := c.n - 1
			keys := testkit.TopicAddKeys(2)
			vals := testkit.TopicReadValues(m + kept)
			strs := testkit.TopicItemStrings(vals)
			items := append(slices.Clone(strs[:m]), bulkAbsent, strs[0])
			d := bulkSeeded(t, append(testkit.TopicReadValueSeeds(keys[0], m+kept), testkit.TopicReadValueSeeds(keys[1], m+kept)...))
			bot := d.Caller(testkit.RosterBotFresh)

			want := bulkRemovedOf(m)
			want.Outcomes = append(want.Outcomes, core.TopicOutcomeNotStored, core.TopicOutcomeNotStored)
			viaCLI := d.TopicOn(t, ctx, testkit.StatusSurfaceCLI, bulkRemoveReq(keys[0], items), bot)
			viaMCP := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, bulkRemoveReq(keys[1], items), bot)
			if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{testkit.StatusSurfaceCLI: viaCLI, testkit.StatusSurfaceMCP: viaMCP}); err != nil {
				t.Errorf("the two surfaces differ: %v", err)
			}
			requireCanonical(t, "the remove", viaCLI, want)
			requireCanonical(t, "the remove", viaMCP, want)

			left := vals[m:]
			rest := testkit.TopicItemStrings(left)
			for _, k := range keys {
				kvRequireItems(t, "get "+k, kvChain(t, ctx, d, kvGetReq(k), bot), rest)
			}
			final := testkit.TopicBulkUsage(testkit.TopicsConfigDefaults(), testkit.TopicBulkAdd{Key: keys[0], Values: left}, testkit.TopicBulkAdd{Key: keys[1], Values: left})
			bulkRead(t, ctx, d, bot, "after the removes", final, testkit.TopicListItem(keys[0], nil, kept), testkit.TopicListItem(keys[1], nil, kept))
			read := bulkSnapshot(t, ctx, d, bot, keys...)

			// Over the limit the call ran staged: staging batches and a
			// publish in the record; at or under it, visible commits only.
			counts := bulkTxCounts(t, testkit.TopicTxLogPath(d.Env))
			if c.staged {
				if counts[store.TopicTxStaging] < 2 || counts[store.TopicTxPublish] != 2 {
					t.Errorf("record: %d staging batches and %d publishes; want at least 2 and 2 for two staged removes", counts[store.TopicTxStaging], counts[store.TopicTxPublish])
				}
			} else if counts[store.TopicTxStaging] != 0 || counts[store.TopicTxPublish] != 0 || counts[store.TopicTxVisibleCommit] < 2 {
				t.Errorf("record: %d staging batches, %d publishes, %d visible commits; want none, none and at least 2", counts[store.TopicTxStaging], counts[store.TopicTxPublish], counts[store.TopicTxVisibleCommit])
			}

			// The removed rows go away in the background without changing a read.
			testkit.WaitTopicCleanupDone(t, d.StateDir)
			testkit.CheckTopicConsistency(t, d.StateDir)
			requireSnapshot(t, "reads after clean-up", bulkSnapshot(t, ctx, d, bot, keys...), read)
			bulkTxCounts(t, testkit.TopicTxLogPath(d.Env))
		})
	}
}

// bulkStartHeldRemove seeds one Topic of n+kept values and starts serve with
// its staged writes held before publish until the returned file exists, then
// starts the staged remove of the first n values over MCP and waits until its
// stage is held.
func bulkStartHeldRemove(t *testing.T, ctx context.Context, key string, n, kept int) (d *testkit.MatrixDeployment, vals [][]byte, pause string, call <-chan testkit.TopicCallOutcome) {
	t.Helper()
	vals = testkit.TopicReadValues(n + kept)
	pause = testkit.TopicPauseFile(t)
	t.Cleanup(func() { testkit.ReleaseTopicPause(t, pause) })
	d = bulkSeeded(t, nil, testkit.TopicPauseEnv(pause, testkit.TopicBulkLongLeasePeriod)...)
	vals = bulkPrepareReadBound(t, d, key, vals[:n])
	bot := d.Caller(testkit.RosterBotFresh)
	s, err := testkit.DialMCPHTTPCaller(ctx, d.Serve.MCPURL, bot)
	if err != nil {
		t.Fatalf("dial serve: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	call = testkit.StartTopicMCPCall(ctx, s.ClientSession, bulkRemoveReq(key, testkit.TopicItemStrings(vals[:n])))
	testkit.WaitTopicStageHeld(t, d.StateDir, 1, testkit.TopicTxLogSource(testkit.TopicTxLogPath(d.Env)))
	return d, vals, pause, call
}

func TestTopicsBulk_StagedRemoveIsInvisibleUntilPublished(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const kept = 3
	n := testkit.TopicReadBoundMutationValues
	key := testkit.TopicKeyPlaceholder
	d, vals, pause, call := bulkStartHeldRemove(t, ctx, key, n, kept)
	bot := d.Caller(testkit.RosterBotFresh)
	caps := testkit.TopicsConfigDefaults()
	whole := testkit.TopicBulkUsage(caps, testkit.TopicBulkAdd{Key: key, Values: vals})

	// Held before publish: the stage marks values, and no read shows it.
	if stages := bulkStages(t, d); len(stages) != 1 || stages[0].Kind != store.TopicStageRemove || stages[0].State != store.TopicStageStaging {
		t.Errorf("stages while held: %+v; want exactly one remove stage in staging", stages)
	}
	kvRequireItems(t, "get while held", kvChain(t, ctx, d, kvGetReq(key), bot), testkit.TopicItemStrings(vals))
	bulkRead(t, ctx, d, bot, "while held", whole, testkit.TopicListItem(key, nil, int64(len(vals))))
	held := bulkSnapshot(t, ctx, d, bot, key)

	// A second read, now that the stage has been held a while, is the same.
	requireSnapshot(t, "a second read while held", bulkSnapshot(t, ctx, d, bot, key), held)

	// Released: the publish makes the whole effect visible at once.
	testkit.ReleaseTopicPause(t, pause)
	out := testkit.WaitTopicCall(t, call)
	if out.Err != nil {
		t.Fatalf("the held remove after release: %v", out.Err)
	}
	requireCanonical(t, "the held remove", out.Result, bulkRemovedOf(n))
	left := vals[n:]
	kvRequireItems(t, "get after publish", kvChain(t, ctx, d, kvGetReq(key), bot), testkit.TopicItemStrings(left))
	final := testkit.TopicBulkUsage(caps, testkit.TopicBulkAdd{Key: key, Values: left})
	bulkRead(t, ctx, d, bot, "after publish", final, testkit.TopicListItem(key, nil, int64(len(left))))
	if stages := bulkStages(t, d); len(stages) > 1 || (len(stages) == 1 && stages[0].State != store.TopicStagePublished) {
		t.Errorf("stages after publish: %+v; want one published remove stage or none", stages)
	}
	read := bulkSnapshot(t, ctx, d, bot, key)

	testkit.WaitTopicCleanupDone(t, d.StateDir)
	testkit.CheckTopicConsistency(t, d.StateDir)
	requireSnapshot(t, "reads after clean-up", bulkSnapshot(t, ctx, d, bot, key), read)
	if counts := bulkTxCounts(t, testkit.TopicTxLogPath(d.Env)); counts[store.TopicTxStaging] < 1 || counts[store.TopicTxPublish] != 1 {
		t.Errorf("record: %d staging batches and %d publishes; want at least 1 and 1", counts[store.TopicTxStaging], counts[store.TopicTxPublish])
	}
}

func TestTopicsBulk_KilledCLIStagedRemoveLeavesEveryValueLive(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	period := testkit.TopicBulkKilledLeasePeriod
	const kept = 3
	n := testkit.TopicReadBoundMutationValues
	key := testkit.TopicKeyPlaceholder
	vals := testkit.TopicReadValues(n + kept)
	d := bulkSeeded(t, nil, bulkLeaseEnv(period))
	vals = bulkPrepareReadBound(t, d, key, vals[:n])
	bot := d.Caller(testkit.RosterBotFresh)
	caps := testkit.TopicsConfigDefaults()
	whole := testkit.TopicBulkUsage(caps, testkit.TopicBulkAdd{Key: key, Values: vals})
	allItems := testkit.TopicItemStrings(vals)
	before := bulkSnapshot(t, ctx, d, bot, key)

	pause := testkit.TopicPauseFile(t)
	t.Cleanup(func() { testkit.ReleaseTopicPause(t, pause) })
	req := topicRemoveReq(key)
	req.Input = testkit.TopicInput{Mode: testkit.TopicInputStdin, Items: allItems[:n]}
	proc := testkit.StartTopicCLI(ctx, t, d.CLI, req, bot, testkit.TopicPauseEnv(pause, period))
	testkit.WaitTopicStageHeld(t, d.StateDir, 1, testkit.TopicTxLogSource(testkit.TopicTxLogPath(d.Env)))
	proc.Kill(t)

	// The dead process's stage is still staging, and every value is live.
	if !testkit.TopicStagedWrite(t, d.StateDir) {
		t.Errorf("the killed process's stage is not still staging")
	}
	kvRequireItems(t, "get after the kill", kvChain(t, ctx, d, kvGetReq(key), bot), allItems)
	bulkRead(t, ctx, d, bot, "after the kill", whole, testkit.TopicListItem(key, nil, int64(len(vals))))
	requireSnapshot(t, "reads after the kill", bulkSnapshot(t, ctx, d, bot, key), before)

	// Serve's sweep abandons the stage once its lease expires and clean-up
	// unmarks the values; no read moves, and the owner's next remove works.
	testkit.WaitTopicCondition(t, "the killed remove swept and cleaned up", func() (bool, string) {
		stages := bulkStages(t, d)
		kind, outstanding := testkit.TopicCleanupOutstanding(t, d.StateDir)
		return len(stages) == 0 && !outstanding, fmt.Sprintf("stages %+v, clean-up outstanding %v (%q)", stages, outstanding, kind)
	})
	testkit.CheckTopicConsistency(t, d.StateDir)
	requireSnapshot(t, "reads after the sweep", bulkSnapshot(t, ctx, d, bot, key), before)
	res := d.TopicOn(t, ctx, testkit.StatusSurfaceCLI, req, bot)
	requireCanonical(t, "the next remove", res, bulkRemovedOf(2))
	bulkRead(t, ctx, d, bot, "after the next remove", testkit.TopicBulkUsage(caps, testkit.TopicBulkAdd{Key: key, Values: vals[2:]}), testkit.TopicListItem(key, nil, int64(len(vals)-2)))
	bulkTxCounts(t, testkit.TopicTxLogPath(d.Env))
}

// bulkDeferredKind is one write whose physical work is deferred: Topics of
// stored values each, then write(key) on one surface of each Topic.
type bulkDeferredKind struct {
	name   string
	stored int
	// removed is how many of the first values the write removes (all of them
	// for a delete).
	removed   int
	del       bool
	readBound bool
}

func bulkDeferredKinds(currentModel bool) []bulkDeferredKind {
	deleteCount, removeCount := testkit.TopicStoreDeleteDeferredValues, testkit.TopicStoreRemoveDeferredValues
	if currentModel {
		deleteCount, removeCount = testkit.TopicStoreDeleteVectorDeferredValues, testkit.TopicStoreRemoveVectorDeferredValues
	}
	rows := []bulkDeferredKind{
		{name: "delete past the inline limit", stored: deleteCount, removed: deleteCount, del: true},
		{name: "remove past the inline limit", stored: removeCount + 3, removed: removeCount},
		{name: "read-bound staged remove", stored: testkit.TopicReadBoundMutationValues, removed: testkit.TopicReadBoundMutationValues, readBound: true},
	}
	if !currentModel {
		rows = append(rows[:1], rows[2])
	}
	return rows
}

// bulkWrite is the kind's write to key.
func (k bulkDeferredKind) request(key string, vals [][]byte) testkit.TopicRequest {
	if k.del {
		return topicDeleteReq(key)
	}
	return bulkRemoveReq(key, testkit.TopicItemStrings(vals[:k.removed]))
}

// want is the result of the kind's write.
func (k bulkDeferredKind) want() core.TopicResult {
	if k.del {
		return core.TopicDeleteResult{State: core.TopicStateAbsent}
	}
	return bulkRemovedOf(k.removed)
}

func TestTopicsBulk_DeferredWorkIsFinalWhileCleanupIsHeld(t *testing.T) {
	t.Parallel()
	for _, kind := range bulkDeferredKinds(true) {
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			keys := testkit.TopicAddKeys(2)
			vals := testkit.TopicReadValues(kind.stored)
			hold := testkit.TopicCleanupHoldFile(t)
			t.Cleanup(func() { testkit.ReleaseTopicCleanupHold(t, hold) })
			seeds := append(testkit.TopicReadValueSeeds(keys[0], kind.stored), testkit.TopicReadValueSeeds(keys[1], kind.stored)...)
			if kind.readBound {
				seeds = nil
			}
			d := bulkSeeded(t, seeds, testkit.TopicCleanupHoldEnv(hold))
			if kind.readBound {
				requested := vals[:kind.removed]
				vals = bulkPrepareReadBound(t, d, keys[0], requested)
				bulkPrepareReadBound(t, d, keys[1], requested)
				kind.stored = len(vals)
			}
			bot := d.Caller(testkit.RosterBotFresh)
			txLog := testkit.TopicTxLogPath(d.Env)
			caps := testkit.TopicsConfigDefaults()

			// The write on each surface, in its own Topic.
			viaCLI := d.TopicOn(t, ctx, testkit.StatusSurfaceCLI, kind.request(keys[0], vals), bot)
			viaMCP := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, kind.request(keys[1], vals), bot)
			if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{testkit.StatusSurfaceCLI: viaCLI, testkit.StatusSurfaceMCP: viaMCP}); err != nil {
				t.Errorf("the two surfaces differ: %v", err)
			}
			requireCanonical(t, kind.name, viaCLI, kind.want())
			requireCanonical(t, kind.name, viaMCP, kind.want())

			// Final at once: what remains is all a read finds, and the rows
			// are still there for clean-up.
			var final core.TopicUsageResult
			var list []string
			if kind.del {
				kvWantGone(t, ctx, d, keys...)
				final = testkit.TopicBulkUsage(caps)
			} else {
				left := vals[kind.removed:]
				for _, k := range keys {
					kvRequireItems(t, "get "+k, kvChain(t, ctx, d, kvGetReq(k), bot), testkit.TopicItemStrings(left))
					list = append(list, testkit.TopicListItem(k, nil, int64(len(left))))
				}
				final = testkit.TopicBulkUsage(caps, testkit.TopicBulkAdd{Key: keys[0], Values: left}, testkit.TopicBulkAdd{Key: keys[1], Values: left})
			}
			bulkRead(t, ctx, d, bot, "with clean-up held", final, list...)
			if _, outstanding := testkit.TopicCleanupOutstanding(t, d.StateDir); !outstanding {
				t.Errorf("no clean-up outstanding after a %s with clean-up held", kind.name)
			}
			bulkNoBatchFor(t, txLog, bulkHoldWindow)
			held := bulkSnapshot(t, ctx, d, bot, keys...)

			// Search is as final: it finds exactly the values left, none of
			// the removed (the rows are still there) and none of a deleted
			// Topic's. Scores are compared only once clean-up has run.
			var left []string
			if !kind.del {
				left = testkit.TopicItemStrings(vals[kind.removed:])
			}
			var wantHits []testkit.TopicSearchHit
			for _, k := range keys {
				wantHits = append(wantHits, kvHits(k, left...)...)
			}
			word := testkit.TopicStoreValueWord()
			kvRequireSearch(t, ctx, d, "search with clean-up held", word, "", wantHits...)
			kvRequireSearch(t, ctx, d, "search within a Topic with clean-up held", word, keys[0], kvHits(keys[0], left...)...)

			// Released: clean-up finishes and not one read changes.
			testkit.ReleaseTopicCleanupHold(t, hold)
			testkit.WaitTopicCleanupDone(t, d.StateDir)
			testkit.CheckTopicConsistency(t, d.StateDir)
			requireSnapshot(t, "reads after clean-up", bulkSnapshot(t, ctx, d, bot, keys...), held)
			kvRequireSearch(t, ctx, d, "search after clean-up", word, "", wantHits...)
			kvRequireSearch(t, ctx, d, "search within a Topic after clean-up", word, keys[0], kvHits(keys[0], left...)...)
			bulkRead(t, ctx, d, bot, "after clean-up", final, list...)
			requireCleanupRecord(t, txLog, 0)
			if kind.del {
				requireKeyFree(t, ctx, d, bot, keys[0])
			}
		})
	}
}

func TestTopicsBulk_OneShotCLILeavesDeferredRowsToTheNextServe(t *testing.T) {
	t.Parallel()
	for _, kind := range bulkDeferredKinds(false) {
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			key := testkit.TopicKeyPlaceholder
			vals := testkit.TopicReadValues(kind.stored)
			d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
			if kind.readBound {
				vals = bulkPrepareReadBound(t, d, key, vals)
				kind.stored = len(vals)
			} else {
				d.SeedTopics(t, testkit.TopicsConfigDefaults(), testkit.TopicOwnerSeed{Owner: testkit.RosterBotFresh.Poster, Seeds: testkit.TopicReadValueSeeds(key, kind.stored)})
			}
			bot := d.Caller(testkit.RosterBotFresh)
			txLog := testkit.TopicTxLogPath(d.Env)
			caps := testkit.TopicsConfigDefaults()

			// No serve runs: the call's own commit is all that happens.
			res, err := testkit.RunCLITopic(ctx, d.CLI, kind.request(key, vals), bot)
			if err != nil {
				t.Fatalf("the one-shot %s: %v", kind.name, err)
			}
			requireCanonical(t, kind.name, res, kind.want())
			if _, outstanding := testkit.TopicCleanupOutstanding(t, d.StateDir); !outstanding {
				t.Errorf("no clean-up outstanding after the one-shot %s returned", kind.name)
			}
			if n := bulkCommitted(bulkRecords(txLog), store.TopicTxCleanup); n != 0 {
				t.Errorf("the one-shot CLI committed %d clean-up batches; want none", n)
			}
			var final core.TopicUsageResult
			var list []string
			if kind.del {
				final = testkit.TopicBulkUsage(caps)
			} else {
				left := vals[kind.removed:]
				final = testkit.TopicBulkUsage(caps, testkit.TopicBulkAdd{Key: key, Values: left})
				list = append(list, testkit.TopicListItem(key, nil, int64(len(left))))
			}
			requireUsageOn(t, ctx, d, testkit.StatusSurfaceCLI, bot, "usage with the rows outstanding", final)

			// A later serve removes the rows, and the reads do not move.
			d.Start(t)
			bulkRead(t, ctx, d, bot, "at serve start", final, list...)
			read := bulkSnapshot(t, ctx, d, bot, key)
			testkit.WaitTopicCleanupDone(t, d.StateDir)
			testkit.CheckTopicConsistency(t, d.StateDir)
			requireSnapshot(t, "reads after serve's clean-up", bulkSnapshot(t, ctx, d, bot, key), read)
			requireCleanupRecord(t, txLog, 0)
		})
	}
}

// Staged alias add, in the section at the end of the file. An alias add of more than
// testkit.TopicAliasAtThreshold distinct folded keys is staged under the
// owner's lease but writes no staging batch: it reads under the lease and then
// publishes in one transaction, so a hold is waited for on the stage alone.

// bulkAliasItems returns TopicAliasOverThreshold distinct aliases: the fresh
// keys of the route's size, then a one-token word last, so a lexical search of
// the word matches a Topic only once the call has published.
func bulkAliasItems(t testing.TB) []string {
	t.Helper()
	items := testkit.TopicAliasKeysOfSize(testkit.TopicReadBoundMutationValues, testkit.TopicAliasRouteKeySize)
	return append(items, amWord(t))
}

// bulkAliasUsage is the usage of an owner of one Topic of key holding values
// and the aliases (every key's bytes count).
func bulkAliasUsage(key string, values []string, aliases []string) core.TopicUsageResult {
	adds := testkit.TopicBulkAdd{Key: key}
	for _, v := range values {
		adds.Values = append(adds.Values, []byte(v))
	}
	u := testkit.TopicBulkUsage(testkit.TopicsConfigDefaults(), adds)
	for _, a := range aliases {
		u.BytesUsed += int64(len(a))
	}
	return u
}

// bulkAliasAddedOf reports set at all n supplied positions.
func bulkAliasAddedOf(n int) core.TopicAliasAddResult {
	return core.TopicAliasAddResult{Outcomes: testkit.TopicOutcomes(core.TopicOutcomeSet, n)}
}

// bulkWantAliases requires a get of key on both surfaces, as the default bot,
// to find the Topic holding exactly aliases (in any order) and exactly values
// (in any order).
func bulkWantAliases(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, what, key string, aliases, values []string) {
	t.Helper()
	bulkWantAliasesAs(t, ctx, d, kvBot(d), what, key, aliases, values)
}

// bulkWantAliasesAs is bulkWantAliases as bot.
func bulkWantAliasesAs(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, bot testkit.SurfaceCaller, what, key string, aliases, values []string) {
	t.Helper()
	res := d.Topic(t, ctx, kvGetReq(key), bot)
	if err := testkit.CheckTopicEquivalence(res); err != nil {
		t.Errorf("%s: get %q: %v", what, key, err)
	}
	r := res[testkit.StatusSurfaceCLI]
	if r.Rejected() || r.Get == nil {
		t.Fatalf("%s: get %q: rejected %v (%q), result %+v", what, key, r.Rejected(), r.ErrorText, r.Get)
	}
	g := *r.Get
	got := make([]string, len(g.Results))
	for i, v := range g.Results {
		got[i] = v.Value
	}
	gotAliases, wantAliases := slices.Sorted(slices.Values(g.Aliases)), slices.Sorted(slices.Values(aliases))
	gotValues, wantValues := slices.Sorted(slices.Values(got)), slices.Sorted(slices.Values(values))
	if !g.Found || !slices.Equal(gotAliases, wantAliases) || !slices.Equal(gotValues, wantValues) {
		t.Errorf("%s: get %q = found %v, %d aliases, values %q; want %d aliases, values %q",
			what, key, g.Found, len(gotAliases), gotValues, len(wantAliases), wantValues)
	}
}

// bulkDial opens an MCP session to serve as bot, closed at cleanup.
func bulkDial(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, bot testkit.SurfaceCaller) *sdk.ClientSession {
	t.Helper()
	s, err := testkit.DialMCPHTTPCaller(ctx, d.Serve.MCPURL, bot)
	if err != nil {
		t.Fatalf("dial serve: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s.ClientSession
}

// bulkHeldAliasAdd starts a CLI alias add of items to key's Topic as bot, held
// before its publish under a lease of period, and waits until its stage is
// held (the owner's lease taken). It returns the process, its request and the file whose creation
// releases the hold.
func bulkHeldAliasAdd(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, bot testkit.SurfaceCaller, key string, items []string, period time.Duration, owners ...string) (*testkit.TopicCLIProc, testkit.TopicRequest, string) {
	t.Helper()
	owner := testkit.RosterBotFresh.Poster
	if len(owners) > 0 {
		owner = owners[0]
	}
	bulkPrepareAliasReadBound(t, d, key, owner)
	pause := testkit.TopicPauseFile(t)
	t.Cleanup(func() { testkit.ReleaseTopicPause(t, pause) })
	req := capAliasInputReq(testkit.TopicOpAliasAdd, key, testkit.TopicInputStdin, items)
	proc := testkit.StartTopicCLI(ctx, t, d.CLI, req, bot, testkit.TopicPauseEnv(pause, period))
	// The call writes no staging batch, only reads under its lease, so the
	// stage alone is waited for.
	testkit.WaitTopicStageHeld(t, d.StateDir, 0, nil)
	return proc, req, pause
}

// requireOnlyHeldAliasStage fails t unless the one stage of d's database is an
// alias_add still staging: while an alias add is held, none of its effect is
// published.
func requireOnlyHeldAliasStage(t *testing.T, d *testkit.MatrixDeployment, what string) {
	t.Helper()
	if stages := bulkStages(t, d); len(stages) != 1 || stages[0].Kind != store.TopicStageAliasAdd || stages[0].State != store.TopicStageStaging {
		t.Errorf("%s: stages %+v; want exactly one alias_add stage in staging", what, stages)
	}
}

func TestTopicsBulk_ReadBoundStagedAliasAddOnBothSurfaces(t *testing.T) {
	t.Parallel()
	key, value := testkit.TopicKeyPlaceholder, testkit.TopicAddValueFirst
	var mu sync.Mutex
	results := map[string]testkit.TopicResult{}
	t.Run("surfaces", func(t *testing.T) {
		for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
			t.Run(surface, func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				d := startUnseededTopicDeployment(t, nil)
				bot := kvBot(d)
				items := bulkAliasItems(t)
				capCreate(t, ctx, d, surface, key, value)
				bulkPrepareAliasReadBound(t, d, key, testkit.RosterBotFresh.Poster)
				base := bulkAliasUsage(key, []string{value}, nil)
				requireUsage(t, ctx, d, bot, "usage before the alias add", base)

				req := capAliasInputReq(testkit.TopicOpAliasAdd, key, testkit.TopicInputFile, items)
				first := d.TopicOn(t, ctx, surface, req, bot)
				requireCanonical(t, "the staged alias add", first, bulkAliasAddedOf(len(items)))
				mu.Lock()
				results[surface] = first
				mu.Unlock()

				// One publish, no staging batch: the stage records are at most
				// the one published alias add.
				if stages := bulkStages(t, d); len(stages) > 1 || (len(stages) == 1 && (stages[0].Kind != store.TopicStageAliasAdd || stages[0].State != store.TopicStagePublished)) {
					t.Errorf("stages after the alias add: %+v; want one published alias_add stage or none", stages)
				}
				counts := bulkTxCounts(t, testkit.TopicTxLogPath(d.Env))
				if counts[store.TopicTxPublish] != 1 || counts[store.TopicTxStaging] != 0 {
					t.Errorf("record: %d publishes and %d staging batches; want 1 and 0", counts[store.TopicTxPublish], counts[store.TopicTxStaging])
				}
				want := bulkAliasUsage(key, []string{value}, items)
				requireUsage(t, ctx, d, bot, "usage after the alias add", want)
				bulkWantAliases(t, ctx, d, "after the alias add", key, items, []string{value})
				amWantHits(t, ctx, d, bot, "the word after the alias add", items[len(items)-1], kvHits(key, value)...)

				repeat := d.TopicOn(t, ctx, surface, req, bot)
				requireCanonical(t, "the repeat", repeat, core.TopicAliasAddResult{Outcomes: testkit.TopicOutcomes(core.TopicOutcomeSet, len(items))})
				requireUsage(t, ctx, d, bot, "usage after the repeat", want)
			})
		}
	})
	if err := testkit.CheckTopicEquivalence(results); err != nil {
		t.Errorf("the staged alias add differs between the surfaces: %v", err)
	}
}

func TestTopicsBulk_HeldStagedAliasAddIsInvisibleAndHoldsTheOwnersWrites(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	// Serve reads a lease as held only within two of its own periods, so it
	// runs under the same long period as the held call.
	d := startUnseededTopicDeployment(t, nil, bulkLeaseEnv(testkit.TopicBulkLongLeasePeriod))
	bot := kvBot(d)
	key, value := testkit.TopicKeyPlaceholder, testkit.TopicAddValueFirst
	items := bulkAliasItems(t)
	word := items[len(items)-1]
	viaAlias, viaWord := topicRuntimeValue(t, "v"), topicRuntimeValue(t, "v")
	capCreate(t, ctx, d, testkit.StatusSurfaceMCP, key, value)
	base := bulkAliasUsage(key, []string{value}, nil)

	proc, req, pause := bulkHeldAliasAdd(t, ctx, d, bot, key, items, testkit.TopicBulkLongLeasePeriod)
	requireOnlyHeldAliasStage(t, d, "while held")

	// Held before publish: no read shows an alias.
	invisible := func(what string) {
		t.Helper()
		bulkWantAliases(t, ctx, d, what, key, nil, []string{value})
		kvWantGone(t, ctx, d, word, items[0])
		amWantList(t, ctx, d, what, testkit.TopicListItem(key, nil, 1))
		requireUsage(t, ctx, d, bot, what+": usage", base)
		amWantHits(t, ctx, d, bot, what+": the word", word)
	}
	invisible("while held")

	// The owner's other writes, naming the Topic by an alias of the held call,
	// wait for the lease: from serve over MCP and from another CLI process.
	mcpCall := testkit.StartTopicMCPCall(ctx, bulkDial(t, ctx, d, bot), topicAddReq(items[0], viaAlias))
	cliReq := topicAddReq(word, viaWord)
	cliProc := testkit.StartTopicCLI(ctx, t, d.CLI, cliReq, bot, nil)
	for deadline := time.Now().Add(bulkHoldWindow); time.Now().Before(deadline); time.Sleep(25 * time.Millisecond) {
		select {
		case out := <-mcpCall:
			t.Fatalf("the add over MCP returned during the hold: %+v, %v", out.Result, out.Err)
		default:
		}
		if cliProc.Exited() {
			t.Fatalf("the add from another CLI process exited during the hold")
		}
	}
	invisible("after the hold window")

	// Released: the publish makes every alias visible at once, and the waiting
	// writes, which found the Topic by its new keys, add to it.
	testkit.ReleaseTopicPause(t, pause)
	requireCanonical(t, "the held alias add", proc.Result(t, req), bulkAliasAddedOf(len(items)))
	out := testkit.WaitTopicCall(t, mcpCall)
	if out.Err != nil {
		t.Fatalf("the waiting add over MCP: %v", out.Err)
	}
	requireAddResult(t, "the waiting add over MCP", out.Result, bulkAddWant(1))
	requireAddResult(t, "the waiting add from the CLI", cliProc.Result(t, cliReq), bulkAddWant(1))

	values := []string{value, viaAlias, viaWord}
	bulkWantAliases(t, ctx, d, "after the release", key, items, values)
	requireUsage(t, ctx, d, bot, "usage after the release", bulkAliasUsage(key, values, items))
	amWantHits(t, ctx, d, bot, "the word after the release", word, kvHits(key, values...)...)
	counts := bulkTxCounts(t, testkit.TopicTxLogPath(d.Env))
	if counts[store.TopicTxPublish] != 1 || counts[store.TopicTxStaging] != 0 {
		t.Errorf("record: %d publishes and %d staging batches; want 1 and 0", counts[store.TopicTxPublish], counts[store.TopicTxStaging])
	}
}

func TestTopicsBulk_KilledCLIStagedAliasAddLeavesNoAliasAndItsLeaseToExpire(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := startUnseededTopicDeployment(t, nil)
	bot := kvBot(d)
	period := testkit.TopicBulkKilledLeasePeriod
	keys := testkit.TopicAddKeys(3)
	value := testkit.TopicAddValueFirst
	viaMCP, viaCLI := topicRuntimeValue(t, "v"), topicRuntimeValue(t, "v")
	items := bulkAliasItems(t)
	word := items[len(items)-1]
	capCreate(t, ctx, d, testkit.StatusSurfaceMCP, keys[0], value)
	base := bulkAliasUsage(keys[0], []string{value}, nil)

	proc, _, _ := bulkHeldAliasAdd(t, ctx, d, bot, keys[0], items, period)
	proc.Kill(t)
	// bulkHeldAliasAdd observed the live stage before the kill. The short
	// lease may expire before this goroutine next runs; judge abandonment
	// after the waiting writes finish, without requiring it to remain live.

	// Nothing of the call was ever visible.
	bulkWantAliases(t, ctx, d, "after the kill", keys[0], nil, []string{value})
	kvWantGone(t, ctx, d, word, items[0])
	requireUsage(t, ctx, d, bot, "usage after the kill", base)
	amWantHits(t, ctx, d, bot, "the word after the kill", word)

	// The owner's next writes, over MCP and from another CLI process, wait for
	// the lease to expire and then succeed.
	mcpCall := testkit.StartTopicMCPCall(ctx, bulkDial(t, ctx, d, bot), topicAddReq(keys[1], viaMCP))
	cliReq := topicAddReq(keys[2], viaCLI)
	cliProc := testkit.StartTopicCLI(ctx, t, d.CLI, cliReq, bot, nil)
	out := testkit.WaitTopicCall(t, mcpCall)
	if out.Err != nil {
		t.Fatalf("the next add over MCP: %v", out.Err)
	}
	requireAddResult(t, "the next add over MCP", out.Result, bulkAddWant(1))
	requireAddResult(t, "the next add from the CLI", cliProc.Result(t, cliReq), bulkAddWant(1))
	if testkit.TopicStagedWrite(t, d.StateDir) {
		t.Error("the waiting writes returned while the killed alias stage was still staging")
	}

	// The held aliases were never stored: the word adds afresh.
	amWant(t, "the word after the expiry", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasAdd, keys[0], word), core.TopicOutcomeSet)
	bulkWantAliases(t, ctx, d, "after the word", keys[0], []string{word}, []string{value})
	amWantHits(t, ctx, d, bot, "the word after its add", word, kvHits(keys[0], value)...)
	bulkTxCounts(t, testkit.TopicTxLogPath(d.Env))
}

func TestTopicsBulk_BoundedAliasRemovesWaitForNoOtherOwnersLease(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	// Serve reads a lease as held only within two of its own periods, so it
	// runs under the same long period as A's held call: B's remove is then
	// really passing a lease that serve sees as held.
	d := startUnseededTopicDeployment(t, nil, bulkLeaseEnv(testkit.TopicBulkLongLeasePeriod))
	botA := testkit.CallerLiteral(testkit.TopicUsageBotOne.Owner)
	botB := testkit.CallerLiteral(testkit.TopicUsageBotTwo.Owner)
	keys := testkit.TopicAddKeys(2)
	value := testkit.TopicAddValueFirst
	owned := testkit.TopicAliasKeysOfSize(testkit.TopicAliasOverThreshold, testkit.TopicAliasRouteKeySize)
	absent := amWord(t)

	// Owner B holds a Topic of 1,001 aliases, built by two alias adds each
	// within the single-transaction threshold; owner A has a Topic too.
	for _, c := range []struct {
		bot testkit.SurfaceCaller
		key string
	}{{botA, keys[0]}, {botB, keys[1]}} {
		if r := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, topicAddReq(c.key, value), c.bot); r.Rejected() || r.Add == nil {
			t.Fatalf("create %q: %+v (%q)", c.key, r.Add, r.ErrorText)
		}
	}
	for _, batch := range testkit.TopicValueBatches(testkit.TopicAddBytes(owned...)) {
		items := testkit.TopicItemStrings(batch)
		r := d.TopicOn(t, ctx, testkit.StatusSurfaceCLI, capAliasInputReq(testkit.TopicOpAliasAdd, keys[1], testkit.TopicInputFile, items), botB)
		requireCanonical(t, "building B's aliases", r, bulkAliasAddedOf(len(items)))
	}

	// Owner A's staged alias add is held under a lease no wait outlasts.
	proc, req, pause := bulkHeldAliasAdd(t, ctx, d, botA, keys[0], bulkAliasItems(t), testkit.TopicBulkLongLeasePeriod, testkit.TopicUsageBotOne.Owner)
	requireOnlyHeldAliasStage(t, d, "while A is held")
	path := testkit.TopicTxLogPath(d.Env)
	before := bulkTxCounts(t, path)

	// B's remove of 1,001 aliases and one absent key is one visible commit: no
	// stage, no lease and no wait for A's.
	remove := capAliasInputReq(testkit.TopicOpAliasRemove, keys[1], testkit.TopicInputFile, append(slices.Clone(owned), absent))
	refused := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, remove, botB)
	if !refused.Rejected() || refused.ErrorText != core.TopicAliasesOverItemLimitError(int64(len(owned)+1)).Error() {
		t.Fatal("oversized alias remove was not refused")
	}
	bulkWantAliasesAs(t, ctx, d, botB, "after oversized refusal", keys[1], owned, []string{value})
	batches := testkit.TopicValueBatches(testkit.TopicAddBytes(owned...))
	for i, batch := range batches {
		items := testkit.TopicItemStrings(batch)
		want := testkit.TopicNotSetOutcomes(len(items))
		if i == len(batches)-1 {
			items = append(slices.Clone(items), absent)
			want = append(want, core.TopicOutcomeNotSet)
		}
		got := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, capAliasInputReq(testkit.TopicOpAliasRemove, keys[1], testkit.TopicInputFile, items), botB)
		requireCanonical(t, "bounded B remove", got, core.TopicAliasRemoveResult{Outcomes: want})
	}

	after := bulkTxCounts(t, path)
	for kind, want := range map[store.TopicTxKind]int{store.TopicTxVisibleCommit: len(batches), store.TopicTxStaging: 0, store.TopicTxPublish: 0} {
		if delta := after[kind] - before[kind]; delta != want {
			t.Errorf("the remove committed %d %s transaction(s); want %d", delta, kind, want)
		}
	}
	requireOnlyHeldAliasStage(t, d, "after the remove")
	if !testkit.TopicLeaseUnexpired(t, d.StateDir, time.Now(), testkit.TopicBulkLongLeasePeriod) {
		t.Errorf("A's lease is gone after B's remove; want it still held")
	}
	bulkWantAliasesAs(t, ctx, d, botB, "B after the remove", keys[1], nil, []string{value})
	requireUsage(t, ctx, d, botB, "B's usage after the remove", bulkAliasUsage(keys[1], []string{value}, nil))

	testkit.ReleaseTopicPause(t, pause)
	requireCanonical(t, "A's alias add after the release", proc.Result(t, req), bulkAliasAddedOf(testkit.TopicReadBoundMutationValues+1))
}

// bulkMergeSeeded uses legitimate store seeding while serve is stopped, so
// a large source does not spend the test's hold on an unrelated staged add.
func bulkMergeSeeded(t *testing.T, moved, collapsed int, env ...string) (*testkit.MatrixDeployment, [][]byte, [][]byte, [][]byte) {
	t.Helper()
	vis := testkit.VisibilityWithMembershipMaxAge(testkit.PosterFilterMembershipMaxAge)
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true, Visibility: &vis})
	into, from, want := testkit.SeedTopicMergeState(t, d.StateDir, testkit.RosterBotFresh.Poster, moved, collapsed)
	d.SetEnv(t, env...)
	d.Start(t)
	return d, into, from, want
}

// bulkWaitSettled waits until d has no Topic embedding work left (pending,
// failed or awaiting re-embedding) and then until its clean-up is done, so
// testkit.CheckTopicConsistency, which needs no writer running, reads a
// settled database. Clean-up alone is not enough after a merge: the merge
// changes the target's keys, and serve re-embeds each of its values by a
// point delete of the old vector, which can empty an older chunk after
// clean-up last looked done.
func bulkWaitSettled(t *testing.T, d *testkit.MatrixDeployment) {
	t.Helper()
	testkit.WaitTopicEmbeddingCounts(t, d.StateDir, "no Topic embedding work left", func(s store.TopicAdminStatus) bool {
		return s.Pending == 0 && s.Failed == 0 && s.AwaitingReembed == 0
	})
	testkit.WaitTopicCleanupDone(t, d.StateDir)
}

func TestTopicsBulk_MergeRoutesAndDeferredReads(t *testing.T) {
	t.Parallel()
	for _, count := range []int{testkit.TopicMergeUnderLimit, testkit.TopicMergeAtLimit, testkit.TopicMergeOverLimit} {
		for _, collapse := range []bool{false, true} {
			// Pure collapse is already read-bound below the live-source
			// threshold; keep that route and above-threshold collapse. The
			// move cases still exercise every exact source-count boundary.
			if collapse && count == testkit.TopicMergeAtLimit {
				continue
			}
			t.Run(fmt.Sprintf("source-%d/collapse-%v", count, collapse), func(t *testing.T) {
				t.Parallel()
				results := map[string]testkit.TopicResult{}
				for _, surface := range amSurfaces {
					t.Run(surface, func(t *testing.T) {
						moved, collapsed := count, 0
						if collapse {
							moved, collapsed = 0, count
						}
						hold := testkit.TopicCleanupHoldFile(t)
						t.Cleanup(func() { testkit.ReleaseTopicCleanupHold(t, hold) })
						pause := testkit.NewTopicEmbedPause(t)
						env := append(pause.Env, testkit.TopicCleanupHoldEnv(hold))
						d, _, _, want := bulkMergeSeeded(t, moved, collapsed, env...)
						// Observe the second call held after the first batch's
						// outcomes committed; keep it held through cleanup.
						pause.Wait(t)
						wantStatus := testkit.TopicMergePausedOwnerStatus(want)
						ctx := t.Context()
						keys := testkit.TopicStoreKeys
						got := amMergeOn(t, d, surface, keys[0].Written, keys[1].Written)
						results[surface] = got
						requireCanonical(t, "merge route", got, core.TopicMergeResult{Outcome: core.TopicOutcomeMerged})
						heldStatus := bulkMergeStatus(t, d, wantStatus)
						held := bulkObserve(t, ctx, d, kvBot(d), keys[0].Written, keys[1].Written)
						kvRequireItems(t, "whole merged get chain", held.gets[keys[1].Written], testkit.TopicItemStrings(want))
						if held.usage.TopicsUsed != wantStatus.TopicsUsed || held.usage.ValuesUsed != wantStatus.ValuesUsed || held.usage.BytesUsed != wantStatus.BytesUsed {
							t.Errorf("held usage %+v differs from the exact owner status %+v", held.usage, wantStatus)
						}
						kvRequireSearch(t, ctx, d, "lexical while deferred", testkit.TopicStoreValueWord(), keys[1].Written, kvHits("", testkit.TopicItemStrings(want)...)...)
						testkit.ReleaseTopicCleanupHold(t, hold)
						testkit.WaitTopicCleanupDone(t, d.StateDir)
						requireSnapshot(t, "whole status Topic block after completion", bulkMergeStatus(t, d, wantStatus), heldStatus)
						requireSnapshot(t, "after merge completion", bulkSnapshot(t, ctx, d, kvBot(d), keys[0].Written, keys[1].Written), held.lines)
						kvRequireSearch(t, ctx, d, "lexical after completion", testkit.TopicStoreValueWord(), keys[1].Written, kvHits("", testkit.TopicItemStrings(want)...)...)
						testkit.CheckTopicConsistency(t, d.StateDir)
					})
				}
				if err := testkit.CheckTopicEquivalence(results); err != nil {
					t.Error(err)
				}
			})
		}
	}
}

func TestTopicsBulk_HeldMergeVisibilityWaitingAndKilledCLI(t *testing.T) {
	t.Parallel()
	for _, kill := range []bool{false, true} {
		surfaces := amSurfaces
		if kill {
			surfaces = amSurfaces[:1]
		}
		for _, surface := range surfaces {
			t.Run(fmt.Sprintf("kill-%v/%s", kill, surface), func(t *testing.T) {
				t.Parallel()
				pause := testkit.TopicPauseFile(t)
				hold := testkit.TopicCleanupHoldFile(t)
				period := testkit.TopicBulkLongLeasePeriod
				if kill {
					period = testkit.TopicBulkKilledLeasePeriod
				}
				env := append(testkit.TopicPauseEnv(pause, period), testkit.TopicCleanupHoldEnv(hold))
				t.Cleanup(func() { testkit.ReleaseTopicPause(t, pause); testkit.ReleaseTopicCleanupHold(t, hold) })
				d, into, from, want := bulkMergeSeeded(t, 1, testkit.TopicMergeOverLimit, env...)
				keys := testkit.TopicStoreKeys
				bot := kvBot(d)
				ctx := t.Context()
				before := bulkSnapshot(t, ctx, d, bot, keys[0].Written, keys[1].Written)
				req := testkit.TopicMergeReq(keys[0].Written, keys[1].Written)
				var proc *testkit.TopicCLIProc
				var call <-chan testkit.TopicCallOutcome
				if surface == testkit.StatusSurfaceCLI {
					proc = testkit.StartTopicCLI(ctx, t, d.CLI, req, bot, nil)
				} else {
					call = testkit.StartTopicMCPCall(ctx, bulkDial(t, ctx, d, bot), req)
				}
				log := testkit.TopicTxLogPath(d.Env)
				testkit.WaitTopicStageHeld(t, d.StateDir, 1, func() []store.TopicTxStats { return bulkRecords(log) })
				requireSnapshot(t, "held merge invisible", bulkSnapshot(t, ctx, d, bot, keys[0].Written, keys[1].Written), before)
				followReq := topicAddReq(keys[0].Written, testkit.TopicAddValueSecond)
				follow := testkit.StartTopicCLI(ctx, t, d.CLI, followReq, bot, nil)
				// The owner's lease is still live; a subsequent write may not publish.
				if follow.Exited() {
					t.Fatal("same-owner write returned during held merge")
				}
				other := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, topicAddReq(keys[0].Written, testkit.TopicAddValueSecond), testkit.CallerLiteral(testkit.TopicUsageBotTwo.Owner))
				if other.Rejected() {
					t.Fatal("another owner's write blocked or refused")
				}
				if kill {
					proc.Kill(t)
					// Observe the killed holder's lease before a multi-surface
					// snapshot can outlast its deliberately short expiry period.
					if !testkit.TopicLeaseUnexpired(t, d.StateDir, time.Now(), period) {
						t.Fatal("killed process released its lease")
					}
					testkit.WaitTopicStageAbandoned(t, d.StateDir, period)
				} else {
					testkit.ReleaseTopicPause(t, pause)
					var r testkit.TopicResult
					if proc != nil {
						r = proc.Result(t, req)
					} else {
						r = testkit.WaitTopicCall(t, call).Result
					}
					requireCanonical(t, "held merge published", r, core.TopicMergeResult{Outcome: core.TopicOutcomeMerged})
				}
				requireCanonical(t, "waiting writer", follow.Result(t, followReq), core.TopicAddResult{Outcomes: []string{core.TopicOutcomeStored}})
				testkit.ReleaseTopicCleanupHold(t, hold)
				bulkWaitSettled(t, d)
				if !kill {
					kvRequireItems(t, "published merge plus waiting add", kvChain(t, ctx, d, bulkMergeGet(keys[0].Written), bot), append(testkit.TopicItemStrings(want), testkit.TopicAddValueSecond))
				} else {
					// After lease expiry the waiting add is allowed to publish, so
					// compare the final state with that exact change, rather than
					// race a snapshot of the old state against the waiting writer.
					// Separate complete chains prove the killed merge published
					// neither its key move nor any of its value/collapse marks.
					kvRequireItems(t, "killed merge target plus waiting add", kvChain(t, ctx, d, bulkMergeGet(keys[0].Written), bot), append(testkit.TopicItemStrings(into), testkit.TopicAddValueSecond))
					kvRequireItems(t, "killed merge source unchanged", kvChain(t, ctx, d, bulkMergeGet(keys[1].Written), bot), testkit.TopicItemStrings(from))
					testkit.ReleaseTopicPause(t, pause)
					repeated := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, req, bot)
					requireCanonical(t, "retry the abandoned merge", repeated, core.TopicMergeResult{Outcome: core.TopicOutcomeMerged})
					expected := slices.Concat(testkit.TopicItemStrings(into), []string{testkit.TopicAddValueSecond}, testkit.TopicItemStrings(want[len(into):]))
					kvRequireItems(t, "recovered merge exact values", kvChain(t, ctx, d, bulkMergeGet(keys[0].Written), bot), expected)
					bulkWaitSettled(t, d)

				}
				testkit.CheckTopicConsistency(t, d.StateDir)
			})
		}
	}
}

func TestTopicsBulk_CLIOnlyMergeCompletesPreviousMove(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d, _, _, want := bulkMergeSeeded(t, testkit.TopicMergeDeferredCount, 0)
	d.Stop(t)
	keys := testkit.TopicStoreKeys
	first := amMergeOn(t, d, testkit.StatusSurfaceCLI, keys[0].Written, keys[1].Written)
	requireCanonical(t, "CLI merge without serve", first, core.TopicMergeResult{Outcome: core.TopicOutcomeMerged})
	if _, outstanding := testkit.TopicCleanupOutstanding(t, d.StateDir); !outstanding {
		t.Fatal("one-shot CLI unexpectedly drained its deferred move")
	}
	kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(keys[2].Written, testkit.TopicAddValueSecond))
	second := amMergeOn(t, d, testkit.StatusSurfaceCLI, keys[2].Written, keys[1].Written)
	requireCanonical(t, "later merge via former source", second, core.TopicMergeResult{Outcome: core.TopicOutcomeMerged})
	d.Start(t)
	bulkWaitSettled(t, d)
	testkit.CheckTopicConsistency(t, d.StateDir)
	kvRequireItems(t, "later merge placement", kvChain(t, ctx, d, bulkMergeGet(keys[2].Written), kvBot(d)), append([]string{testkit.TopicAddValueSecond}, testkit.TopicItemStrings(want)...))
}

func bulkMergeGet(key string) testkit.TopicRequest {
	req := kvGetReq(key)
	req.MaxTotal = testkit.TopicMaxTotalArg(math.MaxInt64)
	req.K = testkit.TopicKArg(core.MaxK)
	return req
}

func bulkMergeStatus(t *testing.T, d *testkit.MatrixDeployment, want availability.TopicsOwnerStatus) []string {
	t.Helper()
	var out []string
	status := d.Status(t, t.Context(), kvBot(d))
	for _, surface := range amSurfaces {
		st := status[surface]
		if st.Topics == nil || st.Topics.Owner == nil {
			t.Fatalf("merge status on %s has no owner Topics block: %+v", surface, st.Topics)
		}
		if got := *st.Topics.Owner; got != want {
			t.Errorf("whole merge owner status on %s: got %+v; want %+v", surface, got, want)
		}
		b, err := json.Marshal(st.Topics)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, string(b))
	}
	return out
}

// Only one value beyond the inline vector limit is needed to prove the
// caller-visible rule; deep KNN and multi-batch arithmetic live in store tests.
func TestTopicsBulk_SemanticResultsAndPurgeCountsWhileHeld(t *testing.T) {
	t.Parallel()
	for _, remove := range []bool{false, true} {
		t.Run(fmt.Sprintf("remove=%v", remove), func(t *testing.T) {
			t.Parallel()
			hold := testkit.TopicCleanupHoldFile(t)
			t.Cleanup(func() { testkit.ReleaseTopicCleanupHold(t, hold) })
			n := testkit.TopicStoreDeleteVectorDeferredValues
			values := testkit.TopicSemanticBulkValues(n)
			keys := []string{testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written}
			seeds := []testkit.TopicCoreSeed{{Key: testkit.TopicSemanticKeyA, Values: [][]byte{[]byte(testkit.TopicSemanticNeither)}}}
			for _, key := range keys {
				stored := slices.Clone(values)
				if remove {
					stored = append(stored, []byte(testkit.TopicSemanticNeither))
				}
				seeds = append(seeds, testkit.TopicCoreSeed{Key: key, Values: stored})
			}
			d := bulkSeeded(t, seeds, testkit.TopicCleanupHoldEnv(hold))
			testkit.WaitTopicEmbedded(t, d.StateDir)
			ctx, bot, tg := t.Context(), kvBot(d), matrixTopicTarget(d)
			initial := tsSearch(t, ctx, tg, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(core.TopicSearchModeSemantic)), bot)
			if initial.Search.Results[0].DisplayKey == testkit.TopicSemanticKeyA {
				t.Fatal("premise: removed value must be nearer than survivor")
			}
			for i, surface := range pgSurfaces {
				req := topicDeleteReq(keys[i])
				if remove {
					req = bulkRemoveReq(keys[i], testkit.TopicItemStrings(values))
				}
				r := d.TopicOn(t, ctx, surface, req, bot)
				if remove {
					requireCanonical(t, "remove deferred values", r, bulkRemovedOf(n))
				} else {
					requireCanonical(t, "delete deferred Topic", r, core.TopicDeleteResult{State: core.TopicStateAbsent})
				}
				if count := testkit.TopicAwaitingPurge(t, d.StateDir, testkit.RosterBotFresh.Poster).Count; count != int64((i+1)*n) {
					t.Fatalf("awaiting count=%d, want %d including every removed value", count, (i+1)*n)
				}
			}
			held := map[string]testkit.TopicResult{}
			for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
				req := tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode))
				p := tsSearch(t, ctx, tg, req, bot)
				want := []testkit.TopicSearchHit{{DisplayKey: testkit.TopicSemanticKeyA, Value: testkit.TopicSemanticNeither}}
				if remove {
					for _, key := range keys {
						want = append(want, testkit.TopicSearchHit{DisplayKey: key, Value: testkit.TopicSemanticNeither})
					}
				}
				tsRequireHits(t, mode+" with cleanup held", p, false, want)
				pending := int64(0)

				if p.Search.NotYetSearchable == nil || *p.Search.NotYetSearchable != pending {
					t.Fatalf("non-live rows changed pending count: %+v", p.Search)
				}
				held[mode] = p
			}
			testkit.ReleaseTopicCleanupHold(t, hold)
			testkit.WaitTopicCleanupDone(t, d.StateDir)
			if count := testkit.TopicAwaitingPurge(t, d.StateDir, testkit.RosterBotFresh.Poster).Count; count != 0 {
				t.Fatal("cleanup did not lower count to zero")
			}
			for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
				p := tsSearch(t, ctx, tg, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), bot)
				if mode == core.TopicSearchModeSemantic && string(p.Output) != string(held[mode].Output) {
					t.Fatal("cleanup changed semantic results or scores")
				}
				if !slices.Equal(testkit.TopicSearchHits(p), testkit.TopicSearchHits(held[mode])) || p.Search.NotYetSearchable == nil || *p.Search.NotYetSearchable != *held[mode].Search.NotYetSearchable {
					t.Fatal("cleanup changed hybrid membership or count")
				}
			}
			records, err := testkit.ReadTopicTxLog(testkit.TopicTxLogPath(d.Env))
			if err != nil {
				t.Fatal(err)
			}
			purged := int64(0)
			for _, tx := range records {
				if tx.Committed && tx.Kind == store.TopicTxCleanup {
					for _, stmt := range tx.Statements {
						if stmt.Table == store.TopicTableValues && stmt.Kind == store.TopicStmtDelete {
							purged += stmt.Rows
						}
					}
				}
			}
			if purged != int64(len(keys)*n) {
				t.Fatalf("cleanup record purged=%d, awaiting rows=%d", purged, len(keys)*n)
			}
			requireCleanupRecord(t, testkit.TopicTxLogPath(d.Env), 0)
		})
	}
}

func TestTopicsBulk_MergeCollapsePurgeCountWithVectors(t *testing.T) {
	t.Parallel()
	for _, surface := range pgSurfaces {
		t.Run(surface, func(t *testing.T) {
			t.Parallel()
			hold := testkit.TopicCleanupHoldFile(t)
			t.Cleanup(func() { testkit.ReleaseTopicCleanupHold(t, hold) })
			n := testkit.TopicStoreDeleteVectorDeferredValues
			d, _, _, _ := bulkMergeSeeded(t, 0, n, testkit.TopicCleanupHoldEnv(hold))
			testkit.WaitTopicEmbedded(t, d.StateDir)
			keys := testkit.TopicStoreKeys
			r := amMergeOn(t, d, surface, keys[0].Written, keys[1].Written)
			requireCanonical(t, "collapse", r, core.TopicMergeResult{Outcome: core.TopicOutcomeMerged})
			if count := testkit.TopicAwaitingPurge(t, d.StateDir, testkit.RosterBotFresh.Poster).Count; count != int64(n) {
				t.Fatalf("collapse count=%d, want %d", count, n)
			}
			testkit.ReleaseTopicCleanupHold(t, hold)
			testkit.WaitTopicCleanupDone(t, d.StateDir)
			if count := testkit.TopicAwaitingPurge(t, d.StateDir, testkit.RosterBotFresh.Poster).Count; count != 0 {
				t.Fatal("merge completion did not lower collapse count")
			}
			testkit.CheckTopicConsistency(t, d.StateDir)
		})
	}
}

// Seed only while serve is stopped. The returned complete baseline makes
// invisibility assertions cover the existing Topic as well as the mutation.
func bulkPrepareReadBound(t *testing.T, d *testkit.MatrixDeployment, key string, present [][]byte, absent ...[]byte) [][]byte {
	t.Helper()
	running := d.Serve != nil
	if running {
		d.Stop(t)
	}
	s, err := store.Open(d.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	testkit.RecordTopicTx(t, s)
	parsed, err := topickey.Parse(topickey.ParamKey, key)
	if err != nil {
		t.Fatal(err)
	}
	all := testkit.SeedTopicReadBoundSplit(t, s, testkit.RosterBotFresh.Poster, store.TopicSeedKey{Written: parsed.Written, Folded: parsed.Folded}, present, absent...)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if running {
		d.Start(t)
	}
	return all
}

func bulkPrepareAliasReadBound(t *testing.T, d *testkit.MatrixDeployment, key, owner string) {
	t.Helper()
	running := d.Serve != nil
	if running {
		d.Stop(t)
	}
	hold := testkit.TopicCleanupHoldFile(t)
	t.Cleanup(func() { testkit.ReleaseTopicCleanupHold(t, hold) })
	d.SetEnv(t, testkit.TopicCleanupHoldEnv(hold))
	s, err := store.Open(d.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	testkit.RecordTopicTx(t, s)
	testkit.SeedTopicAliasReadBound(t, s, owner, key, []byte(testkit.TopicAddValueFirst))
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if running {
		d.Start(t)
	}
}
