package main

// Startup of the resident `recall serve`, in four scopes:
//
//   - Teardown when startup fails after the runtime has started its
//     background workers: the first part of this file.
//   - The topics.yaml start gate (before startup): serve refuses an invalid
//     topics.yaml before anything is written, and passes a valid or
//     absent one: the second part.
//   - No legacy Slack path: a start that passes every gate writes
//     no line about the removed Socket Mode tail or its slackdump
//     cold-start backfill, whatever legacy variables the environment
//     holds: the last part.
//   - An unresolved embedder preserves the original resolver refusal when
//     model config is invalid, refuses upgrades/resumes, and permits
//     cancelling a reverted upgrade with valid declared model config.
//   - Semantic Catch-Up entry on each permitted route before host admission,
//     entry-failure teardown, and the off flag/refusal-before-write contract.
//
// # Teardown after the runtime is up
//
// On such a failure serve cancels its run context before it closes the
// runtime, as the signal path does, so a worker request in flight against
// a backend that never answers is cancelled and serve returns at once.
// Without the cancel, each worker's Stop waits out
// serve.DefaultWorkerStopTimeout for the request it holds. Two failures
// are covered, one row each:
//
//   - A refused MCP bind (the host returns on its own).
//   - A panic in RunE after the runtime opens, which only serve's
//     deferred teardown handles (the deferred call that also covers every
//     early return). holdingStderr panics with the test's own value
//     (errInjectedStartupPanic) once the request has released its hold.
//     Nothing between RunE and Execute's caller recovers a panic, so it
//     reaches the goroutine running Execute, which recovers it and
//     records when serve returned: after every deferred call in RunE,
//     the teardown included, has run. The recovered value must be the
//     injected one.
//
// Each row also checks that the runtime was closed, not merely left
// behind once its run context was cancelled (RunE's own deferred cancel
// does that much on any exit, so a missing teardown still returns
// quickly): the database's write-ahead log, present at the startup hold
// while the store is open, is gone once serve has returned, which SQLite
// does when the store's last connection closes.
//
// Previously, a refused Slack tail credential was an early return after
// the runtime opened; no such return is left that a test can cause, so
// the panic row exercises the deferred teardown. The teardown's own
// order is pinned in serve_teardown_test.go.
//
// What is exercised: RunE in process (Execute, with isolate's environment
// and the sidecar endpoints on TestMain's closed pin) over a state
// directory testkit.Load
// prepared with the embed and chunk queues drained and the summary queue
// still pending, so the summary worker is the one worker that calls the
// LLM sidecar. RECALL_LLM_ENDPOINT points at a loopback fake that accepts
// every request and never answers it. The
// test holds the MCP port itself (a listener on 127.0.0.1:0), so the bind
// is refused if serve gets that far.
//
// The worker's request must be in flight before serve fails, and nothing
// in serve's startup waits for it. So startup is held at serve's startup
// routing line (startupHoldLine), which serve writes after the runtime
// opens (its workers started) and before the MCP bind: serve's stderr is
// a writer (holdingStderr) whose write of that line returns (in the panic
// row, panics) only once the fake LLM has received the summary request,
// or half of startupFailureBackstop has passed. (The legacy slackdump
// cold-start backfill held it until its removal.) Each row checks
// that the hold happened and that the request, not the give-up, released
// it, so a reordered startup fails on that premise rather than on a
// request that was or was not in flight by chance.
//
// # The topics.yaml start gate
//
// RunE in process (Execute under isolate, both sidecar endpoints on
// TestMain's closed pin), with the MCP port held by the test,
// so a serve that gets past every gate fails at the bind instead of
// serving. The files come from the testkit topics.yaml fixture family
// (testkit/topics_config_fixture.go), written with the fixture's own
// Write; the expected error line is the loader's own
// (config.ReadTopicsConfig over the same state directory), and the demo
// line is built from the fixture's key, line and problem kind.
//
//   - Every invalid class (testkit.AllTopicsConfigInvalidFixtures) and the
//     CE-15 invalid scenarios, over a fresh state directory and over one
//     prepared with a database, under the fake embedder tier and under the
//     TEI tier with its endpoint on the closed pin (the embedder down):
//     exit 1, stderr exactly `recall: <loader line>`, no stdout, no
//     planted value, and nothing under the state directory changed
//     (testkit.SnapshotDir; the fresh directory still holds only
//     topics.yaml).
//   - The sprint demo's line: max_topics at zero.
//   - Absent, empty, the default caps and 256 + 7,680 pass the gate: under
//     the fake tier serve reaches the MCP bind; under the TEI tier with the
//     embedder down whatever stops serve later, it is never topics.yaml.
//   - Gate order: an invalid connectors.yaml beside an invalid topics.yaml
//     prints the connectors.yaml line, because the deployment-config gate
//     runs first.
//
// # No legacy Slack path
//
// An open-mode serve (fake embedder tier, a fresh state directory, which
// holds no Slack item) runs to the MCP bind the test holds, with every
// variable the removed tail and backfill read (testkit.LegacySlackEnvVars)
// set to a fresh xoxp- user token: the wrong kind for each token the tail
// and backfill took, which the tail refused at start, and no file as a
// slackdump binary or disallow list. It must reach the bind, and no line
// of its output may hold the removed path's own text (removedSlackPathRE:
// slackdump, the cold-start backfill, the "slack backfill", "slack
// gaprepair" and "slack workspace" prefixes, Socket Mode, a RECALL_SLACK_
// variable, the tail); every line that path wrote holds one of them.
// Previously, every such start logged "slack cold-start backfill skipped
// slackdump not found", and the wrong-kind tokens
// stopped it with a tail error. The scan does not look for the bare word
// "slack": serve's lines can name the test's temp directories, whose
// names hold the test's own name.
//
// # Out of scope
//
//   - The signal path (SIGTERM in steady state): serve_lifecycle_test.go in
//     test/acceptance, which also pins that a refused bind exits non-zero
//     and leaves no listener behind.
//   - A connector deployment's start log: test/acceptance
//     (connector_serve_test.go).
//   - Worker Stop semantics on their own: internal/worker.
//   - The loader's own rules (every spelling, precedence, the sum rule):
//     internal/config. An edit to topics.yaml reaching serve only at its
//     next start: test/acceptance/topics_config_restart_test.go. Every
//     other command ignoring topics.yaml:
//     topicsconfig_other_commands_test.go.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// startupFailureExitBound is how soon after the summary worker's request
// reached the fake LLM serve must return. Without the cancel, the runtime
// close waits out serve.DefaultWorkerStopTimeout on that request, so serve
// cannot return sooner than that after it arrived; with the cancel, serve
// returns within milliseconds. Two thirds of the budget leaves a loaded
// host seconds of headroom and still fails the uncancelled teardown.
const startupFailureExitBound = serve.DefaultWorkerStopTimeout * 2 / 3

// startupFailureBackstop bounds every wait in this file. It is far beyond
// the uncancelled teardown (one stop budget per worker holding a request).
// The startup hold gives up at half of it, so a summary request that
// never comes is reported as the hold's give-up, not as a timeout.
const startupFailureBackstop = 2 * time.Minute

// startupHoldLine starts the line serve writes once its startup routing
// is decided: after the runtime has opened and started its workers, and
// before the MCP bind. holdingStderr holds startup at it.
const startupHoldLine = "recall serve: startup routing: "

// errInjectedStartupPanic is what serve's RunE panics with in the panic
// row: holdingStderr's held write of the startup routing line panics
// with it once the hold is released.
var errInjectedStartupPanic = errors.New("test-injected panic at serve's startup routing line")

// TestServeStartupFailureCancelsInFlightWorkerRequest pins when
// serve's startup fails after the runtime is up, by a refused MCP bind
// or by a panic in RunE, the summary worker's in-flight LLM request is
// cancelled, serve returns well within one worker stop budget of that
// request arriving, and its runtime is closed.
//
// Serial: it sets the environment with t.Setenv.
func TestServeStartupFailureCancelsInFlightWorkerRequest(t *testing.T) {
	cases := []struct {
		name string
		// panicWith, when non-nil, is what serve's RunE panics with once
		// the summary request has released the startup hold.
		panicWith any
	}{
		{name: "refused MCP bind"},
		{name: "panic after the runtime opens", panicWith: errInjectedStartupPanic},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			llm := startHungLLM(t)
			t.Setenv(config.LLMEndpointEnvVar, llm.srv.URL)
			stateDir := prepareSummaryPendingState(t)
			// Keep one semantic job outstanding while the existing summary
			// request exercises cancellation. Valid model config permits this
			// unresolved-embedder start; no embed consumer can finish the job.
			t.Setenv(config.FakeConceptTablePathEnvVar, "")
			s, err := store.Open(stateDir)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.EnqueuePending(t.Context(), store.PendingWork{Kind: coretype.PendingEmbed, PayloadJSON: "not a payload"}); err != nil {
				t.Fatal(err)
			}
			if err := s.RecordSemanticOffStart(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}

			blocker, err := net.Listen("tcp", net.JoinHostPort(mcp.LoopbackHost, "0"))
			if err != nil {
				t.Fatalf("occupy an MCP port: %v", err)
			}
			t.Cleanup(func() { _ = blocker.Close() })
			port := blocker.Addr().(*net.TCPAddr).Port

			type result struct {
				code      int
				stdout    string
				recovered any // the panic that reached Execute's caller, if any
				returned  time.Time
			}
			// The database's write-ahead log, present while serve's store
			// is open. walWhileHeld is written in RunE's goroutine and read
			// only after Execute has returned.
			walPath := config.DBPath(stateDir) + "-wal"
			var walWhileHeld bool
			stderrW := &holdingStderr{
				release:   llm.arrived,
				giveUp:    startupFailureBackstop / 2,
				panicWith: tc.panicWith,
				atHold: func() {
					_, err := os.Lstat(walPath)
					walWhileHeld = err == nil
				},
			}
			done := make(chan result, 1)
			go func() {
				var stdout bytes.Buffer
				var res result
				// Runs when Execute returns or a panic unwinds out of it,
				// after every deferred call in RunE (the teardown among
				// them) has run.
				defer func() {
					res.recovered = recover()
					res.returned = time.Now()
					res.stdout = stdout.String()
					done <- res
				}()
				res.code = Execute([]string{"--state-dir", stateDir, "serve", "--mcp-port", strconv.Itoa(port)}, &stdout, stderrW)
			}()
			var res result
			select {
			case res = <-done:
			case <-time.After(startupFailureBackstop):
				t.Fatalf("serve did not return within %s", startupFailureBackstop)
			}
			stderr := stderrW.String()

			if tc.panicWith == nil {
				if res.recovered != nil {
					t.Fatalf("serve panicked (%v); want it to return with the refused MCP bind\nstderr:\n%s", res.recovered, stderr)
				}
				if res.code == 0 {
					t.Fatalf("serve exited 0; want a startup failure\nstderr:\n%s", stderr)
				}
				if !testkit.ServePortLost(testkit.ErrProcessExited, stderr, port) {
					t.Fatalf("serve failed, but not with the refused MCP bind\nstderr:\n%s", stderr)
				}
			} else if res.recovered != tc.panicWith {
				held, _ := stderrW.outcome()
				t.Fatalf("Execute's caller recovered %v (serve exit %d, startup hold reached %v); want the panic injected "+
					"at serve's startup routing line, %q, unrecovered between RunE and the caller\nstderr:\n%s",
					res.recovered, res.code, held, tc.panicWith, stderr)
			}

			// The premise: serve's startup routing line, which serve writes
			// after the runtime opens and before the MCP bind, held startup
			// until the summary worker's request was in flight.
			const ordering = "serve must write its startup routing line after the runtime opens (its workers started) " +
				"and before the MCP bind"
			switch held, by := stderrW.outcome(); {
			case !held:
				t.Fatalf("serve never wrote a line starting %q, so nothing held startup until the summary worker's request "+
					"was in flight: %s\nstderr:\n%s", startupHoldLine, ordering, stderr)
			case by != holdReleasedByRequest:
				t.Fatalf("the startup hold gave up after %s with no summary request at the fake LLM, "+
					"so the summary worker was not running while it held startup: %s\nstderr:\n%s",
					startupFailureBackstop/2, ordering, stderr)
			}

			// Released by the request, so it reached the fake LLM.
			took := res.returned.Sub(llm.firstArrival())
			if took >= startupFailureExitBound {
				t.Fatalf("serve returned %s after the summary worker's request reached the fake LLM, want under %s: "+
					"the runtime was closed without cancelling the in-flight request\nstderr:\n%s",
					took.Round(time.Millisecond), startupFailureExitBound, stderr)
			}
			t.Logf("serve returned %s after the summary worker's request reached the fake LLM", took.Round(time.Millisecond))

			// The runtime was closed, not merely abandoned once its run
			// context was cancelled (RunE's own deferred cancel does that
			// much on any exit): its store's last connection closed, so
			// SQLite removed the write-ahead log it held while open.
			if !walWhileHeld {
				t.Fatalf("premise: no %s while serve's runtime was open (at the startup hold), so its removal cannot show "+
					"that the store closed\nstderr:\n%s", filepath.Base(walPath), stderr)
			}
			if _, err := os.Lstat(walPath); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("%s is still beside the database after serve returned (stat error %v): serve returned without "+
					"closing its runtime\nstderr:\n%s", filepath.Base(walPath), err, stderr)
			}
			catchUp := readServeSemanticCatchUp(t, stateDir)
			if tc.panicWith == nil {
				if catchUp.Record.LastStartOff || !catchUp.Record.CatchUp || catchUp.Remaining.MessageJobs != 1 {
					t.Fatalf("bind failure lost interrupted Catch-Up: %+v", catchUp)
				}
			} else if !catchUp.Record.LastStartOff || catchUp.Record.CatchUp {
				t.Fatalf("pre-entry panic admitted Catch-Up: %+v", catchUp)
			}
		})
	}
}

// What released the startup hold: the summary request arrived, or
// holdingStderr.giveUp passed without it.
const (
	holdReleasedByRequest = "request"
	holdReleasedByGiveUp  = "give-up"
)

// holdingStderr is serve's stderr in the test. Its first write of a
// line starting startupHoldLine waits, in the goroutine that writes it
// (serve's RunE), until release closes or giveUp passes, and records
// which came first; so serve's startup is held there. Every write is
// kept. Writes from other goroutines go through while the hold waits.
// Once released, the held write runs atHold, if set, while serve's
// runtime is still open; with panicWith set, it then keeps its line and
// panics with panicWith, in RunE's goroutine, holding no lock.
type holdingStderr struct {
	release   <-chan struct{}
	giveUp    time.Duration
	atHold    func()
	panicWith any

	mu         sync.Mutex
	buf        bytes.Buffer
	held       bool
	releasedBy string
}

func (w *holdingStderr) Write(p []byte) (int, error) {
	hold := bytes.HasPrefix(p, []byte(startupHoldLine)) && w.claimHold()
	if hold {
		by := holdReleasedByRequest
		select {
		case <-w.release:
		case <-time.After(w.giveUp):
			by = holdReleasedByGiveUp
		}
		w.mu.Lock()
		w.releasedBy = by
		w.mu.Unlock()
		if w.atHold != nil {
			w.atHold()
		}
	}
	w.mu.Lock()
	n, err := w.buf.Write(p)
	w.mu.Unlock()
	if hold && w.panicWith != nil {
		panic(w.panicWith)
	}
	return n, err
}

// claimHold reports whether this is the first write to hold.
func (w *holdingStderr) claimHold() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.held {
		return false
	}
	w.held = true
	return true
}

// String returns everything written.
func (w *holdingStderr) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

// outcome reports whether a write held startup, and what released it.
func (w *holdingStderr) outcome() (held bool, releasedBy string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.held, w.releasedBy
}

// hungLLM is a loopback LLM sidecar that accepts every request and never
// answers it. A handler returns only when its client goes away (the
// request context ends) or the test's cleanup releases it.
type hungLLM struct {
	srv     *httptest.Server
	arrived chan struct{} // closed when the first completion request arrives
	release chan struct{}

	mu        sync.Mutex
	arrivedAt time.Time // when the first completion request arrived
}

// startHungLLM starts the fake. Cleanup releases every held handler, then
// closes the server, which waits for them.
func startHungLLM(t *testing.T) *hungLLM {
	t.Helper()
	f := &hungLLM{arrived: make(chan struct{}), release: make(chan struct{})}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serveHTTP))
	t.Cleanup(func() {
		close(f.release)
		f.srv.Close()
	})
	return f
}

func (f *hungLLM) serveHTTP(_ http.ResponseWriter, r *http.Request) {
	// Read the body to its end: only then does the server watch the
	// connection and end the request context when the client goes away.
	_, _ = io.Copy(io.Discard, r.Body)
	f.mu.Lock()
	if r.URL.Path == "/completion" && f.arrivedAt.IsZero() {
		f.arrivedAt = time.Now()
		close(f.arrived)
	}
	f.mu.Unlock()
	select {
	case <-r.Context().Done():
	case <-f.release:
	}
}

// firstArrival returns when the first completion request arrived (zero if
// none has).
func (f *hungLLM) firstArrival() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.arrivedAt
}

// prepareSummaryPendingState loads testkit.ChannelRecallStandup with the
// embed and chunk queues drained, so the summary queue holds the work the
// chunker enqueued, and closes the store for serve to open.
func prepareSummaryPendingState(t *testing.T) string {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("test-setup: fake concept table: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Channels: []string{testkit.ChannelRecallStandup},
		Embedder: &testkit.EmbedderOptions{Kind: testkit.EmbedderFake, ConceptTable: ct},
		Drain:    &testkit.DrainOptions{Mode: testkit.DrainFull},
	})
	testkit.DrainChunkQueue(t, h)
	if err := h.Close(); err != nil {
		t.Fatalf("test-setup: close store: %v", err)
	}
	return h.StateDir
}

// ---------------------------------------------------------------------
// The topics.yaml start gate (before startup)
// ---------------------------------------------------------------------

// topicsGateTier is an embedder tier serve runs under.
type topicsGateTier struct {
	name, tier string
}

// topicsGateTiers are the fake tier and the TEI tier. The TEI tier's
// endpoint stays on TestMain's closed pin, so the embedder is down.
var topicsGateTiers = []topicsGateTier{
	{"fake embedder", config.EmbedderTierFake},
	{"tei embedder down", config.EmbedderTierTEI},
}

// topicsGateRun is the outcome of one in-process serve.
type topicsGateRun struct {
	code           int
	stdout, stderr string
	port           int
}

// runServeTopicsGate runs `recall --state-dir stateDir serve` in process
// on an MCP port the test holds, so serve can never serve, and waits for
// it under startupFailureBackstop. The no-legacy-Slack test runs serve
// the same way.
func runServeTopicsGate(t *testing.T, stateDir string, atRouting ...func()) topicsGateRun {
	t.Helper()
	blocker, err := net.Listen("tcp", net.JoinHostPort(mcp.LoopbackHost, "0"))
	if err != nil {
		t.Fatalf("occupy an MCP port: %v", err)
	}
	defer func() { _ = blocker.Close() }()
	port := blocker.Addr().(*net.TCPAddr).Port

	done := make(chan topicsGateRun, 1)
	go func() {
		var stdout bytes.Buffer
		release := make(chan struct{})
		close(release)
		stderr := &holdingStderr{release: release, giveUp: startupFailureBackstop}
		if len(atRouting) != 0 {
			stderr.atHold = atRouting[0]
		}
		code := Execute([]string{"--state-dir", stateDir, "serve", "--mcp-port", strconv.Itoa(port)}, &stdout, stderr)
		done <- topicsGateRun{code: code, stdout: stdout.String(), stderr: stderr.String(), port: port}
	}()
	select {
	case res := <-done:
		return res
	case <-time.After(startupFailureBackstop):
		t.Fatalf("serve did not return within %s", startupFailureBackstop)
		return topicsGateRun{}
	}
}

func readServeSemanticCatchUp(t *testing.T, dir string) store.SemanticCatchUpSnapshot {
	t.Helper()
	s, err := store.OpenReadOnly(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	got, err := s.ReadSemanticCatchUp(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestServeStartup_SemanticCatchUpEntryBeforeHost(t *testing.T) {
	for _, tc := range []struct {
		name, route                                      string
		active, pending, incoming, unresolved, failEntry bool
	}{
		{name: "first run", route: "first-run initialization"},
		{name: "normal", route: "normal", active: true},
		{name: "cancel", route: "cancelled pending upgrade", active: true, pending: true},
		{name: "upgrade", route: "upgrade required", active: true, incoming: true},
		{name: "resume", route: "resume interrupted upgrade", active: true, pending: true, incoming: true},
		{name: "unresolved first run", route: "first-run initialization", unresolved: true},
		{name: "unresolved normal", route: "normal", active: true, unresolved: true},
		{name: "entry failure", route: "normal", active: true, failEntry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			dir := t.TempDir()
			model := testkit.UpgradeFakeModelIDAlpha
			if tc.incoming {
				model = testkit.UpgradeFakeModelIDBeta
			}
			t.Setenv(fake.EnvFakeModelID, model)
			if tc.unresolved {
				t.Setenv(config.FakeConceptTablePathEnvVar, "")
			}
			testkit.WithConfigModel(t, dir, model)
			s, err := store.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			if tc.active {
				if err := s.SetActiveModelID(ctx, testkit.UpgradeFakeModelIDAlpha); err != nil {
					t.Fatal(err)
				}
			}
			if tc.pending {
				testkit.SeedUpgradeStateFor(t, s.DB(), testkit.UpgradeFakeModelIDBeta, 0, 0)
				if err := s.RecordTopicModelAtUpgradeStart(ctx, testkit.UpgradeFakeModelIDBeta); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.RecordSemanticOffStart(ctx); err != nil {
				t.Fatal(err)
			}
			wantModel, wantPhase := model, store.TopicPhaseSteady
			if tc.unresolved {
				wantModel = ""
			}
			if tc.incoming {
				wantPhase = store.TopicPhaseMessageUpgrade
			}
			testkit.InstallSemanticCatchUpEntryFault(t, s.DB(), wantModel, wantPhase, tc.failEntry)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			var atRouting store.SemanticCatchUpSnapshot
			var routedModel string
			var routedUpgrade availability.UpgradeStateRow
			got := runServeTopicsGate(t, dir, func() {
				atRouting = readServeSemanticCatchUp(t, dir)
				s, err := store.OpenReadOnly(dir)
				if err != nil {
					t.Error(err)
					return
				}
				defer s.Close()
				routedModel, _ = testkit.ReadActiveModelIDFromDB(t, s)
				routedUpgrade = testkit.ReadUpgradeStateRow(t, s.DB())
			})
			if !strings.Contains(got.stderr, startupHoldLine+tc.route) {
				t.Fatalf("wrong route: %s", got.stderr)
			}
			if !atRouting.Record.LastStartOff {
				t.Fatal("entry ran before routing's startup observation")
			}
			wantUpgrade := availability.UpgradeStateRow{}
			if tc.pending && tc.incoming {
				wantUpgrade = availability.UpgradeStateRow{InProgress: true, TargetModelID: testkit.UpgradeFakeModelIDBeta}
			}
			if routedModel != testkit.UpgradeFakeModelIDAlpha || routedUpgrade != wantUpgrade {
				t.Fatalf("routing effects before entry: active=%q upgrade=%+v; want active=%q upgrade=%+v",
					routedModel, routedUpgrade, testkit.UpgradeFakeModelIDAlpha, wantUpgrade)
			}
			// Inspect before reopening read-only: a read-only SQLite open may
			// itself recreate WAL companions after the last writer has closed.
			if _, err := os.Stat(config.DBPath(dir) + "-wal"); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("startup failure left runtime store open: %v", err)
			}
			after := readServeSemanticCatchUp(t, dir)
			if tc.failEntry {
				if got.code != 1 || !strings.Contains(got.stderr, "StartSemanticCatchUp: entry:") ||
					!strings.Contains(got.stderr, testkit.SemanticCatchUpEntryFaultMessage) ||
					testkit.ServePortLost(testkit.ErrProcessExited, got.stderr, got.port) {
					t.Fatalf("entry failure admitted host or lost causal error: %+v", got)
				}
				if after != atRouting {
					t.Fatalf("failed entry changed durable record: %+v; want %+v", after, atRouting)
				}
			} else {
				if got.code != 1 || !testkit.ServePortLost(testkit.ErrProcessExited, got.stderr, got.port) {
					t.Fatalf("successful entry did not reach occupied host bind: %+v", got)
				}
				if after.Record != (store.SemanticCatchUpRecord{}) {
					t.Fatalf("empty entry was not committed before bind failure: %+v", after)
				}
			}
			if got.stdout != "" {
				t.Fatalf("unexpected stdout: %q", got.stdout)
			}
		})
	}
}

func TestServeStartup_SemanticCatchUpOffAndUpgradeRefusal(t *testing.T) {
	for _, unfinished := range []bool{false, true} {
		t.Run(fmt.Sprint("unfinished upgrade ", unfinished), func(t *testing.T) {
			isolate(t)
			dir := t.TempDir()
			testkit.SeedSemanticOffState(t, dir)
			testkit.WithSemanticSearchConfig(t, dir, "off", "")
			s, err := store.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.RecordSemanticOffStart(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := s.EnterSemanticCatchUp(t.Context()); err != nil {
				t.Fatal(err)
			}
			if unfinished {
				testkit.SeedUpgradeStateFor(t, s.DB(), testkit.UpgradeFakeModelIDBeta, 0, 1)
				testkit.LeavePendingKindMigration(t, s.DB())
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			before := testkit.ReadStartupSnapshot(t, dir)
			record := readServeSemanticCatchUp(t, dir)
			got := runServeTopicsGate(t, dir)
			if got.code != 1 || got.stdout != "" {
				t.Fatalf("startup result=%+v", got)
			}
			after := testkit.ReadStartupSnapshot(t, dir)
			if unfinished {
				if got.stderr != serve.ErrSemanticOffUpgrade.Error()+"\n" {
					t.Fatalf("off refusal=%q; want the existing sentinel", got.stderr)
				}
				if !reflect.DeepEqual(after, before) {
					t.Fatal("refused off start wrote schema/data before returning")
				}
			} else {
				if !testkit.ServePortLost(testkit.ErrProcessExited, got.stderr, got.port) {
					t.Fatalf("accepted off start did not reach occupied bind: %s", got.stderr)
				}
				record.Record.LastStartOff = true
				if saved := readServeSemanticCatchUp(t, dir); saved != record {
					t.Fatalf("off start changed episode: %+v; want %+v", saved, record)
				}
				delete(before.Rows, "semantic_catch_up")
				delete(after.Rows, "semantic_catch_up")
				// Existing Topic maintenance owns its bookkeeping timestamps.
				delete(before.Rows, "topic_batch_spacing")
				delete(after.Rows, "topic_batch_spacing")
				if !reflect.DeepEqual(after, before) {
					t.Fatal("off start changed data outside Catch-Up/maintenance bookkeeping")
				}
			}
		})
	}
}

// topicsLoaderLine returns the loader's own error line for stateDir's
// topics.yaml, failing t unless the loader refuses it with f's problem,
// key and line.
func topicsLoaderLine(t *testing.T, stateDir string, f testkit.TopicsConfigFixture) string {
	t.Helper()
	_, err := config.ReadTopicsConfig(stateDir)
	var te *config.TopicsConfigError
	if !errors.As(err, &te) {
		t.Fatalf("test-setup: loader on fixture %q: error %v (%T), want *config.TopicsConfigError", f.Name, err, err)
	}
	if te.Problem != f.Problem || te.Key != f.Key || te.Line != f.Line {
		t.Fatalf("test-setup: loader on fixture %q reports %v key %q line %d, want %v key %q line %d",
			f.Name, te.Problem, te.Key, te.Line, f.Problem, f.Key, f.Line)
	}
	return te.Error()
}

// topicsGateRefusalFixtures are every invalid class and the CE-15
// invalid scenarios: a non-positive cap, 256 + 7,681 and 256 + 7,745.
func topicsGateRefusalFixtures() []testkit.TopicsConfigFixture {
	return append(testkit.AllTopicsConfigInvalidFixtures(),
		testkit.TopicsConfigCE15NonPositive(),
		testkit.TopicsConfigCE15OneByteOver(),
		testkit.TopicsConfigCE15OverWithoutOverhead(),
	)
}

// assertTopicsRefusal checks one refused serve over stateDir: exit 1,
// stderr exactly `recall: ` and the loader's line, no stdout, no planted
// value, and the state directory as before.
func assertTopicsRefusal(t *testing.T, stateDir string, f testkit.TopicsConfigFixture, before testkit.DirSnapshot, got topicsGateRun) {
	t.Helper()
	want := "recall: " + topicsLoaderLine(t, stateDir, f) + "\n"
	if got.code != 1 || got.stderr != want || got.stdout != "" {
		t.Errorf("serve: exit %d, stdout %q, stderr %q\nwant exit 1, no stdout, stderr exactly %q",
			got.code, got.stdout, got.stderr, want)
	}
	// The line names the path, whose temp-dir digits can hold a planted
	// number by chance; only the rest of the line is scanned.
	rest := strings.ReplaceAll(got.stderr, strconv.Quote(config.TopicsConfigPath(stateDir)), "")
	assertNothingPlanted(t, "serve stderr", rest, f.Planted)
	if diffs := before.Diff(testkit.SnapshotDir(t, stateDir)); len(diffs) > 0 {
		t.Errorf("a refused serve wrote under the state directory:\n  %s", strings.Join(diffs, "\n  "))
	}
}

// TestServeStartup_InvalidTopicsConfigRefusedWritingNothing: serve
// refuses every invalid topics.yaml with the loader's one line and exit
// 1, writing nothing, over a fresh state directory and over one holding
// a database, with the embedder up (fake tier) and down (TEI tier on the
// closed pin): validation never depends on the embedder.
//
// Serial: it sets the environment with t.Setenv.
func TestServeStartup_InvalidTopicsConfigRefusedWritingNothing(t *testing.T) {
	isolate(t)
	prepared := prepareSummaryPendingState(t)
	// The deployment-config gate, which runs before the topics.yaml gate,
	// probes an existing database read-only, and that open leaves SQLite's
	// empty -wal and -shm companions beside it. Run the probe once here,
	// so every refusal is compared with a snapshot that has them and any
	// byte the topics.yaml gate or a later stage wrote shows.
	if _, err := core.LoadDeploymentConfig(context.Background(), prepared); err != nil {
		t.Fatalf("test-setup: deployment config probe: %v", err)
	}

	for _, tier := range topicsGateTiers {
		t.Run(tier.name, func(t *testing.T) {
			t.Setenv(config.EmbedderEnvVar, tier.tier)
			for _, f := range topicsGateRefusalFixtures() {
				t.Run(f.Name+"/fresh state directory", func(t *testing.T) {
					stateDir := t.TempDir()
					f.Write(t, stateDir)
					before := testkit.SnapshotDir(t, stateDir)
					got := runServeTopicsGate(t, stateDir)
					assertTopicsRefusal(t, stateDir, f, before, got)
					// Nothing beside topics.yaml: no database, no log.
					after := testkit.SnapshotDir(t, stateDir)
					for rel := range after.Entries {
						if rel != config.TopicsConfigFileName {
							t.Errorf("the fresh state directory holds %q after a refused serve, want only %s", rel, config.TopicsConfigFileName)
						}
					}
				})
				t.Run(f.Name+"/state directory with a database", func(t *testing.T) {
					f.Write(t, prepared)
					before := testkit.SnapshotDir(t, prepared)
					got := runServeTopicsGate(t, prepared)
					assertTopicsRefusal(t, prepared, f, before, got)
				})
			}
		})
	}
}

// TestServeStartup_TopicsConfigDemoLine pins the sprint demo's line: a
// topics.yaml holding only max_topics at zero makes serve print exactly
// `recall: topics config "<path>" invalid: not positive (key max_topics,
// line 1)`, with the path Go-quoted, and exit 1. The state directory's
// name holds a tab and double quotes, so the quoted path differs from the
// raw one.
//
// Serial: it sets the environment with t.Setenv.
func TestServeStartup_TopicsConfigDemoLine(t *testing.T) {
	isolate(t)
	f := testkit.TopicsConfigCE15NonPositive()
	if f.Problem != config.TopicsConfigNotPositive || f.Key != testkit.TopicsConfigKeyMaxTopics || f.Line != 1 {
		t.Fatalf("test-setup: fixture %q reports %v key %q line %d, want the demo's not-positive max_topics at line 1",
			f.Name, f.Problem, f.Key, f.Line)
	}
	stateDir := filepath.Join(t.TempDir(), "state\t\"dir\"")
	if err := os.Mkdir(stateDir, 0o700); err != nil {
		t.Fatalf("test-setup: create state directory: %v", err)
	}
	f.Write(t, stateDir)

	got := runServeTopicsGate(t, stateDir)
	want := "recall: topics config " + strconv.Quote(config.TopicsConfigPath(stateDir)) + " invalid: " +
		f.Problem.String() + " (key " + f.Key + ", line " + strconv.Itoa(f.Line) + ")\n"
	if got.code != 1 || got.stdout != "" || got.stderr != want {
		t.Fatalf("serve: exit %d, stdout %q, stderr %q\nwant exit 1, no stdout, stderr exactly %q", got.code, got.stdout, got.stderr, want)
	}
}

// TestServeStartup_ValidOrAbsentTopicsConfigPassesGate: an absent, an
// empty, a default-caps and a 256 + 7,680 topics.yaml pass the gate.
// Under the fake tier serve goes on to the MCP bind, refused on the port
// the test holds. Under the TEI tier with the embedder down, a later
// stage stops serve; whichever it is, its output never names
// topics.yaml.
//
// Serial: it sets the environment with t.Setenv.
func TestServeStartup_ValidOrAbsentTopicsConfigPassesGate(t *testing.T) {
	isolate(t)
	fixtures := []testkit.TopicsConfigFixture{
		testkit.TopicsConfigAbsent(),
		testkit.TopicsConfigEmpty(),
		testkit.TopicsConfigCE15DefaultCaps(),
		testkit.TopicsConfigCE15LargestValueBytes(),
	}
	for _, tier := range topicsGateTiers {
		t.Run(tier.name, func(t *testing.T) {
			t.Setenv(config.EmbedderEnvVar, tier.tier)
			for _, f := range fixtures {
				t.Run(f.Name, func(t *testing.T) {
					if !f.Valid() {
						t.Fatalf("test-setup: fixture %q is not valid", f.Name)
					}
					stateDir := t.TempDir()
					testkit.WithConfigModel(t, stateDir, fake.ModelID)
					f.Write(t, stateDir)

					got := runServeTopicsGate(t, stateDir)
					if got.code == 0 {
						t.Fatalf("serve exited 0 with its MCP port held; stderr:\n%s", got.stderr)
					}
					if strings.Contains(got.stderr, config.TopicsConfigFileName) {
						t.Fatalf("serve stopped at the topics.yaml gate on a valid file; stderr:\n%s", got.stderr)
					}
					if tier.tier == config.EmbedderTierFake && !testkit.ServePortLost(testkit.ErrProcessExited, got.stderr, got.port) {
						t.Fatalf("serve did not reach the MCP bind; stderr:\n%s", got.stderr)
					}
				})
			}
		})
	}
}

// TestServeStartup_DeploymentConfigGateRunsBeforeTopicsGate: with both
// connectors.yaml and topics.yaml invalid, serve prints the
// connectors.yaml line, because the deployment-config gate runs before
// the topics.yaml gate, and writes nothing.
//
// Serial: it sets the environment with t.Setenv.
func TestServeStartup_DeploymentConfigGateRunsBeforeTopicsGate(t *testing.T) {
	isolate(t)
	stateDir := t.TempDir()
	testkit.ConnectorsInvalidUnknownKey().Write(t, stateDir)
	testkit.TopicsConfigCE15NonPositive().Write(t, stateDir)
	_, err := core.LoadDeploymentConfig(context.Background(), stateDir)
	var ce *config.ConnectorsConfigError
	if !errors.As(err, &ce) {
		t.Fatalf("test-setup: deployment config error %v (%T), want *config.ConnectorsConfigError", err, err)
	}
	before := testkit.SnapshotDir(t, stateDir)

	got := runServeTopicsGate(t, stateDir)
	if want := "recall: " + err.Error() + "\n"; got.code != 1 || got.stdout != "" || got.stderr != want {
		t.Errorf("serve: exit %d, stdout %q, stderr %q\nwant exit 1, no stdout, stderr exactly the connectors.yaml line %q",
			got.code, got.stdout, got.stderr, want)
	}
	if diffs := before.Diff(testkit.SnapshotDir(t, stateDir)); len(diffs) > 0 {
		t.Errorf("a refused serve wrote under the state directory:\n  %s", strings.Join(diffs, "\n  "))
	}
}

// Serial: isolate and the missing concept-table fixture use t.Setenv.
// No valid declared model means the original resolver refusal still wins
// and serve never opens or changes the state directory.
func TestServeStartup_UnresolvedEmbedderKeepsConfigRefusalPriority(t *testing.T) {
	isolate(t)
	t.Setenv(config.FakeConceptTablePathEnvVar, "")
	_, resolveErr := resolveEmbedder()
	if resolveErr == nil {
		t.Fatal("premise: fake embedder resolved without a concept table")
	}
	for _, tc := range []struct {
		name      string
		configure func(testing.TB, string)
	}{
		{"missing model config", testkit.WithMissingConfig},
		{"invalid model config", testkit.WithUnparsableConfig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			tc.configure(t, dir)
			before := testkit.SnapshotDir(t, dir)
			got := runServeTopicsGate(t, dir)
			want := "recall: resolve embedder for model_config probe: " + resolveErr.Error() + "\n"
			if got.code != 1 || got.stdout != "" || got.stderr != want {
				t.Fatalf("serve = (%d, %q, %q); want (1, empty, %q)", got.code, got.stdout, got.stderr, want)
			}
			if diff := before.Diff(testkit.SnapshotDir(t, dir)); len(diff) != 0 {
				t.Fatalf("refused startup changed state: %v", diff)
			}
		})
	}
}

// Serial: isolate and the missing concept-table fixture use t.Setenv.
// Valid config permits degradation, but an upgrade/resume still requires
// an embedder. Reverting to the active model may cancel and reach the host.
func TestServeStartup_UnresolvedEmbedderUpgradeRoutes(t *testing.T) {
	isolate(t)
	t.Setenv(config.FakeConceptTablePathEnvVar, "")
	for _, tc := range []struct {
		name    string
		pending bool
		cancel  bool
	}{
		{name: "new upgrade"},
		{name: "resume upgrade", pending: true},
		{name: "cancel reverted upgrade", pending: true, cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			const active = testkit.UpgradeFakeModelIDAlpha
			const target = testkit.UpgradeFakeModelIDBeta
			declared := target
			if tc.cancel {
				declared = active
			}
			testkit.WithConfigModel(t, dir, declared)
			testkit.WithActiveModelInDB(t, dir, active)
			s, err := store.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			if tc.pending {
				testkit.SeedUpgradeStateFor(t, s.DB(), target, 0, 0)
			}
			before := testkit.ReadUpgradeStateRow(t, s.DB())
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			got := runServeTopicsGate(t, dir)
			if got.code != 1 || got.stdout != "" {
				t.Fatalf("serve = (%d, %q); want startup refusal", got.code, got.stdout)
			}
			if tc.cancel {
				if !strings.Contains(got.stderr, "cancelled pending upgrade") || !testkit.ServePortLost(testkit.ErrProcessExited, got.stderr, got.port) {
					t.Fatalf("cancel without an embedder did not reach host bind: %s", got.stderr)
				}
			} else if !strings.Contains(got.stderr, "upgrade required but no embedder resolved") {
				t.Fatalf("upgrade did not retain its missing-embedder refusal: %s", got.stderr)
			}
			s, err = store.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if id, ok := testkit.ReadActiveModelIDFromDB(t, s); !ok || id != active {
				t.Fatalf("startup changed active model to (%q, %v)", id, ok)
			}
			want := before
			if tc.cancel {
				want = availability.UpgradeStateRow{}
			}
			if row := testkit.ReadUpgradeStateRow(t, s.DB()); row != want {
				t.Fatalf("durable upgrade state = %+v; want %+v", row, want)
			}
			if model := testkit.TopicCurrentModel(t, dir); model != "" {
				t.Fatalf("startup without an embedder reconciled Topic model %q", model)
			}
		})
	}
}

// ---------------------------------------------------------------------
// No legacy Slack path
// ---------------------------------------------------------------------

// removedSlackPathRE matches the removed legacy Slack path's own text in
// a line of serve's output: every line the cold-start backfill,
// the Socket Mode tail and its gap repair wrote holds one of these.
var removedSlackPathRE = regexp.MustCompile(`(?i)slackdump|cold-?start ?backfill|slack (backfill|gap-?repair|workspace)|socket mode|RECALL_SLACK_|\btail\b`)

// TestServeStartup_NoLegacySlackPath pins an open-mode serve start
// reaches the MCP bind and writes no line of the removed legacy Slack
// path, with every variable that path read set. Previously it logged
// the cold-start backfill's "slack cold-start backfill skipped" line on
// every start (part 1 of the bug), and the tail refused the wrong-kind
// tokens and stopped serve. The values are user tokens generated at run
// time, the wrong kind for every token the tail and backfill took, so no
// version of serve could have dialled Slack with them, and serve's
// output must not hold them.
//
// Serial: it sets the environment with t.Setenv.
func TestServeStartup_NoLegacySlackPath(t *testing.T) {
	isolate(t)
	t.Setenv(config.EmbedderEnvVar, config.EmbedderTierFake)
	var secrets []testkit.TestSecret
	for _, name := range testkit.LegacySlackEnvVars {
		token := testkit.NewSlackWrongShapeToken(t, testkit.SlackTokenUser)
		t.Setenv(name, token.Reveal())
		secrets = append(secrets, token)
	}

	stateDir := t.TempDir()
	testkit.WithConfigModel(t, stateDir, fake.ModelID)
	got := runServeTopicsGate(t, stateDir)

	testkit.AssertNoSecrets(t, "serve stdout", []byte(got.stdout), secrets...)
	testkit.AssertNoSecrets(t, "serve stderr", []byte(got.stderr), secrets...)
	stderr := shown(got.stderr, secrets...)
	if !testkit.ServePortLost(testkit.ErrProcessExited, got.stderr, got.port) {
		t.Fatalf("serve did not reach the MCP bind (exit %d): a legacy Slack variable stopped it?\nstderr:\n%s", got.code, stderr)
	}
	for _, out := range []struct{ name, text string }{{"stdout", got.stdout}, {"stderr", got.stderr}} {
		for i, line := range strings.Split(out.text, "\n") {
			if m := removedSlackPathRE.FindString(line); m != "" {
				t.Errorf("serve %s line %d holds %q, text of the removed legacy Slack path: %q", out.name, i+1, m, shown(line, secrets...))
			}
		}
	}
}
