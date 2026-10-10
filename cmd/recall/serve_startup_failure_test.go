package main

// Startup failures of the resident `recall serve`, in two scopes:
//
//   - Teardown when startup fails after the runtime has started its
//     background workers (b.pea): the first half of this file.
//   - The topics.yaml start gate (SR-4.2, CE-15): serve refuses an invalid
//     topics.yaml before anything is written, and passes a valid or
//     absent one: the second half of this file.
//
// # Teardown after the runtime is up
//
// On such a failure serve cancels its run context before it closes the
// runtime, as the signal path does, so a worker request in flight against
// a backend that never answers is cancelled and serve returns at once.
// Without the cancel, each worker's Stop waits out
// serve.DefaultWorkerStopTimeout for the request it holds. Two failures
// are covered: a refused MCP bind (the host returns on its own) and a
// refused Slack tail credential (an early return, torn down by the
// deferred close).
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
// in serve's startup waits for it. So serve's cold-start Slack backfill,
// which runs after the runtime opens and before the Slack tail and the
// bind, is held: RECALL_SLACKDUMP_BIN names a stand-in that waits until
// the fake LLM has received the summary request, then fails. The loaded
// corpus holds no source=slack items, so the backfill always runs. The
// test checks that the stand-in ran and that the request, not the
// stand-in's give-up, released it, so a reordered startup fails on that
// premise rather than on a request that was or was not in flight by
// chance.
//
// # The topics.yaml start gate
//
// RunE in process (Execute under isolate, both sidecar endpoints on
// TestMain's closed pin, the Slack credentials empty and the slackdump
// binary a path that does not exist), with the MCP port held by the test,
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
// # Out of scope
//
//   - The signal path (SIGTERM in steady state): serve_lifecycle_test.go in
//     test/acceptance, which also pins that a refused bind exits non-zero
//     and leaves no listener behind.
//   - A failure while a Slack tail is running (serve waits for the tail to
//     stop): the tail dials Slack, which no unit test may do.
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
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/internal/serve"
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
// The stand-in slackdump gives up at half of it, so a summary request that
// never comes is reported as the stand-in's give-up, not as a timeout.
const startupFailureBackstop = 2 * time.Minute

// TestServeStartupFailureCancelsInFlightWorkerRequest pins b.pea: when
// serve's startup fails after the runtime is up, the summary worker's
// in-flight LLM request is cancelled, and serve returns well within one
// worker stop budget of that request arriving.
//
// Serial: it sets the environment with t.Setenv.
func TestServeStartupFailureCancelsInFlightWorkerRequest(t *testing.T) {
	for _, tc := range []struct {
		name string
		// setenv sets what makes this startup fail, beyond the held port,
		// and returns the secret it put into serve's environment (the
		// zero TestSecret if none), which serve's output must not hold.
		setenv func(t *testing.T) testkit.TestSecret
		// failedHere reports whether serve's stderr shows this failure.
		failedHere func(stderr string, port int) bool
	}{
		{
			name:   "mcp bind refused",
			setenv: func(*testing.T) testkit.TestSecret { return testkit.TestSecret{} },
			failedHere: func(stderr string, port int) bool {
				return testkit.ServePortLost(testkit.ErrProcessExited, stderr, port)
			},
		},
		{
			name: "slack tail credential refused",
			setenv: func(t *testing.T) testkit.TestSecret {
				token := testkit.NewSlackWrongShapeToken(t, testkit.SlackTokenBot)
				t.Setenv(slack.AppTokenEnvVar, token.Reveal())
				return token
			},
			failedHere: func(stderr string, port int) bool {
				return strings.Contains(stderr, slack.AppTokenEnvVar) &&
					!testkit.ServePortLost(testkit.ErrProcessExited, stderr, port)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			t.Setenv(slack.AppTokenEnvVar, "")
			t.Setenv(slack.BotTokenEnvVar, "")
			secret := tc.setenv(t)

			gate := filepath.Join(t.TempDir(), "summary-request-arrived")
			llm := startHungLLM(t, gate)
			t.Setenv(config.LLMEndpointEnvVar, llm.srv.URL)
			slackdump := writeGatedSlackdump(t, gate)
			t.Setenv(SlackBackfillBinaryEnvVar, slackdump.path)

			stateDir := prepareSummaryPendingState(t)

			blocker, err := net.Listen("tcp", net.JoinHostPort(mcp.LoopbackHost, "0"))
			if err != nil {
				t.Fatalf("occupy an MCP port: %v", err)
			}
			t.Cleanup(func() { _ = blocker.Close() })
			port := blocker.Addr().(*net.TCPAddr).Port

			type result struct {
				code           int
				stdout, stderr string
				returned       time.Time
			}
			done := make(chan result, 1)
			go func() {
				var stdout, stderr bytes.Buffer
				code := Execute([]string{"--state-dir", stateDir, "serve", "--mcp-port", strconv.Itoa(port)}, &stdout, &stderr)
				done <- result{code: code, stdout: stdout.String(), stderr: stderr.String(), returned: time.Now()}
			}()
			var res result
			select {
			case res = <-done:
			case <-time.After(startupFailureBackstop):
				t.Fatalf("serve did not return within %s", startupFailureBackstop)
			}

			testkit.AssertNoSecrets(t, "serve stdout", []byte(res.stdout), secret)
			testkit.AssertNoSecrets(t, "serve stderr", []byte(res.stderr), secret)
			stderr := shown(res.stderr, secret)

			if res.code == 0 {
				t.Fatalf("serve exited 0; want a startup failure\nstderr:\n%s", stderr)
			}
			if !tc.failedHere(res.stderr, port) {
				t.Fatalf("serve failed, but not with the %s failure\nstderr:\n%s", tc.name, stderr)
			}

			// The premise: serve's cold-start Slack backfill, which runs
			// after the runtime opens and before the Slack tail and the
			// MCP bind, held startup until the summary worker's request
			// was in flight.
			const ordering = "serve's cold-start Slack backfill must run after the runtime opens (its workers started) " +
				"and before the Slack tail and the MCP bind"
			switch ran, by := slackdump.outcome(t); {
			case !ran:
				t.Fatalf("the stand-in slackdump never ran, so nothing held startup until the summary worker's request "+
					"was in flight: %s\nstderr:\n%s", ordering, stderr)
			case by == "":
				t.Fatalf("the stand-in slackdump ran but was stopped before the summary worker's request released it: "+
					"%s, and nothing may cancel it first\nstderr:\n%s", ordering, stderr)
			case by != slackdumpReleasedByGate:
				t.Fatalf("the stand-in slackdump gave up after %s with no summary request at the fake LLM, "+
					"so the summary worker was not running while it held startup: %s\nstderr:\n%s",
					startupFailureBackstop/2, ordering, stderr)
			}

			// Released by the gate, so the request reached the fake LLM.
			took := res.returned.Sub(llm.firstArrival())
			if took >= startupFailureExitBound {
				t.Fatalf("serve returned %s after the summary worker's request reached the fake LLM, want under %s: "+
					"the runtime was closed without cancelling the in-flight request\nstderr:\n%s",
					took.Round(time.Millisecond), startupFailureExitBound, stderr)
			}
			t.Logf("serve returned %s after the summary worker's request reached the fake LLM", took.Round(time.Millisecond))
		})
	}
}

// hungLLM is a loopback LLM sidecar that accepts every request and never
// answers it. A handler returns only when its client goes away (the
// request context ends) or the test's cleanup releases it.
type hungLLM struct {
	srv     *httptest.Server
	gate    string
	release chan struct{}

	mu      sync.Mutex
	arrived time.Time // when the first completion request arrived
}

// startHungLLM starts the fake. The first completion request it receives
// creates the file gate. Cleanup releases every held handler, then closes
// the server, which waits for them.
func startHungLLM(t *testing.T, gate string) *hungLLM {
	t.Helper()
	f := &hungLLM{gate: gate, release: make(chan struct{})}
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
	if r.URL.Path == "/completion" && f.arrived.IsZero() {
		f.arrived = time.Now()
		_ = os.WriteFile(f.gate, nil, 0o600)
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
	return f.arrived
}

// What released a run of the stand-in slackdump: the gate appeared, or
// half of startupFailureBackstop passed without it.
const (
	slackdumpReleasedByGate   = "gate"
	slackdumpReleasedByGiveUp = "give-up"
)

// gatedSlackdump is a stand-in slackdump written by writeGatedSlackdump.
type gatedSlackdump struct {
	path     string // the executable
	invoked  string // created when a run starts
	released string // one line per released run: what released it
}

// writeGatedSlackdump writes a stand-in slackdump. Whatever it is asked to
// do, it records that it ran, waits until the file gate exists or half of
// startupFailureBackstop passes, records which of the two released it,
// then fails, which serve's cold-start backfill logs and moves past.
func writeGatedSlackdump(t *testing.T, gate string) gatedSlackdump {
	t.Helper()
	dir := t.TempDir()
	s := gatedSlackdump{
		path:     filepath.Join(dir, "slackdump"),
		invoked:  filepath.Join(dir, "invoked"),
		released: filepath.Join(dir, "released"),
	}
	script := fmt.Sprintf("#!/bin/sh\n"+
		": > '%[1]s'\n"+
		"end=$(( $(date +%%s) + %[2]d ))\n"+
		"while [ ! -e '%[3]s' ] && [ \"$(date +%%s)\" -lt \"$end\" ]; do sleep 0.01; done\n"+
		"if [ -e '%[3]s' ]; then by=%[4]s; else by=%[5]s; fi\n"+
		"echo \"$by\" >> '%[6]s'\n"+
		"exit 1\n",
		s.invoked, int(startupFailureBackstop/2/time.Second), gate,
		slackdumpReleasedByGate, slackdumpReleasedByGiveUp, s.released)
	if err := testkit.WriteExecutable(s.path, []byte(script), 0o700); err != nil {
		t.Fatalf("test-setup: write stand-in slackdump: %v", err)
	}
	return s
}

// outcome reports whether the stand-in ran, and what released its first
// run ("" if no run was released).
func (s gatedSlackdump) outcome(t *testing.T) (ran bool, releasedBy string) {
	t.Helper()
	if _, err := os.Stat(s.invoked); err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("read the stand-in slackdump's invoked marker: %v", err)
		}
		return false, ""
	}
	b, err := os.ReadFile(s.released)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("read the stand-in slackdump's release record: %v", err)
		}
		return true, ""
	}
	first, _, _ := strings.Cut(string(b), "\n")
	return true, first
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
// The topics.yaml start gate (SR-4.2, CE-15)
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

// isolateTopicsGate is isolate plus what keeps an in-process serve that
// gets past the gate hermetic: no Slack credential, so no tail starts,
// and a slackdump path that does not exist, so the cold-start backfill
// fails at once rather than run a slackdump on the PATH.
func isolateTopicsGate(t *testing.T) {
	t.Helper()
	isolate(t)
	t.Setenv(slack.AppTokenEnvVar, "")
	t.Setenv(slack.BotTokenEnvVar, "")
	t.Setenv(slack.BackfillTokenEnvVar, "")
	t.Setenv(SlackBackfillBinaryEnvVar, filepath.Join(t.TempDir(), "no-slackdump"))
}

// topicsGateRun is the outcome of one in-process serve.
type topicsGateRun struct {
	code           int
	stdout, stderr string
	port           int
}

// runServeTopicsGate runs `recall --state-dir stateDir serve` in process
// on an MCP port the test holds, so serve can never serve, and waits for
// it under startupFailureBackstop.
func runServeTopicsGate(t *testing.T, stateDir string) topicsGateRun {
	t.Helper()
	blocker, err := net.Listen("tcp", net.JoinHostPort(mcp.LoopbackHost, "0"))
	if err != nil {
		t.Fatalf("occupy an MCP port: %v", err)
	}
	defer func() { _ = blocker.Close() }()
	port := blocker.Addr().(*net.TCPAddr).Port

	done := make(chan topicsGateRun, 1)
	go func() {
		var stdout, stderr bytes.Buffer
		code := Execute([]string{"--state-dir", stateDir, "serve", "--mcp-port", strconv.Itoa(port)}, &stdout, &stderr)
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
// closed pin): validation never depends on the embedder (CE-15).
//
// Serial: it sets the environment with t.Setenv.
func TestServeStartup_InvalidTopicsConfigRefusedWritingNothing(t *testing.T) {
	isolateTopicsGate(t)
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
	isolateTopicsGate(t)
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
	isolateTopicsGate(t)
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
	isolateTopicsGate(t)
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
