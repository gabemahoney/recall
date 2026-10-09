package main

// Teardown of the resident `recall serve` when its startup fails after the
// runtime has started its background workers (b.pea). Scope: on such a
// failure serve cancels its run context before it closes the runtime, as
// the signal path does, so a worker request in flight against a backend
// that never answers is cancelled and serve returns at once. Without the
// cancel, each worker's Stop waits out serve.DefaultWorkerStopTimeout for
// the request it holds. Two failures are covered: a refused MCP bind (the
// host returns on its own) and a refused Slack tail credential (an early
// return, torn down by the deferred close).
//
// # What is exercised
//
// RunE in process (Execute, with isolate's environment and the sidecar
// endpoints on TestMain's closed pin) over a state directory testkit.Load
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
// # Out of scope
//
//   - The signal path (SIGTERM in steady state): serve_lifecycle_test.go in
//     test/acceptance, which also pins that a refused bind exits non-zero
//     and leaves no listener behind.
//   - A failure while a Slack tail is running (serve waits for the tail to
//     stop): the tail dials Slack, which no unit test may do.
//   - Worker Stop semantics on their own: internal/worker.

import (
	"bytes"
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
	if err := os.WriteFile(s.path, []byte(script), 0o700); err != nil {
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
