package acceptance

// Drain-tooling smoke test (SR-20 tooling, Epic AC 2): the seeded
// backlog generator plus the drain-run driver (test/perf/drainrun), run
// end to end at small size through the driver's library entry point
// drainrun.Run, against testkit.FakeTEIServer and testkit.FakeLlamaServer
// (with /completion) on ephemeral loopback ports and a freshly built
// recall binary as the test serve.
//
// Covered here: both drains complete with counts equal to what was
// generated; two runs with the same seed give the same digest and
// counts; the test serve's MCP port is not the production default; the
// test-owned state directory is gone after each run (checked in the
// test body, not only by t.TempDir's cleanup); the test serve's PID is
// no longer alive after the driver returns; the pasted summary shows a
// 0.11 GB projected test database (300 messages over 4 conversations)
// and one watchdog line.
//
// Deliberately NOT covered here (unit tests under test/perf/ and the
// /completion contract tests in testkit own them): generator
// determinism and digest details, pre-flight arithmetic and the
// pending-disk line, each refusal, and exit-code mapping. The full-size
// 50,000-message run against the real sidecars is Epic 7, outside
// `go test`.
//
// Hermetic: free space is injected (no dependence on the host's disk),
// and HOME / XDG_* point at test-owned directories with RECALL_STATE_DIR
// cleared, so the driver's production-state-dir and supervisor-config
// lookups never read the real home. Each run creates a ~90 MB database
// temporarily; the run count is kept at two.

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/test/perf/drainrun"
	"github.com/gabemahoney/recall/testkit"
)

// Small backlog: a few hundred messages over a few conversations.
const (
	drainSmokeSeed          = 7
	drainSmokeMessages      = 300
	drainSmokeConversations = 4
)

// TestDrainTooling_SmokeSameSeedSameCountsAndCleanTeardown is serial:
// it pins HOME and XDG_* with t.Setenv, which a parallel test may not.
func TestDrainTooling_SmokeSameSeedSameCountsAndCleanTeardown(t *testing.T) {
	// Build recall before HOME moves: `go build` derives its module and
	// build caches from HOME, and a temp HOME would make it re-download
	// modules into the test's temp dir.
	recallBin := requireRecallBin(t)

	// Pin every production lookup the driver makes to test-owned dirs.
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv(config.ConfigHomeEnvVar, filepath.Join(home, "config"))
	t.Setenv("XDG_DATA_HOME", filepath.Join(home, "data"))
	t.Setenv(config.StateHomeEnvVar, filepath.Join(home, "state"))
	t.Setenv(config.StateDirEnvVar, "")

	tei := testkit.StartFakeTEIServer(t)
	llama := testkit.StartFakeLlamaServer(t)
	parent := t.TempDir()

	runOnce := func(name string) drainrun.Result {
		t.Helper()
		stateDir := filepath.Join(parent, name)
		// The driver's serve binds the port seconds after launch, and
		// never relaunches: a serve-band port is one no :0 listener or
		// outgoing connection takes meanwhile.
		port, err := testkit.PickServePort()
		if err != nil {
			t.Fatalf("pick the test serve's MCP port: %v", err)
		}
		if port == config.DefaultMCPPort {
			t.Fatalf("picked the production MCP port %d", port)
		}
		var log bytes.Buffer
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		res, err := drainrun.Run(ctx, drainrun.Config{
			RecallBin:        recallBin,
			StateDir:         stateDir,
			MCPPort:          port,
			TEIEndpoint:      tei.URL,
			LLMEndpoint:      llama.URL,
			EmbeddingModelID: tei.ModelID(),
			Seed:             drainSmokeSeed,
			Messages:         drainSmokeMessages,
			Conversations:    drainSmokeConversations,
			Timeout:          90 * time.Second,
			PollInterval:     100 * time.Millisecond,
			ProgressEvery:    -1,
			ShutdownGrace:    20 * time.Second,
			DiskUsage: func(string) (drainrun.DiskStats, error) {
				return drainrun.DiskStats{Free: 100 * drainrun.GB, Total: 200 * drainrun.GB}, nil
			},
			Log: &log,
		})
		killServeIfStillOurs(t, res.ServePID, recallBin, stateDir)
		summary := drainrun.FormatSummary(res)
		t.Logf("%s summary:\n%s", name, summary)
		if err != nil || res.Verdict != drainrun.VerdictCompleted {
			t.Fatalf("%s: verdict %q, err %v\ndriver log:\n%s", name, res.Verdict, err, log.String())
		}
		// The pasted record: 300 messages over 4 conversations project
		// a 0.11 GB test database (base, per-message term and one vec0
		// block per conversation and kind), and the watchdog line
		// carries its key once.
		if !strings.Contains(summary, "\npre-flight: ok: free ") || !strings.Contains(summary, "+ test database 0.11 GB\n") {
			t.Errorf("%s: summary pre-flight does not show a 0.11 GB test database:\n%s", name, summary)
		}
		if n := strings.Count(summary, "\nwatchdog: "); n != 1 || !strings.Contains(summary, "\nwatchdog: ok: projected disk use ") {
			t.Errorf("%s: summary has %d watchdog lines; want one \"watchdog: ok: projected disk use\":\n%s", name, n, summary)
		}

		if res.MCPPort != port || res.MCPPort == config.DefaultMCPPort {
			t.Errorf("%s: test serve MCP port %d, want %d (never %d)", name, res.MCPPort, port, config.DefaultMCPPort)
		}
		if !res.PreFlight.OK {
			t.Errorf("%s: pre-flight not OK: %s", name, res.PreFlight.Line())
		}
		assertDrainedCounts(t, name, res)

		// Teardown: the exact state dir is gone and serve's PID is dead.
		if !res.StateDirRemoved {
			t.Errorf("%s: driver did not report the state directory removed", name)
		}
		if _, err := os.Lstat(stateDir); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s: state directory %s still present after the run (lstat err %v)", name, stateDir, err)
		}
		if res.ServePID <= 0 {
			t.Fatalf("%s: no test serve PID recorded", name)
		}
		if err := syscall.Kill(res.ServePID, 0); !errors.Is(err, syscall.ESRCH) {
			t.Errorf("%s: test serve pid %d still alive after the driver returned (kill 0: %v)", name, res.ServePID, err)
		}
		return res
	}

	first := runOnce("run1")
	second := runOnce("run2")

	if first.Generated.Digest != second.Generated.Digest {
		t.Errorf("same seed, different digests: %s vs %s", first.Generated.Digest, second.Generated.Digest)
	}
	type runCounts struct {
		Messages, Conversations, PendingEmbed, PendingChunk int
		Embed, Chunk, Summary                               drainrun.QueueCounts
		Counts                                              drainrun.Counts
	}
	pick := func(r drainrun.Result) runCounts {
		return runCounts{r.Generated.Messages, r.Generated.Conversations, r.Generated.PendingEmbed,
			r.Generated.PendingChunk, r.Embed, r.Chunk, r.Summary, r.Counts}
	}
	if a, b := pick(first), pick(second); a != b {
		t.Errorf("same seed, different counts:\nrun1 %+v\nrun2 %+v", a, b)
	}
	if llama.Completions() == 0 {
		t.Errorf("the fake chunker answered no /completion requests; the chunk drain did not go through it")
	}
}

// assertDrainedCounts checks a completed run's queues and final
// contents against what the generator wrote.
func assertDrainedCounts(t *testing.T, name string, res drainrun.Result) {
	t.Helper()
	g := res.Generated
	if g.Seed != drainSmokeSeed || g.Messages != drainSmokeMessages || g.Conversations != drainSmokeConversations {
		t.Errorf("%s: generated seed %d / %d messages / %d conversations, want %d / %d / %d",
			name, g.Seed, g.Messages, g.Conversations, drainSmokeSeed, drainSmokeMessages, drainSmokeConversations)
	}
	if g.PendingEmbed != g.Messages || g.PendingChunk != g.Messages {
		t.Errorf("%s: pending at start embed %d / chunk %d, want one of each per message (%d)",
			name, g.PendingEmbed, g.PendingChunk, g.Messages)
	}
	if !res.EmbedComplete || !res.ChunkComplete {
		t.Errorf("%s: embed complete %t, chunk complete %t; want both", name, res.EmbedComplete, res.ChunkComplete)
	}
	for _, q := range []struct {
		kind string
		c    drainrun.QueueCounts
	}{{"embed", res.Embed}, {"chunk", res.Chunk}, {"summary", res.Summary}} {
		if q.c.Remaining() != 0 || q.c.Failed != 0 {
			t.Errorf("%s: %s queue remaining %d, failed %d; want 0 and 0", name, q.kind, q.c.Remaining(), q.c.Failed)
		}
	}
	if res.Embed.Done != g.PendingEmbed || res.Chunk.Done != g.PendingChunk {
		t.Errorf("%s: done embed %d / chunk %d, want the generated %d / %d",
			name, res.Embed.Done, res.Chunk.Done, g.PendingEmbed, g.PendingChunk)
	}
	c := res.Counts
	if c.Items != g.Messages || c.ItemEmbeddings != g.Messages {
		t.Errorf("%s: items %d, item embeddings %d; want %d each", name, c.Items, c.ItemEmbeddings, g.Messages)
	}
	if c.Chunks == 0 || c.ChunksWithSummary != c.Chunks || c.ChunkEmbeddings != c.Chunks || res.Summary.Done != c.Chunks {
		t.Errorf("%s: chunks %d, with summary %d, chunk embeddings %d, summary rows done %d; want all equal and > 0",
			name, c.Chunks, c.ChunksWithSummary, c.ChunkEmbeddings, res.Summary.Done)
	}
}

// killServeIfStillOurs is the safety net for a driver that failed to
// tear down its serve: it SIGKILLs pid only when that exact PID is
// still alive and its command line is this test's recall binary on
// this test's state directory, so a recycled PID is never signalled.
func killServeIfStillOurs(t *testing.T, pid int, recallBin, stateDir string) {
	t.Helper()
	if pid <= 0 {
		return
	}
	raw, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "cmdline"))
	if err != nil {
		return
	}
	args := strings.Split(strings.TrimRight(string(raw), "\x00"), "\x00")
	if len(args) == 0 || args[0] != recallBin || !strings.Contains(string(raw), "\x00"+stateDir+"\x00") {
		return
	}
	t.Errorf("test serve pid %d survived the driver; killing it", pid)
	_ = syscall.Kill(pid, syscall.SIGKILL)
}
