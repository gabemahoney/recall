// Package drainrun is the SR-20 drain-run driver's library: it measures
// how long a resident `recall serve` takes to drain the seeded backlog
// (package backlog) against the embedding and chunking sidecars it is
// given. The command in test/perf/cmd/drainrun wraps it; tests call
// Run directly.
//
// # One run
//
//  1. Refusals, before anything is touched: the production MCP port
//     (config.DefaultMCPPort, and serve.mcp_port from the supervisor
//     config when one exists), an MCP port something already listens
//     on, a state directory that already exists, any state directory
//     overlapping recall's production state directory, and backlog
//     sizes the generator refuses (negative, or fewer messages than
//     conversations).
//  2. Disk pre-flight on the state directory's filesystem: free space
//     must be at least the 8 GB floor + the projected database
//     (0.5 GB) + the log cap (0.1 GB) + the projected test database
//     (1.21 GB at 50,000 messages over 50 conversations; see
//     TestDBBytes). Otherwise the verdict is "pending: disk", nothing
//     is created, and Run returns.
//  3. The sidecars must answer: the embedder's /info must report the
//     given embedding model ID, the chunker's /health must be ok.
//     Otherwise the run is refused and nothing is created.
//  4. The state directory is created and the backlog generated into it.
//  5. The test serve starts as this process's child, with an explicit
//     environment naming the given sidecar endpoints. The run starts
//     here.
//  6. The test database's queues are polled read-only. The embed drain
//     ends when no embed row is pending or in progress; the chunk
//     drain ends when no chunk or summary row is. Failed rows are
//     counted and reported. The run ends when both drains end, at the
//     timeout, on interrupt (ctx), or if the test serve exits.
//  7. Teardown, always, including on failure and interrupt: the test
//     serve is stopped (SIGTERM to its PID, SIGKILL after a grace
//     period) and the state directory is removed by the exact path
//     this run created. Nothing else is signalled or removed.
//
// The driver writes no results file: the Result (and FormatSummary)
// is the record, for pasting into the ticket.
package drainrun

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embed/tei"
	"github.com/gabemahoney/recall/internal/llm"
	"github.com/gabemahoney/recall/test/perf/backlog"
)

// Defaults for the optional Config fields.
const (
	// DefaultTimeout is the SR-20 window: every message embedded within
	// 24 hours of the run's start.
	DefaultTimeout          = 24 * time.Hour
	DefaultPollInterval     = 5 * time.Second
	DefaultProgressEvery    = 10 * time.Minute
	DefaultReadinessTimeout = 2 * time.Minute
	// DefaultShutdownGrace exceeds serve's own 30 s drain bound.
	DefaultShutdownGrace = 60 * time.Second
)

// ErrRefused wraps every refusal: an input the driver will not run
// with. A refused run touches nothing.
var ErrRefused = errors.New("drainrun: refused")

// Config is one run's inputs.
type Config struct {
	// RecallBin is the recall binary the test serve runs. Required.
	RecallBin string
	// StateDir is the test-owned state directory. It must not exist:
	// the run creates it and removes it. Its parent must exist.
	// Required.
	StateDir string
	// MCPPort is the test serve's MCP port. Never the production one.
	// Required.
	MCPPort int
	// TEIEndpoint and LLMEndpoint are the embedding and chunking
	// sidecars' loopback base URLs. Required.
	TEIEndpoint, LLMEndpoint string
	// EmbeddingModelID is the model ID the embedding sidecar serves; it
	// is written to the test state directory's model_config.yaml.
	// Required.
	EmbeddingModelID string
	// Seed, Messages and Conversations size the backlog; zero sizes
	// take backlog's defaults (50,000 over 50).
	Seed                    uint64
	Messages, Conversations int
	// Timeout bounds the drains from the run's start. Zero means
	// DefaultTimeout.
	Timeout time.Duration
	// PollInterval is the queue poll period, and so the timing
	// resolution. Zero means DefaultPollInterval.
	PollInterval time.Duration
	// ProgressEvery is the period of progress lines on Log. Zero means
	// DefaultProgressEvery; negative turns them off.
	ProgressEvery time.Duration
	// ReadinessTimeout bounds the test serve's start. Zero means
	// DefaultReadinessTimeout.
	ReadinessTimeout time.Duration
	// ShutdownGrace is how long the test serve gets after SIGTERM.
	// Zero means DefaultShutdownGrace.
	ShutdownGrace time.Duration
	// DiskUsage reads a filesystem's free space. Nil means StatfsUsage.
	// Tests inject it so no test depends on the host's free space.
	DiskUsage func(path string) (DiskStats, error)
	// Log receives progress and diagnostic lines. Nil discards them.
	Log io.Writer
}

// Verdict is how a run ended.
type Verdict string

const (
	// VerdictCompleted: both drains finished.
	VerdictCompleted Verdict = "completed"
	// VerdictPendingDisk: the disk pre-flight failed; nothing ran.
	VerdictPendingDisk Verdict = "pending: disk"
	// VerdictTimeout: the timeout passed before both drains finished.
	VerdictTimeout Verdict = "timeout"
	// VerdictInterrupted: ctx ended before both drains finished.
	VerdictInterrupted Verdict = "interrupted"
	// VerdictFailed: a refusal or an error ended the run.
	VerdictFailed Verdict = "failed"
)

// Result is one run's record.
type Result struct {
	Verdict Verdict
	// StateDir and MCPPort are the test state directory and port.
	StateDir string
	MCPPort  int
	// PreFlight is the disk pre-flight (zero when a refusal came first).
	PreFlight PreFlight
	// Generated is the backlog generator's summary.
	Generated      backlog.Summary
	GenerationTime time.Duration
	// ServePID is the test serve's PID (zero if it never started).
	ServePID int
	// RunStart is when the test serve was started.
	RunStart time.Time
	// EmbedComplete / EmbedElapsed: whether and when (from RunStart)
	// the embed drain finished.
	EmbedComplete bool
	EmbedElapsed  time.Duration
	// ChunkComplete / ChunkElapsed: the same for the chunk drain
	// (chunks, their summaries and their embeddings).
	ChunkComplete bool
	ChunkElapsed  time.Duration
	// Embed, Chunk and Summary are the queues at the last poll.
	Embed, Chunk, Summary QueueCounts
	// Counts are the test database's contents at the end.
	Counts Counts
	// TestDBBytes is the test database's size at the end.
	TestDBBytes int64
	// FreeAtEnd is free space before teardown; FreeAfter after it.
	FreeAtEnd, FreeAfter uint64
	// StateDirRemoved reports that teardown removed the state
	// directory and it no longer exists.
	StateDirRemoved bool
}

// Exit codes for the command.
const (
	ExitCompleted   = 0
	ExitFailed      = 1
	ExitPendingDisk = 3
	ExitTimeout     = 4
	ExitInterrupted = 5
)

// ExitCode maps a run's outcome to the command's exit status. An error
// (a refusal, a failure, or a failed teardown) always exits ExitFailed.
func ExitCode(res Result, err error) int {
	if err != nil {
		return ExitFailed
	}
	switch res.Verdict {
	case VerdictCompleted:
		return ExitCompleted
	case VerdictPendingDisk:
		return ExitPendingDisk
	case VerdictTimeout:
		return ExitTimeout
	case VerdictInterrupted:
		return ExitInterrupted
	}
	return ExitFailed
}

// Run performs one drain run. See the package comment for the steps.
//
// It returns a nil error for the verdicts completed, pending: disk,
// timeout and interrupted, and an error (with Verdict failed) for a
// refusal (wrapping ErrRefused), any failure, or a teardown that could
// not stop the test serve or remove the state directory.
func Run(ctx context.Context, cfg Config) (res Result, err error) {
	res.Verdict = VerdictFailed
	cfg, err = cfg.normalize()
	if err != nil {
		return res, err
	}
	res.StateDir, res.MCPPort = cfg.StateDir, cfg.MCPPort
	logf := func(format string, args ...any) { fmt.Fprintf(cfg.Log, "drainrun: "+format+"\n", args...) }

	if err := refuse(cfg); err != nil {
		return res, err
	}

	parent := filepath.Dir(cfg.StateDir)
	usage, err := cfg.DiskUsage(parent)
	if err != nil {
		return res, fmt.Errorf("drainrun: pre-flight: read free space on %s: %w", parent, err)
	}
	messages, conversations := cfg.Messages, cfg.Conversations
	if messages == 0 {
		messages = backlog.DefaultMessages
	}
	if conversations == 0 {
		conversations = backlog.DefaultConversations
	}
	res.PreFlight = CheckDisk(parent, usage, messages, conversations)
	logf("%s", res.PreFlight.Line())
	if line := res.PreFlight.WatchdogLine(); line != "" {
		logf("%s", line)
	}
	if !res.PreFlight.OK {
		res.Verdict = VerdictPendingDisk
		return res, nil
	}

	if err := checkSidecars(ctx, cfg); err != nil {
		return res, err
	}

	// From here on this run owns cfg.StateDir: os.Mkdir succeeding on a
	// path that did not exist is the proof, and teardown removes that
	// exact path and nothing else.
	if err := os.Mkdir(cfg.StateDir, 0o755); err != nil {
		return res, fmt.Errorf("drainrun: create the state directory: %w", err)
	}
	var serve *testServe
	defer func() {
		if terr := teardown(cfg, serve, &res, logf); terr != nil {
			res.Verdict = VerdictFailed
			err = errors.Join(err, terr)
		}
	}()

	logf("generating the backlog into %s", cfg.StateDir)
	genStart := time.Now()
	res.Generated, err = backlog.Generate(ctx, cfg.StateDir, backlog.Params{
		Seed:          cfg.Seed,
		Messages:      cfg.Messages,
		Conversations: cfg.Conversations,
	}, backlog.WriteOptions{EmbeddingModelID: cfg.EmbeddingModelID})
	res.GenerationTime = time.Since(genStart)
	if err != nil {
		if ctx.Err() != nil {
			res.Verdict = VerdictInterrupted
			return res, nil
		}
		return res, fmt.Errorf("drainrun: generate the backlog: %w", err)
	}
	logf("generated %d messages over %d conversations in %s (digest %s)",
		res.Generated.Messages, res.Generated.Conversations, res.GenerationTime.Round(time.Millisecond), res.Generated.Digest)

	res.RunStart = time.Now()
	serve, err = startServe(cfg.RecallBin, cfg.StateDir, cfg.MCPPort, cfg.TEIEndpoint, cfg.LLMEndpoint)
	if err != nil {
		return res, fmt.Errorf("drainrun: %w", err)
	}
	res.ServePID = serve.pid()
	logf("test serve started: pid %d, MCP port %d", res.ServePID, cfg.MCPPort)
	if err := serve.waitReady(ctx, cfg.MCPPort, cfg.ReadinessTimeout); err != nil {
		if ctx.Err() != nil {
			res.Verdict = VerdictInterrupted
			return res, nil
		}
		return res, fmt.Errorf("drainrun: %w\n%s", err, serve.logTail(40))
	}

	r, err := openReader(cfg.StateDir)
	if err != nil {
		return res, fmt.Errorf("drainrun: %w", err)
	}
	defer func() { _ = r.close() }()

	res.Verdict, err = poll(ctx, cfg, serve, r, &res, logf)
	if err != nil {
		return res, err
	}

	cctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if res.Counts, err = r.counts(cctx); err != nil {
		res.Verdict = VerdictFailed
		return res, fmt.Errorf("drainrun: %w", err)
	}
	res.TestDBBytes = dbBytes(cfg.StateDir)
	if d, derr := cfg.DiskUsage(parent); derr == nil {
		res.FreeAtEnd = d.Free
	}
	return res, nil
}

// poll watches the queues until both drains end, the timeout passes,
// ctx ends, or the test serve exits.
func poll(ctx context.Context, cfg Config, serve *testServe, r *reader, res *Result, logf func(string, ...any)) (Verdict, error) {
	deadline := res.RunStart.Add(cfg.Timeout)
	nextProgress := res.RunStart.Add(cfg.ProgressEvery)
	for {
		snap, err := r.snapshot(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return VerdictInterrupted, nil
			}
			return VerdictFailed, fmt.Errorf("drainrun: %w", err)
		}
		now := time.Now()
		res.Embed, res.Chunk, res.Summary = snap.Embed, snap.Chunk, snap.Summary
		if !res.EmbedComplete && snap.embedDrained() {
			res.EmbedComplete, res.EmbedElapsed = true, now.Sub(res.RunStart)
			logf("embed drain complete after %s (done %d, failed %d)", res.EmbedElapsed.Round(time.Second), snap.Embed.Done, snap.Embed.Failed)
		}
		if !res.ChunkComplete && snap.chunkDrained() {
			res.ChunkComplete, res.ChunkElapsed = true, now.Sub(res.RunStart)
			logf("chunk drain complete after %s (chunk rows done %d, failed %d; summary rows done %d, failed %d)",
				res.ChunkElapsed.Round(time.Second), snap.Chunk.Done, snap.Chunk.Failed, snap.Summary.Done, snap.Summary.Failed)
		}
		if res.EmbedComplete && res.ChunkComplete {
			return VerdictCompleted, nil
		}
		if serve.hasExited() {
			return VerdictFailed, fmt.Errorf("drainrun: the test serve %s before the drains finished\n%s",
				serve.exitDescription(), serve.logTail(40))
		}
		if now.After(deadline) {
			logf("timeout after %s: %s", cfg.Timeout, remainingLine(snap))
			return VerdictTimeout, nil
		}
		if cfg.ProgressEvery > 0 && now.After(nextProgress) {
			logf("progress after %s: %s", now.Sub(res.RunStart).Round(time.Second), remainingLine(snap))
			nextProgress = now.Add(cfg.ProgressEvery)
		}
		select {
		case <-ctx.Done():
			logf("interrupted: %s", remainingLine(snap))
			return VerdictInterrupted, nil
		case <-serve.exited:
		case <-time.After(cfg.PollInterval):
		}
	}
}

// remainingLine renders the queues for progress, timeout and interrupt
// lines.
func remainingLine(s snapshot) string {
	q := func(name string, c QueueCounts) string {
		return fmt.Sprintf("%s remaining %d (done %d, failed %d)", name, c.Remaining(), c.Done, c.Failed)
	}
	return strings.Join([]string{q("embed", s.Embed), q("chunk", s.Chunk), q("summary", s.Summary)}, "; ")
}

// teardown stops the test serve (if started) and removes the state
// directory this run created, by its exact path, then records free
// space. It runs on every path out of Run once the directory exists.
func teardown(cfg Config, serve *testServe, res *Result, logf func(string, ...any)) error {
	var errs []error
	if serve != nil {
		if err := serve.stop(cfg.ShutdownGrace); err != nil {
			errs = append(errs, fmt.Errorf("drainrun: teardown: %w", err))
		}
	}
	if err := os.RemoveAll(cfg.StateDir); err != nil {
		errs = append(errs, fmt.Errorf("drainrun: teardown: remove %s: %w", cfg.StateDir, err))
	}
	if _, err := os.Lstat(cfg.StateDir); errors.Is(err, fs.ErrNotExist) {
		res.StateDirRemoved = true
		logf("teardown: removed %s", cfg.StateDir)
	} else {
		errs = append(errs, fmt.Errorf("drainrun: teardown: %s still exists", cfg.StateDir))
	}
	if d, err := cfg.DiskUsage(filepath.Dir(cfg.StateDir)); err == nil {
		res.FreeAfter = d.Free
	}
	return errors.Join(errs...)
}

// normalize checks the required inputs and fills the defaults.
func (cfg Config) normalize() (Config, error) {
	missing := func(name string) error { return fmt.Errorf("%w: %s is required", ErrRefused, name) }
	switch {
	case cfg.RecallBin == "":
		return cfg, missing("the recall binary")
	case cfg.StateDir == "":
		return cfg, missing("the state directory")
	case cfg.MCPPort == 0:
		return cfg, missing("the MCP port")
	case cfg.TEIEndpoint == "":
		return cfg, missing("the embedding sidecar endpoint")
	case cfg.LLMEndpoint == "":
		return cfg, missing("the chunking sidecar endpoint")
	case strings.TrimSpace(cfg.EmbeddingModelID) == "":
		return cfg, missing("the embedding model ID")
	}
	if cfg.MCPPort < 1 || cfg.MCPPort > 65535 {
		return cfg, fmt.Errorf("%w: MCP port %d is out of range", ErrRefused, cfg.MCPPort)
	}
	// The generator's own validation (sizes not negative, at least one
	// message per conversation), applied before anything is created.
	if _, err := backlog.NewPlan(backlog.Params{Seed: cfg.Seed, Messages: cfg.Messages, Conversations: cfg.Conversations}); err != nil {
		return cfg, fmt.Errorf("%w: %v", ErrRefused, err)
	}
	for _, ep := range []string{cfg.TEIEndpoint, cfg.LLMEndpoint} {
		u, err := url.Parse(ep)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || !config.IsLoopbackHost(u.Host) {
			return cfg, fmt.Errorf("%w: sidecar endpoint %q is not a loopback http(s) URL", ErrRefused, ep)
		}
	}
	var err error
	if cfg.StateDir, err = filepath.Abs(cfg.StateDir); err != nil {
		return cfg, fmt.Errorf("%w: resolve the state directory: %v", ErrRefused, err)
	}
	if cfg.RecallBin, err = filepath.Abs(cfg.RecallBin); err != nil {
		return cfg, fmt.Errorf("%w: resolve the recall binary: %v", ErrRefused, err)
	}
	if info, err := os.Stat(cfg.RecallBin); err != nil || info.IsDir() || info.Mode()&0o111 == 0 {
		return cfg, fmt.Errorf("%w: %s is not an executable file", ErrRefused, cfg.RecallBin)
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = DefaultTimeout
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.ProgressEvery == 0 {
		cfg.ProgressEvery = DefaultProgressEvery
	}
	if cfg.ReadinessTimeout == 0 {
		cfg.ReadinessTimeout = DefaultReadinessTimeout
	}
	if cfg.ShutdownGrace == 0 {
		cfg.ShutdownGrace = DefaultShutdownGrace
	}
	if cfg.DiskUsage == nil {
		cfg.DiskUsage = StatfsUsage
	}
	if cfg.Log == nil {
		cfg.Log = io.Discard
	}
	return cfg, nil
}

// refuse applies the refusals that need the filesystem or the network:
// production MCP port, a port in use, an existing state directory, a
// production state directory, and a missing parent directory.
func refuse(cfg Config) error {
	prod, err := backlog.LookupProduction()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrRefused, err)
	}
	if err := prod.RefusePort(cfg.MCPPort); err != nil {
		return fmt.Errorf("%w: %v", ErrRefused, err)
	}
	if err := prod.RefuseStateDir(cfg.StateDir); err != nil {
		return fmt.Errorf("%w: %v", ErrRefused, err)
	}
	if _, err := os.Lstat(cfg.StateDir); err == nil {
		return fmt.Errorf("%w: the state directory %s already exists; the run creates its own and removes it afterwards", ErrRefused, cfg.StateDir)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%w: stat %s: %v", ErrRefused, cfg.StateDir, err)
	}
	parent := filepath.Dir(cfg.StateDir)
	if info, err := os.Stat(parent); err != nil || !info.IsDir() {
		return fmt.Errorf("%w: the state directory's parent %s is not an existing directory", ErrRefused, parent)
	}
	if !portFree(cfg.MCPPort) {
		return fmt.Errorf("%w: MCP port %d is already in use", ErrRefused, cfg.MCPPort)
	}
	return nil
}

// checkSidecars requires both sidecars to answer before anything is
// created: the embedder must serve cfg.EmbeddingModelID, the chunker
// must report healthy. Both checks use recall's own clients. A failed
// check is a refusal (wraps ErrRefused).
func checkSidecars(ctx context.Context, cfg Config) error {
	cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	emb, err := tei.New(tei.Options{BaseURL: cfg.TEIEndpoint})
	if err != nil {
		return fmt.Errorf("%w: embedding sidecar: %w", ErrRefused, err)
	}
	probe, err := emb.Probe(cctx)
	if err != nil {
		return fmt.Errorf("%w: the embedding sidecar at %s does not answer: %w", ErrRefused, cfg.TEIEndpoint, err)
	}
	if probe.ModelID != strings.TrimSpace(cfg.EmbeddingModelID) {
		return fmt.Errorf("%w: the embedding sidecar at %s serves %q, not the given embedding model ID %q",
			ErrRefused, cfg.TEIEndpoint, probe.ModelID, cfg.EmbeddingModelID)
	}
	chk, err := llm.New(llm.Options{BaseURL: cfg.LLMEndpoint})
	if err != nil {
		return fmt.Errorf("%w: chunking sidecar: %w", ErrRefused, err)
	}
	if err := chk.Health(cctx); err != nil {
		return fmt.Errorf("%w: the chunking sidecar at %s is not healthy: %w", ErrRefused, cfg.LLMEndpoint, err)
	}
	return nil
}
