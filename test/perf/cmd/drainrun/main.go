// drainrun measures the SR-20 embed and chunk drains: it generates the
// seeded backlog (50,000 messages over 50 conversations by default)
// into a test-owned state directory, runs a test `recall serve` on a
// non-production MCP port against the given sidecars, times both
// drains, and removes the state directory afterwards. See package
// test/perf/drainrun for the steps, refusals and pre-flight.
//
// Build the binary outside the checkout, then run it (not `go run`,
// which collapses every exit status to 1 and does not forward SIGTERM
// to the driver, so teardown would not run):
//
//	go build -o <dir outside the checkout>/drainrun ./test/perf/cmd/drainrun
//	<dir outside the checkout>/drainrun \
//	  -recall-bin <path to recall> \
//	  -state-dir <new directory> \
//	  -mcp-port <free non-production port> \
//	  -tei-endpoint http://127.0.0.1:<embedder port> \
//	  -llm-endpoint http://127.0.0.1:<chunker port> \
//	  -embedding-model-id <the embedder's model ID>
//
// The summary goes to stdout; progress and diagnostics to stderr.
//
// Exit status: 0 both drains completed; 1 refused or failed (including a
// failed teardown); 2 bad flags; 3 pending: disk (nothing was created);
// 4 timeout; 5 interrupted (SIGINT, SIGTERM or SIGHUP, so closing the
// terminal also tears the run down).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/gabemahoney/recall/test/perf/backlog"
	"github.com/gabemahoney/recall/test/perf/drainrun"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	fs := flag.NewFlagSet("drainrun", flag.ContinueOnError)
	var cfg drainrun.Config
	fs.StringVar(&cfg.RecallBin, "recall-bin", "", "recall binary the test serve runs (required)")
	fs.StringVar(&cfg.StateDir, "state-dir", "", "test-owned state directory to create; must not exist, and is removed afterwards (required)")
	fs.IntVar(&cfg.MCPPort, "mcp-port", 0, "the test serve's MCP port; never the production serve's (required)")
	fs.StringVar(&cfg.TEIEndpoint, "tei-endpoint", "", "embedding sidecar base URL, loopback (required)")
	fs.StringVar(&cfg.LLMEndpoint, "llm-endpoint", "", "chunking sidecar base URL, loopback (required)")
	fs.StringVar(&cfg.EmbeddingModelID, "embedding-model-id", "", "model ID the embedding sidecar serves, written to the test model_config.yaml (required)")
	fs.Uint64Var(&cfg.Seed, "seed", backlog.DefaultSeed, "backlog seed")
	fs.IntVar(&cfg.Messages, "messages", backlog.DefaultMessages, "backlog message count")
	fs.IntVar(&cfg.Conversations, "conversations", backlog.DefaultConversations, "backlog conversation count")
	fs.DurationVar(&cfg.Timeout, "timeout", drainrun.DefaultTimeout, "drain timeout, from the run's start")
	fs.DurationVar(&cfg.PollInterval, "poll-interval", drainrun.DefaultPollInterval, "queue poll period (the timing resolution)")
	fs.DurationVar(&cfg.ProgressEvery, "progress-every", drainrun.DefaultProgressEvery, "progress line period on stderr; negative turns progress off")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "drainrun: unexpected arguments: %v\n", fs.Args())
		return 2
	}
	cfg.Log = os.Stderr

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()

	res, err := drainrun.Run(ctx, cfg)
	fmt.Fprint(os.Stdout, drainrun.FormatSummary(res))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	return drainrun.ExitCode(res, err)
}
