# recall integration runner

Runs `go test -tags integration ./...` against an in-container scratch
llama-server with runtime networking off. See the
[container runner guide](../../../docs/guides/test-writing-guide.md#container-runner)
for the image pins, download retries and verdicts.

Create a context and print the submission command:

```sh
bash <checkout>/deploy/jobsched/integration/make-context.sh <checkout> <jobsched-path> <channel-id> --bot BOT
```

`BOT` is the submitting bot name the scheduler takes turns by. It is required;
omitting `--bot` prints usage and creates no context.

Run the printed command, then wait with `jobsched wait --timeout 9m <job-id>`
(repeat while it prints `timeout`) and read the verdict with `jobsched results`.
The context is a self-contained clone of committed HEAD with full history
and no remote, at
`<checkout parent>/.scratch/jobctx/recall-jobctx-integration-<sha>-<unique>`.
Each invocation creates a new context, including on the same commit. Append
`--context-dir DIR` to choose a location explicitly; it must not already exist.
Existing `.scratch` and `jobctx` parents must be directories, not symlinks;
use `--context-dir DIR` to choose another location.
Uncommitted changes are excluded. Keep the context until the job starts,
then run the cleanup command printed on stderr:

```sh
bash <checkout>/deploy/jobsched/integration/make-context.sh --cleanup <context>
```

Cleanup removes only a context marked by this recipe. Default contexts must
also have the generated basename under `.scratch/jobctx`; cleanup removes
those two parents only when empty, stopping there. Explicit `--context-dir`
contexts keep their caller-chosen parents. Failed preparation removes its
context and any empty default parents it created. Never stage scratch
contexts. Use a checkout outside another job context so scratch clones cannot
nest.

Submission uses the Dockerfile and runner from the cloned revision, with
`--network off`, 16 GiB, 4 CPUs, `--bot BOT`, `--notify all`
and a two-hour timeout. The channel receives both passing and failing results.

To select integration tests, append `--run PATTERN`, one or more `--package
PACKAGE` options, or both:

```sh
bash <checkout>/deploy/jobsched/integration/make-context.sh <checkout> <jobsched-path> <channel-id> --bot BOT --run '^TestIntegration_LiveLlama$' --package ./internal/llm
```

A pattern alone searches `./...`; packages alone run all tests in those
packages with the integration tag. Quote the Go test regular expression.
`--count N` repeats selected tests (default 1); it requires a selection.
The printed command names the job `recall-integration-targeted-<sha>` and
runs only that selection against the scratch server, without the fixed gate
probes. Its final line is `RECALL-INTEGRATION-TARGETED: PASS` or
`RECALL-INTEGRATION-TARGETED: FAIL; go test exit N`, preserving Go's exit
status. `RECALL_SUITE_TIMEOUT` still overrides the default 60-minute timeout.
`RECALL_GATE_PROBES_ONLY` applies only to runs without a selection.
A targeted pass does not satisfy the full Integration Tests gate. Omit
selection options for the unchanged full suite and `RECALL-INTEGRATION` verdict.

Each full run streams package progress, failures and short `RECALL-TIME`
records to `run.log`, then prints a consolidated `RECALL-TEST-TIMINGS-BEGIN` /
`RECALL-TEST-TIMINGS-END` block before the final verdict.
`jobsched results <job-id>` locates the log. For columns and interpretation,
see the [container runner guide](../../../docs/guides/test-writing-guide.md#container-runner).
