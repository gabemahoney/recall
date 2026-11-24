# recall integration runner

Runs `go test -tags integration ./...` against an in-container scratch
llama-server with runtime networking off. See the
[container runner guide](../../../docs/guides/test-writing-guide.md#container-runner)
for the image pins, download retries and verdicts.

Create a context and print the submission command:

```sh
bash <checkout>/deploy/jobsched/integration/make-context.sh <checkout> <jobsched-path> <channel-id>
```

Run the printed command, then wait with `jobsched wait --timeout 9m <job-id>`
(repeat while it prints `timeout`) and read the verdict with `jobsched results`.
The context is a self-contained clone of committed HEAD with full history
and no remote, at `<checkout>/.scratch/recall-jobctx-integration-<sha>`.
Uncommitted changes are excluded. Keep the context until the job starts,
then remove that context directory; never stage scratch contexts. Use a
checkout outside another job context so scratch clones cannot nest.

Submission uses the Dockerfile and runner from the cloned revision, with
`--network off`, 16 GiB, 8 CPUs and a two-hour timeout.

Each full run streams package progress, failures and short `RECALL-TIME`
records to `run.log`, then prints a consolidated `RECALL-TEST-TIMINGS-BEGIN` /
`RECALL-TEST-TIMINGS-END` block before the final verdict.
`jobsched results <job-id>` locates the log. For columns and interpretation,
see the [container runner guide](../../../docs/guides/test-writing-guide.md#container-runner).
