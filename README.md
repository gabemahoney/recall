# recall

`recall` is a local semantic-search service. `recall serve` runs the resident
process that hosts the MCP surface and drives the ingest workers.

## Install and run

Install the binary (requires Go, git and make). Run this from a checkout whose
HEAD is `main`'s commit with no changes to tracked files:

```
make install
```

`recall` lands in `~/.local/bin`, which must be on `PATH`. Install refuses,
and changes nothing, when HEAD is not `main`'s commit or tracked files have
changes. Read back the commit the installed binary was built from:

```
go version -m ~/.local/bin/recall
```

A clean install shows `vcs.revision` equal to `git rev-parse main` and
`vcs.modified=false`.

Start the two model sidecars. A foreground `recall serve` never launches or
manages them — they must be running on loopback before `recall serve` starts:

```
# Embedding model on :8080
text-embeddings-router --model-id Qwen3-Embedding-0.6B --port 8080

# Chunking model on :8081
llama-server --model Qwen2.5-7B-Instruct-Q5_K_M.gguf --port 8081 --host 127.0.0.1
```

Tell `recall` which embedding model to expect. State lives in
`~/.local/share/recall` by default (override with `--state-dir` or
`RECALL_STATE_DIR`):

```
mkdir -p ~/.local/share/recall
echo 'embedding_model: Qwen3-Embedding-0.6B' > ~/.local/share/recall/model_config.yaml
```

Start the service:

```
recall serve
```

The MCP Streamable HTTP surface comes up on `127.0.0.1:7318` (loopback only).
Stdio MCP clients attach to a running `recall serve` via `recall mcp-stdio`.
Stop it with Ctrl-C; shutdown is graceful. Check health and query at any time:

```
recall status
recall query "what are we working on right now?"
```

To keep serve running instead, run it under recall's supervisor. `make
install` also installs the start command beside `recall`, an autostart entry
that runs it at login, and the supervisor's config file,
`~/.config/recall/supervisor.yaml`, which sets the supervised serve's state
directory and port and the embedding and chunking sidecars' launch
parameters. The installed file leaves the required `embedder` and `chunker`
paths and `embedder.model_id` empty and is refused until you fill them in.
Then start the supervisor, which launches the two sidecars and
`recall serve` from that file and relaunches each one when it exits. Do not
start the sidecars yourself when using the supervisor; stop any you started
above first, or the supervisor reports their ports as `port_conflict`:

```
~/.local/bin/recall-supervise-start
```

Stop it and everything it started; nothing is relaunched until the next start:

```
recall supervise stop
```

Supervised serve runs without the Slack tail; run `recall serve` in the
foreground when you need it. Install restarts nothing. After every
`make install`, stop and start the supervisor to run the new version:

```
recall supervise stop
~/.local/bin/recall-supervise-start
```

Slack is the ingest surface: a Socket Mode tail streams messages in real time
while `recall serve` runs, with a one-shot backfill on first start. Both
require Slack credentials to be provisioned before there is anything to
search.

## Release validation

After initial deploy, after every upgrade, and before any release:

```
make release-validate
```

Probes TEI and llama-server (fails fast within ~10 s if either is
unreachable), builds the `recall` binary, then runs the release-tagged
acceptance suite. Exit code zero means every release-tagged test passed.

## Suggested recency half-lives

> **These values are advisory only.** The `recall` service never applies
> recency bias automatically. Decay is applied only when the caller
> explicitly passes `--half-life-days` (CLI) or `half_life_days` (MCP).
> No per-source value is ever read or injected by the service
> itself.

| Source | Suggested starting half-life | Rationale |
|--------|------------------------------|-----------|
| Slack (active workspace) | 14 days | Most actionable signal is in the past two weeks; month-old conversations still matter and reach a quarter-weight at 28 days |
| Slack (quieter / archival workspace) | 60 days | Lower message volume means older threads remain relevant longer |

**How to choose a value:** a half-life of N days means a message from N
days ago scores at half the weight of an equally-similar message from
today. Use a shorter half-life when recency matters most (e.g., "what are
we working on right now?") and a longer one when historical coverage is
important. Omit the parameter entirely to disable recency bias and rank
purely by similarity.
