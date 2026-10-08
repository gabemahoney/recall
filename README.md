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

Install also creates an empty `visibility.yaml` in recall's state directory
when none exists and no connector has ever been configured there. It never
overwrites an existing one. In a connector deployment it never recreates a
missing one; it warns instead.

recall's supervisor runs `recall serve` and its two model sidecars: the
embedding sidecar on the GPU (default port 8080) and the chunking sidecar on
the CPU (default port 8081). `make install` also installs the supervisor's
start command beside `recall`, an autostart entry that runs it at login, and
its config file, `~/.config/recall/supervisor.yaml`. The config sets the supervised
serve's state directory and port and the sidecars' binaries and models. The
installed file leaves the `embedder` and `chunker` paths and
`embedder.model_id` empty, and the supervisor refuses it until you fill them
in. Once the models are provisioned and the paths filled in, the supervisor
launches both sidecars from that file, then `recall serve`, and relaunches
each one when it exits.

Tell `recall` which embedding model to expect, by the same hub ID as
`embedder.model_id`. State lives in `~/.local/share/recall` by default; to
use another directory, set `serve.state_dir` in `supervisor.yaml` and pass
the same path to other commands with `--state-dir`:

```
mkdir -p ~/.local/share/recall
echo 'embedding_model: Qwen/Qwen3-Embedding-0.6B' > ~/.local/share/recall/model_config.yaml
```

Start the supervisor:

```
~/.local/bin/recall-supervise-start
```

The MCP Streamable HTTP surface comes up on `127.0.0.1:7318` (loopback only).
Stdio MCP clients attach to a running `recall serve` via `recall mcp-stdio`.
Check health and query at any time:

```
recall status
recall query "what are we working on right now?"
```

Stop the supervisor and everything it started; nothing is relaunched until
the next start:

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

The legacy Slack tail streams messages in real time while `recall serve`
runs, with a one-shot backfill on first start; both require Slack
credentials. Connector instances declared in `connectors.yaml` at the root of
the state directory (the `jsonl` kind reads a file in recall's JSONL format;
the `slack` kind polls a Slack workspace's allowlisted channels, plus the
token owner's 1:1 DMs with bots in those channels or on its `dm_bots_add` list and
never group DMs or DMs with other humans, with a user token from recall's
secrets file) run inside `recall serve` on a fixed cycle. Once any instance has been
configured, the state directory is a connector deployment: every query,
annotate and membership read (`recall poster conversations`,
`recall conversation members`) is scoped to the declared caller by
`visibility.yaml` at the root of the state directory (see Caller declaration
below). `recall status` answers every caller but shows each one only the
conversations it can see, `recall poster list`, `recall poster get`,
`recall poster lookup` and their MCP tools keep working for every caller, and
the `recall ingest …` commands run only as admin.

An edit to `connectors.yaml` or `visibility.yaml` reaches `recall serve` only
after serve is restarted; one-shot CLI commands apply it on their next
invocation. Under the supervisor:

```
recall supervise restart serve
```

## Caller declaration

A caller declares who it is with one of two global flags, by value or by
naming an environment variable that holds it:

```
recall query "release status" --principal work:U0EXAMPLE01
CALLER_ID=work:U0EXAMPLE01 recall query "release status" --principal-env CALLER_ID
```

- `CALLER_ID` is any name you choose. recall has no built-in variable name
  and never takes a caller from the environment unless `--principal-env`
  names the variable.
- Giving both flags is an error. An empty `--principal` value, or an unset
  or empty variable, declares nothing.
- `recall mcp-stdio` takes the same flags and forwards the declaration to
  `recall serve` on every request, only to the configured loopback port and
  never across a redirect. The model driving the MCP session never sees or
  sets it.
- In open mode (no connector instance configured) the flags are accepted and
  ignored.
- In a connector deployment, a declared bot's query, annotate, membership
  reads and status see only the conversations its poster is currently a
  member of, plus the grants and minus the denies in `visibility.yaml`. The
  admin caller sees everything.
  No declaration is refused with `caller identity missing`. A declaration
  is refused with `caller not recognized` when it is none of these:
  - the poster ID of a known bot of a configured instance that is not gone;
  - the poster ID of a human listed in `visibility.yaml`'s `human_callers`.

  While `visibility.yaml` is absent, every non-admin query (message read),
  annotate and membership read is refused with `visibility config missing`;
  poster reads are never refused, and status always answers.
- `enforce: false` in `visibility.yaml` turns enforcement off: every caller
  sees everything, and `recall query`, the poster and membership reads and
  `recall serve` print a warning on stderr while `recall status` shows
  `mode: disabled`. The `recall ingest …` commands still run only as admin.
- The poster reads (`recall poster list`, `recall poster get`,
  `recall poster lookup` and their MCP tools) accept a declaration and ignore
  it in either mode: poster records are public, so they are never refused for
  who is asking.
- The operator acts as admin with `--principal-env`, naming a variable that
  holds the admin secret from recall's secrets file, to read everything, to
  see every conversation and the upgrade progress in `recall status`, and
  to run the `recall ingest …` commands. The admin secret never goes on the
  command line, so never use `--principal` for it.

## Privacy and limits

Poster records are not private: poster existence, IDs, names, name history and
the bot and gone flags are returned to every caller alike by `recall poster
list`, `recall poster get`, `recall poster lookup` and their MCP tools,
whatever the caller declares, and visibility protects only message content and
conversation membership: `recall poster conversations` and
`recall conversation members` answer only within the caller's visible
conversations.

In a connector deployment each declared bot sees only the conversations it is
a member of. This prevents inadvertent cross-bot visibility; it is not a
defence against a hostile bot. recall trusts the declaration it is given, so a
process that can choose its own declaration or read the operator's config can
claim another bot's identity and read what that bot sees. Give each bot its
own MCP entry, in a config scope only that bot loads.

`recall poster lookup` ranks names as they are when each page is served, so
paging through a lookup with `--cursor` can skip or repeat a poster whose
names change in the meantime; run the lookup again from the start if names
may have changed.

Query hits show the author name recorded when each message was ingested; for
backfilled messages that is the name at backfill time, not the name in use
when the message was posted.

For a Slack connector instance, replies to threads older than the thread-reply
horizon (`thread_horizon`, 30 days by default) are not tracked: the backfill
fetches every thread's replies once, and after that a new reply to a thread
older than the horizon reaches recall only if it is also sent to the channel.

For a Slack connector instance, edits and deletes of messages older than the
rescan window are never picked up. A trailing rescan re-reads the last
`rescan_window` (7 days by default) once per `rescan_period` (15 minutes by
default), so an edit or delete inside the window shows within the rescan
period plus one cycle (`cycle_interval`, 2 minutes by default): about 17
minutes at the defaults.

D (`thread_reread_window`) is the per-cycle thread re-read window: each cycle
picks up new replies in threads inside D, which is at most the horizon and
equal to it by default. Under the Q32 fallback, D is shorter than the horizon,
and a reply to a thread older than D is findable within the rescan period plus
one cycle, about 17 minutes at the defaults; threads inside the horizon are
still all followed.

## Release validation

After initial deploy, after every upgrade, and before any release:

```
make release-validate
```

Probes the embedding and chunking sidecars (fails fast within ~10 s if either
is unreachable), builds the `recall` binary, then runs the release-tagged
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
