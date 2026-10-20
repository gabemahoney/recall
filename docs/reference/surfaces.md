# Surface Reference

Complete caller-facing reference for the two `recall` surfaces: the CLI and the
MCP tools (served over two transports — the stdio bridge and Streamable HTTP).
Both surfaces share one implementation (SR-7.1): every operation — query,
annotate, status, the poster reads, the membership reads and the Topic operations — executes
through one core package; the bindings only parse arguments and render
results.

recall is designed to be used by LLM agents, via a skill: agents call the MCP
tools directly, or invoke the CLI from a skill's shell commands. The REST
endpoints that once existed have been removed; the two surfaces above are the
only ones real clients use.

> **Amendment note.** The original three-surface requirement set (SR-7.x) —
> defined by historical SRD t1.iib.mv and plan b.o7w — is amended to two
> surfaces by idea b.256, which removed the REST surface. b.256 cites the
> b.ext/b.8ym Unix-socket retirement as the same "keep only the surfaces real
> clients use" precedent, and points to SRD t1.256.jq as the forward-looking
> normative statement of the two-surface contract. SRD t1.iib.mv and plan
> b.o7w remain byte-untouched historical records; t1.256.jq governs.

Pagination and cursor semantics are described once in the
[Shared pagination contract](#shared-pagination-contract) section and cross-
referenced from each surface.

---

## CLI (`recall`)

The binary is named `recall`. Three global flags apply to every subcommand,
with the exceptions noted:

| Flag | Notes |
|------|-------|
| `--state-dir <path>` | The state directory (overrides the `RECALL_STATE_DIR` environment variable). A value with any non-whitespace character is used as given. An empty or whitespace-only value, such as an unset variable in `--state-dir "$DIR"`, never falls back to `RECALL_STATE_DIR` or the default: the command refuses before it resolves, creates or writes anything, with `recall: --state-dir: empty value; give a state directory, or omit the flag to use RECALL_STATE_DIR or the default` on stderr (`cli_validation`), nothing on stdout, exit 1 and no `invocation_log` row. Every `recall supervise` action refuses the flag whatever its value (see [`recall supervise`](#recall-supervise-cli-only)). These commands only print help or a script and do not check it: bare `recall`, the `recall poster`, `recall conversation` and `recall supervise` groups, and `recall help` and `recall completion`. The `recall secrets` and `recall install` groups print help too, but still refuse an empty value. |
| `--principal <id>` | Declares the caller's poster ID, such as `work:U0EXAMPLE01`. See [Caller declaration](#caller-declaration). |
| `--principal-env <VAR>` | Declares the caller by naming an environment variable that holds its poster ID or the admin secret. See [Caller declaration](#caller-declaration). |

### Caller declaration

A caller declares who it is with `--principal <id>` or `--principal-env <VAR>`.
These commands use the declaration: `recall query`, `recall annotate`,
`recall status`, the membership reads `recall poster conversations` and
`recall conversation members`, `recall topic add`, `recall topic remove`,
`recall topic delete`, `recall topic get`, `recall topic search`,
`recall topic list`, `recall topic usage`, `recall topic alias-add`,
`recall topic alias-remove`, `recall topic merge`, `recall topic owners`,
and `recall mcp-stdio`, which forwards it. Every other command that accepts the
flags ignores them.

```
recall query "release status" --principal work:U0EXAMPLE01
CALLER_ID=work:U0EXAMPLE01 recall query "release status" --principal-env CALLER_ID
```

- **One of the two.** Giving both is a `cli_validation` rejection:
  `recall: --principal and --principal-env are mutually exclusive; declare the caller with one of them`.
- **Empty is nothing.** An empty `--principal` value, an empty variable name,
  or a variable that is unset or empty declares nothing.
- **Never implicit.** recall has no built-in variable name and never takes a
  caller from the environment on its own: `--principal-env` reads only the
  variable it names, and `CALLER_ID` above is any name the caller chooses.
- **Environment, not a query parameter.** The flags are allowed alongside
  `--cursor` and are never named in a
  [cursor-exclusivity](#cursor-exclusivity) offender list.
- **Secrets only by name.** A declaration that is a secret, such as the
  admin secret, is given only with `--principal-env`, never with
  `--principal`: the command line is visible to other processes and is
  recorded in `invocation_log` when the command is rejected. `--principal`
  values are redacted there; values typed any other way are not (see the
  [evidence contract](../operator/setup.md#the-invocation-log--evidence-contract)).
- **Refused by operator commands.** `recall serve`, `recall supervise` and
  `recall secrets` (each group and every subcommand) reject both flags as
  `cli_validation`, before doing anything:
  `recall: --principal and --principal-env declare a caller; recall serve, recall supervise and recall secrets do not accept them`.
  Their `--help` still lists the flags under Global Flags. The hidden
  install step
  [`recall install visibility-config`](#recall-install-visibility-config-cli-only-install-step)
  rejects them with the same text.
- **Open mode ignores them.** Without connectors the flags are accepted and
  have no effect on any command, except that every `recall topic` call is
  refused in open mode, whatever the declaration (see [Topics](#topics)).
- **In a connector deployment** the declaration decides:
  - whether a message read or a membership read proceeds and what it sees,
    when enforcement is on (see [The access gate](#the-access-gate),
    [Read scoping](#read-scoping) and
    [Membership filtering](#membership-filtering)); with `enforce: false`
    (disabled mode) these accept and ignore it;
  - what `recall status` shows, in either mode and under a config problem
    (see [Caller-scoped status](#caller-scoped-status));
  - whether an annotate runs, in either mode and under a config problem:
    only admin may annotate (see [`recall annotate`](#recall-annotate));
  - whether a Topic call acts for an owner or for admin, or is refused, in
    every mode, with `visibility.yaml` missing included, and under a config
    problem for admin only (see [Topics](#topics)).

On MCP the same declaration travels as a request header, never as a tool
argument (see [MCP tools](#mcp-tools)). This carrier difference is a recorded
surface exception: the model driving an MCP session must never see or set its
own identity, so whoever launches the bridge or owns the HTTP client declares
the caller
([recorded deviation](../architecture/engineering-best-practices.md#recorded-deviation-caller-declaration)).

Two environment variables affect query behavior across every surface:

| Variable | Values | Default | Invalid value |
|----------|--------|---------|---------------|
| `RECALL_STATE_DIR` | path | See operator setup guide | — |
| `RECALL_QUERY_LOG` | `on`, `off` (trimmed, case-insensitive) | `on` (unset or empty = enabled) | `RECALL_QUERY_LOG="<raw>": unknown value (want "on" or "off")` — `recall serve` fails at startup; a one-shot `recall query` fails at invocation, and so does a one-shot `recall topic` command, after an invalid `topics.yaml`. |

`RECALL_QUERY_LOG` gates the query log: every executed query (and every
fresh-query refusal, apart from a
[config-problem refusal](#connector-deployments)) is recorded to the state-dir database, including the query
text. `off` suppresses all capture writes; the query still runs and returns a
schema-identical response (the page-level `request_id` is still minted). What is
recorded, the privacy implication, and how to inspect the log are documented in
the [operator setup guide](../operator/setup.md#8-query-log-recall_query_log).
Topic calls are recorded too, with a companion row and never with values;
see [Topic query logging](#topic-query-logging).
The poster reads and the membership reads are not queries and write no
`query_log` rows (see
[Poster availability and logging](#poster-availability-and-logging) and
[Membership availability and logging](#membership-availability-and-logging)).

The same gate governs rejection logging: caller-error rejections on both
surfaces are recorded to the `invocation_log` table under `RECALL_QUERY_LOG`,
and `off` suppresses those rows too. The two surfaces are at parity here:

- **Non-fatality is identical.** A failed or suppressed log write never changes
  the caller-visible outcome — the same error text, exit code, and response
  bytes are returned whether or not the row was written.
- **Row content is identical in shape.** Each row carries a timestamp, the
  surface, the rejection class, the raw input and the error text as the
  [evidence contract](../operator/setup.md#the-invocation-log--evidence-contract)
  defines them. Tool name is present on MCP rows only.
- **Some classes are single-surface, by design.** `cli_parse` and
  `cli_validation` exist only on the CLI; the missing-intent rejection is an MCP
  handler-validation class only. These are deliberate surface differences under
  the parity rule — each names a gate that has no counterpart on the other
  surface — not gaps.
- **Topic rows keep names only.** A Topic rejection records recall's own
  command, flag and property names and replaces every other token or value
  with `[redacted]`; Topic refusals write no `invocation_log` row (see
  [Topic query logging](#topic-query-logging) for their query-log records).

The `invocation_log` row schema, the closed set of rejection classes, and the
per-surface column semantics are the
[evidence contract in the operator setup guide](../operator/setup.md#the-invocation-log--evidence-contract).

### `recall serve`

```
recall serve [--state-dir <path>] [--mcp-port <port>] [--log-level <level>]
```

Starts the resident process: MCP surface, one cycle loop per enabled
connector instance in `connectors.yaml` (see the
[operator setup guide](../operator/setup.md#3a-connectorsyaml-and-the-jsonl-format)),
and background chunk/embed workers.

| Flag | Default | Notes |
|------|---------|-------|
| `--state-dir` | See operator setup guide | Overrides `RECALL_STATE_DIR` |
| `--mcp-port` | `7318` | TCP port for the MCP Streamable HTTP surface. Bind host is structurally hard-coded to `127.0.0.1`; no flag can move it off-loopback. |
| `--log-level` | `info` | Accepted; structured-logger wiring in a later task. |

`recall serve` is the only subcommand that runs the resident service. Every
other subcommand is one-shot, except two long-lived ones: `recall mcp-stdio`, a
bridge that forwards tool calls to `recall serve` (it starts no resident
service of its own), and `recall supervise run`, which runs no service itself but
launches `recall serve` and its two sidecars (the embedder and the chunker)
as children and keeps them running (see
[`recall supervise`](#recall-supervise-cli-only)).

**Startup refusal on config.** When `connectors.yaml` is invalid, or
missing while the database holds connector instance data, when
`visibility.yaml` is invalid, or when the two break the cross-file rule
(`cycle_interval` not less than `membership_max_age`), `recall serve`
refuses to start before it writes anything: it prints one line on stderr and
exits 1. The line names the file and the problem, never a value from the file:

```
recall: connectors config "<state-dir>/connectors.yaml" invalid: unknown key (key instances[0], line 4)
recall: visibility config "<state-dir>/visibility.yaml" invalid: malformed poster ID (key grants, line 2)
```

The text after `recall: ` is the config-problem text of
[The access gate](#the-access-gate). A connector deployment without
`visibility.yaml` is not a config problem: serve starts, and refuses
non-admin reads with `visibility config missing`.

An invalid `topics.yaml` also stops serve before it writes anything, with
one stderr line and exit 1, and without contacting the embedder:

```
recall: topics config "<state-dir>/topics.yaml" invalid: not positive (key max_topics, line 1)
```

This line is not an access-gate config-problem text. Two kinds of command
read `topics.yaml`: `recall serve`, and the `recall topic` commands, which
read it on every call and fail on an invalid file with this same line.
`recall status` does not report it, and every other command behaves as
without the file. Serve checks `topics.yaml` after `connectors.yaml` and
`visibility.yaml` and before `model_config.yaml`, and prints only the first
problem: with `connectors.yaml` or `visibility.yaml`
also invalid it prints that file's line, and with `model_config.yaml` also
invalid it prints the `topics.yaml` line. The caps, the problem texts and
the line's rules are in the
[operator setup guide](../operator/setup.md#3g-topicsyaml).

**Disabled-mode warning.** In disabled mode (`enforce: false` in a valid
`visibility.yaml` of a connector deployment) every start writes one line on
stderr:

```
recall serve: visibility enforcement is disabled (enforce: false in visibility.yaml): every caller sees everything
```

**Restart rule.** An edit to `connectors.yaml` or `visibility.yaml`, or the
deletion of either, reaches `recall serve` only after serve is restarted;
one-shot CLI commands apply it on their next invocation. Serve reads both
files once, at start, and keeps the deployment it resolved then until it
stops. An edit to `topics.yaml`, or its deletion, likewise reaches
`recall serve` only at its next start: serve reads the file once, at start,
and keeps those caps until it stops. A `recall topic` command applies it on
its next invocation.

---

### `recall mcp-stdio`

```
recall mcp-stdio [--mcp-port <port>] [--state-dir <path>]
                 [--principal <id> | --principal-env <VAR>]
```

Bridge a stdio MCP client to the `recall serve` MCP surface at
`127.0.0.1:<--mcp-port>`. The bridge serves the MCP surface over its own
stdin/stdout and forwards tool calls to the resident process, so a
standard stdio MCP client drives the same nineteen tools against live resident
state. The bridge carries no tool logic of its own:

- **`initialize`, `server/discover` and `tools/list` are answered by the
  bridge itself**, from the tool set built into the `recall` binary, the same
  descriptors `recall serve` registers. Its `tools/list` is therefore
  identical to serve's for the same build, poster and membership tools
  included, and it is answered whether or not serve is running.
- **`tools/call` is forwarded by name**, with its arguments unchanged, and
  serve's result or error comes back unchanged, except that under revision
  2026-07-28 the bridge adds `resultType` and its own server identity in
  `_meta` to the result (see **Protocol revisions** below). When the bridge
  and serve are different builds, the bridge still lists its own build's
  tools and serve decides what it accepts: a tool serve does not have gets
  serve's unknown-tool error. Two `tools/call` results come from the bridge
  itself, never by tool name: the unavailable tool error while serve cannot
  be reached (see **Availability** below), and the oversized-call refusal
  for a call too large to forward (see **Request size** below).

| Flag | Default | Notes |
|------|---------|-------|
| `--mcp-port` | `7318` | Port of the `recall serve` MCP surface the bridge forwards to (same default and loopback bind as the [`recall serve`](#recall-serve) `--mcp-port` row). Must equal the port `recall serve` was given explicitly: there is no ephemeral-port discovery and no port file. |
| `--state-dir` | See operator setup guide | Global flag (or `RECALL_STATE_DIR`). Selects the shared state directory the resident process serves; the bridge does not open the state directory itself. |
| `--principal <id>` | None | Global flag. The caller's declaration, sent upstream as the `X-Recall-Principal` header (see below). Exclusive with `--principal-env`. |
| `--principal-env <VAR>` | None | Global flag. Names the environment variable that holds the declaration. Exclusive with `--principal`. |

**Caller declaration.** The bridge resolves the
[declaration](#caller-declaration) once, at start, and sends it as the
`X-Recall-Principal` header on every upstream request of every session it
opens with serve, the first and each one after a serve restart alike. The
header goes only to the configured loopback endpoint,
`127.0.0.1:<--mcp-port>`: the bridge never follows a redirect, so the
declaration (a poster ID or the admin secret) is never carried to another
host or port. The model driving the bridge over stdio never sees the header and cannot set or
change it: no tool takes an identity argument. A bridge with no declaration
starts normally and sends no header: `recall_poster_list`,
`recall_poster_get`, `recall_poster_lookup` and `recall_status` work
(status shows service-level health only in an enforced connector deployment
or under a config problem), and in
an enforced [connector deployment](#connector-deployments) with valid config
and `visibility.yaml` present, `recall_query`,
`recall_poster_conversations` and `recall_conversation_members` return
`caller identity missing`. In any connector deployment, `recall_annotate`
returns `admin caller required` ([`recall_annotate`](#recall_annotate)).
A declaration that cannot be sent as a header value is refused at start,
before anything is dialled, with exit 1 and (as `cli_validation`):

```
recall: mcp-stdio: the declared caller cannot be sent in the X-Recall-Principal header: it must not contain control characters or begin or end with whitespace; nothing was started
```

**Fixed matching-port requirement.** `--mcp-port` must equal the explicit
`--mcp-port` given to `recall serve`. There is no ephemeral
port support and no port file: an ephemeral serve port cannot be discovered, so
both commands must be given the same explicit port. A bridge whose port no
serve listens on never attaches: every forwarded tool call gets the
unavailable tool error below. A call too large to forward gets the
oversized-call refusal instead (see **Request size** below).

**Availability.** The bridge never exits because `recall serve` is
unreachable: not at start, not mid-session, not after any deadline. It can be
started before serve (at boot, say) and lives through any number of serve
restarts, and its stdio client never has to reconnect.

- **Start.** The bridge serves stdin/stdout at once, whether or not serve is
  running, and answers `initialize`, `server/discover` and `tools/list`
  itself. It contacts serve only from the first forwarded `tools/call` on.
- **Attaching.** The first forwarded `tools/call` starts a background loop that attaches
  to serve and keeps it attached until the bridge exits. A failed attempt is
  retried after 250 ms, the wait doubling up to 5 s, so a serve that comes up
  is attached within 5 s, or at once when a tool call asks. An attempt that
  has not attached within 10 s counts as failed, so a process that accepts
  TCP on the port but never answers is reported like any other failure. Its
  connection is not dropped: the next attempt waits on that same connection
  rather than opening another, so at most one is ever under way.
- **Serve down.** A forwarded `tools/call` made while no session is attached waits at
  most about 3 s for an attempt, then returns a tool result with `isError`
  set (a tool error, not a JSON-RPC error, so the model sees it and can call
  again):

  ```
  recall serve unavailable, retrying: cannot reach the recall MCP surface at http://127.0.0.1:<port> (<cause>). The bridge reconnects by itself; call the tool again shortly. If this persists, start `recall serve` with the same --mcp-port as this bridge.
  ```

  `<cause>` says why serve could not be reached: the latest error (with
  nothing listening, one ending in `connect: connection refused`; for an
  attempt with no answer after 10 s, `connection not established within 10s`),
  or `it has not answered yet` while an attempt is still waiting for an
  answer and none has failed since the bridge last attached.
  The call never reaches serve, so it writes no `query_log` or
  `invocation_log` row.
- **Serve restarts mid-session.** When the attached session is lost (serve
  stops, or a forwarded call fails at the connection level), the bridge
  attaches a fresh session, sending the caller declaration again, and the
  next call goes through it. A session that stayed attached 5 s or more is
  redialled at once, and the retry wait starts again at 250 ms. One lost
  sooner is redialled only after the retry wait, which keeps doubling, so a
  serve that drops every session soon after accepting it is not redialled in
  a tight loop; a tool call cuts the wait short. A read, the Topic reads
  included, the idempotent annotate, and all six Topic writes retry once on a
  fresh session after a connection-level failure, with unchanged arguments and
  caller declaration. Ordinary tool refusals and caller cancellation are not
  retried; a second connection failure returns the unavailable tool error with
  no third attempt. A retried `recall_query` can appear twice in `query_log`.
  Topic writes follow [state and current-key semantics](#topic-write-results-and-retries):
  they confirm or reassert their requested state, and exhaustion does not prove
  that neither attempt committed.
- **Exit.** The bridge exits 0 when its stdio client disconnects (stdin
  closes). It does not wait for an attempt still under way, so a process
  that accepts TCP on the port but never answers does not hold the exit up.
  Any other exit is a refusal at start, with exit 1, before anything is
  served on stdout: the unsendable declaration above, both `--principal` and
  `--principal-env` (see [Caller declaration](#caller-declaration)), or a bad
  flag or argument.

**Request size.** The bridge reads stdin frames of any size. Before it
forwards a `tools/call`, it measures the request it would send to serve and
checks it against the same 16 MiB (16777216-byte) limit serve enforces (the
**Request size limit** of the Streamable HTTP transport, under
[MCP tools](#mcp-tools)). The limit applies to that forwarded request, not to
the stdin frame. The measure can exceed the request actually sent by a few
hundred bytes, so a call within that margin of the limit is refused although
serve would have accepted it. A call over the limit gets a tool result with
`isError` set (a tool error, not a JSON-RPC error), as the unavailable error
does:

```
MCP request too large: the limit is 16777216 bytes
```

Such a call is not forwarded: it starts no attach, never contacts serve (not
even as the bridge's first call), writes no `query_log` or `invocation_log`
row and writes no stderr line. The session continues, and the next call is
handled as usual.

**Protocol revisions.** Over stdio the bridge speaks MCP protocol revisions
2026-07-28, 2025-11-25, 2025-06-18, 2025-03-26 and 2024-11-05, the five its
`server/discover` lists:

- **2026-07-28.** The client names the revision in each request's `_meta`
  and sends no `initialize`. Every result carries `resultType: "complete"`,
  which this revision requires: `server/discover`, `tools/list`, serve's
  tool results and tool errors, and the bridge's own tool errors: the
  unavailable error and the oversized-call refusal.
  Each of these results also names the bridge in its `_meta`, under the key
  `io.modelcontextprotocol/serverInfo`, as
  `{"name":"recall-mcp-stdio","version":"1"}`. Beyond these two fields,
  serve's tool results and tool errors come back as serve returned them. A
  tool serve does not have still gets serve's unknown-tool error, a JSON-RPC
  error with no result.
- **Older revisions.** A client that sends `initialize` gets the revision it
  asks for when it is one of the four older ones, and 2025-11-25 otherwise.
  Tool results come back as serve returned them, with no `resultType`, and
  the bridge's own tool errors (unavailable and oversized-call) carry no
  `resultType` either.

The Streamable HTTP surface of `recall serve` does not speak 2026-07-28 (see
[MCP tools](#mcp-tools)); a client that needs it attaches through the bridge.

**stderr.** stdout belongs to the MCP transport; diagnostics go to stderr, one
line at start and then one per state change, never one per retry. The cannot
reach line is written once per outage:

```
recall mcp-stdio: serving MCP over stdin/stdout; recall serve endpoint http://127.0.0.1:<port>
recall mcp-stdio: cannot reach the recall MCP surface at http://127.0.0.1:<port> (<cause>); recall serve unavailable, retrying in the background until it answers (start `recall serve` with the same --mcp-port as this bridge)
recall mcp-stdio: attached to recall serve at http://127.0.0.1:<port>
recall mcp-stdio: lost the recall serve session at http://127.0.0.1:<port> (<cause>); reconnecting
recall mcp-stdio: reattached to recall serve at http://127.0.0.1:<port>
```

None of these lines, and no tool error, contains the caller declaration.

**Attach example.** Configure the bridge as an MCP client `command` entry so the
client launches it on demand:

```json
{
  "mcpServers": {
    "recall": {
      "command": "recall",
      "args": ["mcp-stdio", "--mcp-port", "7318"]
    }
  }
}
```

The client may launch the bridge before `recall serve` is up; tool calls
succeed once serve runs with a matching explicit `--mcp-port` (see
**Availability** above).

To declare a caller, add `--principal-env` and the variable's name to `args`
and set the variable in the environment the MCP client launches the bridge
from:

```json
{
  "mcpServers": {
    "recall": {
      "command": "recall",
      "args": ["mcp-stdio", "--mcp-port", "7318", "--principal-env", "CALLER_ID"]
    }
  }
}
```

`--principal` with a placeholder value such as `work:U0EXAMPLE01` works the
same way for a declaration that is not a secret.

---

### `recall query`

```
recall query [text] [--mode <mode>] [filter flags] [--half-life-days <n>]
             [--intent <question>] [--k <n>] [--max-total <n>]
             [--cursor <token>] [--json] [--state-dir <path>]
```

Browse or search items. With no text (and no `--mode`), returns items newest-
first (browse). With text, defaults to semantic mode. In a
[connector deployment](#connector-deployments), a query first passes
[the access gate](#the-access-gate), and an accepted caller's query returns
only its visible conversations (see [Read scoping](#read-scoping)): a filter
naming an invisible conversation returns the same empty page as a
nonexistent one, and `has_more`, `more_beyond_budget` and `total_matching`
count visible results only. In disabled mode every query writes the
[disabled-mode warning](#disabled-mode) on stderr.

**No text = browse = newest-first truncation at `k`.** Browse returns only the
newest `--k` matches and does not rank, so on-topic evidence older than the
newest `k` is silently omitted. Add query text to rank over the full history:
ranked modes are filter-first — `--author` (and every other filter) narrows the
candidate set *before* ranking (with one `--after`/`--before` exception for
chunk envelopes, see [Filters on chunk envelopes](#filters-on-chunk-envelopes)),
and ranking then spans that filtered population's entire history, with no
recency window (recency decay is opt-in via `--half-life-days`).
`--author` matches an exact author ID; when you already hold the exact author
ID, use `--author`. `--poster` takes a poster ID or any name
the poster has had (matched exactly) and reports the posters it matched in
`matched_posters`; an empty `matched_posters` means no poster record matched,
so use `--author` instead (see [Poster filter](#poster-filter)). Match the mode
to the question rather than defaulting to one: exact-token or identifier
lookups (error codes, literal strings) want `--mode lexical` with the token
alone — extra query words dilute the match, and hybrid's semantic leg buries
the literal hit under near-topic items;
enumeration questions ("every mention of X") want `--mode lexical` with the
term itself and no scope filter the question didn't name, because filters
exclude silently; topical or persona questions ("what does X talk about",
"describe X") want query text with `--mode hybrid`, whose lexical leg catches
must-match terms while the semantic leg catches paraphrase; "most recent N"
questions want bare browse — ranked order is relevance, not recency. Browse
responses carry a [`total_matching`](#browse-total_matching) count so a caller
can see the magnitude of what the newest-`k` window omitted.

#### Positional argument

| Argument | Notes |
|----------|-------|
| `[text]` | Optional. Empty or whitespace-only is browse. Mutually exclusive with `--cursor`. |

#### Retrieval mode

| Flag | Values | Default |
|------|--------|---------|
| `--mode` | `browse`, `lexical`, `semantic`, `hybrid` | `semantic` when text is present; `browse` when text is absent |

Mode is ignored when `text` is empty.

- **browse** — items newest-first by timestamp; no model call.
- **lexical** — FTS5 / BM25 ranked over the filtered population.
- **semantic** — KNN over the embedding index (requires TEI sidecar).
- **hybrid** — reciprocal-rank fusion of the semantic and lexical legs.

Items not yet embedded are absent from the semantic leg until embedded;
`hybrid` can still return them via its lexical leg.

**While the embedder is down.** A [connector deployment](#connector-deployments)
whose database is available and which is not upgrading keeps serving
`browse` and `lexical`, and refuses `semantic` and `hybrid` (and text with no
mode, which is semantic) with `embedding backend unavailable`. A `hybrid`
query is never downgraded to `lexical`. Open mode refuses every mode. Cursor
chains follow the same split
([Cursors while the embedder is down](#cursors-while-the-embedder-is-down)),
and status lists the served modes
([`recall status`](#recall-status)). The full rule is in
[Connector deployments: degraded query modes](../operator/upgrade-and-availability.md#connector-deployments-degraded-query-modes).

#### Filter flags

All filter flags are conjunctive (AND). All are mutually exclusive with
`--cursor`.

| Flag | Notes |
|------|-------|
| `--source <s>` | Restrict to items from this source (e.g. `slack`). |
| `--scope <s>` | Restrict to items in this scope (e.g. a Slack channel ID). |
| `--after <RFC3339>` | Items at or after this timestamp (inclusive). |
| `--before <RFC3339>` | Items at or before this timestamp (inclusive). |
| `--author <s>` | Restrict to items from this author. |
| `--poster <id-or-name>` | Restrict to messages by every poster the value matches: a poster ID, or any name a poster has had, matched exactly. See [Poster filter](#poster-filter). |
| `--filter <key>[=<value>]` | Metadata-or-annotation predicate. **Repeatable.** |

`--filter` grammar (SR-5.2):

- `--filter urgent` — bare key: matches any item where the key `urgent` is
  present in either ingest-time metadata or annotations, with any value.
- `--filter urgent=high` — key/value: strict equality (the one exception is
  the `mentions` key, see [Connector metadata keys](#connector-metadata-keys)).
- `--filter urgent=` — strict empty-string equality (narrow subset of bare).

Keys may come from either ingest-time metadata (author, channel name, etc.) or
from caller-attached annotations. Both are evaluated through one shared filter
path.

##### Connector metadata keys

Items stored by a connector instance carry these source-neutral metadata keys,
written once when the item is stored. This is the canonical list; the MCP
`filters` parameter matches the same keys.

| Key | Meaning |
|-----|---------|
| `conversation_name` | The conversation's name when the item was stored. Absent when the name was unknown. |
| `conversation_kind` | The conversation's kind: `public_channel`, `private_channel`, `dm` or `group_dm`. Present on every connector item. |
| `thread_key` | The native message ID of the thread's root (a root carries its own ID). Absent when the message is neither a reply nor a root. |
| `mentions` | The poster IDs the message mentions, such as `work:U0EXAMPLE01`. Absent when it mentions nobody. |
| `author_name` | The author's name when the item was stored, trimmed and NFC-normalized. Absent when the connector gave none. |

- `--filter mentions=work:U0EXAMPLE01` matches an item when any of its
  mentioned poster IDs equals the value. `mentions` is the only key matched
  element by element. Every other key keeps strict equality, and a list value
  under any other key matches only its formatted form.
- An absent value is omitted, never written as an empty string or empty list,
  so the bare key `--filter thread_key` selects threaded connector messages
  and `--filter conversation_kind` selects connector items (plus any item
  annotated with a key of the same name).
- Legacy Slack items (source `slack`), which an older database may still
  hold, keep their existing metadata (`channel`, `author_user_id`,
  `permalink`, `subtype`, `thread_ts`) and carry none of these keys.

##### Poster filter

`--poster <id-or-name>` (`poster` on [`recall_query`](#recall_query)) selects
the messages written by every poster the value resolves to. The value is
resolved once, on the fresh query:

- **A poster ID selects that poster alone.** A value equal, byte for byte, to
  an existing poster ID, such as `work:U0EXAMPLE01`, selects that poster, even
  when another poster has a name equal to the value.
- **Any other value is a name, matched in exact mode.** It is compared with
  every name each poster has had, past names included, as an
  [exact-mode](#exact-mode) poster lookup compares it (after the
  [normalization](#name-matching) of name matching). Every poster with a
  matching name is selected; nothing is auto-picked.
- **It combines with every other filter by AND.** `--author` is an exact
  match on the item author and can be combined with `--poster`: a message
  then satisfies both.
- **Only poster authors match.** An item whose author is not a poster ID,
  such as a legacy Slack item (source `slack`), never matches.
- **An empty value is a validation error.** A value that is empty after
  normalization (`""`, whitespace only, a lone `@`) is rejected before
  anything is read:

  ```
  recall: --poster: must not be empty after normalization
  recall_query: poster: must not be empty after normalization
  ```

**`matched_posters`.** Every page of a query that uses the poster filter
carries a page-level `matched_posters` list, the posters the value resolved
to:

| Field | Type | Notes |
|-------|------|-------|
| `poster_id` | string | The poster ID, `<instance>:<native-id>`. |
| `matched_name` | string or `null` | The recorded name the value matched, as recorded; it can be a past name. `null` when the value matched the poster ID. |
| `current_name` | string or `null` | The poster's current name; `null` when unknown. |

- **Order.** Poster ID ascending, bytewise.
- **Identical on every page** of the cursor chain.
- **No match is not an error.** When the value matches no poster,
  `matched_posters` is `[]` and the page has no results, with no error and
  exit code 0 on the CLI. This includes a deployment with no poster records,
  such as an open-mode state directory or one holding only legacy Slack
  items.
- **Absent when unused.** A page of a query without the poster filter has no
  `matched_posters` key.
- **The same for every caller.** The list depends only on poster records,
  which are [not private](#poster-records-are-not-private), never on which
  messages the caller can see. The messages returned stay limited to the
  caller's visible conversations ([Read scoping](#read-scoping)).

When a name matches several posters, pass one `poster_id` from the list as
the value to narrow the query to that poster.

```json
{
  "results": [...],
  "has_more": false,
  "more_beyond_budget": false,
  "matched_posters": [
    {"poster_id": "work:U0EXAMPLE01", "matched_name": "Example Name", "current_name": "Example Poster"},
    {"poster_id": "work:U0EXAMPLE02", "matched_name": "Example Name", "current_name": null}
  ]
}
```

(`request_id` elided.)

**Paging.** The poster filter is a fresh-query parameter: given with a cursor
it is named in the [cursor-exclusivity](#cursor-exclusivity) offender list
(`--poster` on the CLI, `poster` on MCP). The cursor carries the resolved
poster set, as an additive field within the same cursor wire version, so every
page of a chain filters by the same posters and repeats the same
`matched_posters`, even when names change mid-chain; a name lookup chain, by
contrast, re-ranks current names on every page and
[can skip or repeat a poster](#name-lookup-chains-can-skip-or-repeat-a-poster).
Everything else about paging is the
[Shared pagination contract](#shared-pagination-contract).

**Human output.** The CLI table prints one `matched posters` trailer line,
after the browse total line and before the pagination trailer. Each poster
shows how the value matched it (the matched name, or `ID`) and its current
name (`-` when unknown):

```
--- matched posters: work:U0EXAMPLE01 (matched "Example Name", current "Example Poster"), work:U0EXAMPLE02 (matched "Example Name", current -)
--- matched posters: work:U0EXAMPLE01 (matched ID, current "Example Poster")
--- matched posters: none
```

Without `--poster` the line is not printed.

**Query log.** `query_log.filters_json` records the poster filter value as
supplied, under the key `Poster`; the resolved poster set is not recorded
(see the
[operator setup guide](../operator/setup.md#8-query-log-recall_query_log)).

##### Filters on chunk envelopes

A chunk envelope groups adjacent messages, which can differ in author,
timestamp, metadata and annotations. Filters are checked against each message
on its own, never against the chunk as a whole (SR-5.2 admission rule):

- A chunk is returned only if at least one of its messages passes **every**
  active filter on its own: `--source`, `--scope`, `--after`, `--before`,
  `--author`, `--poster`, and every `--filter` pair. One message by
  `--author X` plus a different message carrying `--filter urgent` does not
  qualify the chunk.
- `matched_constituents` lists only the passing messages. The chunk's other
  messages still appear in `constituents` and `text` as context, even when they
  are by another author or poster, fall outside the `--after`/`--before`
  window, or fail a `--filter` pair.
- A chunk in which no single message passes every filter is not returned. This
  includes a chunk whose time span overlaps the `--after`/`--before` window
  when none of its messages falls inside it.

On a lexical chunk hit (lexical mode, or hybrid's lexical leg), a passing
message must also be one of the chunk's token-matching messages, unless the
fallback applies because no message contains a query token (see
[`matched_constituents` semantics](#result-envelope-shape)). Under the
fallback every message is a candidate, so any passing message qualifies the
chunk. A lexical chunk hit is therefore dropped from the lexical leg when some
of its messages contain a query token but none of those pass every filter. In
hybrid mode, the semantic leg can still return that chunk. A chunk envelope
has no `author` field. To see which messages satisfied `--author` or
`--poster`, read `matched_constituents`; to see who wrote the chunk's
messages, read [`posters`](#posters-on-result-envelopes).

Chunks that match directly on their own text or embedding are also filtered
before ranking. With `--author`, `--poster` or any `--filter` pair active,
only chunks with at least one passing message are ranked, so the
`--max-total` depth is spent on chunks that are returned. The exception is
`--after`/`--before` without `--author`, `--poster` or a `--filter` pair. The
time window then narrows these
chunks by their time span before ranking, and each message is checked after
ranking. A chunk that straddles an `--after` or `--before` bound can take a
depth slot and then be dropped by that check. So a query filtered only by
time can return fewer of these chunks than the `--max-total` depth allows.
Chunks that lie wholly inside the window are not affected, and neither are
matches on individual messages.

#### Recency bias

| Flag | Default | Notes |
|------|---------|-------|
| `--half-life-days <n>` | Disabled (0) | Positive finite number; fractional values accepted (e.g. `0.5` for a 12-hour half-life). |

When set, each result's score is multiplied by `2^(−age / half_life_days)`
where age is measured from the query's frozen reference time (captured in the
cursor at page 1).

Validation errors: zero, negative, `NaN`, `+Inf`, and `-Inf` are all rejected
with a named error. Non-numeric input is caught by the flag parser.

Silent no-ops (SR-5.3): `--half-life-days` is silently ignored when `--after`
or `--before` is supplied, or when the query has no text payload.

Per-source suggested half-lives may be documented elsewhere as advisory-only;
they are never auto-applied.

#### Intent

| Flag | Default | Notes |
|------|---------|-------|
| `--intent <question>` | Absent | Optional. The natural-language question behind the query. |

`--intent` records the underlying natural-language question the query serves. It
is diagnostics-only: the value is whitespace-trimmed and stored in
`query_log.intent`, and has no effect on ranking, filtering, or the returned
page. An empty or whitespace-only value is treated as absent and stored as SQL
NULL. `--intent` is a fresh-query flag: it is mutually exclusive with `--cursor`
and, when supplied alongside `--cursor`, is named in the offender list of the
cursor-exclusivity error (see [Cursor exclusivity](#cursor-exclusivity)).

Requiredness differs by surface: `--intent` is **optional** on the CLI, but
**required on fresh MCP `recall_query` calls** (see
[`recall_query`](#recall_query)). This deliberate parity deviation is recorded
in the [engineering best practices Surface parity
section](../architecture/engineering-best-practices.md#surface-parity).

#### Pagination

| Flag | Default | Max | Notes |
|------|---------|-----|-------|
| `--k <n>` | `25` | `1000` | Page size. Non-positive or > 1000 is rejected. |
| `--max-total <n>` | `100` | — | Cumulative cap across the cursor chain. Non-positive is rejected. |
| `--cursor <token>` | — | — | Resume token from a prior page. Exclusive with all fresh-query flags and positional text. |

See the [Shared pagination contract](#shared-pagination-contract) for cursor
semantics, conflict rules, and the has-more / final-page contract.

#### Output

| Flag | Notes |
|------|-------|
| `--json` | Emit results as JSON instead of a human table. Allowed alongside `--cursor`. |

Human table: one row per result envelope, with source, scope, matched text, and
score. When any result has [`posters`](#posters-on-result-envelopes), the
table is followed by a `--- posters by item:` block. On a browse response a
trailer line follows —
`--- showing newest N of TOTAL matching (browse is newest-first; add query text
to rank over the full history)` — surfacing the [`total_matching`](#browse-total_matching)
magnitude; the trailer is absent on ranked responses. A query with `--poster`
then prints its [`--- matched posters:`](#poster-filter) line. JSON: the shared
`*core.Page` struct — `{results, has_more, more_beyond_budget, cursor?, total_matching?, request_id?, matched_posters?}` —
byte-identical to the MCP responses. `matched_posters` is present only when
the query uses the [poster filter](#poster-filter).

`request_id` is a page-level field (not a per-result field): an RFC 4122 v4
UUID minted when a fresh query runs and echoed unchanged on every continuation
page of that cursor chain. It follows the absent-not-empty rule — the key is
present holding the id whenever the chain has one, and omitted entirely (absent
key, never an empty string) on a continuation from a pre-feature cursor that
carries no id. The final page still carries it; absence signals "no id", never
"final page". This is the canonical statement of the field's semantics; the MCP
section references it. In the human table `request_id` renders as a
footer line — `--- request_id: <uuid>` — printed last in the trailer block
(after any pagination marker), and omitted when the id is empty.

##### Query-refusal request id

When a query is refused (`503`, query path unavailable), each surface carries
the page-level `request_id` alongside the byte-identical refusal reason, placed
per the surface's shape:

- **CLI** — the reason on stderr, plus the id on a separate stderr line
  `request_id: <uuid>`.
- **MCP** — a newline-separated `request_id: <uuid>` line appended after the
  reason text in the same `TextContent` (not a second content block).

On every surface the id is omitted entirely when it is empty, leaving the
refusal payload byte-identical to the pre-id shape. A `semantic` or `hybrid`
query refused while a connector deployment's embedder is down
([Retrieval mode](#retrieval-mode)) carries the same reason bytes and
`request_id` placement on both surfaces. The
[caller refusals and config-problem refusals](#caller-refusals) of a connector
deployment never carry a `request_id` line, on either surface. Refusal reason strings and
the availability failure matrix are canonical in
[docs/operator/upgrade-and-availability.md](../operator/upgrade-and-availability.md).

#### Result envelope shape

Query results may be **singleton item envelopes** (one constituent) or **chunk
envelopes** (two or more constituents). Chunk envelopes are returned when a
chunk of adjacent messages matched the query directly (via FTS on chunk text or
KNN on chunk embeddings). Example JSON result array element for each type:

Singleton (fields `source`, `text`, `timestamp`, `scope`, `author`,
`mode`, and `topic_summary` are present on the wire but elided here for
brevity; only the fields that differ between singleton and chunk envelopes
are shown in full):

```json
{
  "score": -0.42,
  "mode": "lexical",
  "source": "slack",
  "text": "...",
  "timestamp": "2026-03-15T10:22:00Z",
  "constituents": [
    {"item_id": 17, "source_ref": "https://acme.slack.com/archives/C0123/p..."}
  ],
  "matched_constituents": [
    {"item_id": 17, "source_ref": "https://acme.slack.com/archives/C0123/p..."}
  ]
}
```

Chunk envelope (three-item chunk; FTS lexical hit — only one constituent
contained the query tokens). The `timestamp_range` field is present on
every chunk envelope and absent on singletons; it is the wire-visible
discriminator between the two envelope types:

```json
{
  "score": -1.23,
  "mode": "lexical",
  "source": "slack",
  "text": "...",
  "timestamp": "2026-03-15T10:24:00Z",
  "timestamp_range": {
    "start": "2026-03-15T10:22:00Z",
    "end":   "2026-03-15T10:24:00Z"
  },
  "constituents": [
    {"item_id": 10, "source_ref": "https://acme.slack.com/archives/C0123/p..."},
    {"item_id": 11, "source_ref": "https://acme.slack.com/archives/C0123/p..."},
    {"item_id": 12, "source_ref": "https://acme.slack.com/archives/C0123/p..."}
  ],
  "matched_constituents": [
    {"item_id": 11, "source_ref": "https://acme.slack.com/archives/C0123/p..."}
  ]
}
```

**`matched_constituents` semantics:**

- **FTS (lexical/hybrid lexical leg) chunk hit** — only the constituent items
  whose own text contains at least one of the query tokens (case-insensitive)
  are listed. Callers that count hits should iterate `matched_constituents`, not
  `constituents`, to avoid overcounting on exact-token queries. Note that the
  chunk FTS leg uses OR-token matching (a chunk surfaced by *any* query token
  qualifies), which is deliberately recall-oriented — a chunk containing only
  the token "deploy" will surface for the query "deploy failure" even if no
  item-level hit exists. Precision is protected by `matched_constituents`, which
  lists only the constituents whose text actually matched; the item FTS leg
  retains its existing (stricter) match semantics and is unaffected.
- **KNN (semantic/hybrid semantic leg) chunk hit** — all constituents are
  listed, because the chunk embedding represents the whole chunk's semantic
  meaning.
- **Singleton item envelopes** — `matched_constituents` equals `constituents`
  (one entry).

A fallback applies: if token matching finds no matching constituent text (e.g.
match occurred in normalized chunk text only), all constituents are included as
a conservative fallback.

When any filter is active, each of the chunk lists above, including the
fallback, is narrowed to the constituents that pass every filter on their own.
A chunk left with none is dropped from that leg. See
[Filters on chunk envelopes](#filters-on-chunk-envelopes), which also covers
what hybrid mode returns in that case.

##### Posters on result envelopes

Every result envelope, singleton or chunk, in every mode, can carry a
`posters` list: who wrote its messages. It has one entry per distinct author
of the envelope's constituents that is a known poster, in order of first
appearance among the constituents. Every constituent counts, matched and
context alike. Each entry:

| Field | Type | Notes |
|-------|------|-------|
| `poster_id` | string | The poster ID, `<instance>:<native-id>`. |
| `names_at_ingest` | array of string | The distinct author names recorded at ingest on this envelope's constituents by this poster, in constituent order. Never `null`; `[]` when none of them recorded a name. A rename after ingest never changes it. |
| `current_name` | string or `null` | The poster's current name; `null` when unknown. |

- **Absent without poster authors.** An envelope none of whose authors is a
  known poster has no `posters` key. Open mode has no poster records (only
  connector ingest creates them), and the authors of legacy Slack items
  (source `slack`) an older database may hold are not poster IDs, so
  open-mode output and legacy items' envelopes carry no `posters`.
- **Relation to `author`.** A singleton always carries its `author` field;
  when that author is a known poster, `posters` has one entry whose
  `poster_id` equals `author`. A chunk envelope has no `author` field, and
  `posters` is how it shows who wrote it.
- **Relation to `matched_constituents`.** `posters` covers every
  constituent, so it can name authors of context messages that did not pass
  the filters; `matched_constituents` says which messages passed.
- **Names are the names at ingest.** `names_at_ingest` shows the name each
  message was recorded under when it was ingested, which is not always the
  name in use when it was posted (see
  [Hits show the name recorded at ingest](#hits-show-the-name-recorded-at-ingest));
  `current_name` shows who that poster is now.

Chunk envelope with `posters` (other fields elided):

```json
{
  "timestamp_range": {
    "start": "2026-03-15T10:22:00Z",
    "end":   "2026-03-15T10:24:00Z"
  },
  "posters": [
    {"poster_id": "work:U0EXAMPLE01", "names_at_ingest": ["Example Name", "Example Poster"], "current_name": "Example Poster"},
    {"poster_id": "work:U0EXAMPLE02", "names_at_ingest": [], "current_name": null}
  ],
  "constituents": [
    {"item_id": 10, "source_ref": "..."},
    {"item_id": 11, "source_ref": "..."},
    {"item_id": 12, "source_ref": "..."}
  ]
}
```

In the CLI human table, a `--- posters by item:` block follows the table
rows when any result has `posters`, with one line per such result, keyed by
the row's item cell. Each poster shows its names at ingest (`-` when none)
and its current name (`-` when unknown); results without `posters` get no
line, and without any the block is not printed:

```
--- posters by item:
  10@ref: work:U0EXAMPLE01 (at ingest "Example Name", "Example Poster"; current "Example Poster")
  40: work:U0EXAMPLE02 (at ingest -; current -), work:U0EXAMPLE03 (at ingest "Other Name"; current "Other Name")
```

#### Score field convention

Every result envelope carries a `score` field. Its meaning and range differ by
retrieval mode:

| Mode | Score meaning | Range | Notes |
|------|--------------|-------|-------|
| `browse` | Always `0` | exactly `0` | Browse is timestamp-ordered; no ranking signal. |
| `lexical` | BM25 relevance, negated (`−bm25(...)`) | `(-∞, 0]` | Higher (less negative) is more relevant. Value is `0` only at the exact BM25 zero boundary. |
| `semantic` | Negated cosine distance (`−distance`) | `(-∞, 0]` | Higher (less negative) is more similar. A query that returns `"score": -0.70` is more relevant than one returning `"score": -1.20`. |
| `hybrid` | Reciprocal-rank fusion (RRF) score | `(0, 2/61 ≈ 0.033]` | Sum of `1 / (60 + rank)` over the legs where the item appears. Higher is better. Maximum is reached when an item ranks first in both legs simultaneously (`1/61 + 1/61`); in practice most items appear in only one leg, so scores cluster well below the maximum. |

These rules apply to CLI `recall query` (`--mode`) and MCP `recall_query`
(`mode`), before any recency bias. A chunk reached through individual
messages takes the maximum of their scores. In lexical and semantic modes,
its merged score is the maximum of that folded score and its direct chunk
score, when both retrieval paths find it. In hybrid mode, the direct chunk
lexical and semantic legs are RRF-fused separately from the item legs;
the chunk takes the maximum of its direct RRF score and folded item RRF
score. Raw BM25 and distance scores are never compared with RRF scores.
A score merge preserves the existing
chunk envelope's `matched_constituents` and other metadata, and emits the
chunk only once.

**Why semantic scores are negative:** vec0's KNN distance is lower-is-better.
`recall` negates it (`score = −distance`) to produce a consistent higher-is-better
ordering across all modes. The practical result: semantic scores are always `≤ 0`,
with `0` representing a perfect-match distance of zero and large negative values
representing dissimilar items.

When `--half-life-days` recency bias is active, scores for `lexical`, `semantic`,
and `hybrid` results are multiplied by `2^(−age / half_life_days)` before the
final ranking sort. Browse is excluded: it returns early before the decay stage
runs (no text payload means no score to re-weight), so its scores are always
exactly `0` regardless of `--half-life-days`. The result is still sorted
score-descending (higher-is-better) across the ranked modes.

---

### `recall annotate`

```
recall annotate [item-id | --source <s> --external-id <e>]
                --tag <t> [--tag <t> ...]
                --set <k>=<v> [--set <k>=<v> ...]
                [--json] [--state-dir <path>]
```

Attach tags and key/value entries to an existing item. At least one `--tag`
or `--set` is required.

**Admin only in connector deployments.** Bots are read-only on messages:
what a bot wants to remember belongs in [Topics](#topics) (`recall topic` and
the `recall_topic_*` tools). In a
[connector deployment](#connector-deployments), with enforcement on or off,
and under a config problem, only [admin](#admin) may annotate, declared with
`--principal-env` as in
[Admin through the CLI](../operator/setup.md#admin-through-the-cli).
Any other caller, a declared bot or human caller, no declaration or a wrong
admin secret, gets one fixed refusal on stderr, exit code 1, nothing on
stdout, and nothing written:

```
recall: admin caller required
```

The refusal never echoes the declaration, carries no `request_id` line and
writes no `invocation_log` row. Only the command-line parse runs before this
check, so every caller sees its errors: a bad item reference (both forms,
neither, a positional `item-id` that is not a positive integer, or
`--source` without `--external-id` or the reverse) and a `--set` with no
`=` or an empty key. Admin then passes [the access gate](#the-access-gate):
under a config problem admin gets the config-problem text, and otherwise
annotates any item. The remaining input checks run after the admin check and
the gate, so only admin sees them: no `--tag` and no `--set`
(`at least one --tag or --set is required`), and an empty or whitespace-only
`--tag`. In open mode every call proceeds and the caller flags are ignored.
Reading is not restricted this way: every caller that can see an item reads
and filters (`--filter`) its annotations.

#### Item reference (mutually exclusive forms)

| Form | Notes |
|------|-------|
| `[item-id]` positional | Internal item ID (positive integer). |
| `--source <s> --external-id <e>` | Source + external-ID pair. Both must be supplied together. |

The two forms are mutually exclusive; mixing them or supplying neither is a
validation error.

#### Annotation flags

| Flag | Notes |
|------|-------|
| `--tag <t>` | Bare tag. **Repeatable.** |
| `--set <k>=<v>` | Key/value entry. **Repeatable.** Split on the first `=`; value may contain `=`. Empty key is an error. |

Annotations are additive and idempotent. Re-attaching an identical tag or
`(key, value)` pair is a no-op reported in the result. Multi-valued keys are
supported: attaching the same key with a different value accumulates a second
row.

No remove operation exists on any surface (SR-1.6).

Tags become filterable immediately via `--filter <tagname>` (bare-key
predicate). No GPU work is involved; the index update is synchronous.

#### Output

| Flag | Notes |
|------|-------|
| `--json` | Emit the `AnnotateResult` as JSON. |

---

### `recall status`

```
recall status [--json] [--state-dir <path>]
              [--principal <id> | --principal-env <VAR>]
```

Report SR-8 availability of the query and ingest paths. Exits 0 whatever
the paths' states; a down path is data, not an error. Status never refuses: it
keeps working in a [connector deployment](#connector-deployments) and under a
config problem, and reports both
([Connector deployment status](#connector-deployment-status)). There, what it
shows also depends on the [declared caller](#caller-declaration)
([Caller-scoped status](#caller-scoped-status)); in open mode the
declaration is ignored. An accepted Topic owner, and admin, also see a Topic
block, in the same deployments ([Topic block](#topic-block)).

Output (table mode), in open mode with no upgrade in progress:

```
PATH    STATE            REASON
query   operational      -
ingest  not_operational  no ingest source configured
```

During an upgrade both paths read `not_operational` with the upgrade reason,
and an upgrade progress line follows the path table:

```
PATH    STATE            REASON
query   not_operational  upgrade in progress: re-embedded 42 of 1000
ingest  not_operational  upgrade in progress: re-embedded 42 of 1000
upgrade: re-embedded 42 of 1000
```

The upgrade progress line is present only when an upgrade is in progress. The
counts (`re-embedded X of Y`, here and in the reasons) reach only admin and
open mode; every other caller in a connector deployment or under a config
problem sees `upgrade: in progress` and the bare reason `upgrade in progress`,
in status and in query refusals (see
[Upgrade counts are admin-only](../operator/upgrade-and-availability.md#upgrade-counts-are-admin-only)). The line also reads
`upgrade: in progress` while the total is still 0.

In a [connector deployment](#connector-deployments) whose embedder alone is
down (the database available, no upgrade in progress), the query path reads
`not_operational` with `embedding backend unavailable`, and one more line
follows the path table, before any upgrade line:

```
query modes served: browse, lexical
```

Every caller sees it. It is absent whenever that condition does not hold, and
open-mode output never contains it
([Connector deployments: degraded query modes](../operator/upgrade-and-availability.md#connector-deployments-degraded-query-modes)).

| Flag | Notes |
|------|-------|
| `--json` | Emit the `availability.Status` struct as JSON. |
| `--principal <id>`, `--principal-env <VAR>` | Global flags: the [caller](#caller-declaration) whose view status shows in a connector deployment or under a config problem ([Caller-scoped status](#caller-scoped-status)). Ignored in open mode. |

JSON shape, during an upgrade:

```json
{
  "query":  {"state": "not_operational", "reason": "upgrade in progress: re-embedded 42 of 1000"},
  "ingest": {"state": "not_operational", "reason": "upgrade in progress: re-embedded 42 of 1000"},
  "upgrade": {"in_progress": true, "done": 42, "total": 1000}
}
```

The `upgrade` field is omitted when no upgrade is in progress. For a caller
the counts are withheld from, it carries `in_progress` alone, with no `done`
or `total` key (see
[Upgrade counts are admin-only](../operator/upgrade-and-availability.md#upgrade-counts-are-admin-only)).

`query_modes_served`, placed after `ingest`, is the JSON form of the served
modes line: an array of mode names, `["browse", "lexical"]`, present under the
same condition and omitted otherwise (see
[JSON shape](../operator/upgrade-and-availability.md#json-shape)).

When no connector instance is configured (open mode, or a connector
deployment whose `connectors.yaml` lists no instance), or a recall config
file is invalid, nothing ingests, and the ingest path reports
`not_operational` with `no ingest source configured`, on `recall status` and
`recall_status` alike. An upgrade, database, embedder or chunker reason
names the path before it; a deployment with at least one instance
configured, enabled or not, never reports it
([Reason strings](../operator/upgrade-and-availability.md#reason-strings)).

#### Connector deployment status

In a [connector deployment](#connector-deployments), or under a config
problem (an invalid `connectors.yaml` or `visibility.yaml`, a missing
`connectors.yaml` while the database holds instance data, or a pair that
breaks the cross-file rule), status adds up to five service-level elements.
In open mode none of them appears and the output is exactly as described
above. They carry no conversation, poster or member identity and no secret,
so every caller sees the same, apart from the connector request counts and
the poster IDs behind a DM-list warning, which only admin sees. Status also adds a caller block and the
conversation rows that caller may see, and for some callers a Topic block,
described in [Caller-scoped status](#caller-scoped-status). Status never writes the
disabled-mode warning on stderr; it carries it in its output.

- **Mode.** `enforced` or `disabled` in a connector deployment;
  `undetermined` under a config problem. Table: a `mode: <mode>` line after
  the path rows and any upgrade line.
- **Mode warnings.** Only in disabled mode: the fixed
  [disabled-mode warning](#disabled-mode). Table: one
  `mode warning: <warning>` line per warning after the mode line.
- **Config problem.** Under a config problem, and in a connector deployment
  without `visibility.yaml` (code `visibility_config_missing`; the mode
  stays `enforced`): the file, the kind of problem and where it is, never a
  value from the file. Table: a `config problem: <message>` line after the
  mode and any mode warning lines.
- **Admin secret.** The state of the admin secret in recall's secrets file:
  `absent`, `rejected`, `insecure` or `present`. Admin is enabled only in
  `present` (see [Caller refusals](#caller-refusals)). Never the secret, its
  length or anything derived from it. Present in every connector deployment
  and, on the CLI, under a config problem. Table: an `admin secret: <state>`
  line after the mode line and any config problem line. What each state
  means and how to fix it is in the
  [operator setup guide](../operator/setup.md#secrets-file-states).
- **Connector health.** One entry per enabled instance, sorted by name: its
  state, the line of a `malformed_source` state, its last successful
  cycle, whether it is being rate limited and, for a `kind: slack`
  instance, its thread-reply horizon (`thread_horizon`), per-cycle
  re-read window, D (`thread_reread_window`), trailing-rescan window
  (`rescan_window`) and rescan period (`rescan_period`), and its DM-list
  warning with the number of bots it concerns (`dm_list_warning`), when it
  has one.
  Every caller sees these.
  Admin also sees each instance's request counts per source method: the
  requests in the last 60 minutes and the busiest single minute among
  them, per instance and method, never per conversation; and the poster
  IDs behind each DM-list warning. Present only in
  a connector deployment with at least one enabled instance; omitted under
  a config problem and when the health cannot be read. Table: a
  `CONNECTOR` table after the mode line and before the supervisor block,
  with `-` for an absent value, followed for admin by the request table
  and the DM-list table.

In a connector deployment the ingest path is also `not_operational` when an
enabled instance is in `auth` error, when it has had no successful cycle
within 5 minutes, or when the health cannot be read; a backfilling instance
with a recent successful cycle is healthy, and so is one that is rate limited
or reports `conversation_unavailable` for one of its conversations. The exact texts are in
[Reason strings](../operator/upgrade-and-availability.md#reason-strings).

Table mode, for instance `work` stopped at a malformed line 8 for more than 5
minutes, for a caller that declares nothing:

```
PATH    STATE            REASON
query   operational      -
ingest  not_operational  connector instance "work": no successful cycle within 5 minutes (state malformed_source)
mode: enforced
admin secret: present
CONNECTOR  STATE             LINE  LAST_SUCCESSFUL_CYCLE
work       malformed_source  8     2026-10-05T20:25:01Z
caller: missing
```

The same status in JSON:

```json
{
  "query": {
    "state": "operational"
  },
  "ingest": {
    "state": "not_operational",
    "reason": "connector instance \"work\": no successful cycle within 5 minutes (state malformed_source)"
  },
  "mode": "enforced",
  "admin_secret": {
    "state": "present"
  },
  "connectors": [
    {
      "name": "work",
      "state": "malformed_source",
      "line": 8,
      "last_successful_cycle_at": "2026-10-05T20:25:01Z"
    }
  ],
  "caller": {
    "state": "missing"
  }
}
```

For a `kind: slack` instance `work` with a 30-day horizon, a 7-day re-read
window and the default rescan settings (a 7-day window every 15 minutes),
being rate limited after a recent successful cycle, the connector table gains
five columns. `THREAD_HORIZON`, `REREAD_WINDOW` and `RATE_LIMITED` appear
whenever an instance has thread windows or is rate limited; `RESCAN_WINDOW`
and `RESCAN_PERIOD`, between `REREAD_WINDOW` and `RATE_LIMITED`, appear
whenever an instance has a rescan window or period. A table of JSONL
instances only keeps the four columns above:

```
CONNECTOR  STATE         LINE  LAST_SUCCESSFUL_CYCLE  THREAD_HORIZON  REREAD_WINDOW  RESCAN_WINDOW  RESCAN_PERIOD  RATE_LIMITED
work       rate_limited  -     2026-10-05T11:59:30Z   720h0m0s        168h0m0s       168h0m0s       15m0s          true
```

and its JSON entry is:

```json
{
  "name": "work",
  "state": "rate_limited",
  "last_successful_cycle_at": "2026-10-05T11:59:30Z",
  "rate_limited": true,
  "thread_horizon": "720h0m0s",
  "thread_reread_window": "168h0m0s",
  "rescan_window": "168h0m0s",
  "rescan_period": "15m0s"
}
```

Admin's view of the same instance adds, after the connector table and before
the caller line, one row per instance and method:

```
CONNECTOR  METHOD                 REQUESTS_LAST_60_MINUTES  BUSIEST_MINUTE
work       conversations.history  64                        6
work       conversations.info     60                        2
work       conversations.members  60                        2
work       conversations.replies  18                        7
work       users.info             9                         4
```

and, in the entry, after `rescan_period`:

```json
"request_counts": [
  {"method": "conversations.history", "last_60_minutes": 64, "busiest_minute": 6},
  {"method": "conversations.info", "last_60_minutes": 60, "busiest_minute": 2},
  {"method": "conversations.members", "last_60_minutes": 60, "busiest_minute": 2},
  {"method": "conversations.replies", "last_60_minutes": 18, "busiest_minute": 7},
  {"method": "users.info", "last_60_minutes": 9, "busiest_minute": 4}
]
```

When `dm_bots_only` leaves out two bots whose DM with the token owner would
otherwise be included (`work:U0EXAMPLE04` and `work:U0EXAMPLE05`), every
caller's connector table gains a last column, the warning's bot count (`-`
for an instance without a warning). It appears only when some instance has
a warning:

```
CONNECTOR  STATE  LINE  LAST_SUCCESSFUL_CYCLE  THREAD_HORIZON  REREAD_WINDOW  RESCAN_WINDOW  RESCAN_PERIOD  RATE_LIMITED  DM_LIST_WARNING_BOTS
work       ok     -     2026-10-05T11:59:30Z   720h0m0s        168h0m0s       168h0m0s       15m0s          false         2
```

and every caller's JSON entry ends with:

```json
"dm_list_warning": {
  "bot_count": 2
}
```

Admin's view adds, after the request table, one row per instance and
excluded bot:

```
CONNECTOR  DM_LIST_EXCLUDED_POSTER
work       work:U0EXAMPLE04
work       work:U0EXAMPLE05
```

and admin's entry carries the IDs:

```json
"dm_list_warning": {
  "bot_count": 2,
  "poster_ids": ["work:U0EXAMPLE04", "work:U0EXAMPLE05"]
}
```

In disabled mode the table adds:

```
mode: disabled
mode warning: visibility enforcement is disabled (enforce: false in visibility.yaml): every caller sees everything
admin secret: present
```

and the JSON carries `"mode": "disabled"` and
`"mode_warnings": ["visibility enforcement is disabled (enforce: false in visibility.yaml): every caller sees everything"]`.

In a connector deployment without `visibility.yaml` the table adds:

```
mode: enforced
config problem: visibility config missing
admin secret: present
```

Under a config problem (here an instance named `slack`, which is reserved),
the table adds:

```
mode: undetermined
config problem: connectors config "<state-dir>/connectors.yaml" invalid: reserved instance name (key instances[0].name, line 2)
admin secret: present
```

and the JSON excerpt:

```json
"mode": "undetermined",
"config_problem": {
  "file": "<state-dir>/connectors.yaml",
  "problem": "reserved_name",
  "key": "instances[0].name",
  "line": 2,
  "message": "connectors config \"<state-dir>/connectors.yaml\" invalid: reserved instance name (key instances[0].name, line 2)"
},
"admin_secret": {
  "state": "present"
}
```

| Field | Meaning |
|-------|---------|
| `mode` | `enforced`, `disabled` or `undetermined`. Absent in open mode. `recall_status` reports the deployment `recall serve` resolved at start, so only the CLI reports `undetermined`, and only the CLI reports a `visibility.yaml` deleted while serve runs. |
| `mode_warnings` | Disabled mode only: a list holding the fixed disabled-mode warning. Absent otherwise. |
| `config_problem` | Present under a config problem, and in a connector deployment without `visibility.yaml`. |
| `config_problem.file` | Path of the file with the problem: `connectors.yaml` or `visibility.yaml`. For the cross-file rule, `connectors.yaml`. |
| `config_problem.problem` | The problem's stable code (table below). |
| `config_problem.key` | The schema key the problem is at, such as `cycle_interval`, `instances[0].name` (0-based entry index), `instances[0]` for an unknown key inside an entry, or a root key of `visibility.yaml` such as `grants`. Absent when no key applies. |
| `config_problem.line` | 1-based line in the file. Absent when none applies or is known (for the cross-file rule, when `cycle_interval` is unset). |
| `config_problem.instance` | Name-permanence problems only: the instance that holds data but has no entry. The name comes from the database, not the file. |
| `config_problem.pair_file` | Cross-file rule only: the path of `visibility.yaml`. |
| `config_problem.pair_key` | Cross-file rule only: `membership_max_age`. |
| `config_problem.pair_line` | Cross-file rule only: the 1-based line of `membership_max_age`. Absent when the key is unset. |
| `config_problem.message` | The one-line problem text: the same text `recall serve`'s startup refusal and the query and membership-read refusals show (`visibility config missing` for that condition); an annotate shows a config-file problem's text to admin only. |
| `admin_secret` | Present in a connector deployment and under a config problem; absent in open mode. |
| `admin_secret.state` | `absent`, `rejected`, `insecure` or `present`. The CLI reads the secrets file on every invocation; `recall_status` reports what `recall serve` read at start. |
| `connectors` | Present only in a connector deployment with an enabled instance whose health could be read. Followed only by `caller`, `conversations` and `topics` ([Caller-scoped status](#caller-scoped-status)). |
| `connectors[].name` | The instance name. |
| `connectors[].state` | `ok`, `backfilling`, or an error class: `auth`, `rate_limited`, `conversation_unavailable`, `source_unavailable`, `malformed_source` or `internal`. Absent until the instance's first cycle finishes, or its first rate limit. `auth`: the source refused the instance's credentials; the instance stops reading and retries at most every 5 minutes, recovering on its own once the credentials are fixed ([Connector health and backfilling](../operator/upgrade-and-availability.md#connector-health-and-backfilling)). `conversation_unavailable`: a configured conversation could not be read; the others are read and the cycle still succeeds. While any of the instance's conversations is backfilling, `backfilling` is shown instead of `conversation_unavailable` or `rate_limited`; only a failure of the whole instance (such as `auth`) outranks it. |
| `connectors[].line` | For `malformed_source` only: the 1-based line of the bad record. |
| `connectors[].last_successful_cycle_at` | End of the last successful cycle, UTC, to the second. Absent when no cycle has succeeded. |
| `connectors[].rate_limited` | `true` while the instance is being rate limited: from the first rate limit a cycle meets, shown at once while the instance waits it out, until a cycle meets none. Shown whatever `state` is, since `backfilling`, `conversation_unavailable` or another error class outranks `rate_limited` there. Absent when not rate limited. Table: `RATE_LIMITED`, `true` or `false`. |
| `connectors[].thread_horizon` | `kind: slack` only: the configured `thread_horizon`, as a Go duration (`720h0m0s` for 30 days): thread state is kept only for roots newer than it, and replies to threads older than it are not tracked ([Privacy and limits](#replies-to-old-threads-are-not-tracked)). Table: `THREAD_HORIZON`. |
| `connectors[].thread_reread_window` | `kind: slack` only: the configured `thread_reread_window` (D), the newest stretch of history each cycle re-reads for thread activity, as a Go duration. Equal to `thread_horizon` by default; when it is shorter, see [Replies to threads older than D](#replies-to-threads-older-than-d). Table: `REREAD_WINDOW`. |
| `connectors[].rescan_window` | For an instance that runs a trailing rescan (`kind: slack`): the configured `rescan_window`, as a Go duration (`168h0m0s` for the 7-day default). How far back the rescan re-reads messages and thread replies for source edits and deletes ([Edits and deletes older than the rescan window](#edits-and-deletes-older-than-the-rescan-window)). Absent for a `kind: jsonl` instance. Table: `RESCAN_WINDOW`, `-` for an instance without one, a column present only when some instance has a rescan window or period. |
| `connectors[].rescan_period` | For an instance that runs a trailing rescan (`kind: slack`): the configured `rescan_period`, how often each conversation is rescanned, as a Go duration (`15m0s` by default). An edit or delete inside the window shows within about this period plus one `cycle_interval` ([Edits and deletes older than the rescan window](#edits-and-deletes-older-than-the-rescan-window)). Absent for a `kind: jsonl` instance. Table: `RESCAN_PERIOD`, under the same rule as `RESCAN_WINDOW`. |
| `connectors[].request_counts` | Admin only: one entry per source method the instance called in the last 60 minutes (the current UTC minute and the 59 before it), ordered by method. Never per conversation. Absent for every other caller, and when the instance sent no request in the window. The counts are recorded at the end of each cycle, so during a cycle they do not yet include that cycle's requests. Table: the `CONNECTOR METHOD REQUESTS_LAST_60_MINUTES BUSIEST_MINUTE` table. |
| `connectors[].request_counts[].method` | The source method, for `kind: slack` the Web API method. |
| `connectors[].request_counts[].last_60_minutes` | The method's requests in the window, every request counted whatever its answer. |
| `connectors[].request_counts[].busiest_minute` | The largest number of the method's requests in any single minute of the window. |
| `connectors[].dm_list_warning` | The DM-list warning: `dm_bots_only` leaves out bots whose DM with the token owner would otherwise be included (each is in an allowlisted channel or on `dm_bots_add`, and its bot flag is true). Every caller sees it, refused and undeclared callers and disabled mode included. A bot in no allowlisted channel and on no list never counts. Absent when no bot is left out, including when `dm_bots_only` is unset or `dm_include` is `false`. It is the instance's last successful DM listing's: a cycle whose listing fails keeps it, so it survives a restart. Table: `DM_LIST_WARNING_BOTS`, the count or `-`, a column present only when some instance has a warning. |
| `connectors[].dm_list_warning.bot_count` | The number of bots left out, at least 1. Every caller sees it. |
| `connectors[].dm_list_warning.poster_ids` | Admin only: the left-out bots' poster IDs, ascending. Absent for every other caller, disabled mode included, because naming them would reveal that those DMs exist. Table: the `CONNECTOR DM_LIST_EXCLUDED_POSTER` table, after the request table. |

| `problem` code | Problem text in `message` |
|----------------|---------------------------|
| `file_unreadable` | `file unreadable` |
| `unparsable` | `not parsable as YAML` |
| `unknown_key` | `unknown key` |
| `wrong_type` | `value of the wrong type` |
| `empty_value` | `empty value` |
| `required_key_missing` | `required key missing or empty` |
| `unknown_kind` | `unknown instance kind` |
| `path_not_absolute` | `path not absolute` |
| `malformed_name` | `malformed instance name` |
| `reserved_name` | `reserved instance name` |
| `duplicate_name` | `duplicate instance name` |
| `malformed_duration` | `malformed duration` |
| `non_positive_duration` | `duration not positive` |
| `cycle_below_minimum` | `cycle_interval below 1s` |
| `budget_not_below_cycle` | `backfill_budget not less than cycle_interval` |
| `cycle_not_below_membership_max_age` | `cycle_interval not less than membership_max_age` (the cross-file rule; the full text names both files and both keys) |
| `missing_with_instance_data` | `file missing while the database holds instance data` |
| `instance_omitted` | `no entry for an instance that holds instance data` |
| `malformed_channel_id` | `malformed conversation ID` (a `channels` entry of a `kind: slack` instance) |
| `malformed_user_id` | `malformed user ID` (a `dm_bots_add` or `dm_bots_only` entry of a `kind: slack` instance) |
| `malformed_token_key` | `token_key not a valid secrets-file key name` |
| `token_key_is_admin_key` | `token_key names the admin secret's key` |
| `reread_window_over_horizon` | `thread_reread_window longer than thread_horizon` |
| `malformed_poster_id` | `malformed poster ID` (`visibility.yaml`) |
| `malformed_conversation_ref` | `malformed conversation reference` (`visibility.yaml`) |
| `visibility_config_missing` | `visibility config missing` (the whole message; not an invalid config, the mode stays `enforced`) |

The codes `visibility.yaml` shares with `connectors.yaml` (`file_unreadable`,
`unparsable`, `unknown_key`, `wrong_type`, `empty_value`,
`malformed_duration`, `non_positive_duration`) carry the same texts there,
in `visibility config "<path>" invalid: <problem>`. The cross-file message
is:

```
connectors config "<path>" and visibility config "<path>" invalid together: cycle_interval not less than membership_max_age (connectors.yaml key cycle_interval, line <n>; visibility.yaml key membership_max_age, line <n>)
```

with each `, line <n>` left out when that key is unset.

A configuration with several problems reports one: `connectors.yaml` first,
then `visibility.yaml`, then the pair. The schemas are in the operator setup
guide: [`connectors.yaml`](../operator/setup.md#3a-connectorsyaml-and-the-jsonl-format)
and [`visibility.yaml`](../operator/setup.md#3d-visibilityyaml).

#### Caller-scoped status

In a [connector deployment](#connector-deployments), and under a config
problem, what status shows depends on the
[declared caller](#caller-declaration): the `--principal` or
`--principal-env` flag on the CLI, the `X-Recall-Principal` header on MCP.
Every caller sees the service-level health: the path states and reasons,
any [`query_modes_served`](#recall-status) element, whether an upgrade is
in progress, the
[supervisor block](#supervisor-block), and the five elements of
[Connector deployment status](#connector-deployment-status). Status then
adds a caller block for every caller, conversation rows for some, and a
[Topic block](#topic-block) for some:

| Caller | Caller block (`caller.state`) | Conversation rows | Topic block | Admin-only fields |
|--------|-------------------------------|-------------------|-------------|-------------------|
| Declares nothing | `missing` | None | None | Withheld |
| Declares anything that is not admin or an accepted caller | `not_recognized` | None | None | Withheld |
| An [accepted caller](#the-access-gate) | `accepted`, with its poster ID, current name and visible-conversation count | One per conversation it can see | Its own figures (owner shape), except under a config problem | Withheld |
| [Admin](#admin) | `admin` | Every row, also under a config problem | Totals across every owner (admin shape), also under a config problem | Shown: `lag`, the [upgrade counts](../operator/upgrade-and-availability.md#upgrade-counts-are-admin-only) and each connector instance's `request_counts` and `dm_list_warning.poster_ids` |

- **Refused or undeclared callers see service-level health only**, with no
  Topic block; the one exception is an accepted Topic owner in a deployment
  without `visibility.yaml`, which also gets its owner figures
  ([Topic block](#topic-block)). A
  declaration reads `not_recognized` when it is not an accepted caller
  (step 5 of [The access gate](#the-access-gate)), when `visibility.yaml`
  is missing, and under a config problem. A wrong admin secret reads
  `not_recognized`, byte-identical to an unknown poster ID; status names no
  cause.
- **Disabled mode** (`enforce: false`): every caller that is not admin,
  declared or not, sees every row, with the columns an accepted caller
  sees. Its caller block reports what its declaration would be with
  enforcement on: `missing`, `not_recognized`, or `accepted` with the
  number of rows shown. Enforcement does not change the Topic block.
- **Open mode:** status ignores the declaration and adds no caller block,
  no row and no Topic block. Open-mode status is unchanged apart from the
  [supervisor block](#supervisor-block).
- **Status always answers.** It exits 0 for every caller and never refuses
  on identity or configuration; the caller decides only what it shows.

The CLI table prints the caller block after the connector table and before
the supervisor block: `caller: <state>`, for an accepted caller followed by
`, poster <poster-id>, name <name>, visible conversations <n>` (`-` for a
poster with no current name), and then `caller warning: <warning>` when the
block carries the warning. The conversation table follows: one row per
conversation, with `-` for an absent value, times in RFC 3339 and ages as
whole seconds (`120s`). `LAST_SNAPSHOT` is the last successful snapshot.
The `LAG` column appears only for admin. A caller with a Topic block gets one
more line after the conversation rows and before the supervisor block
([Topic block](#topic-block)).

For accepted caller `work:U0EXAMPLE01`, a member of three conversations, one
of them still backfilling, and owner of two Topics, the table adds after the
connector table:

```
caller: accepted, poster work:U0EXAMPLE01, name Example Bot, visible conversations 3
CONVERSATION      NAME             KIND             SNAPSHOT  SNAPSHOT_ERROR  COMPLETE  LAST_SNAPSHOT         SNAPSHOT_AGE  BACKFILL     LAST_SYNC             ERROR  FETCHED  STORED
work:C0EXAMPLE01  example-channel  public_channel   ok        -               true      2026-10-05T11:58:00Z  120s          complete     2026-10-05T11:59:30Z  -      120      120
work:C0EXAMPLE02  example-private  private_channel  ok        -               true      2026-10-05T11:58:00Z  120s          in_progress  -                     -      0        0
work:C0EXAMPLE03  -                dm               ok        -               true      2026-10-05T11:58:00Z  120s          complete     2026-10-05T11:59:30Z  -      14       14
topics: 2 Topics, 5 values, 321 bytes; not yet searchable 5; awaiting re-embedding 0
```

The same status in JSON:

```json
{
  "query": {
    "state": "operational"
  },
  "ingest": {
    "state": "operational"
  },
  "mode": "enforced",
  "admin_secret": {
    "state": "present"
  },
  "connectors": [
    {
      "name": "work",
      "state": "backfilling",
      "last_successful_cycle_at": "2026-10-05T11:59:30Z"
    }
  ],
  "caller": {
    "state": "accepted",
    "poster_id": "work:U0EXAMPLE01",
    "name": "Example Bot",
    "visible_conversations": 3
  },
  "conversations": [
    {
      "ref": "work:C0EXAMPLE01",
      "name": "example-channel",
      "kind": "public_channel",
      "snapshot": {
        "result": "ok",
        "error_class": null,
        "last_attempt_at": "2026-10-05T11:58:00Z",
        "last_successful_at": "2026-10-05T11:58:00Z",
        "complete": true,
        "age_seconds": 120
      },
      "backfill": "complete",
      "last_sync_at": "2026-10-05T11:59:30Z",
      "error_class": null,
      "fetched_count": 120,
      "stored_count": 120
    },
    {
      "ref": "work:C0EXAMPLE02",
      "name": "example-private",
      "kind": "private_channel",
      "snapshot": {
        "result": "ok",
        "error_class": null,
        "last_attempt_at": "2026-10-05T11:58:00Z",
        "last_successful_at": "2026-10-05T11:58:00Z",
        "complete": true,
        "age_seconds": 120
      },
      "backfill": "in_progress",
      "last_sync_at": null,
      "error_class": null,
      "fetched_count": 0,
      "stored_count": 0
    },
    {
      "ref": "work:C0EXAMPLE03",
      "name": null,
      "kind": "dm",
      "snapshot": {
        "result": "ok",
        "error_class": null,
        "last_attempt_at": "2026-10-05T11:58:00Z",
        "last_successful_at": "2026-10-05T11:58:00Z",
        "complete": true,
        "age_seconds": 120
      },
      "backfill": "complete",
      "last_sync_at": "2026-10-05T11:59:30Z",
      "error_class": null,
      "fetched_count": 14,
      "stored_count": 14
    }
  ],
  "topics": {
    "topics_used": 2,
    "values_used": 5,
    "bytes_used": 321,
    "not_yet_searchable": 5,
    "awaiting_reembed": 0
  }
}
```

An accepted caller that can see no conversation gets no rows and the
warning:

```
caller: accepted, poster work:U0EXAMPLE04, name -, visible conversations 0
caller warning: this caller sees no conversation
```

```json
"caller": {
  "state": "accepted",
  "poster_id": "work:U0EXAMPLE04",
  "name": null,
  "visible_conversations": 0,
  "warning": "this caller sees no conversation"
}
```

Admin's view of the same deployment differs in its caller block, in having a
row for every included conversation, each with `lag`, and in its Topic block.
Fragments of admin's JSON: the caller block, then the end of the
`work:C0EXAMPLE01` and `work:C0EXAMPLE02` rows, then the Topic block:

```json
"caller": {
  "state": "admin"
}
```

```json
"fetched_count": 120,
"stored_count": 120,
"lag": 95
```

```json
"fetched_count": 0,
"stored_count": 0,
"lag": null
```

```json
"topics": {
  "pending": 12,
  "failed": 0,
  "awaiting_reembed": 0
}
```

Its table line, after admin's conversation rows:

```
topics: pending 12, failed 0, awaiting re-embedding 0
```

| Field | Meaning |
|-------|---------|
| `caller` | Present in a connector deployment and under a config problem; absent in open mode. |
| `caller.state` | `missing`, `not_recognized`, `accepted` or `admin`. |
| `caller.poster_id` | Accepted callers only: the poster ID, from recall's poster record, never the declared value. |
| `caller.name` | Accepted callers only: the poster's current name; `null` when it has none. |
| `caller.visible_conversations` | Accepted callers only: the number of conversation rows shown. |
| `caller.warning` | Accepted callers with no row only: `this caller sees no conversation`. Absent otherwise. |
| `conversations` | The rows the caller may see, sorted bytewise by `ref`. Absent when there are none. |
| `conversations[].ref` | The conversation reference, `<instance>:<native-conversation-id>`. |
| `conversations[].name` | Its current name; `null` when unknown. |
| `conversations[].kind` | `public_channel`, `private_channel`, `dm` or `group_dm`. |
| `conversations[].snapshot.result` | The last membership snapshot attempt: `never` (none made), `ok` or `failed`. |
| `conversations[].snapshot.error_class` | A failed attempt's error class; `null` otherwise. |
| `conversations[].snapshot.last_attempt_at` | The last attempt's time; `null` when none was made. |
| `conversations[].snapshot.last_successful_at` | The last successful snapshot's time; `null` when none succeeded. |
| `conversations[].snapshot.complete` | Whether the last successful snapshot was complete; `null` when none succeeded. |
| `conversations[].snapshot.age_seconds` | Seconds since the last successful snapshot; `null` when none succeeded. |
| `conversations[].backfill` | `in_progress` (including before the first sync) or `complete`. |
| `conversations[].last_sync_at` | The last successful sync; `null` when the conversation never synced. |
| `conversations[].error_class` | The error class of the conversation's last failed sync; `null` when its last sync step did not fail. |
| `conversations[].fetched_count` | Distinct messages fetched from the source and not since seen deleted. |
| `conversations[].stored_count` | Items stored for the conversation. Once backfill is complete it equals `fetched_count` unless something was lost. |
| `conversations[].lag` | Admin only: seconds from the conversation's newest stored item's timestamp to the status call, never capped; `null` when nothing is stored. Absent for every other caller. |
| `topics` | The [Topic block](#topic-block): an owner's figures or admin's totals. Absent in open mode, for every caller the Topic classification refuses, and when its read fails. |

- **Which conversations have rows.** Only conversations a connector
  instance currently includes, sorted bytewise by reference. A grant for a
  conversation that is not included adds no row and no count.
- **Every key but `lag` is on every row**, with `null` for an unknown or
  absent value. Times are UTC, to the second.
- **The same rows on both surfaces.** Rows are read from durable state that
  `recall serve` writes, on every call, so `recall status` and
  `recall_status` report the same rows for the same state directory, also
  while serve is down. `recall_status` resolves the caller against serve's
  start-time `visibility.yaml` and admin secret, the CLI against the files
  at that invocation.

#### Topic block

The `topics` block shows Topic figures. It follows the Topic classification
of the declaration ([Owners](#owners)), not the caller block, so the two are
independent:

- **An accepted Topic owner** sees its own figures, over its own Topics only.
  A bot never sees another bot's figure, or any total.
- **Admin** sees totals across every owner's values, in a connector
  deployment and under a config problem, and no figure of one owner can be
  told from another's.
- **No block** for open mode, for a caller that declares nothing, and for a
  declaration the classification refuses: a wrong admin secret, an unknown
  poster ID, and any non-admin caller under a config problem. Open-mode
  status is byte-identical to a status without Topics.
- **A connector deployment without `visibility.yaml`:** the message gate
  refuses every caller but admin there, so an owner's `caller.state` reads
  `not_recognized`, yet Topic calls still accept that owner, and its `topics`
  block is present beside the `not_recognized` caller block. For example,
  `work:U0EXAMPLE01` gets `caller: not_recognized` and then its `topics:`
  line.
- **Disabled mode** (`enforce: false`) changes nothing: an accepted owner
  and admin get a block, every other caller none.

The owner block:

| Key | Meaning |
|-----|---------|
| `topics_used`, `values_used`, `bytes_used` | The caller's Topic usage, as [`recall topic usage`](#recall-topic-usage) reports it, without the limits. |
| `not_yet_searchable` | The caller's live values with no recorded vector from the current Topic model (the incoming model during a message upgrade), whether or not they failed. |
| `awaiting_reembed` | The caller's live, nonfailed values that have a current-model embedding made before a Topic key change and await a new one. |

Admin's block:

| Key | Meaning |
|-----|---------|
| `pending` | Live values, across every owner, with no recorded vector from the current Topic model that have not failed and are outside the upgrade backlog. |
| `failed` | Values, across every owner, in the failed state. |
| `awaiting_reembed` | Values, across every owner, awaiting re-embedding after a Topic key change: the sum of every owner's `awaiting_reembed`. |
| `reembed_phase` | Admin-only progress during the [Topic re-embed phase](../operator/upgrade-and-availability.md#during-the-topic-re-embed-phase), with a current Topic model recorded. Absent during the message upgrade, outside the phase and for every owner. |
| `reembed_phase.re_embedded` | Live upgrade-backlog values with a recorded current-model vector that have not failed. |
| `reembed_phase.awaiting` | Live upgrade-backlog values without a recorded current-model vector that have not failed. |

See [Topics during a model upgrade](../operator/upgrade-and-availability.md#topics-during-a-model-upgrade)
for availability and search behavior on both surfaces.

- **The states exclude each other.** A value is in at most one of
  `pending`, `failed` and `awaiting_reembed`, and an owner's
  `not_yet_searchable` and `awaiting_reembed` never share a value. Each
  figure is counted from value rows. A re-embedding that keeps failing
  counts only in `failed`, retaining its previous vector.
- **Phase progress partitions the backlog.** Every live backlog value counts
  exactly once in `reembed_phase.re_embedded`, `reembed_phase.awaiting` or
  `failed`; failure takes precedence even with a current-model vector.
  Backlog values never count as `pending`. A nonfailed backlog value whose
  current-model vector was made before a key change counts in both
  `reembed_phase.re_embedded` and `awaiting_reembed`, never in the other
  phase figure or in `pending` or `failed`.
- **Background progress.** With a resolved embedder, serve drains new and
  pending values and key-change re-embedding; failed values retry after their
  durable backoff. A failed value with a recorded current-model vector remains searchable and does not
  count in `not_yet_searchable`. See
  [How Topics share the embedder](../operator/setup.md#how-topics-share-the-embedder).
- **Only live values count.** A value staged by a write that has not
  published, a value removed but not yet purged, and a collapsed value are
  never counted. Usage is the counters that visible commits keep, so a
  figure moves when a write publishes.
- **No limit and no name.** No figure is a Topic key, alias, value or limit,
  and status never reads `topics.yaml`; the limits are in
  [`topics.yaml`](../operator/setup.md#3g-topicsyaml) and in
  [`recall topic usage`](#recall-topic-usage).
- **The block is omitted, never partial,** when the Topic read fails, panics
  or does not finish within the probe timeout; status still answers and
  every other element is unaffected
  ([Status is always responsive](../operator/upgrade-and-availability.md#status-is-always-responsive)).
- **Both surfaces.** `recall_status` returns an equal block for the same
  state. Over MCP the caller comes from the `X-Recall-Principal` header.

The CLI prints one line after the conversation rows and before the
supervisor block: an owner's
`topics: <n> Topics, <n> values, <n> bytes; not yet searchable <n>; awaiting re-embedding <n>`,
admin's `topics: pending <n>, failed <n>, awaiting re-embedding <n>`, in plain
decimals. When admin's block carries `reembed_phase`, the line
`topic re-embed phase: re-embedded <n>, awaiting <n>` follows the admin
`topics:` line directly, before the supervisor block. Both figures print
even when zero. The phase line is absent whenever the object is; the
`topics:` line is absent whenever the block is. For owner
`work:U0EXAMPLE01` without `visibility.yaml`:

```
caller: not_recognized
topics: 2 Topics, 5 values, 321 bytes; not yet searchable 5; awaiting re-embedding 0
```

```json
"caller": {
  "state": "not_recognized"
},
"topics": {
  "topics_used": 2,
  "values_used": 5,
  "bytes_used": 321,
  "not_yet_searchable": 5,
  "awaiting_reembed": 0
}
```

For admin during the Topic re-embed phase, with illustrative counts:

```
topics: pending 2, failed 1, awaiting re-embedding 0
topic re-embed phase: re-embedded 3, awaiting 4
```

The matching JSON fragment, also returned by `recall_status`:

```json
"topics": {
  "pending": 2,
  "failed": 1,
  "awaiting_reembed": 0,
  "reembed_phase": {
    "re_embedded": 3,
    "awaiting": 4
  }
}
```

#### Supervisor block

When a [supervisor](#recall-supervise-cli-only) has written its state to the
queried state directory (`supervisor/state.json`), status adds a supervisor
block. When it has not, the block is absent and the output is exactly the
output described above, in both modes. One-shot `recall status` reads the
block straight from the state directory, so it shows the block even when
`recall serve` is down.

Table mode prints the block after everything else: a verdict line, then one
row per child when children are recorded. For example, with serve exited and
waiting to be relaunched:

```
PATH    STATE            REASON
query   operational      -
ingest  not_operational  no ingest source configured
supervisor: running, last heartbeat 2026-10-03T12:00:00Z
CHILD  STATE    RESTARTS_LAST_HOUR  LAST_EXIT                              DETAIL
serve  backoff  3                   exit status 1 at 2026-10-03T11:59:55Z  backoff 8s, next attempt at 2026-10-03T12:00:03Z
```

- The verdict line is `supervisor: <heartbeat>`, followed by
  `, last heartbeat <time>` when a beat is recorded and `, stopped at <time>`
  when a clean stop is recorded. An `unreadable` block prints only
  `supervisor: unreadable`.
- `LAST_EXIT` is the recorded exit description followed by ` at <time>`, or
  `-` when the child has not exited.
- `DETAIL` joins with `; `, in this order, the child's reason, serve's
  degraded start (`started degraded, not ready: <sidecar>[, <sidecar>]`),
  the embedder's device (`device <uuid> (GPU <i>[, MIG device <j>])`, the
  MIG part only for a MIG device) and its pending relaunch
  (`backoff <delay>, next attempt at <time>`); `-` when it has none of
  them.
- Times are RFC 3339 in the zone the supervisor recorded them in. The table
  prints whole seconds; the JSON carries each time at its full recorded
  precision (the supervisor records sub-second times), e.g.
  `2026-10-03T12:00:00.123456789Z`.

JSON shape (`--json`) for the same status:

```json
{
  "query": {
    "state": "operational"
  },
  "ingest": {
    "state": "not_operational",
    "reason": "no ingest source configured"
  },
  "supervisor": {
    "heartbeat": "running",
    "last_heartbeat_at": "2026-10-03T12:00:00Z",
    "children": [
      {
        "name": "serve",
        "state": "backoff",
        "restarts_last_hour": 3,
        "last_exit": {
          "at": "2026-10-03T11:59:55Z",
          "code": 1,
          "description": "exit status 1"
        },
        "backoff": {
          "delay": "8s",
          "next_attempt": "2026-10-03T12:00:03Z"
        }
      }
    ]
  }
}
```

With every child recorded, rows are sorted by name. For example, with the
chunker on the CPU, the embedder's port held by another program and serve
launched without it:

```
supervisor: running, last heartbeat 2026-10-03T12:00:00Z
CHILD     STATE          RESTARTS_LAST_HOUR  LAST_EXIT  DETAIL
chunker   running        0                   -          cpu
embedder  port_conflict  0                   -          port 8080 is held by a process this supervisor did not start; backoff 8s, next attempt at 2026-10-03T12:00:03Z
serve     running        0                   -          started degraded, not ready: embedder
```

The same children in JSON:

```json
"children": [
  {
    "name": "chunker",
    "state": "running",
    "restarts_last_hour": 0,
    "device_mode": "cpu"
  },
  {
    "name": "embedder",
    "state": "port_conflict",
    "reason": "port 8080 is held by a process this supervisor did not start",
    "restarts_last_hour": 0,
    "backoff": {
      "delay": "8s",
      "next_attempt": "2026-10-03T12:00:03Z"
    }
  },
  {
    "name": "serve",
    "state": "running",
    "restarts_last_hour": 0,
    "started_degraded": true,
    "missing_sidecars": ["embedder"]
  }
]
```

With every child running, the chunker on the CPU and the embedder launched
on the first MIG device of GPU 0:

```
supervisor: running, last heartbeat 2026-10-03T12:00:00Z
CHILD     STATE    RESTARTS_LAST_HOUR  LAST_EXIT  DETAIL
chunker   running  0                   -          cpu
embedder  running  0                   -          device MIG-<uuid> (GPU 0, MIG device 0)
serve     running  0                   -          -
```

The embedder's entry in JSON:

```json
{
  "name": "embedder",
  "state": "running",
  "restarts_last_hour": 0,
  "device": {
    "uuid": "MIG-<uuid>",
    "gpu_index": 0,
    "mig_device_index": 0
  }
}
```

A chunker launched in a GPU mode shows its device in the same form as the
embedder's, without the mode: on the second MIG device of GPU 0 in
`dedicated` mode its `DETAIL` is `device MIG-<uuid> (GPU 0, MIG device 1)`,
and its entry in JSON is:

```json
{
  "name": "chunker",
  "state": "running",
  "restarts_last_hour": 0,
  "device_mode": "dedicated",
  "device": {
    "uuid": "MIG-<uuid>",
    "gpu_index": 0,
    "mig_device_index": 1
  }
}
```

An unreadable state carries the verdict alone:

```json
"supervisor": {
  "heartbeat": "unreadable"
}
```

| Field | Meaning |
|-------|---------|
| `heartbeat` | The supervisor's liveness verdict, taken when status runs. `running`: no clean stop is recorded and the last beat is no older than the staleness recorded with it (`heartbeat_staleness`). `not_running`: the supervisor recorded a clean stop, the state records no beat, or its last beat is older than that staleness (a supervisor that died without stopping). `unreadable`: a state file exists but is corrupt, unreadable, of another schema version, or its read timed out or faulted; liveness is unknown. |
| `last_heartbeat_at` | Time of the last recorded beat. Absent when `unreadable` or no beat is recorded. |
| `stopped_at` | Time the supervisor recorded a clean stop. Absent unless one is recorded. |
| `children` | One entry per supervised child, sorted by `name`. Absent when `unreadable` or no child is recorded. |
| `children[].name` | The child's name: `serve`, `embedder` or `chunker`. |
| `children[].state` | `waiting` (launched or adopted, not yet ready), `running` (ready), `backoff` (exited, relaunch pending), `not_started` (not launched; see `reason`), `stopped` (stopped on purpose; not relaunched until the next start or restart), or `port_conflict` (a sidecar whose port a process the supervisor did not start holds; the sidecar is not launched and the holder is never signalled; never serve). |
| `children[].reason` | Why the child is in its state. For `not_started`: `supervisor starting`, `launch failed`, `waiting for the sidecars to become ready` (serve held until both sidecars are ready or `readiness_bound` expires), or, when no device can be used (see [device selection](../architecture/supervisor.md#16-sidecar-children)), for the embedder and for a chunker in the `dedicated` or `shared` device mode: `embedder.device is not listed by nvidia-smi -L`, `nvidia-smi -L lists no GPU or MIG device`, `nvidia-smi -L could not be run` or `nvidia-smi -L output is not in the recognised format`; for a chunker in the `dedicated` mode also `chunker.device is not listed by nvidia-smi -L`, `chunker.device overlaps the embedder's device` or `nvidia-smi -L lists no GPU or MIG device besides the embedder's`. For `port_conflict`: `port <n> is held by a process this supervisor did not start`. Omitted when empty. |
| `children[].restarts_last_hour` | Relaunches in the trailing hour, as counted by the supervisor. Always present. |
| `children[].last_exit` | How the child's last process ended: `at`, then `code` (exit code) or `signal` (signal name), and `description`. Neither `code` nor `signal` is set when the exit status is unknown (an adopted child). Absent when the child has not exited. |
| `children[].backoff` | The pending relaunch while the child is in `backoff`, or the next launch attempt while a sidecar launch is held back (`port_conflict`, or `not_started` with a hold-back reason): `delay` (Go duration string) and `next_attempt`. Absent otherwise. |
| `children[].started_degraded` | serve only: `true` when serve's current process was launched before both sidecars were ready (`readiness_bound` expired first, or serve was relaunched while a sidecar was down). Absent otherwise. |
| `children[].missing_sidecars` | serve only: the sidecars not ready at that launch, in start order (`embedder`, `chunker`). Absent unless `started_degraded`. |
| `children[].device_mode` | chunker only: the `chunker.device_mode` its current process was launched in, `cpu`, `dedicated` or `shared`. The table shows `cpu` in `DETAIL`; for the GPU modes it shows the device instead. Absent while no chunker process is recorded (not yet launched, held back, in `backoff` or `stopped`), and for a chunker process adopted from a launch that recorded no mode, until it is relaunched; kept when the process is adopted. |
| `children[].device` | embedder, and chunker in the `dedicated` or `shared` device mode: the device its current process was launched on, chosen from `nvidia-smi -L` at that launch. `uuid` is the device's UUID as listed (`GPU-<uuid>` or `MIG-<uuid>`), `gpu_index` the index of its GPU, and `mig_device_index` the MIG device's index on that GPU, present only for a MIG device. Absent for a chunker in `cpu` mode and while no such process is recorded (not yet launched, held back, in `backoff` or `stopped`); kept when the process is adopted. |

Apart from the verdict, every field is copied from the recorded state; status
computes no ages or counts. The block never changes the `query` and `ingest`
states, and status still exits 0 whatever the supervisor state is.

---

### `recall poster list`

```
recall poster list [--bot | --bot=false] [--source <instance>] [--include-gone=false]
                   [--k <n>] [--max-total <n>] [--cursor <token>]
                   [--json] [--state-dir <path>]
```

List [poster records](#poster-records), sorted by poster ID ascending
(bytewise). Filters, ordering and what a chain guarantees are in
[Poster list semantics](#poster-list-semantics). Poster records are not
private, and every caller gets the same list (see
[Privacy and limits](#privacy-and-limits)).

#### Flags

Each flag is the CLI form of one [`recall_poster_list`](#recall_poster_list)
parameter.

| Flag | MCP parameter | Default | Notes |
|------|---------------|---------|-------|
| `--bot` | `bot` | Absent: no bot filter | `--bot` keeps posters flagged as bots; `--bot=false` keeps posters flagged as non-bots. A poster whose flag is unknown matches neither. |
| `--source <name>` | `source` | Absent: no filter | Keeps posters of one connector instance. An instance name, never a kind. Must not be empty. |
| `--include-gone` | `include_gone` | `true` | `--include-gone=false` drops posters known to be gone. |
| `--k <n>` | `k` | `25` | Page size, max `1000`. |
| `--max-total <n>` | `max_total` | `100` | Delivery budget across the cursor chain. |
| `--cursor <token>` | `cursor` | — | Resume token from a prior poster-list page. Exclusive with every flag above (see [Cursor exclusivity](#cursor-exclusivity)); resumes only a poster list (see [Cursor binding](#cursor-binding)). |
| `--json` | — | Off | Emit the page as JSON instead of a table. CLI rendering only; allowed alongside `--cursor`. |
| `--state-dir <path>` | — | See operator setup guide | Global flag; allowed alongside `--cursor`. |
| `--principal <id>`, `--principal-env <VAR>` | — | None | Global flags, accepted and ignored (see [Caller declaration](#caller-declaration)); allowed alongside `--cursor`. |

`--bot` and `--include-gone` are boolean flags: a value is given only in the
`=` form (`--bot=false`), never as a separate argument. Paging follows the
[Shared pagination contract](#shared-pagination-contract).

#### Output

`--json` emits the shared poster page verbatim:
`{results, has_more, more_beyond_budget, cursor?}`, where each element of
`results` is a [poster record](#poster-record). The page carries no
`total_matching` and no `request_id`. The bytes are those
[`recall_poster_list`](#recall_poster_list) returns, plus one final newline.

The table has one row per poster: `ID`, `CURRENT NAME` (`-` when unknown),
`BOT` and `GONE` (`true`, `false` or `unknown`). It ends with the same
pagination trailer line `recall query` prints, and has no `request_id`
footer:

| Page | Trailer line |
|------|--------------|
| More results in this chain | `--- more results available; resume with --cursor <token>` |
| Terminal page cut by the budget | `--- delivery budget (max-total) reached; more matching results exist — raise --max-total to retrieve them` |
| Final page | `--- (no more results)` |

```
ID                CURRENT NAME    BOT      GONE
work:U0EXAMPLE01  Example Poster  false    false
work:U0EXAMPLE02  -               unknown  unknown

--- (no more results)
```

Rejections and their texts are in [Poster errors](#poster-errors).

---

### `recall poster get`

```
recall poster get <poster-id> [--json] [--state-dir <path>]
```

Show one poster's [record](#poster-record), including its name history.
Poster records are not private (see [Privacy and limits](#privacy-and-limits)).

| Argument or flag | MCP parameter | Notes |
|------------------|---------------|-------|
| `<poster-id>` positional | `poster_id` | Required. `<instance>:<native-id>`, for example `work:U0EXAMPLE01`. |
| `--json` | — | Emit the record as JSON instead of text. CLI rendering only. |
| `--state-dir <path>` | — | Global flag. |

`--json` emits the poster record verbatim: the bytes
[`recall_poster_get`](#recall_poster_get) returns, plus one final newline.
The text form lists the record's fields, then its name history in first-seen
order, with `CURRENT` `yes` on the current name only. A poster with no
observed names prints `(no names observed)` in place of the history table.

```
ID                 work:U0EXAMPLE01
CURRENT NAME       Example Poster
BOT                false
GONE               false
SOURCE IDENTITIES  work:U0EXAMPLE01

NAME            FIRST SEEN            LAST SEEN             CURRENT
Example Name    2026-10-01T09:00:00Z  2026-10-03T09:00:00Z  no
Example Poster  2026-10-03T09:30:00Z  2026-10-05T12:00:00Z  yes
```

An ID that names no poster exits 1 with a not-found error naming it; a
malformed ID is rejected. The texts are in [Poster errors](#poster-errors).

---

### `recall poster lookup`

```
recall poster lookup <name> [--exact] [--k <n>] [--max-total <n>]
                     [--json] [--state-dir <path>]
recall poster lookup --cursor <token> [--json] [--state-dir <path>]
```

Find posters by name. `<name>` is matched against every name each poster has
been observed using, and every poster scoring at least `0.30` is listed, best
match first, under its best-matching name. Nothing is picked for you: when
several posters match, all of them are listed. How names are normalized and
scored is in [Name matching](#name-matching); the result and what a chain
guarantees are in [Poster lookup results](#poster-lookup-results). Poster
records are not private, and every caller gets the same candidates (see
[Privacy and limits](#privacy-and-limits)).

| Argument or flag | MCP parameter | Default | Notes |
|------------------|---------------|---------|-------|
| `<name>` positional | `name` | — | Required without `--cursor`. Passed as typed; case, accents, extra whitespace and one leading `@` are ignored. A name that is empty after [normalization](#name-matching) is rejected. |
| `--exact` | `exact` | Off | Lists only posters with a name equal to `<name>` after normalization (score `1`, kind `exact`). See [Exact mode](#exact-mode). |
| `--k <n>` | `k` | `25` | Page size, max `1000`. |
| `--max-total <n>` | `max_total` | `100` | Delivery budget across the cursor chain. |
| `--cursor <token>` | `cursor` | — | Resume token from a prior poster-lookup page. Exclusive with `<name>` and every flag above (see [Cursor exclusivity](#cursor-exclusivity)); resumes only a poster lookup (see [Cursor binding](#cursor-binding)). |
| `--json` | — | Off | Emit the page as JSON instead of a table. CLI rendering only; allowed alongside `--cursor`. |
| `--state-dir <path>` | — | See operator setup guide | Global flag; allowed alongside `--cursor`. |
| `--principal <id>`, `--principal-env <VAR>` | — | None | Global flags, accepted and ignored (see [Caller declaration](#caller-declaration)); allowed alongside `--cursor`. |

`--exact` is a boolean flag: a value is given only in the `=` form
(`--exact=false`). Paging follows the
[Shared pagination contract](#shared-pagination-contract). Each page re-ranks
the current data, so a lookup chain may skip or repeat a poster whose names
change while the chain is being paged; unlike the poster list, which never
skips or repeats, a lookup chain is exact only while names stay unchanged.
Re-issue a fresh lookup when names may have changed (see
[Poster lookup results](#poster-lookup-results)).

`--json` emits the lookup page verbatim:
`{results, has_more, more_beyond_budget, cursor?}`, where each element of
`results` is a [lookup candidate](#poster-lookup-results). The page carries no
`total_matching` and no `request_id`. The bytes are those
[`recall_poster_lookup`](#recall_poster_lookup) returns, plus one final
newline.

The table has one row per candidate: `ID`, `MATCHED NAME`, `CURRENT` (`yes`
when the matched name is the poster's current name, otherwise `no`),
`CURRENT NAME` (`-` when unknown), `SCORE` (two decimals; `--json` carries the
exact score) and `KIND`. It ends with the pagination trailer line
`recall query` prints (the same lines as
[`recall poster list`](#recall-poster-list)), and has no `request_id` footer. For
`recall poster lookup mycc`, with the posters of the
[worked example](#worked-example):

```
ID                MATCHED NAME  CURRENT  CURRENT NAME  SCORE  KIND
work:U0EXAMPLE01  Mike          yes      Mike          0.60   phonetic
work:U0EXAMPLE02  Mick          yes      Mick          0.60   phonetic

--- (no more results)
```

Rejections and their texts are in [Poster errors](#poster-errors).

---

### `recall poster conversations`

```
recall poster conversations <poster-id> [--k <n>] [--max-total <n>]
                            [--json] [--state-dir <path>]
                            [--principal <id> | --principal-env <VAR>]
recall poster conversations --cursor <token> [--json] [--state-dir <path>]
                            [--principal <id> | --principal-env <VAR>]
```

List the conversations where a poster is a current member, within the
conversations the caller can see (admin: all), sorted by conversation
reference ascending (bytewise). Unlike the poster records, membership is
protected: who sees what is in
[Membership filtering](#membership-filtering), and the entry is described
in [Poster conversation entry](#poster-conversation-entry).

| Argument or flag | MCP parameter | Default | Notes |
|------------------|---------------|---------|-------|
| `<poster-id>` positional | `poster_id` | — | Required without `--cursor`. `<instance>:<native-id>`, for example `work:U0EXAMPLE01`. A malformed ID is rejected; an unknown poster gives an empty page. |
| `--k <n>` | `k` | `25` | Page size, max `1000`. |
| `--max-total <n>` | `max_total` | `100` | Delivery budget across the cursor chain. |
| `--cursor <token>` | `cursor` | — | Resume token from a prior poster-conversations page. Exclusive with `<poster-id>` and every flag above (see [Cursor exclusivity](#cursor-exclusivity)); resumes only a poster-conversations listing (see [Cursor binding](#cursor-binding)). |
| `--json` | — | Off | Emit the page as JSON instead of a table. CLI rendering only; allowed alongside `--cursor`. |
| `--state-dir <path>` | — | See operator setup guide | Global flag; allowed alongside `--cursor`. |
| `--principal <id>`, `--principal-env <VAR>` | — | None | Global flags: the [caller](#caller-declaration) the answer is scoped to. Allowed alongside `--cursor`. |

Paging follows the [Shared pagination contract](#shared-pagination-contract).
`--json` emits the page verbatim: `{results, has_more, more_beyond_budget,
cursor?}`, where each element of `results` is a
[poster conversation entry](#poster-conversation-entry). The page carries no
`total_matching` and no `request_id`. The bytes are those
[`recall_poster_conversations`](#recall_poster_conversations) returns, plus
one final newline.

The table has one row per conversation: `CONVERSATION`, `CURRENT NAME` (`-`
when unknown), `KIND`, `FIRST SEEN` and `LAST SEEN` (RFC 3339, UTC). It ends
with the pagination trailer line `recall query` prints (the same lines as
[`recall poster list`](#recall-poster-list)), and has no `request_id`
footer:

```
CONVERSATION      CURRENT NAME     KIND             FIRST SEEN            LAST SEEN
work:C0EXAMPLE01  example-channel  public_channel   2026-10-01T09:00:00Z  2026-10-05T11:58:00Z
work:C0EXAMPLE02  example-private  private_channel  2026-10-03T09:30:00Z  2026-10-05T11:58:00Z

--- (no more results)
```

Rejections and refusals are in [Membership errors](#membership-errors).

---

### `recall conversation members`

```
recall conversation members <conversation-ref> [--k <n>] [--max-total <n>]
                            [--json] [--state-dir <path>]
                            [--principal <id> | --principal-env <VAR>]
recall conversation members --cursor <token> [--json] [--state-dir <path>]
                            [--principal <id> | --principal-env <VAR>]
```

List the current members of a conversation the caller can see (admin: any),
sorted by poster ID ascending (bytewise). A conversation the caller cannot
see and a conversation that does not exist give the same empty page (see
[Membership filtering](#membership-filtering)); the entry is described in
[Conversation member entry](#conversation-member-entry).

| Argument or flag | MCP parameter | Default | Notes |
|------------------|---------------|---------|-------|
| `<conversation-ref>` positional | `conversation` | — | Required without `--cursor`. `<instance>:<native-conversation-id>`, for example `work:C0EXAMPLE01`. A malformed reference is rejected. |
| `--k <n>` | `k` | `25` | Page size, max `1000`. |
| `--max-total <n>` | `max_total` | `100` | Delivery budget across the cursor chain. |
| `--cursor <token>` | `cursor` | — | Resume token from a prior conversation-members page. Exclusive with `<conversation-ref>` and every flag above (see [Cursor exclusivity](#cursor-exclusivity)); resumes only a conversation-members listing (see [Cursor binding](#cursor-binding)). |
| `--json` | — | Off | Emit the page as JSON instead of a table. CLI rendering only; allowed alongside `--cursor`. |
| `--state-dir <path>` | — | See operator setup guide | Global flag; allowed alongside `--cursor`. |
| `--principal <id>`, `--principal-env <VAR>` | — | None | Global flags: the [caller](#caller-declaration) the answer is scoped to. Allowed alongside `--cursor`. |

Paging follows the [Shared pagination contract](#shared-pagination-contract).
`--json` emits the page verbatim: `{results, has_more, more_beyond_budget,
cursor?}`, where each element of `results` is a
[conversation member entry](#conversation-member-entry). The page carries no
`total_matching` and no `request_id`. The bytes are those
[`recall_conversation_members`](#recall_conversation_members) returns, plus
one final newline.

The table has one row per member: `ID`, `CURRENT NAME` (`-` when unknown),
`BOT` and `GONE` (`true`, `false` or `unknown`), as in the
[`recall poster list`](#recall-poster-list) table, and ends with the same
pagination trailer line, with no `request_id` footer:

```
ID                CURRENT NAME    BOT      GONE
work:U0EXAMPLE01  Example Bot     true     false
work:U0EXAMPLE02  Example Poster  false    unknown
work:U0EXAMPLE03  -               unknown  unknown

--- (no more results)
```

Rejections and refusals are in [Membership errors](#membership-errors).

---

### `recall topic`

```
recall topic add
recall topic remove
recall topic delete
recall topic get
recall topic search
recall topic list
recall topic usage
recall topic alias-add
recall topic alias-remove
recall topic merge
recall topic owners
```

The group for a bot's Topics (see [Topics](#topics)). `recall topic` with no
subcommand prints the group help and exits 0. A name that is not a
subcommand, with or without arguments or a flag error after it, is the
`cli_parse` rejection

```
recall: topic: unknown subcommand (want one of: add, remove, delete, get, search, list, usage, alias-add, alias-remove, merge, owners)
```

which lists the subcommands the group has, never the name given. The
subcommands are [`add`](#recall-topic-add), [`remove`](#recall-topic-remove),
[`delete`](#recall-topic-delete), [`get`](#recall-topic-get),
[`search`](#recall-topic-search), [`list`](#recall-topic-list), [`usage`](#recall-topic-usage),
[`alias-add`](#recall-topic-alias-add), [`alias-remove`](#recall-topic-alias-remove),
[`merge`](#recall-topic-merge) and
[`owners`](#recall-topic-owners).

---

### `recall topic add`

```
recall topic add <key> [<value>...] [--values-file <path>]
                 [--owner <id>] [--intent <text>] [--json]
                 [--state-dir <path>]
                 [--principal <id> | --principal-env <VAR>]
```

Add values to one of the caller's [Topics](#topics), named by `key`. The first
add of a key creates the Topic, subject to the Topic cap
([`max_topics`](../operator/setup.md#3g-topicsyaml)), with the key as written
(trimmed of whitespace) as its display key. A later add through any key of the
Topic appends in call order, is not subject to the Topic cap, and never changes
the display key. Values are distinct by exact bytes within a Topic.

| Argument or flag | MCP parameter | Default | Notes |
|------------------|---------------|---------|-------|
| `<key>` | `key` | — | Required, the first argument. The empty string is a supplied key and is refused by the key rules. |
| `<value>...` | `values` | — | The arguments after the key. |
| `--values-file <path>` | `values` | — | More values, after the arguments: the content of the file, or of standard input for `-`, split on U+0000. At least one value must come from the arguments and the file together. See [Topic input](#topic-input). |
| `--owner <id>` | `owner` | — | Admin only, and then required: the poster ID of the bot whose Topics to add to, for example `work:U0EXAMPLE01`. It need not be known to recall. Any other caller that supplies it, empty or its own identity included, is refused. An admin add [counts against the target](#admin-writes). |
| `--intent <text>` | `intent` | — | Why the call is made. Recorded only in the query log; no effect on results. |
| `--json` | — | Off | Emit the result as JSON instead of a table. CLI rendering only. |
| `--state-dir <path>` | — | See operator setup guide | Global flag. |
| `--principal <id>`, `--principal-env <VAR>` | — | None | Global flags: the [caller](#caller-declaration). |

A flag given with an empty value counts as supplied. Positions are 0-based
over the arguments, then the file's items. Every position, including duplicates,
reports `stored`: the exact value is live in the addressed Topic at atomic
completion. See [Topic write results and retries](#topic-write-results-and-retries).

An add is all or nothing: one refusal rejects the whole call and stores
nothing. The values are in the lexical index when the call returns, and the
add never embeds. [Read-bound adds](#large-adds) can be staged. The command is
unrelated to the `topic_summary` field of message results.

The table has only the columns `POSITION` and `OUTCOME`, one row per supplied
position. `--json` prints only `{"outcomes":["stored",...]}`, plus one final
newline, matching [`recall_topic_add`](#recall_topic_add).

Worked example, an add and its unchanged repeat:

```
$ recall --principal work:U0EXAMPLE01 topic add "Example Person" "likes tea" "likes cats"
POSITION  OUTCOME
0         stored
1         stored
$ recall --principal work:U0EXAMPLE01 topic add "example person" "likes tea" "likes cats"
POSITION  OUTCOME
0         stored
1         stored
```

Values from a file or standard input, with U+0000 between items (see
[Topic input](#topic-input)):

```
printf '%s\0' "likes tea" "likes cats" | recall --principal work:U0EXAMPLE01 topic add "Example Person" --values-file -
```

Exit codes: `0` on success; `1` on any error, which prints `recall: <text>` on
stderr and nothing on stdout.

**Parse errors.** Each is a `cli_parse` rejection with a fixed text that never
holds a token from the command line:

```
recall: topic add: unknown flag; a value that begins with "-" goes after "--"
recall: topic add: flag --values-file needs a value
recall: topic add: invalid value for flag --json
recall: topic add: cannot parse the flags
```

The flag named is the defined one (`--owner`, `--intent`, `--values-file` or
`--json`). The command takes any number of arguments. The global caller-flag
rules and an empty `--state-dir` refuse as they do for every command (see
[Caller declaration](#caller-declaration)).

**Refusals, earliest first.** A call reports one error. After the parse
errors, the first of these that applies; the texts are the same bytes on both
surfaces apart from the rows marked CLI only:

| Order | Condition | Text (after `recall: `) |
|-------|-----------|-------------------------|
| After 1 (CLI only) | `topics.yaml` is invalid; `RECALL_QUERY_LOG` has an invalid value | The `topics config … invalid: …` line; the [`RECALL_QUERY_LOG`](#caller-declaration) message |
| After 1 (CLI only) | `--values-file` cannot be opened or read | `topic add: --values-file: cannot read the input` (names the flag only, never the path or any content) |
| 2 | An existing database cannot be opened or read | `database unavailable` |
| 3 | The caller is neither an accepted owner nor admin | `accepted caller identity required` |
| 4 | A non-admin supplied `--owner` | `admin caller required` |
| 4 | Admin supplied no `--owner` | `owner required: name the bot whose Topics this admin call acts on` |
| 5 | No key | `key: required` |
| 5 | The key, in check order | `key: empty after trimming whitespace`; `key: not valid UTF-8`; `key: contains a control or format character` |
| 5 | No value from arguments and file | `values: none given` |
| 5 | The lowest position with a bad value, in check order | `values[<i>]: empty`; `values[<i>]: not valid UTF-8`; `values[<i>]: contains U+0000` |
| 5 | Admin's `--owner` is not a poster ID | `owner: not a well-formed caller identity` |
| 7 | The values total more than the per-call limit | `values: <n> bytes in this call exceeds the 1048576-byte per-call limit` |
| 7 | More than 500 supplied values, duplicates and no-ops included | `values: <n> items in this call exceeds the 500-item per-call limit; split into separate calls` |
| 7 | The call creates the Topic and its key is over `max_key_bytes` | `key: <n> bytes exceeds the <limit>-byte key limit` |
| 7 | A new value is over `max_value_bytes` (first position of the value; checked before the bound for the same value) | `values[<i>]: <n> bytes exceeds the <limit>-byte value limit` |
| 7 | A new value is over [the embedding bound](#the-embedding-bound) | `values[<i>]: <size> bytes with the Topic's keys exceeds the 8000-byte embedding bound` |
| 9 | The call creates a Topic at the Topic cap | `Topic cap reached: <n> of <limit> Topics; delete or merge Topics to make room` |
| 9 | The new values would pass `max_values` | `value cap reached: <n> of <limit> values` |
| 9 | The new bytes (a created Topic's key included) would pass `max_storage_bytes` | `storage cap reached: <n> of <limit> bytes` |

The numbers in a text are figures recall writes itself: the call's own counts
and sizes, the configured limits and the current use; `<i>` is 0-based. No text
repeats what was submitted. Apart from the two call limits, the tier 7 and 9
checks apply only to what the call newly writes, so an add made only of
values already stored passes the applicable size, embedding and owner-cap
checks (see [Caps](#caps)). The refusals are not rejections and write no
`invocation_log` row; only the parse errors do, with names and `[redacted]`
only. The secrets-file lines and
the availability rules are those of [`recall topic usage`](#recall-topic-usage):
no model upgrade, down chunker, missing ingest source, unhealthy connector or
down embedder refuses an add.

---

### `recall topic remove`

```
recall topic remove <key> [<value>...] [--values-file <path>]
                    [--owner <id>] [--intent <text>] [--json]
                    [--state-dir <path>]
                    [--principal <id> | --principal-env <VAR>]
```

Remove values from one of the caller's [Topics](#topics), named by `key`. Each
value is matched by its exact bytes against the Topic's values: there is no
removal by position, and no trimming or case folding. Removing the Topic's last
value deletes the Topic, with its keys. A key that names no Topic is not an
error: every supplied position reports `not_stored`, and the call never creates
anything.

| Argument or flag | MCP parameter | Default | Notes |
|------------------|---------------|---------|-------|
| `<key>` | `key` | — | Required, the first argument. Any key of the Topic, in any case. |
| `<value>...` | `values` | — | The arguments after the key. |
| `--values-file <path>` | `values` | — | More values, after the arguments, with `add`'s [Topic input](#topic-input) rules. At least one value must come from the arguments and the file together. |
| `--owner <id>` | `owner` | — | Admin only, and then required: the poster ID of the bot whose Topic to remove from, for example `work:U0EXAMPLE01`. Any other caller that supplies it, empty or its own identity included, is refused. |
| `--intent <text>` | `intent` | — | Why the call is made. Recorded only in the query log; no effect on results. |
| `--json` | — | Off | Emit the result as JSON instead of a table. CLI rendering only. |
| `--state-dir <path>` | — | See operator setup guide | Global flag. |
| `--principal <id>`, `--principal-env <VAR>` | — | None | Global flags: the [caller](#caller-declaration). |

A flag given with an empty value counts as supplied. Positions are 0-based
over the arguments, then the file's items. Every position reports `not_stored`,
including duplicates, values already absent and a missing addressing Topic.
A remove is all or nothing. The requested values are gone from every read and
from [usage](#recall-topic-usage) the moment the call returns. The result does
not say whether the Topic existed or whether removing its last value deleted it.
See [Topic write results and retries](#topic-write-results-and-retries).

Remove checks no Topic, value, storage or key cap and no embedding bound, so a
bot over every limit can remove; only the two per-call limits apply (see
[Topic input](#topic-input)). A permitted remove whose checks exceed a
transaction's read bounds is [staged](#removing-values-and-deleting-topics):
it makes the bot's other Topic writes wait for it, and reads never wait. The
command is unrelated to the `topic_summary` field of message results.

The table has only `POSITION` and `OUTCOME`, one row per supplied position.
`--json` prints only `{"outcomes":["not_stored",...]}`, plus one final newline,
matching [`recall_topic_remove`](#recall_topic_remove).

Worked example, a remove and its unchanged repeat:

```
$ recall --principal work:U0EXAMPLE01 topic remove "Example Person" "likes tea" "likes cats"
POSITION  OUTCOME
0         not_stored
1         not_stored
$ recall --principal work:U0EXAMPLE01 topic remove "example person" "likes tea" "likes cats"
POSITION  OUTCOME
0         not_stored
1         not_stored
```

Exit codes: `0` on success; `1` on any error, which prints `recall: <text>` on
stderr and nothing on stdout.

**Parse errors** are `add`'s, with `topic remove:` as the command:

```
recall: topic remove: unknown flag; a value that begins with "-" goes after "--"
recall: topic remove: flag --values-file needs a value
recall: topic remove: invalid value for flag --json
recall: topic remove: cannot parse the flags
```

The command takes any number of arguments. **Refusals, earliest first** are
[`add`'s](#recall-topic-add) through tier 7, with these differences: the
unreadable `--values-file` text is `topic remove: --values-file: cannot read
the input`, and tiers 7 (apart from the two per-call limits) and 9 do not apply, so
no cap or bound text is ever returned. In order:

| Order | Condition | Text (after `recall: `) |
|-------|-----------|-------------------------|
| After 1 (CLI only) | `topics.yaml` is invalid; `RECALL_QUERY_LOG` has an invalid value | The `topics config … invalid: …` line; the [`RECALL_QUERY_LOG`](#caller-declaration) message |
| After 1 (CLI only) | `--values-file` cannot be opened or read | `topic remove: --values-file: cannot read the input` |
| 2 | An existing database cannot be opened or read | `database unavailable` |
| 3 | The caller is neither an accepted owner nor admin | `accepted caller identity required` |
| 4 | A non-admin supplied `--owner` | `admin caller required` |
| 4 | Admin supplied no `--owner` | `owner required: name the bot whose Topics this admin call acts on` |
| 5 | No key | `key: required` |
| 5 | The key, in check order | `key: empty after trimming whitespace`; `key: not valid UTF-8`; `key: contains a control or format character` |
| 5 | No value from arguments and file | `values: none given` |
| 5 | The lowest position with a bad value, in check order | `values[<i>]: empty`; `values[<i>]: not valid UTF-8`; `values[<i>]: contains U+0000` |
| 5 | Admin's `--owner` is not a poster ID | `owner: not a well-formed caller identity` |
| 7 | The values total more than the per-call limit | `values: <n> bytes in this call exceeds the 1048576-byte per-call limit` |
| 7 | More than 500 supplied values, duplicates and no-ops included | `values: <n> items in this call exceeds the 500-item per-call limit; split into separate calls` |

`<i>` is 0-based. A value that is not valid is refused even though it could not
be in any Topic. No text repeats what was submitted. The refusals are not
rejections and write no `invocation_log` row; only the parse errors do. The
secrets-file lines and the availability rules are those of
[`recall topic usage`](#recall-topic-usage): no model upgrade, down chunker,
missing ingest source, unhealthy connector or down embedder refuses a remove.

---

### `recall topic delete`

```
recall topic delete <key> [--owner <id>] [--intent <text>] [--json]
                    [--state-dir <path>]
                    [--principal <id> | --principal-env <VAR>]
```

Delete one of the caller's [Topics](#topics), named by any of its keys, with
every key and value it holds. It is one transaction however large the Topic,
and it never makes the bot's other writes wait. The values are gone from every
read and from [usage](#recall-topic-usage) the moment the call returns: usage
drops by the Topic's values, its value bytes and its key bytes. A key that names
no Topic also gives `state: absent`, so an unchanged repeat returns the same
result. The deleted Topic's keys are free: a later `add` creates a new Topic and its first written form becomes the display key. Delete checks no cap
or bound.

| Argument or flag | MCP parameter | Default | Notes |
|------------------|---------------|---------|-------|
| `<key>` | `key` | — | Required, the one argument. Any key of the Topic, in any case. |
| `--owner <id>` | `owner` | — | Admin only, and then required: the poster ID of the bot whose Topic to delete, for example `work:U0EXAMPLE01`. Any other caller that supplies it, empty or its own identity included, is refused. |
| `--intent <text>` | `intent` | — | Why the call is made. Recorded only in the query log; no effect on results. |
| `--json` | — | Off | Emit the result as JSON instead of a table. CLI rendering only. |
| `--state-dir <path>` | — | See operator setup guide | Global flag. |
| `--principal <id>`, `--principal-env <VAR>` | — | None | Global flags: the [caller](#caller-declaration). |

A flag given with an empty value counts as supplied. Text output is only
`state: absent`. `--json` prints only `{"state":"absent"}`, plus one final
newline, matching [`recall_topic_delete`](#recall_topic_delete).

```
$ recall --principal work:U0EXAMPLE01 topic delete "example person"
state: absent
$ recall --principal work:U0EXAMPLE01 topic delete "example person"
state: absent
```

Exit codes and parse errors (with `topic delete:` as the command, and no
`--values-file` among the flags it names, so `recall: topic delete: flag --owner
needs a value`) are `remove`'s, except that a second argument is `recall: topic
delete: too many arguments`. Admin reclaims a
retired bot's space by deleting its Topics one at a time, each with `--owner`;
there is no bulk delete (see
[Removing values and deleting Topics](#removing-values-and-deleting-topics)).
Refusals, earliest first:

| Order | Condition | Text (after `recall: `) |
|-------|-----------|-------------------------|
| After 1 (CLI only) | `topics.yaml` is invalid; `RECALL_QUERY_LOG` has an invalid value | The `topics config … invalid: …` line; the [`RECALL_QUERY_LOG`](#caller-declaration) message |
| 2 | An existing database cannot be opened or read | `database unavailable` |
| 3 | The caller is neither an accepted owner nor admin | `accepted caller identity required` |
| 4 | A non-admin supplied `--owner` | `admin caller required` |
| 4 | Admin supplied no `--owner` | `owner required: name the bot whose Topics this admin call acts on` |
| 5 | No key | `key: required` |
| 5 | The key, in check order | `key: empty after trimming whitespace`; `key: not valid UTF-8`; `key: contains a control or format character` |
| 5 | Admin's `--owner` is not a poster ID | `owner: not a well-formed caller identity` |

No text repeats what was submitted, and the refusals write no `invocation_log`
row.

---

### `recall topic get`

```
recall topic get [<key>] [--k <n>] [--max-total <n>] [--cursor <c>]
                 [--owner <id>] [--intent <text>] [--json]
                 [--state-dir <path>]
                 [--principal <id> | --principal-env <VAR>]
```

Read one of the caller's [Topics](#topics) back: its display key, its aliases
and its values, byte for byte, in the order they were added, a page at a
time. The command is unrelated to the `topic_summary` field of message
results.

| Argument or flag | MCP parameter | Default | Notes |
|------------------|---------------|---------|-------|
| `<key>` | `key` | — | Fresh. Required without a cursor, and then at most one argument. Any key of the Topic, in any case. The empty string is a supplied key and is refused by the key rules (see [Keys and aliases](#keys-and-aliases)). |
| `--k <n>` | `k` | `25` | Fresh. Values per page, at most `1000`. |
| `--max-total <n>` | `max_total` | unbounded | Fresh. The most values the whole chain delivers; a default chain delivers all. |
| `--cursor <c>` | `cursor` | — | Continues a chain, and is exclusive with every fresh parameter (see [Cursor exclusivity](#cursor-exclusivity)). |
| `--owner <id>` | `owner` | — | Fresh. Admin only, and then required unless a cursor is given: the poster ID of the bot whose Topic to read, for example `work:U0EXAMPLE01`. Any other caller that supplies it, empty or its own identity included, is refused. |
| `--intent <text>` | `intent` | — | Fresh. Why the call is made. Recorded only in the query log; no effect on results. |
| `--json` | — | Off | Emit the result as JSON instead of a table. CLI rendering only. |
| `--state-dir <path>` | — | See operator setup guide | Global flag. |
| `--principal <id>`, `--principal-env <VAR>` | — | None | Global flags: the [caller](#caller-declaration). |

A flag given with an empty value counts as supplied. The paging rules (units,
cursors, binding, `max_total`) are the
[Shared pagination contract](#shared-pagination-contract)'s, and what a chain
guarantees is in [Topic pagination](#topic-pagination). An admin reads one target at a
time; a target that is well formed but unknown reads like a bot with no
Topics.

The table is the lines `display key: <Go-quoted>` and `aliases: <aliases>`
(each alias Go-quoted, comma-separated, or `-` when there are none), then a
`VALUE` column of Go-quoted values in the order they were added, then the
trailer. A Topic that does not exist is not an error: it prints only
`--- Topic not found` and exits 0.

```
$ recall --principal work:U0EXAMPLE01 topic get "EXAMPLE PERSON"
display key: "Example Person"
aliases: -
VALUE
"likes tea"
"likes cats"

--- (no more results)
```

The trailer is `--- (no more results)` on the final page,
`--- more results available; resume with --cursor <c>` when `has_more` is true,
and the `--- delivery budget (max-total) reached; …` line when `max_total` ended
the chain with values left. To continue, pass the cursor alone:

```
recall --principal work:U0EXAMPLE01 topic get --cursor <c>
```

`--json` prints the object [`recall_topic_get`](#recall_topic_get) returns,
`{"found", "display_key", "aliases", "results", "has_more",
"more_beyond_budget", "cursor"}`, plus one final newline. Values are exact
there, so use `--json` when reading values back to act on them. No result
carries a position, timestamp, internal ID or request id.

Exit codes: `0` on success, a missing Topic included; `1` on any error, which
prints `recall: <text>` on stderr and nothing on stdout.

**Parse errors.** Each is a `cli_parse` rejection with a fixed text that never
holds a token from the command line:

```
recall: topic get: unknown flag; a value that begins with "-" goes after "--"
recall: topic get: flag --k needs a value
recall: topic get: invalid value for flag --k
recall: topic get: cannot parse the flags
recall: topic get: too many arguments
```

The flag named is the defined one. An `--k` or `--max-total` that is not a
signed 64-bit integer is `invalid value for flag --k` (or `--max-total`); MCP
refuses the same input with a [schema text](#argument-validation), a tier 1
difference between the surfaces. The global caller-flag rules and an empty
`--state-dir` refuse as they do for every command (see
[Caller declaration](#caller-declaration)).

**Refusals, earliest first.** A call reports one error. After the parse
errors, the first of these that applies; the texts are the same bytes on both
surfaces apart from the rows marked CLI only:

| Order | Condition | Text (after `recall: `) |
|-------|-----------|-------------------------|
| After 1 (CLI only) | `topics.yaml` is invalid; `RECALL_QUERY_LOG` has an invalid value | The `topics config … invalid: …` line; the [`RECALL_QUERY_LOG`](#caller-declaration) message |
| 2 | An existing database cannot be opened or read | `database unavailable` |
| 3 | The caller is neither an accepted owner nor admin | `accepted caller identity required` |
| 4 | A non-admin supplied `--owner`, or presented an admin's cursor | `admin caller required` |
| 4 | Admin supplied neither `--owner` nor `--cursor` | `owner required: name the bot whose Topics this admin call acts on` |
| 5, with a cursor | A fresh parameter beside it, all named by MCP name | `cursor is exclusive with fresh-query parameters; remove: <names>` |
| 5, with a cursor | The cursor cannot be used by this caller for this call | `cursor: not valid for this call; re-issue the call without a cursor` |
| 5, without | No key; the key, in check order | `key: required`; `key: empty after trimming whitespace`; `key: not valid UTF-8`; `key: contains a control or format character` |
| 5, without | `--k` out of range | `k: must be >= 1 (got <n>)`; `k: must be <= 1000 (got <n>)` |
| 5, without | `--max-total` below 1 | `max_total: must be >= 1 (got <n>)` |
| 5, without | Admin's `--owner` is not a poster ID | `owner: not a well-formed caller identity` |

The numbers in a text are the call's own. No text repeats what was submitted.
The refusals are not rejections and write no `invocation_log` row; only the
parse errors do, with names and `[redacted]` only. The secrets-file lines and
the availability rules are those of [`recall topic usage`](#recall-topic-usage):
no model upgrade, down chunker, missing ingest source, unhealthy connector or
down embedder refuses a read.

---

### `recall topic search`

```
recall topic search <text> [--key <key>] [--mode <mode>] [--k <n>]
                    [--max-total <n>] [--cursor <c>] [--owner <id>]
                    [--intent <text>] [--json] [--state-dir <path>]
                    [--principal <id> | --principal-env <VAR>]
```

Search the values of the caller's [Topics](#topics) by text, best match first,
a page at a time: every Topic, or one when `--key` names it. How a query
matches and how results are ranked is in [Search modes](#search-modes). The
command is unrelated to the `topic_summary` field of message results.

| Argument or flag | MCP parameter | Default | Notes |
|------------------|---------------|---------|-------|
| `<text>` | `text` | — | Fresh. Required without a cursor, and then at most one argument. Not empty or only whitespace, and valid UTF-8; for `semantic` and `hybrid`, at most 8,000 bytes. A text that begins with `-` goes after `--`. |
| `--key <key>` | `key` | every Topic | Fresh. Searches only the Topic this key names, any key of it, in any case (see [Keys and aliases](#keys-and-aliases)). The empty string is a supplied key and is refused by the key rules. |
| `--mode <mode>` | `mode` | `semantic` | Fresh. `semantic` ranks by meaning; `hybrid` fuses semantic ranking with an any-word lexical match; `lexical` matches every query word. See [Search modes](#search-modes). |
| `--k <n>` | `k` | `25` | Fresh. Results per page, at most `1000`. |
| `--max-total <n>` | `max_total` | `100` | Fresh. The most results the whole chain delivers. Unlike the other Topic reads, a default chain stops here and says so. |
| `--cursor <c>` | `cursor` | — | Continues a chain, and is exclusive with every fresh parameter (see [Cursor exclusivity](#cursor-exclusivity)). |
| `--owner <id>` | `owner` | — | Fresh. Admin only, and then required unless a cursor is given: the poster ID of the bot whose Topics to search, for example `work:U0EXAMPLE01`. An unknown, well-formed target has no results. Any other caller that supplies it, empty or its own identity included, is refused. |
| `--intent <text>` | `intent` | — | Fresh. Why the call is made. Recorded only in the query log; no effect on results. |
| `--json` | — | Off | Emit the result as JSON instead of a table. CLI rendering only. |
| `--state-dir <path>` | — | See operator setup guide | Global flag. |
| `--principal <id>`, `--principal-env <VAR>` | — | None | Global flags: the [caller](#caller-declaration). |

A flag given with an empty value counts as supplied. The paging rules (units,
cursors, binding, `max_total`) are the
[Shared pagination contract](#shared-pagination-contract)'s, and what a chain
guarantees is in [Topic pagination](#topic-pagination).

Within one Topic (`--key`) the table has the columns `SCORE` and `VALUE`.
Across Topics it has `SCORE`, `DISPLAY KEY` and `VALUE`, the display key being
the Topic's, never an alias. Scores print with four decimals, as `recall query`
prints them, and values and display keys are Go-quoted. On a small Topic store
a lexical score can print as `0.0000`, because FTS5 weights a word found in
more than half of a bot's rows at 1e-6; `--json` carries the exact score. The
trailer follows. Semantic and hybrid pages print `--- not yet searchable: <n>`
after the rows and before the trailer, including on an empty page. A
`--key` that names no Topic is not an error: the command prints only
`--- Topic not found` and exits 0.

```
$ recall --principal work:U0EXAMPLE01 topic search "tea" --mode lexical
SCORE   DISPLAY KEY       VALUE
0.9031  "Example Person"  "likes tea"

--- (no more results)
```

```
$ recall --principal work:U0EXAMPLE01 topic search "tea" --key "Example Person" --mode lexical
SCORE   VALUE
0.9031  "likes tea"

--- (no more results)
```

Semantic is the default; hybrid also includes lexical matches:

```
recall --principal work:U0EXAMPLE01 topic search "warm drink"
recall --principal work:U0EXAMPLE01 topic search "warm drink" --mode hybrid
```

The trailer lines and the continuation, `recall --principal work:U0EXAMPLE01
topic search --cursor <c>`, are `get`'s; the
`--- delivery budget (max-total) reached; …` line is what ends a default chain
of 100 results with more left. `--json` prints the object
[`recall_topic_search`](#recall_topic_search) returns, `{"found", "results",
"has_more", "more_beyond_budget", "cursor"}`, with `not_yet_searchable` on every
semantic and hybrid page (including 0), plus one final newline. The count is
defined in [Search modes](#search-modes). Values are
exact there, so use `--json` when reading values back to act on them. No result
carries a position, timestamp, internal ID or request id.

Exit codes: `0` on success, a missing Topic included; `1` on any error, which
prints `recall: <text>` on stderr and nothing on stdout.

**Parse errors** are [`get`'s](#recall-topic-get) with `topic search:` as the
command and the flag named being a defined one (`--key`, `--mode` and `--k`
among them): `unknown flag; …`, `flag --<name> needs a value`, `invalid value
for flag --<name>`, `cannot parse the flags` and `too many arguments`.

**Refusals, earliest first.** A call reports one error. After the parse errors,
the first of these that applies; the texts are the same bytes on both surfaces
apart from the row marked CLI only, and each is in the
[Topic error catalogue](#errors):

| Order | Condition | Text (after `recall: `) |
|-------|-----------|-------------------------|
| After 1 (CLI only) | `topics.yaml` is invalid; `RECALL_QUERY_LOG` has an invalid value | As for [`get`](#recall-topic-get) |
| 2 to 4 | Database, caller identity and admin targeting | As for [`get`](#recall-topic-get), including `owner required: …` when admin supplied neither `--owner` nor `--cursor` |
| 5, with a cursor | A fresh parameter beside it; a cursor this caller cannot use for this call | `cursor is exclusive with fresh-query parameters; remove: <names>`; `cursor: not valid for this call; re-issue the call without a cursor` |
| 5, without | `text`: missing, empty or only whitespace; then not valid UTF-8 | `text: required; use recall topic get or recall_topic_get to retrieve a Topic in full`; `text: not valid UTF-8` |
| 5, without | `text` over 8,000 bytes, only when the effective mode is `semantic` or `hybrid` | `text: <n> bytes exceeds the 8000-byte limit for semantic and hybrid search` |
| 5, without | `--key`, in check order | `key: empty after trimming whitespace`; `key: not valid UTF-8`; `key: contains a control or format character` |
| 5, without | `--mode` is none of the three | `mode "<m>": not a Topic search mode (want one of: lexical, semantic, hybrid)` |
| 5, without | `--k`, `--max-total` out of range; admin's `--owner` is not a poster ID | The `get` texts |
| 6 | `semantic` or `hybrid` when the embedder probe is down, an embed call ends as unavailable, no current Topic model is recorded, serve resolved no embedder, or the CLI cannot resolve one | The [catalogue's availability refusal](#errors) |
| After every other check (no tier) | The backend refuses the query whole | The [catalogue's too-long refusal](#errors) |

The 8,000-byte limit follows the effective mode, the one given or else the
default `semantic`: an over-limit text beside an invalid mode gets the mode
error, and a `lexical` search has no such limit. Tier 6 follows every tier 5
check; the whole-query refusal follows every other check and never truncates
the text. The mode text quotes the mode as submitted, Go-quoted; no other text
repeats what was submitted. The refusals are not rejections and write no
`invocation_log` row; only the parse errors do, with names and `[redacted]`
only. See [Topic availability](../operator/upgrade-and-availability.md#topic-availability)
for the independent database and embedder rules; message-side conditions never
refuse a Topic call.

---

### `recall topic list`

```
recall topic list [--k <n>] [--max-total <n>] [--cursor <c>]
                  [--owner <id>] [--intent <text>] [--json]
                  [--state-dir <path>]
                  [--principal <id> | --principal-env <VAR>]
```

List the caller's [Topics](#topics) by folded display key, each with its
aliases and its number of values, a page at a time, with the caller's usage.
The command takes no positional argument. Its flags are `get`'s without the
key, with the same defaults, fresh parameters and exclusivity: `--k` `25`
(at most `1000`), `--max-total` unbounded, `--cursor`, admin's `--owner`
(required unless a cursor is given; an unknown, well-formed target lists no
Topics) and `--intent`. The MCP parameters are [`recall_topic_list`](#recall_topic_list)'s.

The table has the columns `DISPLAY KEY` (Go-quoted), `ALIASES` (each alias
Go-quoted, comma-separated, `-` when there are none) and `VALUES` (the Topic's
value count), sorted by folded display key in Unicode code-point order, then
a blank line, the usage line and the trailer. The usage line is the owner's
whole usage, not the page's:

```
$ recall --principal work:U0EXAMPLE01 topic list
DISPLAY KEY       ALIASES  VALUES
"Example Person"  -        2

--- usage: 1 of 100 Topics, 2 of 25000 values, 33 of 26214400 bytes

--- (no more results)
```

With `--k 1` and more Topics, the trailer is
`--- more results available; resume with --cursor <c>`, and `recall topic list
--cursor <c>` (or `recall_topic_list` with the cursor) continues. The trailer
lines are `get`'s. `--json` prints the object
[`recall_topic_list`](#recall_topic_list) returns, `{"results", "usage",
"has_more", "more_beyond_budget", "cursor"}`, with `usage` the object
[`recall topic usage --json`](#recall-topic-usage) prints, plus one final
newline. Use it when reading keys back to act on them. No result carries a
position, timestamp, internal ID or request id.

Exit codes, parse errors (with `topic list:` as the command) and refusals are
[`get`'s](#recall-topic-get) without the key rows.

---

### `recall topic usage`

```
recall topic usage [--owner <id>] [--intent <text>] [--json]
                   [--state-dir <path>]
                   [--principal <id> | --principal-env <VAR>]
```

Show the Topic usage and limits of one owner: how many Topics, values and
bytes its Topics hold, beside the limits in
[`topics.yaml`](../operator/setup.md#3g-topicsyaml). A bot reads its own
figures. Admin must name the owner with `--owner`. The command takes no
positional argument.

| Flag | MCP parameter | Default | Notes |
|------|---------------|---------|-------|
| `--owner <id>` | `owner` | — | Admin only, and then required: the poster ID of the bot whose usage to show, for example `work:U0EXAMPLE01`. It need not be known to recall: an owner with no Topics reads as zeros. Any other caller that supplies it, empty or its own identity included, is refused. |
| `--intent <text>` | `intent` | — | Why the call is made. Recorded only in the query log; no effect on results. |
| `--json` | — | Off | Emit the result as JSON instead of a table. CLI rendering only. |
| `--state-dir <path>` | — | See operator setup guide | Global flag. |
| `--principal <id>`, `--principal-env <VAR>` | — | None | Global flags: the [caller](#caller-declaration). |

A flag given with an empty value counts as supplied: `--owner ""` is a
supplied `owner`.

The table has the columns `USAGE`, `USED` and `LIMIT` and the rows `topics`,
`values` and `bytes`. With the default limits and no Topics:

```
$ recall --principal work:U0EXAMPLE01 topic usage
USAGE   USED  LIMIT
topics  0     100
values  0     25000
bytes   0     26214400
```

`--json` prints the six figures as one object, exactly the text
[`recall_topic_usage`](#recall_topic_usage) returns, plus one final newline:

```
{
  "topics_used": 0,
  "topics_limit": 100,
  "values_used": 0,
  "values_limit": 25000,
  "bytes_used": 0,
  "bytes_limit": 26214400
}
```

`topics` counts the owner's Topics, `values` its values, and `bytes` the
bytes of its values plus its Topic keys. The limits are `topics.yaml`'s
`max_topics`, `max_values` and `max_storage_bytes`, or their defaults
`100`, `25000` and `26214400`. All six figures come from one database
state. The result carries no request id, timestamp or internal ID.

Exit codes: `0` on success; `1` on any error, which prints
`recall: <text>` on stderr and nothing on stdout.

An admin call names the owner, and gets that owner's figures:

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
  recall topic usage --principal-env ADMIN_CALLER --owner work:U0EXAMPLE01
```

**Parse errors.** Each is a `cli_parse` rejection with a fixed text that
never holds a token from the command line:

```
recall: topic usage: unknown flag; a value that begins with "-" goes after "--"
recall: topic usage: flag --owner needs a value
recall: topic usage: invalid value for flag --json
recall: topic usage: cannot parse the flags
recall: topic usage: too many arguments
```

The flag named is the defined one (`--owner`, `--intent` or `--json`). The
global caller-flag rules and an empty `--state-dir` refuse as they do for
every command (see [Caller declaration](#caller-declaration) and the
global flags).

**Refusals, earliest first.** A call reports one error. After the parse
errors above, the first of these that applies:

| Condition | Text (after `recall: `) |
|-----------|-------------------------|
| `topics.yaml` is invalid (read on every call; CLI only) | The `topics config "<state-dir>/topics.yaml" invalid: …` line (see [`topics.yaml`](../operator/setup.md#3g-topicsyaml)) |
| `RECALL_QUERY_LOG` has an invalid value (CLI only) | The [`RECALL_QUERY_LOG`](#caller-declaration) message |
| An existing database cannot be opened or read | `database unavailable` |
| The caller is neither an accepted owner nor admin, in any state, open mode included | `accepted caller identity required` |
| A non-admin supplied `--owner`, whatever its value | `admin caller required` |
| Admin supplied no `--owner` | `owner required: name the bot whose Topics this admin call acts on` |
| Admin's `--owner` is not a well-formed poster ID, the empty value included | `owner: not a well-formed caller identity` |

No text repeats what was submitted: not the owner, the declaration or any
argument. The refusals are the same bytes on both surfaces (see
[Topics](#topics)). They are not rejections and write no `invocation_log`
row; only the parse errors do, with names and `[redacted]` only (see the
[evidence contract](../operator/setup.md#the-invocation-log--evidence-contract)).
In a connector deployment or under a config problem the command reads the
secrets file on every call,
and a rejected or insecure file writes its one line first on stderr, with
admin disabled and the outcome otherwise unchanged (see
[Secrets file states](../operator/setup.md#secrets-file-states)).

**Availability.** The only availability refusal is `database unavailable`.
A model upgrade, a down chunker, a missing ingest source, unhealthy
connectors and a down embedder never refuse the command, and it never
embeds. A missing database reads as zeros and is never created for usage
or logging. Usage reads through a read-only open; after its outcome,
[Topic query logging](#topic-query-logging) may open an existing database
for its log row. The call never marks a state directory a connector
deployment or prints the disabled-mode warning. A read-only open may leave
empty `-shm` and `-wal` files.

---

### `recall topic alias-add`

```
recall topic alias-add <key> [<alias>...] [--aliases-file <path>]
                       [--owner <id>] [--intent <text>] [--json]
                       [--state-dir <path>]
                       [--principal <id> | --principal-env <VAR>]
```

Give one of the caller's [Topics](#topics), named by any of its keys, more keys.
Each alias becomes a key equal to the Topic's others, after them in call order,
in the form written (see [Keys and aliases](#keys-and-aliases)). Alias add never
creates a Topic: a missing addressing key returns `not_set` for every supplied
alias, meaning the requested addition was not achieved; no Topic data changes.
A new alias is matched by lexical search the moment the call returns.

| Argument or flag | MCP parameter | Default | Notes |
|------------------|---------------|---------|-------|
| `<key>` | `key` | — | Required, the first argument. Any key of the Topic, in any case. |
| `<alias>...` | `aliases` | — | The arguments after the key. |
| `--aliases-file <path>` | `aliases` | — | More aliases, after the arguments: the content of the file, or of standard input for `-`, split on U+0000, with the [Topic input](#topic-input) rules. At least one alias must come from the arguments and the file together. |
| `--owner <id>` | `owner` | — | Admin only, and then required: the poster ID of the bot whose Topic to add aliases to, for example `work:U0EXAMPLE01`. Any other caller that supplies it, empty or its own identity included, is refused. An admin alias add [counts against the target](#admin-writes). |
| `--intent <text>` | `intent` | — | Why the call is made. Recorded only in the query log; no effect on results. |
| `--json` | — | Off | Emit the result as JSON instead of a table. CLI rendering only. |
| `--state-dir <path>` | — | See operator setup guide | Global flag. |
| `--principal <id>`, `--principal-env <VAR>` | — | None | Global flags: the [caller](#caller-declaration). |

A flag given with an empty value counts as supplied. Positions are 0-based
over the arguments, then the file's items. Each position reports `set` when
its folded key belongs to the addressed Topic, including repeated and existing
aliases. If the addressing Topic is missing, every position reports `not_set`.
This means the addition was not achieved; it does not assert that the alias is
unused elsewhere. See [Topic write results and retries](#topic-write-results-and-retries).

An alias add is all or nothing: one refusal rejects the whole call and stores
nothing. An alias that is already a key of another of the bot's Topics is
refused, not skipped: merge the two Topics instead. Alias bytes count toward
storage, each new alias is checked against `max_key_bytes`, and the
[alias-add bound](#the-alias-add-bound) can refuse a call within every cap.
An alias add whose checks exceed a transaction's read bounds is
[staged](#staged-alias-adds): it makes the bot's other Topic writes wait for it,
and reads never wait. The results are the same either way. The command is
unrelated to the `topic_summary` field of message results.

The table has only `POSITION` and `OUTCOME`, one row per supplied position,
including a missing addressing Topic. `--json` prints only `{"outcomes":[...]}`,
plus one final newline, matching [`recall_topic_alias_add`](#recall_topic_alias_add).

Worked example, an alias add, its unchanged repeat, and a missing Topic:

```
$ recall --principal work:U0EXAMPLE01 topic alias-add "Example Person" "Example Alias" "EXAMPLE ALIAS"
POSITION  OUTCOME
0         set
1         set
$ recall --principal work:U0EXAMPLE01 topic alias-add "example alias" "Example Alias" "EXAMPLE ALIAS"
POSITION  OUTCOME
0         set
1         set
$ recall --principal work:U0EXAMPLE01 topic alias-add "Nobody Here" "Example Alias"
POSITION  OUTCOME
0         not_set
```

Aliases from a file or standard input, with U+0000 between items (see
[Topic input](#topic-input)):

```
printf '%s\0' "Example Alias" "Another Alias" | recall --principal work:U0EXAMPLE01 topic alias-add "Example Person" --aliases-file -
```

Exit codes: `0` on success; `1` on any error, which prints `recall: <text>` on
stderr and nothing on stdout.

**Parse errors** are `add`'s, with `topic alias-add:` as the command and
`--aliases-file` as the file flag:

```
recall: topic alias-add: unknown flag; a value that begins with "-" goes after "--"
recall: topic alias-add: flag --aliases-file needs a value
recall: topic alias-add: invalid value for flag --json
recall: topic alias-add: cannot parse the flags
```

The command takes any number of arguments. **Refusals, earliest first** are
[`add`'s](#recall-topic-add), with `aliases` where `add` has `values`, and these
tier 7 to 9 texts. The unreadable `--aliases-file` text is `topic alias-add:
--aliases-file: cannot read the input`. A key that names no Topic is refused at
tiers 1 to 5 and by the two per-call limits only; every other check needs the Topic.

| Order | Condition | Text (after `recall: `) |
|-------|-----------|-------------------------|
| After 1 (CLI only) | `topics.yaml` is invalid; `RECALL_QUERY_LOG` has an invalid value | The `topics config … invalid: …` line; the [`RECALL_QUERY_LOG`](#caller-declaration) message |
| After 1 (CLI only) | `--aliases-file` cannot be opened or read | `topic alias-add: --aliases-file: cannot read the input` |
| 2 | An existing database cannot be opened or read | `database unavailable` |
| 3 | The caller is neither an accepted owner nor admin | `accepted caller identity required` |
| 4 | A non-admin supplied `--owner` | `admin caller required` |
| 4 | Admin supplied no `--owner` | `owner required: name the bot whose Topics this admin call acts on` |
| 5 | No key | `key: required` |
| 5 | The key, in check order | `key: empty after trimming whitespace`; `key: not valid UTF-8`; `key: contains a control or format character` |
| 5 | No alias from arguments and file | `aliases: none given` |
| 5 | The lowest position with a bad alias, in check order | `aliases[<i>]: empty after trimming whitespace`; `aliases[<i>]: not valid UTF-8`; `aliases[<i>]: contains a control or format character` |
| 5 | Admin's `--owner` is not a poster ID | `owner: not a well-formed caller identity` |
| 7 | The aliases total more than the per-call limit | `aliases: <n> bytes in this call exceeds the 1048576-byte per-call limit` |
| 7 | More than 500 supplied aliases, duplicates and no-ops included | `aliases: <n> items in this call exceeds the 500-item per-call limit; split into separate calls` |
| 7 | A new alias is over `max_key_bytes` (the lowest position) | `aliases[<i>]: <n> bytes exceeds the <limit>-byte key limit` |
| 7 | The call adds a key and the Topic is over [the alias-add bound](#the-alias-add-bound) | `aliases: <size> bytes with the Topic's keys exceeds the 8000-byte embedding bound` |
| 8 | An alias is already a key of another of the bot's Topics, in any casing (the lowest position) | `aliases[<i>]: already a key of another Topic; merge the two Topics instead` |
| 9 | The new alias bytes would pass `max_storage_bytes` | `storage cap reached: <n> of <limit> bytes` |

`<i>` is 0-based. An alias that is already a key of another Topic is left out of
the tier 7 size checks, so the call reports the conflict; an alias that is
already a key of this Topic is not new and is left out too. A call that adds
nothing checks no cap. No text repeats what was submitted, the conflicting alias
included. The refusals are not rejections and write no `invocation_log` row;
only the parse errors do. The secrets-file lines and the availability rules are
those of [`recall topic usage`](#recall-topic-usage): no model upgrade, down
chunker, missing ingest source, unhealthy connector or down embedder refuses an
alias add.

---

### `recall topic alias-remove`

```
recall topic alias-remove <key> [<alias>...] [--aliases-file <path>]
                          [--owner <id>] [--intent <text>] [--json]
                          [--state-dir <path>]
                          [--principal <id> | --principal-env <VAR>]
```

Remove keys from one of the caller's [Topics](#topics), named by any of its
keys; the key that names the Topic may be among those removed. Keys match
case-insensitively, and a key of another Topic is never touched. Removing the
display key makes the Topic's next key, in order, its display key; the last key
of a Topic cannot be removed (see [Keys and aliases](#keys-and-aliases)). A key
that names no Topic is not an error: every supplied position reports `not_set`
and no Topic data changes. The removed keys stop matching in every operation
and in lexical search the moment the call returns, and are free for any Topic
of the bot.

The arguments, flags and MCP parameters are
[`alias-add`'s](#recall-topic-alias-add), with the keys to remove as the
aliases: `<alias>...` and `--aliases-file <path>` are the `aliases` parameter,
and `--owner` names the bot whose Topic to remove keys from.

Every position reports `not_set`: its folded key is not a key of the addressed
Topic at completion. This includes duplicates, missing keys, a missing
addressing Topic and a repeated removal of the addressing alias itself. A key
belonging to another Topic is untouched. Removing the addressing alias does
not say that the surviving Topic was deleted. See
[Topic write results and retries](#topic-write-results-and-retries).

A remove is all or nothing and one transaction, and it never makes the bot's
other writes wait. It checks no Topic, value, storage or key cap and no
embedding bound, so a bot over every limit can remove keys; only the two per-call
limits apply (see [Topic input](#topic-input)), and a call that would leave
the Topic with no keys is refused. The table has only `POSITION` and `OUTCOME`,
one row per supplied position. `--json` prints only `{"outcomes":["not_set",...]}`,
plus one final newline, matching [`recall_topic_alias_remove`](#recall_topic_alias_remove).

Worked example (the Topic held the keys `Example Person` and `Example Alias`):

```
$ recall --principal work:U0EXAMPLE01 topic alias-remove "Example Person" "example alias" "Unknown Key"
POSITION  OUTCOME
0         not_set
1         not_set
$ recall --principal work:U0EXAMPLE01 topic alias-remove "Example Person" "EXAMPLE PERSON"
recall: aliases: removing every key of the Topic is not allowed; delete the Topic instead
```

Exit codes and parse errors (with `topic alias-remove:` as the command) are
`alias-add`'s. **Refusals, earliest first** are `alias-add`'s through the
per-call limits, with the unreadable-file text `topic alias-remove:
--aliases-file: cannot read the input`, and no other tier 7 text, no tier 9 text
and no bound text, then:

| Order | Condition | Text (after `recall: `) |
|-------|-----------|-------------------------|
| 8 | The call would leave the Topic with no keys | `aliases: removing every key of the Topic is not allowed; delete the Topic instead` |

A key that names no Topic is refused at tiers 1 to 5 and by the two per-call limits
only. No text repeats what was submitted, and the refusals write no
`invocation_log` row.

---

### `recall topic merge`

```
recall topic merge <into-key> <from-key> [--owner <id>] [--intent <text>]
                   [--json] [--state-dir <path>]
                   [--principal <id> | --principal-env <VAR>]
```

[Merge two Topics](#merging-topics) of one owner atomically, keeping the
into-Topic's display key. Either argument may name any key of its Topic, in any
case. A merge cannot be undone. Topics are private to their owner and readable
by admin, and are unrelated to the `topic_summary` field of message results.

| Argument or flag | MCP parameter | Default | Meaning |
|------------------|---------------|---------|---------|
| `<into-key>` | `into_key` | — | Required by the call. Any key of the Topic that survives. |
| `<from-key>` | `from_key` | — | Required by the call. Any key of the Topic merged away. |
| `--owner <id>` | `owner` | — | [Admin only](#admin-writes), and then required: the bot whose Topics to merge, for example `work:U0EXAMPLE01`. Any other caller that supplies it, empty or its own identity included, is refused. |
| `--intent <text>` | `intent` | — | Why the call is made. Recorded only in the query log; no effect on results. |
| `--json` | — | `false` | Print the exact object [`recall_topic_merge`](#recall_topic_merge) returns, plus one final newline. |

The [Topic input](#topic-input) key rules apply to both arguments. Zero or one
positional argument parses: the missing parameter is a tier-5 refusal, in
`into_key`, `from_key`, `owner` order. More than two is the fixed tier-1 error
`recall: topic merge: too many arguments`. Other parse errors are
[`add`'s](#recall-topic-add), with `topic merge:` as the command and only
`--owner`, `--intent` and `--json` as its own flags.

The result is only `{"outcome":"merged"}` when both supplied keys currently
identify the same live Topic, whether joined by this attempt or already
together. Otherwise it is `{"outcome":"not_found","missing":...}`, with
`missing` equal to `into_key`, `from_key` or `both`; `missing` is omitted for
`merged`. See [Topic write results and retries](#topic-write-results-and-retries).
Both outcomes exit 0; a refusal exits 1 with no stdout. The
[secrets reader's fixed admin-secret line](#caller-declaration) may precede
other stderr output as for the other Topic calls.
Without `--json`, output is only `outcome: <outcome>` and, for `not_found`,
`missing: <parameter>` on the following line.

For example, create the two Topics and the survivor's alias:

```sh
recall --principal work:U0EXAMPLE01 topic add "Example Person" "likes tea"
recall --principal work:U0EXAMPLE01 topic alias-add "Example Person" "Example Alias"
recall --principal work:U0EXAMPLE01 topic add "Example Nickname" "likes tea" "likes cats"
```

Then:

```
$ recall --principal work:U0EXAMPLE01 topic merge "Example Alias" "Example Nickname"
outcome: merged
$ recall --principal work:U0EXAMPLE01 topic merge "Example Person" "Example Nickname"
outcome: merged
$ recall --principal work:U0EXAMPLE01 topic merge "Example Person" "Example Missing"
outcome: not_found
missing: from_key
```

`topic list` now shows one Topic, display key `Example Person`, with aliases
`Example Alias` and `Example Nickname`; `topic get "Example Alias"` shows
`likes tea`, then `likes cats`.

**Refusals, earliest first:** tier 1 parsing, tier 2 database, tier 3 caller,
tier 4 admin targeting, then tier 5 `into_key`, `from_key` and admin's `owner`,
then only the tier-7 [merge bound](#the-merge-bound), for two different existing
Topics. The exact key and bound texts are in the [catalogue](#errors).
Two keys already identifying the same live Topic and `not_found` check no bound. No Topic, value, storage or size
cap is checked, so merge works over lowered caps; there is no tier 6, 8 or 9
refusal. No refusal repeats what was submitted, and tiers 2 onward write no
`invocation_log` row. [Staged merges](#staged-merges) have the same results and
refusals. The [write retry rules](#topic-write-results-and-retries) apply,
including request-end cancellation.

---

### `recall topic owners`

```
recall topic owners [--k <n>] [--max-total <n>] [--cursor <c>]
                    [--intent <text>] [--json]
                    [--state-dir <path>]
                    [--principal <id> | --principal-env <VAR>]
```

List the owners that hold at least one live [Topic](#topics), with each
owner's Topic, value and byte counts, a page at a time. It is admin only: an
accepted bot gets `admin caller required`, with or
without a cursor. It takes no target. `--owner` is parsed so that it can be
refused: an admin that supplies it, even empty, gets
`owner: not accepted by this operation`. The command takes no positional
argument. Its other flags are `list`'s, with the same defaults and
exclusivity: `--k` `25` (at most `1000`), `--max-total` unbounded (so a default
chain returns every owner), `--cursor` and `--intent`. The MCP parameters are
[`recall_topic_owners`](#recall_topic_owners)'s.

The table has the columns `OWNER` (the identity as stored, not quoted),
`TOPICS`, `VALUES` and `BYTES`, sorted by identity bytewise, then the trailer.
Each row's counts are those of
[`recall topic usage`](#recall-topic-usage) for that owner. An owner with no
live Topic is not listed.

```
$ recall --principal-env ADMIN_CALLER topic owners
OWNER             TOPICS  VALUES  BYTES
work:U0EXAMPLE01  1       2       33
work:U0EXAMPLE02  3       10      412

--- (no more results)
```

(`ADMIN_CALLER` is set as in [`recall topic usage`](#recall-topic-usage).) A
bot gets `recall: admin caller required`. `--json` prints the object
[`recall_topic_owners`](#recall_topic_owners) returns, `{"results", "has_more",
"more_beyond_budget", "cursor"}`, plus one final newline; each result is
`{"owner", "topics", "values_used", "bytes_used"}`. A cursor carries admin's
marker and no target, so the continuation is `recall topic owners --cursor <c>`
with no other parameter.

Exit codes, parse errors (with `topic owners:` as the command) and the trailer
lines are [`get`'s](#recall-topic-get). Refusals, earliest first:

| Order | Condition | Text (after `recall: `) |
|-------|-----------|-------------------------|
| After 1 (CLI only) | `topics.yaml` is invalid; `RECALL_QUERY_LOG` has an invalid value | The `topics config … invalid: …` line; the [`RECALL_QUERY_LOG`](#caller-declaration) message |
| 2 | An existing database cannot be opened or read | `database unavailable` |
| 3 | The caller is neither an accepted owner nor admin | `accepted caller identity required` |
| 4 | The caller is not admin | `admin caller required` |
| 5, with a cursor | A fresh parameter beside it | `cursor is exclusive with fresh-query parameters; remove: <names>` |
| 5, with a cursor | The cursor cannot be used by this caller for this call | `cursor: not valid for this call; re-issue the call without a cursor` |
| 5, without | `--k` out of range; `--max-total` below 1 | `k: must be >= 1 (got <n>)`; `k: must be <= 1000 (got <n>)`; `max_total: must be >= 1 (got <n>)` |
| 5, without | Admin supplied `--owner` | `owner: not accepted by this operation` |

An `--owner` beside a cursor is a fresh parameter and is named by the
exclusivity text instead. No text repeats what was submitted, and the refusals
write no `invocation_log` row.

---

### `recall supervise` (CLI-only)

```
recall supervise run
recall supervise stop
recall supervise restart <child>
```

Operator commands for recall's supervisor, which keeps `recall serve` and
its two sidecars, the embedder and the chunker, running. `run` supervises in
the foreground until stopped; `stop` stops the supervisor and every process
it started and keeps them stopped until the next start; `restart <child>`
stops one supervised child and launches it again at once, leaving the others
running. Accepted child names: `serve`, `embedder`, `chunker`. Launch
parameters come from `supervisor.yaml`, not from flags. Start order, the
readiness bound, port conflicts, the children's environments and logs are in
the
[operator setup guide's Supervisor section](../operator/setup.md#supervisor).

**Rationale for CLI-only surface:** the supervisor manages the processes that
serve MCP, so it cannot itself be an MCP tool, and it is an operator command,
not an agent capability.

Exit behaviour:

| Invocation | Outcome | Exit |
|------------|---------|------|
| `recall supervise` | Prints the group's help | 0 |
| `run`, stopped by `stop`, `SIGTERM` or `SIGINT` | Stops every child, serve first; no output | 0 |
| `run`, `supervisor.yaml` missing or invalid | The config refusal line alone on stderr (see the [setup guide](../operator/setup.md#refusal)); starts nothing | 1 |
| `run`, another supervisor running | `recall: supervise run: another recall supervisor is already running; nothing started` | 1 |
| `run`, stop marker set | The stop-marker refusal naming the marker's path (text in the [setup guide](../operator/setup.md#control-directory-and-stop-marker)); starts nothing | 1 |
| `stop` | stdout: `supervisor (pid <n>) stopped` or `no supervisor was running`; one line per child it stopped itself (children left by a supervisor that died, stopped serve first, then the chunker, then the embedder); then `stop marker set; nothing is relaunched until the next start` | 0 |
| `stop`, the supervisor or a child could not be stopped | `recall: supervise stop: <reason>`, after any lines for what it did stop | 1 |
| `restart <child>` (`serve`, `embedder` or `chunker`) | stdout: `<child> restarted: pid <old> -> pid <new>` (`<child> restarted: pid <new>` when the child had no process) | 0 |
| `restart <child>`, no supervisor running | `recall: supervise restart: no recall supervisor is running` | 1 |
| `restart <child>`, the child's executable could not be started | `recall: supervise restart: <child> could not be launched; see the supervisor log` | 1 |
| `restart <sidecar>`, the launch is held back (e.g. `port_conflict`) | `recall: supervise restart: <sidecar> was not launched: <reason>; the supervisor retries it under the restart backoff` | 1 |
| `restart <other>` | `recall: supervise restart: "<other>" is not a supervised child; restartable: serve, embedder, chunker` (`cli_validation`) | 1 |
| `restart` with no child, or an unknown action | Parse error and usage (`cli_parse`) | 1 |
| Any action with `--state-dir`, whatever its value (an empty one included) | `recall: supervise: --state-dir does not apply; the supervised state directory is serve.state_dir in supervisor.yaml` | 1 |
| Any action with `--principal` or `--principal-env` | `recall: --principal and --principal-env declare a caller; recall serve, recall supervise and recall secrets do not accept them` (`cli_validation`; see [Caller declaration](#caller-declaration)) | 1 |

The `cli_validation` and `cli_parse` rejections are recorded to
`invocation_log` like every other CLI rejection; the other refusals record
nothing.

---

### `recall secrets check-exposure` (CLI-only, operator only)

```
recall secrets check-exposure [--state-dir <path>]
```

Counts where the values of recall's secrets file appear, without printing
any value. It reads the secrets file itself (`RECALL_SECRETS_FILE`, else the
default location; see the
[operator setup guide](../operator/setup.md#3c-secrets-file-and-admin)) with
the same load checks as every other reader, and searches for every non-empty
value in it, whatever its key:

| Location | What is searched |
|----------|------------------|
| `supervisor log`, `serve log`, `embedder log`, `chunker log` | Each writer's `<name>.log` and rotated `<name>.log.<n>` files, in `log_dir` from `supervisor.yaml`, in the running supervisor's log directory and in `logs` inside the state directory |
| `respawn loop log` | `loop.log` in the supervisor's control directory |
| `query_log`, `query_results`, `topic_query_log`, `invocation_log` | Every cell of the state directory's log tables, opened read-only without migration; `topic_query_log.topic_params_json` includes submitted Topic keys and aliases |
| `CLI status, undeclared`, `CLI status, as admin` | `recall status` output, table and JSON, produced in-process |
| `MCP status, undeclared`, `MCP status, as admin` | `recall_status` called on `127.0.0.1:<serve.mcp_port>`, the second time with the admin secret in the `X-Recall-Principal` header, sent only to that host and port; a redirect is never followed |
| `respawn loop arguments`, `respawn loop environment`, `supervisor arguments`, `supervisor environment` | The running respawn loop's and supervisor's command line and environment |
| `serve arguments`, `serve environment`, `embedder arguments`, `embedder environment`, `chunker arguments`, `chunker environment` | Each supervised child's command line and environment |

Each value is matched as written and in its JSON string forms without the
surrounding quotes, with and without HTML escaping. Identical forms are
searched only once. This includes a secret pasted as a Topic key or alias,
even when it combines quotes or backslashes with `<`, `>` or `&`.
The state directory is `--state-dir` when given, else
`serve.state_dir` from `supervisor.yaml`, else the default. Processes are
found only through the supervisor's own records, never by name.

**Output.** Exactly one line per location, in the order above, on stdout,
and nothing else:

```
<location>: <count>
<location>: not searched (<reason>)
```

A location that cannot be found or read is reported `not searched` with a
fixed reason, never `0`. A missing table reports
`not searched (the table is not in the database)` without preventing searches
of the other tables.
The "as admin" locations are not searched unless the
admin secret is `present`. A run that searches writes no file, no database
row and no `invocation_log` row; SQLite may create the database's empty
`-wal` and `-shm` files when serve is not running.

| Outcome | Exit |
|---------|------|
| Every location searched, every count `0` | 0 |
| Any count above `0`, or any location `not searched` | 1 (the report says why; nothing more on stderr) |
| Secrets file missing, failing a load check, or holding no non-empty value | 1, with one stderr line ending `; nothing searched`, such as `recall: secrets file "<path>" does not exist; nothing searched`; no report |
| State directory cannot be resolved | 1, with one stderr line ending `; nothing searched`; no report |
| `--principal` or `--principal-env` given | 1, `cli_validation` (see [Caller declaration](#caller-declaration)) |

What to do with a non-zero count is in the
[operator setup guide](../operator/setup.md#secrets-exposure-check).

**Rationale for CLI-only surface:** the command reads the operator's secrets
file and, for its admin status check, uses the admin secret, so it must never
be callable by a model. It is the one documented exception to the secrets
file's reader list
([engineering best practices — Secrets](../architecture/engineering-best-practices.md#secrets)).
`recall secrets` with no subcommand prints the group's help.

---

### `recall install visibility-config` (CLI-only, install step)

```
recall --state-dir <path> install visibility-config
```

The step `make install` runs, with the binary it has just installed, to
write the empty `visibility.yaml` before any connector exists. It is not an
operator command: the `recall install` group and its one subcommand are
hidden from `--help`. What it decides and prints is in the
[operator setup guide](../operator/setup.md#empty-visibilityyaml).

**Rationale for CLI-only surface:** it is an install step, not an agent
capability. Its decision needs recall's config loaders and the latch
schema, which the Makefile cannot read, so install hands it to recall.

- **State directory taken as given.** `--state-dir` is required.
  `RECALL_STATE_DIR` and the default state directory never apply.
- **Never creates the database.** Not on any path, including its own
  rejections: none of them is recorded in `invocation_log`, because that
  write would create the database (see the
  [evidence contract](../operator/setup.md#the-invocation-log--evidence-contract)).

| Invocation | Outcome | Exit |
|------------|---------|------|
| `recall install` | Prints the group's help | 0 |
| `visibility.yaml` present | stdout: `install: kept the existing <state>/visibility.yaml (never overwritten)`; nothing is touched | 0 |
| Absent, not a connector deployment | stdout: `install: created <state>/visibility.yaml (empty: visibility defaults)` | 0 |
| Absent, a connector deployment or cannot be established | stderr: the fixed warning in the [setup guide](../operator/setup.md#empty-visibilityyaml); nothing is written | 0 |
| An I/O failure (for example, the state directory is a regular file or cannot be created) | `recall: install visibility-config: <error>`; nothing is written | 1 |
| No `--state-dir` | `recall: install visibility-config: --state-dir is required` (`cli_validation`) | 1 |
| An empty or whitespace-only `--state-dir` | `recall: --state-dir: empty value; give a state directory, or omit the flag to use RECALL_STATE_DIR or the default` (`cli_validation`; see the [global flags](#cli-recall)) | 1 |
| An unknown flag | `recall: unknown flag: <flag>` (`cli_parse`) | 1 |
| An extra argument, or an unknown step under `recall install` | `recall: unknown command "<arg>" for "<command>"` and usage (`cli_parse`) | 1 |
| `--principal` or `--principal-env` given | `recall: --principal and --principal-env declare a caller; recall serve, recall supervise and recall secrets do not accept them` (`cli_validation`; see [Caller declaration](#caller-declaration)) | 1 |

The `cli_validation` and `cli_parse` rejections are classified like every
other CLI rejection but write no `invocation_log` row, and no rejection
creates the state directory.

---

## MCP tools

The MCP surface is served over two transports:

- **Streamable HTTP** on a dedicated loopback listener at
  `127.0.0.1:<--mcp-port>` (default port `7318`). The bind host is structurally
  hard-coded to `127.0.0.1`; no flag, environment variable, or config can expose
  it off-loopback. It speaks MCP protocol revisions 2025-11-25 and older, the
  ones its `server/discover` lists; any other request made under 2026-07-28
  gets the unsupported-protocol-version error (`-32022`) naming them, so the
  client falls back to `initialize`.

  **Request size limit.** The listener accepts MCP request bodies of up to
  16 MiB (16777216 bytes); a body of exactly that size is accepted. A larger
  body gets HTTP 413 with a `Content-Type` of `application/json` and a
  JSON-RPC error with code `-32600` (Invalid Request). For a request whose
  `id` was `7`:

  ```json
  {"jsonrpc":"2.0","id":7,"error":{"code":-32600,"message":"MCP request too large: the limit is 16777216 bytes"}}
  ```

  The error carries the request's own `id`, verbatim, when serve can read it
  unambiguously: the body is a single JSON object whose top-level `id` is a
  string or number and appears within the bytes serve reads. Those are the
  first 64 KiB of a body whose declared `Content-Length` is over the limit,
  and up to the limit plus one byte of any other body (chunked or of unknown
  length included). In every other case the `id` is `null`: a batch array,
  an absent `id`, an `id` that is not a string or number, an `id` past the
  bytes read, and any request that declares a length over the limit with
  `Expect: 100-continue`, which is refused before any of its body is read.
  With the `id` echoed, an MCP client such as one built on the go-sdk
  matches the error to its call, shows the message and keeps the session;
  with a `null` `id`, a go-sdk client reports a bare
  `Request Entity Too Large` and closes the session.

  A refused body is not dispatched to any tool, so it writes no `query_log`
  or `invocation_log` row. Requests without a body (the standalone stream
  `GET` and the closing `DELETE`) are not affected.
- **The `recall mcp-stdio` bridge**, which serves the same tools over
  stdin/stdout for stdio MCP clients, revision 2026-07-28 included, and
  forwards tool calls to that loopback listener, except a call too large for
  the request size limit above, which it answers itself (see
  [`recall mcp-stdio`](#recall-mcp-stdio)).

Both transports carry the same nineteen tools via the official
`modelcontextprotocol/go-sdk`, and the tool tables below apply identically to
both. Nineteen tools: `recall_query`, `recall_annotate`, `recall_status`,
`recall_poster_list`, `recall_poster_get`, `recall_poster_lookup`,
`recall_poster_conversations`, `recall_conversation_members`,
`recall_topic_usage`, `recall_topic_add`, `recall_topic_remove`,
`recall_topic_delete`, `recall_topic_get`, `recall_topic_list`,
`recall_topic_owners`, `recall_topic_search`, `recall_topic_alias_add`,
`recall_topic_alias_remove` and `recall_topic_merge`.

**Caller declaration.** An MCP caller declares who it is with the
`X-Recall-Principal` HTTP request header, never with a tool argument: no tool
schema has an identity parameter. The bridge sets the header from its
`--principal` or `--principal-env` flag and sends it only to the configured
loopback endpoint, never across a redirect (see
[`recall mcp-stdio`](#recall-mcp-stdio)); a client that talks Streamable HTTP
directly sets the same header itself. `recall serve` reads the header of the
HTTP request that carries each tool call, per request, and never caches it on
the session or the server, so two calls on one session can declare different
callers. An absent or empty header declares nothing. `recall_query`,
`recall_annotate`, `recall_status`, the membership tools
(`recall_poster_conversations`, `recall_conversation_members`) and
the Topic tools (`recall_topic_usage`, `recall_topic_add`,
`recall_topic_remove`, `recall_topic_delete`, `recall_topic_get`,
`recall_topic_list`, `recall_topic_owners`, `recall_topic_search`,
`recall_topic_alias_add`, `recall_topic_alias_remove`, `recall_topic_merge`) read it; the
poster record tools (`recall_poster_list`, `recall_poster_get`,
`recall_poster_lookup`) accept and ignore it. The
declaration's meaning is the CLI's ([Caller declaration](#caller-declaration))
and the refusals are in [Caller refusals](#caller-refusals). `recall serve`
never logs or records a request header.

### `recall_query`

Search or browse the index. Returns the shared paginated page envelope.

> **⚠ BREAKING CHANGE — `intent` is required on fresh `recall_query` calls.**
> Every fresh query (any call without a `cursor`) must supply a non-empty
> `intent`. A fresh call that omits it is rejected with:
> `recall_query: intent is required on fresh queries; pass the underlying
> natural-language question verbatim`. Existing MCP clients that do not pass
> `intent` will have all fresh queries fail until they are updated; cursor
> continuations are unaffected. This surface carries no changelog, so this
> callout is the record of the change.

| Parameter | Type | Default | Notes |
|-----------|------|---------|-------|
| `text` | string | (absent = browse) | Query payload. |
| `mode` | enum | `semantic` | `browse`, `lexical`, `semantic`, `hybrid`. Ignored when text absent. Mode semantics as in CLI [Retrieval mode](#retrieval-mode). While the embedder is down, a connector deployment serves `browse` and `lexical` and refuses `semantic` and `hybrid` (never downgraded to `lexical`); open mode refuses every mode (see [Retrieval mode](#retrieval-mode)). |
| `source` | string | — | Filter by source. |
| `scope` | string | — | Filter by scope. |
| `author` | string | — | Filter by author. |
| `poster` | string | — | Restrict to messages by every poster the value matches: a poster ID, or any name a poster has had, matched exactly. Must not be empty after normalization. Same resolution, `matched_posters` and paging as the CLI `--poster` (see [Poster filter](#poster-filter)). |
| `after` | string (RFC3339) | — | Lower timestamp bound. |
| `before` | string (RFC3339) | — | Upper timestamp bound. |
| `filters` | array of `{key, value?}` | — | Metadata-or-annotation predicates. Absent `value` = any-value key-exists; present `value` (including `""`) = strict equality. Same keys and matching as the CLI `--filter`, including the [connector metadata keys](#connector-metadata-keys) and their `mentions` rule. |
| `half_life_days` | number | Disabled | Recency-bias half-life in days. Same validation as CLI. |
| `intent` | string | **required on fresh queries** | The underlying natural-language question this query serves; pass it verbatim. **Required on every fresh query (no cursor)** — a fresh call that omits it or supplies only whitespace is rejected (see the breaking-change callout above). **Forbidden with `cursor`**: supplying both names `intent` in the cursor-exclusivity offender list. Diagnostics-only — whitespace-trimmed, stored in `query_log.intent`, no ranking effect; empty-after-trim = SQL NULL. |
| `k` | integer | `25` | Page size (max `1000`). |
| `max_total` | integer | `100` | Cumulative cap across the cursor chain. |
| `cursor` | string | — | Resume token. Exclusive with all fresh-query parameters (see [Shared pagination contract](#shared-pagination-contract)). Accepts only a cursor `recall_query` or `recall query` issued (see [Cursor binding](#cursor-binding)). |

Response: the shared `{results, has_more, more_beyond_budget, cursor?, total_matching?, request_id?, matched_posters?}`
JSON envelope, including the `more_beyond_budget` truncation-honesty flag (see
[more_beyond_budget](#more_beyond_budget)), which lands identically on both
surfaces. Browse responses add
[`total_matching`](#browse-total_matching); it
is absent on ranked responses. `request_id` is the page-level id described in the
CLI [`recall query` Output](#output) section (mint-on-fresh-query,
echoed-unchanged-on-continuation, absent-not-empty); on a refused query it rides
in the `TextContent` per [Query-refusal request id](#query-refusal-request-id).
`matched_posters` is present only when the call uses `poster`, as described
in [Poster filter](#poster-filter).
Each element of `results` is an envelope described in
[Result envelope shape](#result-envelope-shape) — see that section for
chunk vs. singleton discrimination (`timestamp_range`),
`matched_constituents` semantics and [`posters`](#posters-on-result-envelopes).
The filter parameters (`source`, `scope`, `author`, `poster`, `after`,
`before`, `filters`) apply to chunk envelopes per message, as described in
[Filters on chunk envelopes](#filters-on-chunk-envelopes).

In a [connector deployment](#connector-deployments), a `recall_query` call
first passes [the access gate](#the-access-gate), and an accepted caller
gets only its visible conversations, exactly as with
[`recall query`](#recall-query) (see [Read scoping](#read-scoping)).

The tool description states the same browse-truncation guidance the CLI `--help`
carries: no text = browse = newest-first truncation at `k`; add query text to
rank over the filtered population's full history (ranked modes filter-first, no
recency window); prefer `hybrid` for topical or persona questions about an
author; and the same author-vs-poster rule, with `author` and `poster` in place
of the CLI flags (see the author-vs-poster guidance under
[`recall query`](#recall-query)).

### `recall_annotate`

Attach tags and key/value entries to an item.

| Parameter | Type | Notes |
|-----------|------|-------|
| `item_id` | integer | Internal item ID (> 0). Mutually exclusive with `source` + `external_id`. |
| `source` | string | Source component. Paired with `external_id`. |
| `external_id` | string | External-ID component. Paired with `source`. |
| `tags` | array of string | Bare tags to attach. |
| `entries` | array of `{key, value}` | Key/value entries. `value` is required (empty string is valid). |

In a [connector deployment](#connector-deployments), enforced or disabled,
only [admin](#admin) may call `recall_annotate`, exactly as with
[`recall annotate`](#recall-annotate): every other caller, bots included,
gets the bare text `admin caller required` as a tool error (an `isError`
result, no tool-name prefix, no `request_id`), byte-identical to the CLI's
apart from its `recall: ` prefix, and nothing is written. Only two argument
checks run before this check, so every caller sees their errors: the
decode and [schema validation](#argument-validation) of the arguments (an
unknown property, a wrong type, an entry without `value`) and the item
reference (both forms, neither, an `item_id` not greater than 0, or `source`
without `external_id` or the reverse). The remaining input checks run after
the admin check and [the access gate](#the-access-gate), so only admin sees
them: no tags and no entries (`at least one tag or entry is required`), an
empty or whitespace-only tag, and an entry with an empty `key`. In open mode
every call proceeds.

### `recall_status`

Takes no arguments. Returns the `availability.Status` JSON struct — the same
struct `recall status --json` emits, including the
[supervisor block](#supervisor-block) under the same presence rule, the
`query_modes_served` element under the same presence rule
([`recall status`](#recall-status)), and the
mode, mode warnings, config problem and connector health of
[Connector deployment status](#connector-deployment-status). `recall
serve` reads the block and the connector health from its own state directory,
so for the same state directory both surfaces return the same block and the
same health. The connector entries' `thread_horizon`,
`thread_reread_window`, `rescan_window` and `rescan_period`, like the set of
enabled instances, come from each
process's own `connectors.yaml`, so after an edit to it without a serve
restart the one-shot `recall status` shows the new values while serve still
runs with, and reports, the old ones. `recall_status`'s `admin_secret.state` is the state `recall serve` read from
the secrets file at start, so after a change to the file the two surfaces can
differ until serve restarts.

In a connector deployment the struct is scoped to the caller exactly as
`recall status` is: the same caller block, conversation rows, admin-only
`lag`, admin-only connector `request_counts` and DM-list warning
`poster_ids` (the warning and its `bot_count` reach every caller),
upgrade-count redaction, and the same [Topic block](#topic-block) for the
same state
([Caller-scoped status](#caller-scoped-status)). The caller is declared
through the `X-Recall-Principal` header, never a tool argument (see
[MCP tools](#mcp-tools)); `recall_status` takes no arguments, never
refuses and always returns the struct.

### `recall_poster_list`

List [poster records](#poster-records), sorted by poster ID ascending
(bytewise). The parameters mirror
[`recall poster list`](#recall-poster-list) one to one. There is no identity
parameter: poster records are not private, and every caller gets the same
list (see [Privacy and limits](#privacy-and-limits)).

| Parameter | Type | Default | CLI flag | Notes |
|-----------|------|---------|----------|-------|
| `bot` | boolean | Absent: no bot filter | `--bot` | `true` keeps posters flagged as bots, `false` posters flagged as non-bots. A poster whose flag is unknown matches neither. |
| `source` | string | Absent: no filter | `--source` | Keeps posters of one connector instance. An instance name, never a kind. Must not be empty. |
| `include_gone` | boolean | `true` | `--include-gone` | `false` drops posters known to be gone. |
| `k` | integer | `25` | `--k` | Page size, max `1000`. |
| `max_total` | integer | `100` | `--max-total` | Delivery budget across the cursor chain. |
| `cursor` | string | — | `--cursor` | Resume token from a prior `recall_poster_list` page. Exclusive with every other parameter (see [Cursor exclusivity](#cursor-exclusivity)); resumes only a poster list (see [Cursor binding](#cursor-binding)). |

Response: the shared poster page `{results, has_more, more_beyond_budget, cursor?}`
as JSON, in `structuredContent` and as the text of one `TextContent`. The
text is byte-identical to `recall poster list --json` without its final
newline. Paging follows the [Shared pagination contract](#shared-pagination-contract);
filters and ordering are in [Poster list semantics](#poster-list-semantics);
rejections are in [Poster errors](#poster-errors).

### `recall_poster_get`

Get one poster's [record](#poster-record), including its name history. No
identity parameter (see [Privacy and limits](#privacy-and-limits)).

| Parameter | Type | CLI form | Notes |
|-----------|------|----------|-------|
| `poster_id` | string, required | `<poster-id>` positional | `<instance>:<native-id>`, for example `work:U0EXAMPLE01`. |

Response: the poster record as JSON, in `structuredContent` and as the text of
one `TextContent`, byte-identical to `recall poster get --json` without its
final newline. An unknown `poster_id` is a not-found tool error naming the ID
(see [Poster errors](#poster-errors)).

### `recall_poster_lookup`

Find posters by name: every poster scoring at least `0.30` is returned, ranked
by score descending, then `poster_id` ascending, under its best-matching name.
Nothing is auto-picked: when several posters match, all of them are returned
and the choice is the caller's. The parameters mirror
[`recall poster lookup`](#recall-poster-lookup) one to one. There is no
identity parameter: poster records are not private, and every caller gets the
same candidates (see [Privacy and limits](#privacy-and-limits)).

| Parameter | Type | Default | CLI form | Notes |
|-----------|------|---------|----------|-------|
| `name` | string | — | `<name>` positional | Required unless `cursor` is given. Passed as typed; case, accents, extra whitespace and one leading `@` are ignored. A name that is empty after [normalization](#name-matching) is rejected. |
| `exact` | boolean | `false` | `--exact` | `true` returns only posters with a name equal to `name` after normalization (score `1`, `match_kind` `exact`). See [Exact mode](#exact-mode). |
| `k` | integer | `25` | `--k` | Page size, max `1000`. |
| `max_total` | integer | `100` | `--max-total` | Delivery budget across the cursor chain. |
| `cursor` | string | — | `--cursor` | Resume token from a prior `recall_poster_lookup` page. Exclusive with every other parameter (see [Cursor exclusivity](#cursor-exclusivity)); resumes only a poster lookup (see [Cursor binding](#cursor-binding)). |

Response: the lookup page `{results, has_more, more_beyond_budget, cursor?}`
as JSON, in `structuredContent` and as the text of one `TextContent`. The text
is byte-identical to `recall poster lookup --json` without its final newline.
The candidate fields, exact mode and paging are in
[Poster lookup results](#poster-lookup-results); scores and kinds are in
[Name matching](#name-matching); rejections are in
[Poster errors](#poster-errors). Each page re-ranks the current data, so a
lookup chain may skip or repeat a poster whose names change while the chain is
being paged, where a poster-list chain never does; re-issue a fresh lookup
when names may have changed.

The tool description states the normalization, the match kinds best first,
the `0.30` threshold, the order, that nothing is auto-picked, the result
fields, exact mode, the page shape with the `k` and `max_total` defaults, the
cursor rules, the skip-or-repeat caveat and that poster records are not
private, as `recall poster lookup --help` does.

### `recall_poster_conversations`

List the conversations where a poster is a current member, within the
conversations the caller can see (admin: all), sorted by conversation
reference ascending (bytewise). The parameters mirror
[`recall poster conversations`](#recall-poster-conversations) one to one.
There is no identity parameter: the caller is declared through the
`X-Recall-Principal` header (see [MCP tools](#mcp-tools)). What the caller
can see, and what an unknown poster gives, are in
[Membership filtering](#membership-filtering).

| Parameter | Type | Default | CLI form | Notes |
|-----------|------|---------|----------|-------|
| `poster_id` | string | — | `<poster-id>` positional | Required unless `cursor` is given. `<instance>:<native-id>`, for example `work:U0EXAMPLE01`. |
| `k` | integer | `25` | `--k` | Page size, max `1000`. |
| `max_total` | integer | `100` | `--max-total` | Delivery budget across the cursor chain. |
| `cursor` | string | — | `--cursor` | Resume token from a prior `recall_poster_conversations` page. Exclusive with every other parameter (see [Cursor exclusivity](#cursor-exclusivity)); resumes only a poster-conversations listing (see [Cursor binding](#cursor-binding)). |

Response: the page `{results, has_more, more_beyond_budget, cursor?}` as
JSON, in `structuredContent` and as the text of one `TextContent`,
byte-identical to `recall poster conversations --json` without its final
newline. Each element of `results` is a
[poster conversation entry](#poster-conversation-entry); rejections and
refusals are in [Membership errors](#membership-errors).

### `recall_conversation_members`

List the current members of a conversation the caller can see (admin: any),
sorted by poster ID ascending (bytewise). The parameters mirror
[`recall conversation members`](#recall-conversation-members) one to one.
There is no identity parameter: the caller is declared through the
`X-Recall-Principal` header (see [MCP tools](#mcp-tools)). A conversation
the caller cannot see gives the same empty page as one that does not exist
(see [Membership filtering](#membership-filtering)).

| Parameter | Type | Default | CLI form | Notes |
|-----------|------|---------|----------|-------|
| `conversation` | string | — | `<conversation-ref>` positional | Required unless `cursor` is given. `<instance>:<native-conversation-id>`, for example `work:C0EXAMPLE01`. |
| `k` | integer | `25` | `--k` | Page size, max `1000`. |
| `max_total` | integer | `100` | `--max-total` | Delivery budget across the cursor chain. |
| `cursor` | string | — | `--cursor` | Resume token from a prior `recall_conversation_members` page. Exclusive with every other parameter (see [Cursor exclusivity](#cursor-exclusivity)); resumes only a conversation-members listing (see [Cursor binding](#cursor-binding)). |

Response: the page `{results, has_more, more_beyond_budget, cursor?}` as
JSON, in `structuredContent` and as the text of one `TextContent`,
byte-identical to `recall conversation members --json` without its final
newline. Each element of `results` is a
[conversation member entry](#conversation-member-entry); rejections and
refusals are in [Membership errors](#membership-errors).

The two tool descriptions state the entry fields, the sort order, that a
malformed ID is an error, the empty-page rules, the page shape with the `k`
and `max_total` defaults, the cursor rules and that conversation membership
is protected, as the commands' `--help` does.

### `recall_topic_add`

Add values to one of the caller's Topics, creating it on its first add. The
semantics are those of [`recall topic add`](#recall-topic-add): the display
key, appending in call order, the outcomes and their 0-based positions,
all-or-nothing, the refusals in tier order and the
[embedding bound](#the-embedding-bound). There is no identity parameter: the
caller is declared through the `X-Recall-Principal` header (see
[MCP tools](#mcp-tools)).

| Parameter | Type | Default | CLI form | Notes |
|-----------|------|---------|----------|-------|
| `key` | string | — | first argument | Required by the call, not the schema. |
| `values` | array of strings | — | arguments after the key, then `--values-file` | At least one is required by the call. Each element is one value, kept exactly. |
| `owner` | string | — | `--owner` | Admin only, and then required. |
| `intent` | string | — | `--intent` | Recorded only in the query log; no effect on results. |

All four parameters are optional in the schema, which is hand-written and
declares types only: no `required`, enum, length or format, and unknown
properties are refused. The rules above are enforced by the call, not the
schema. The CLI's input conveniences (a file, standard input, U+0000
separation) do not exist here: `values` is the whole list, and the
[input limits](#topic-input) count its elements and their raw text bytes.

Response: `{"outcomes"}` as JSON, in `structuredContent` and as the
text of one `TextContent`, byte-identical to `recall topic add --json` without
its final newline:

```json
{
  "outcomes": [
    "stored",
    "stored"
  ]
}
```

A refusal is a tool error (`isError`) whose text is the bare catalogue text,
with no tool-name prefix, no request id and no echo of what was submitted,
for example `values: none given`: the CLI's text without `recall: `. Arguments
that fail the schema get the texts in
[Argument validation](#argument-validation), and string arguments, `values`
elements included, are decoded without repair there. Serve classifies the
caller against the deployment, admin secret and `topics.yaml` it read at start
(see [Topics](#topics)), and cancels the write when the call's HTTP request
ends (see [Large adds](#large-adds)).

The tool description is the command's long help: it states the parameters, the
outcomes, the result, the value-input rules that apply, the refusals in tier
order, the large-add note, that Topics are private to their owner and readable
by admin, and that Topics are unrelated to the `topic_summary` field.

### `recall_topic_remove`

Remove values from one of the caller's Topics. The semantics are those of
[`recall topic remove`](#recall-topic-remove): exact-bytes matching, a value
repeated in the call reporting `not_stored` at every position, the
last value deleting the Topic, the outcomes and their 0-based positions,
all-or-nothing, and the refusals in tier order. There is no identity parameter:
the caller is declared through the `X-Recall-Principal` header (see
[MCP tools](#mcp-tools)).

| Parameter | Type | Default | CLI form | Notes |
|-----------|------|---------|----------|-------|
| `key` | string | — | first argument | Required by the call, not the schema. Any key of the Topic. |
| `values` | array of strings | — | arguments after the key, then `--values-file` | At least one is required by the call. Each element is one value, matched by its exact bytes. |
| `owner` | string | — | `--owner` | Admin only, and then required. |
| `intent` | string | — | `--intent` | Recorded only in the query log; no effect on results. |

The schema is hand-written and declares types only, as for
[`recall_topic_add`](#recall_topic_add), whose notes on the CLI's input
conveniences and both per-call limits apply here.

Response: `{"outcomes"}` as JSON, in `structuredContent` and
as the text of one `TextContent`, byte-identical to `recall topic remove --json`
without its final newline:

```json
{
  "outcomes": [
    "not_stored",
    "not_stored"
  ]
}
```

A key that names no Topic gives `not_stored` at every supplied position. Refusals are tool errors with the bare
catalogue text, as for `recall_topic_add`, with no cap or bound text among them.
Remove follows the [write retry rules](#topic-write-results-and-retries),
including request-end cancellation.

The tool description is the command's long help: it states the parameters, the
outcomes, the result, the value-input rules, the refusals in tier order, the
staged-remove note, that Topics are private to their owner and readable by
admin, and that Topics are unrelated to the `topic_summary` field.

### `recall_topic_delete`

Delete one of the caller's Topics, named by any of its keys, with its keys and
values. The semantics are those of
[`recall topic delete`](#recall-topic-delete): the immediate effect on reads and
usage, `state: absent` including a key that names no Topic, and the refusals in tier order. There is no identity parameter.

| Parameter | Type | Default | CLI form | Notes |
|-----------|------|---------|----------|-------|
| `key` | string | — | the argument | Required by the call, not the schema. |
| `owner` | string | — | `--owner` | Admin only, and then required. |
| `intent` | string | — | `--intent` | Recorded only in the query log; no effect on results. |

Response: only `{"state":"absent"}` as JSON, in `structuredContent` and as
the text of one `TextContent`, byte-identical to `recall topic delete --json`
without its final newline. Refusals and schema rules are as for
`recall_topic_remove`; the [write retry rules](#topic-write-results-and-retries)
include request-end cancellation. The tool description states the parameters,
the result, the refusals in tier order, that a delete is one transaction and
never makes the bot's other writes wait, that Topics are private to their owner
and readable by admin, and that Topics are unrelated to the `topic_summary`
field.

### `recall_topic_usage`

Show a bot's Topic usage and limits. The parameters mirror
[`recall topic usage`](#recall-topic-usage) one to one, and the semantics
(owner and admin rules, the six figures, the refusals in tier order,
availability) are the CLI section's. There is no identity parameter: the
caller is declared through the `X-Recall-Principal` header (see
[MCP tools](#mcp-tools)).

| Parameter | Type | Default | CLI form | Notes |
|-----------|------|---------|----------|-------|
| `owner` | string | — | `--owner` | Admin only, and then required. |
| `intent` | string | — | `--intent` | Recorded only in the query log; no effect on results. |

Both parameters are optional in the schema, which declares types only; the
rules above are enforced by the call, not the schema.

Response: the six figures as JSON, in `structuredContent` and as the text of
one `TextContent`, byte-identical to `recall topic usage --json` without its
final newline:

```json
{
  "topics_used": 0,
  "topics_limit": 100,
  "values_used": 0,
  "values_limit": 25000,
  "bytes_used": 0,
  "bytes_limit": 26214400
}
```

A refusal is a tool error (`isError`) whose text is the bare catalogue text,
with no tool-name prefix and no request id, for example
`accepted caller identity required`: the CLI's text without `recall: `.
Arguments that fail the schema get the texts in
[Argument validation](#argument-validation). Serve classifies the caller
against the deployment, admin secret and `topics.yaml` it read at start,
where the CLI loads them on every call (see
[Topics](#topics)).

The tool description is the command's long help: it states the
parameters, the result, the refusals in tier order, that Topics are private
to their owner and readable by admin, and that Topics are unrelated to the
`topic_summary` field.

### `recall_topic_get`

Read one of the caller's Topics back: its display key, aliases and values in
the order they were added, a page at a time. The parameters mirror
[`recall topic get`](#recall-topic-get) one to one, and the semantics (the
key rules, the admin `owner` rule, the not-found result, the refusals in tier
order) are the CLI section's. The caller is declared through the
`X-Recall-Principal` header (see [MCP tools](#mcp-tools)).

| Parameter | Type | Default | CLI form | Notes |
|-----------|------|---------|----------|-------|
| `key` | string | — | first argument | Fresh. Required by the call, not the schema, unless a cursor is given. |
| `k` | integer | `25` | `--k` | Fresh. At most `1000`. |
| `max_total` | integer | unbounded | `--max-total` | Fresh. |
| `cursor` | string | — | `--cursor` | Continues a chain. Exclusive with every fresh parameter. |
| `owner` | string | — | `--owner` | Fresh. Admin only, and then required unless a cursor is given. |
| `intent` | string | — | `--intent` | Fresh. Recorded only in the query log; no effect on results. |

All six are optional in the schema, which declares types only; the rules above
are enforced by the call. The paging rules are the
[Shared pagination contract](#shared-pagination-contract)'s.

Response, as JSON, in `structuredContent` and as the text of one `TextContent`,
byte-identical to `recall topic get --json` without its final newline:

```json
{
  "found": true,
  "display_key": "Example Person",
  "aliases": [],
  "results": [
    {
      "value": "likes tea"
    },
    {
      "value": "likes cats"
    }
  ],
  "has_more": false,
  "more_beyond_budget": false
}
```

`display_key` and `aliases` are on every page, as read at that page; `cursor`
is present only when `has_more` is true. A key that names no Topic is a result,
not an error, with `found` false, no `display_key` or `aliases` and no
results:

```json
{
  "found": false,
  "results": [],
  "has_more": false,
  "more_beyond_budget": false
}
```

No result carries a position, timestamp, internal ID or request id. A refusal
is a tool error (`isError`) whose text is the bare catalogue text, for example
`admin caller required`; arguments that fail the schema get the texts in
[Argument validation](#argument-validation). The tool description is the
command's long help.

### `recall_topic_list`

List the caller's Topics by folded display key, each with its aliases and
value count, with the caller's usage on every page. The parameters are
[`recall topic list`](#recall-topic-list)'s, one to one, and are
`recall_topic_get`'s without `key`; the semantics are the CLI section's.

| Parameter | Type | Default | CLI form | Notes |
|-----------|------|---------|----------|-------|
| `k` | integer | `25` | `--k` | Fresh. At most `1000`. |
| `max_total` | integer | unbounded | `--max-total` | Fresh. |
| `cursor` | string | — | `--cursor` | Continues a chain. Exclusive with every fresh parameter. |
| `owner` | string | — | `--owner` | Fresh. Admin only, and then required unless a cursor is given. |
| `intent` | string | — | `--intent` | Fresh. Recorded only in the query log; no effect on results. |

Response, byte-identical to `recall topic list --json` without its final
newline (`usage` is the object [`recall_topic_usage`](#recall_topic_usage)
returns):

```json
{
  "results": [
    {
      "display_key": "Example Person",
      "aliases": [],
      "values": 2
    }
  ],
  "usage": {
    "topics_used": 1,
    "topics_limit": 100,
    "values_used": 2,
    "values_limit": 25000,
    "bytes_used": 33,
    "bytes_limit": 26214400
  },
  "has_more": false,
  "more_beyond_budget": false
}
```

`cursor` is present only when `has_more` is true. No result carries a
position, timestamp, internal ID or request id. Refusals, schema errors and
the description are as for [`recall_topic_get`](#recall_topic_get).

### `recall_topic_owners`

List the owners that hold at least one live Topic, admin only. The parameters
are those of `recall_topic_list`, and `owner` is refused; the semantics are
[`recall topic owners`](#recall-topic-owners)'s.

| Parameter | Type | Default | CLI form | Notes |
|-----------|------|---------|----------|-------|
| `k` | integer | `25` | `--k` | Fresh. At most `1000`. |
| `max_total` | integer | unbounded | `--max-total` | Fresh. |
| `cursor` | string | — | `--cursor` | Continues a chain. Exclusive with every fresh parameter. |
| `owner` | string | — | `--owner` | Fresh. Not accepted: admin supplying it gets `owner: not accepted by this operation`. |
| `intent` | string | — | `--intent` | Fresh. Recorded only in the query log; no effect on results. |

Response, byte-identical to `recall topic owners --json` without its final
newline:

```json
{
  "results": [
    {
      "owner": "work:U0EXAMPLE01",
      "topics": 1,
      "values_used": 2,
      "bytes_used": 33
    }
  ],
  "has_more": false,
  "more_beyond_budget": false
}
```

`cursor` is present only when `has_more` is true. Refusals, schema errors and
the description are as for [`recall_topic_get`](#recall_topic_get); every
non-admin call gets `admin caller required`.

### `recall_topic_search`

Search the caller's Topic values by text, best match first, a page at a time.
The parameters mirror [`recall topic search`](#recall-topic-search) one to one,
and the semantics (the matching of [Search modes](#search-modes), the key rules,
the admin `owner` rule, the not-found result, the refusals in tier order) are
the CLI section's. The caller is declared through the `X-Recall-Principal`
header (see [MCP tools](#mcp-tools)). It is a read: the bridge retries it once,
and serve does not cancel it when the request ends.

| Parameter | Type | Default | CLI form | Notes |
|-----------|------|---------|----------|-------|
| `text` | string | — | first argument | Fresh. Required by the call, not the schema, unless a cursor is given. |
| `key` | string | every Topic | `--key` | Fresh. |
| `mode` | string | `semantic` | `--mode` | Fresh. Semantic ranks by meaning; hybrid combines it with an any-word lexical match; lexical matches every query word. See [Search modes](#search-modes). |
| `k` | integer | `25` | `--k` | Fresh. At most `1000`. |
| `max_total` | integer | `100` | `--max-total` | Fresh. |
| `cursor` | string | — | `--cursor` | Continues a chain. Exclusive with every fresh parameter. |
| `owner` | string | — | `--owner` | Fresh. Admin only, and then required unless a cursor is given. |
| `intent` | string | — | `--intent` | Fresh. Recorded only in the query log; no effect on results. |

All eight are optional in the schema, which declares types only (`mode` has no
enum, so a bad mode is the call's refusal, not a schema error); the rules above
are enforced by the call. The paging rules are the
[Shared pagination contract](#shared-pagination-contract)'s. Example arguments:

```json
{"text": "warm drink", "mode": "hybrid"}
```

To restrict it to one Topic:

```json
{"text": "warm drink", "mode": "hybrid", "key": "Example Person"}
```

Response, as JSON, in `structuredContent` and as the text of one `TextContent`,
byte-identical to `recall topic search --json` without its final newline. A
search across Topics:

```json
{
  "results": [
    {
      "value": "likes tea",
      "score": 0.01639344262295082,
      "display_key": "Example Person"
    }
  ],
  "has_more": false,
  "more_beyond_budget": false,
  "not_yet_searchable": 1
}
```

`found` appears only within one Topic (a `key`, or a cursor that follows one):
`true` with the results, or `false` with no results when the key names no
Topic, which is a result and not an error. `display_key`, the Topic's display
key and never an alias, appears only on results of a search across Topics.
`cursor` is present only when `has_more` is true. No result carries a position, timestamp, internal
ID or request id. A refusal is a tool error (`isError`) whose text is the bare
catalogue text, for example `text: not valid UTF-8`; arguments that fail the
schema get the texts in [Argument validation](#argument-validation). The tool
description is the command's long help. `not_yet_searchable` is present on every
semantic and hybrid page, including 0, and absent on lexical pages; its meaning
is in [Search modes](#search-modes). The CLI section's ordered refusals apply:
validation first, then tier 6's availability conditions, then the terminal
whole-query refusal. Topic errors have no request id or probe-timeout suffix.

### `recall_topic_alias_add`

Give one of the caller's Topics more keys. The semantics are those of
[`recall topic alias-add`](#recall-topic-alias-add): any key of the Topic
addresses it, aliases are equal keys, the outcomes and their 0-based positions,
all-or-nothing, the [alias-add bound](#the-alias-add-bound) and the refusals in
tier order. Alias add never creates a Topic. There is no identity parameter: the
caller is declared through the `X-Recall-Principal` header (see
[MCP tools](#mcp-tools)).

| Parameter | Type | Default | CLI form | Notes |
|-----------|------|---------|----------|-------|
| `key` | string | — | first argument | Required by the call, not the schema. Any key of the Topic. |
| `aliases` | array of strings | — | arguments after the key, then `--aliases-file` | At least one is required by the call. Each element is one alias. |
| `owner` | string | — | `--owner` | Admin only, and then required. An admin alias add [counts against the target](#admin-writes). |
| `intent` | string | — | `--intent` | Recorded only in the query log; no effect on results. |

The schema is hand-written and declares types only, as for
[`recall_topic_add`](#recall_topic_add), whose notes on the CLI's input
conveniences and both per-call limits apply here, with `aliases` for `values`.

Response: `{"outcomes"}` as JSON, in `structuredContent` and as the text
of one `TextContent`, byte-identical to `recall topic alias-add --json` without
its final newline:

```json
{
  "outcomes": [
    "set",
    "set"
  ]
}
```

Example arguments:

```json
{"key": "Example Person", "aliases": ["Example Alias", "example person"]}
```

A missing addressing Topic gives `not_set` at every supplied position: the
addition was not achieved. Refusals are tool errors with the bare catalogue
text, as for `recall_topic_add`, for example `aliases[0]: already a key of another Topic; merge the two Topics
instead`. Alias add follows the [write retry rules](#topic-write-results-and-retries),
including request-end cancellation.

The tool description is the command's long help: it states the parameters, the
outcomes, the result, the input rules, the refusals in tier order, the
staged-alias-add note, that Topics are private to their owner and readable by
admin, and that Topics are unrelated to the `topic_summary` field.

### `recall_topic_alias_remove`

Remove keys from one of the caller's Topics. The semantics are those of
[`recall topic alias-remove`](#recall-topic-alias-remove): the key that names the
Topic may be among those removed, every supplied position reports `not_set`,
the display key's promotion, the last key kept, the outcomes and their 0-based positions, all-or-nothing, and the refusals
in tier order. There is no identity parameter.

| Parameter | Type | Default | CLI form | Notes |
|-----------|------|---------|----------|-------|
| `key` | string | — | first argument | Required by the call, not the schema. Any key of the Topic. |
| `aliases` | array of strings | — | arguments after the key, then `--aliases-file` | At least one is required by the call. Each element is one key to remove. |
| `owner` | string | — | `--owner` | Admin only, and then required. |
| `intent` | string | — | `--intent` | Recorded only in the query log; no effect on results. |

The schema and the input notes are those of `recall_topic_alias_add`.

Response: `{"outcomes"}` as JSON, in `structuredContent` and as the text
of one `TextContent`, byte-identical to `recall topic alias-remove --json`
without its final newline:

```json
{
  "outcomes": [
    "not_set",
    "not_set"
  ]
}
```

Example arguments:

```json
{"key": "Example Person", "aliases": ["Example Alias", "Unknown Key"]}
```

A missing addressing Topic gives `not_set` at every supplied position. Refusals
are tool errors with the bare catalogue text, with no cap or bound text among
them. Alias remove follows the [write retry rules](#topic-write-results-and-retries),
including request-end cancellation. The tool description states the parameters, the outcomes, the result, the input rules, the refusals
in tier order, that an alias remove is all or nothing and one transaction and
never makes the bot's other writes wait, that Topics are private to their owner
and readable by admin, and that Topics are unrelated to the `topic_summary`
field.

Pagination for `recall_query`, `recall_poster_list`, `recall_poster_lookup`,
`recall_poster_conversations`, `recall_conversation_members` and the four
Topic reads is a `cursor` parameter on the tool itself, not a separate tool.

### `recall_topic_merge`

[Merge two Topics](#merging-topics) of the caller atomically, keeping the
into-Topic's display key. The parameters and semantics are
[`recall topic merge`](#recall-topic-merge)'s: the state result, irreversible
effect, [admin targeting](#admin-writes), key rules and refusals in tier order.
Topics are unrelated to `topic_summary`. The caller is declared through the
`X-Recall-Principal` header, never a tool argument.

| Parameter | Type | Default | CLI form | Notes |
|-----------|------|---------|----------|-------|
| `into_key` | string | — | first argument | Required by the call, not the schema. Any key of the Topic that survives. |
| `from_key` | string | — | second argument | Required by the call, not the schema. Any key of the Topic merged away. |
| `owner` | string | — | `--owner` | Admin only, and then required. |
| `intent` | string | — | `--intent` | Recorded only in the query log; no effect on results. |

The schema declares types only, as for [`recall_topic_add`](#recall_topic_add):
all four properties are optional in the schema, with no enum, length or format
constraints, and unknown properties are rejected. Strings reach the call as
submitted, without repairing invalid UTF-8 or surrogate escapes, with absence
kept distinct from an explicit empty string.

For the CLI example's initial Topics, arguments are:

```json
{"into_key":"Example Alias","from_key":"Example Nickname"}
```

An admin instead supplies `owner` as well, for example:

```json
{"into_key":"Example Alias","from_key":"Example Nickname","owner":"work:U0EXAMPLE01","intent":"combine these Topics"}
```

Response, as JSON in `structuredContent` and as the text of one `TextContent`,
byte-identical to `recall topic merge --json` without its final newline:

```json
{"outcome":"merged"}
```

`merged` and `not_found` are non-error tool results; `missing` appears only for
`not_found`. The CLI section gives the outcome and
missing words and the corresponding output lines. A refusal is a tool error
with the bare [catalogue](#errors) text, without `recall: ` or a request id;
tier-1 schema errors use [Argument validation](#argument-validation). No cap
or size cap is checked; the bound is checked only for two different existing
Topics. Merge follows the [write retry rules](#topic-write-results-and-retries),
including request-end cancellation and abandonment of an unfinished stage.

The tool description is the command's long help, byte for byte, including the
parameters, results, refusals, staging and privacy rules.

### Argument validation

Every tool call's arguments are validated against the tool's input schema at
the MCP boundary, before the handler runs. This holds for every tool:

- **Unknown properties are rejected.** A property the schema does not declare
  (`additionalProperties: false`) fails validation rather than being silently
  dropped. A misspelled `recall_query` argument such as `{"txet": "…"}` is
  rejected — it does not degrade to a browse. The rejection is returned as a
  tool error (an `isError` result, not a protocol error) naming the offending
  property, e.g.
  `recall_query: invalid arguments: validating root: unexpected additional properties ["txet"]`.
- **Declared `enum` constraints are enforced here.** An invalid `recall_query`
  `mode` (a value outside `browse`/`lexical`/`semantic`/`hybrid`) is caught at
  the MCP boundary and reported in the same wording the CLI uses, each surface
  keeping its own property/flag prefix:

  ```
  recall_query: mode "not-a-mode": not a valid retrieval mode (want one of: browse, lexical, semantic, hybrid)
  ```

  The CLI reports the identical constraint as
  `--mode "not-a-mode": not a valid retrieval mode (want one of: …)`. The
  surfaces share the `not a valid retrieval mode (want one of: …)` wording and
  differ only in enforcement point — a deliberate surface difference: the CLI
  rejects a bad `--mode` in its core-level mode check, while MCP rejects it at
  the schema boundary and restates the schema's enum error in the shared
  wording so the model sees one consistent message across surfaces.
- **Type and `required` constraints are enforced here** as generic
  `<tool>: invalid arguments: …` tool errors.
- **Topic schema errors are fixed texts.** The Topic tools declare
  property types only, and their errors name the
  tool, `invalid arguments`, the property and a fixed violation class, never
  a value:

  ```
  recall_topic_usage: invalid arguments: owner: wrong type (want string)
  recall_topic_add: invalid arguments: values: wrong type (want array of string)
  recall_topic_add: invalid arguments: "bogus": unknown property
  recall_topic_add: invalid arguments: arguments must be a JSON object
  recall_topic_list: invalid arguments: k: not a signed 64-bit integer
  ```

  The last is the integer check of `k` and `max_total` on `recall_topic_get`,
  `recall_topic_list`, `recall_topic_owners` and `recall_topic_search`: a number that is not a signed
  64-bit integer (a fraction, an exponent or a value out of range) is refused
  at the schema, where the CLI refuses an out-of-range flag value at parse
  (see [Defaults and limits](#defaults-and-limits)).

  One violation is reported: a wrong-typed documented property first, in
  documented order, then an unknown property, in the order of the object.
  The unknown property's name is quoted, as it is the caller's spelling;
  its value is never included. Absent, empty and `null` arguments are the
  empty object.
- **Topic string arguments are decoded raw.** The Topic tools read their
  strings (`values` and `aliases` elements included) from
  the argument bytes without repair: invalid UTF-8 and an
  unpaired surrogate escape reach validation as sent, and get the CLI's
  error for the same bytes (a malformed `owner` from admin is
  `owner: not a well-formed caller identity` on both surfaces, and a value
  with an unpaired surrogate is `values[<i>]: not valid UTF-8`), never a
  silently replaced character.

### Internal errors

An unexpected server fault (a panic) while serving one tool call fails only
that call. The caller cannot assume the call wrote nothing: a fault can land
after a durable write (`recall_annotate` commits the annotation before it
renders the response), so the call's effects are unknown. The failure is
returned as a tool error (an `isError` result, not a protocol error) with
fixed, generic text after the usual tool-name prefix:

```
recall_query: internal error: unexpected server fault; the request failed and its effects are unknown (details are in the server log)
```

The fault's details never reach the caller; `recall serve` logs them, with a
stack, to its stderr (see the
[operator setup guide](../operator/setup.md#6-starting-recall-serve)). The
resident process keeps serving every other call. An internal error is not a
rejection and writes no `invocation_log` row.

The Topic tools are behind the same guard, and their internal error carries
the tool-name prefix like the one above
(`recall_topic_usage: internal error: …`, `recall_topic_get: internal error: …`),
unlike their bare refusals.

The CLI has no counterpart text, by design: each CLI invocation is its own
process, so a fault there already fails only that invocation (Go's panic trace
on stderr, non-zero exit). The one exception is the availability probes that
one-shot `recall query`, `recall annotate` and `recall status` run: a probe
panic is recovered, not a crash — the dependency is reported down and a
`recall availability: recovered panic …` entry goes to stderr (see
[Status is always responsive](../operator/upgrade-and-availability.md#status-is-always-responsive)).

---

## Connector deployments

A state directory is a connector deployment once a connector instance has
been configured in `connectors.yaml`, enabled or not. It stays one: removing
the file or its instances never returns it to open mode (see the
[operator setup guide](../operator/setup.md#a-connector-deployment-is-permanent);
the [read-path visibility architecture](../architecture/read-path-visibility.md#2a-deployment-modes-the-latch-and-the-refusal-order)
covers the mark, the refusal order and its rationale). Without connectors
(open mode) nothing in this section applies.

A connector deployment is **enforced** unless a valid `visibility.yaml`
says `enforce: false`, which makes it **disabled** (see
[Disabled mode](#disabled-mode)). `visibility.yaml`, its keys and how to
recover from a missing or invalid one are in the
[operator setup guide](../operator/setup.md#3d-visibilityyaml).

### The access gate

In a connector deployment, every message read — `recall query` and
`recall_query`, in every mode, fresh or continued with a cursor — and every
[membership read](#conversation-membership) passes one access gate first.
An annotate — `recall annotate` and `recall_annotate` — passes its
[admin-only check](#recall-annotate) first, so only admin reaches the gate.
The gate takes the caller's [declaration](#caller-declaration) (the
`--principal` or `--principal-env` flag on the CLI, the `X-Recall-Principal`
header on MCP). The first step that applies decides:

| Step | Condition | Outcome |
|------|-----------|---------|
| 1 | A config problem: `connectors.yaml` is invalid, or missing while the database holds instance data; `visibility.yaml` is invalid; or the pair breaks the cross-file rule | Refused with the config-problem text, for every caller, admin included: `connectors config "<path>" invalid: <problem>` or `visibility config "<path>" invalid: <problem>`, followed by ` (key <key>, line <n>)` with whichever of the two apply, or, for a name-permanence problem, by ` (instance "<name>"); <what to do instead>`; or, for the pair, the cross-file text. The problems are listed under [Connector deployment status](#connector-deployment-status). |
| 2 | The admin secret's state is `present` and the declaration equals the admin secret | Proceeds as [admin](#admin): the read, annotate or membership read runs over everything. |
| 3 | `visibility.yaml` is missing | Refused: `visibility config missing` |
| 4 | Nothing is declared | Refused: `caller identity missing` |
| 5 | The declaration is not an accepted caller | Refused: `caller not recognized` |
| 6 | Otherwise | Proceeds for the accepted caller, over its visible conversations only (see [Read scoping](#read-scoping)). |

A declaration is an accepted caller (step 6) only when it is a well-formed
poster ID (`<instance>:<native-id>`, such as `work:U0EXAMPLE01`), its
instance is configured in `connectors.yaml`, recall has a record of that
poster, the poster is not known to be gone, and the poster is a bot or is
listed in `human_callers` in `visibility.yaml`. `caller not recognized`
(step 5) therefore covers a declaration that is not well formed, one of an
unconfigured instance, an unknown or gone poster, a poster that is neither
a bot nor listed in `human_callers` (an unknown bot flag counts as not a
bot), and a wrong admin secret, with one text for all of them. Grants never
make a poster accepted.

In disabled mode only step 1 applies, and every other call proceeds over
everything. Under a config problem the mode is undetermined and step 1
applies, even in a directory that was never a connector deployment.

### Read scoping

An accepted caller (step 6) reads only its visible
conversations: those its poster is currently a member of according to a
fresh membership report, plus its `grants`, minus its `denies`. Conversations
with stale or never-reported membership, items with no conversation, and
items that belong to no connector conversation (such as legacy Slack items,
source `slack`, an older database may hold) are visible to admin only. A
membership change applies on the next call. On both surfaces:

- **Invisible looks nonexistent.** A query whose `--source` and `--scope`
  (`source` and `scope` on MCP) name an invisible conversation returns the
  same empty page as one naming a conversation that does not exist.
- **Counts are visible counts.** `has_more`, `more_beyond_budget` and
  [`total_matching`](#browse-total_matching) count visible results only;
  nothing in a response reveals that invisible results exist.
- **A member of nothing sees only its grants**, and with no grants gets
  empty pages.
- **Cursors carry no visibility.** A continued page is evaluated for
  whoever presents the cursor, under that caller's visible set at that
  moment (see [Cursor binding](#cursor-binding) in the
  [Shared pagination contract](#shared-pagination-contract)).

Admin, and every caller in open and disabled mode, reads everything.
Read scoping prevents inadvertent cross-bot visibility and is not a defence
against a hostile bot (see
[Visibility is not a defence against a hostile bot](#visibility-is-not-a-defence-against-a-hostile-bot)).

### Disabled mode

With `enforce: false` in a valid `visibility.yaml`, a connector deployment
is in disabled mode: every caller, declared or not, reads everything and
sees every conversation's membership. [Annotate](#recall-annotate) still
requires admin. The operator is told every time, with one fixed line:

```
visibility enforcement is disabled (enforce: false in visibility.yaml): every caller sees everything
```

- **`recall serve`** writes it on stderr at every start, after
  `recall serve: `.
- **CLI reads** — `recall query` (fresh or continued),
  `recall poster list|get|lookup`, `recall poster conversations` and
  `recall conversation members` — write it on stderr after `recall: `.
  stdout and `--json` output are unchanged.
- **`recall annotate`** and **`recall status`** write no stderr line.
  `recall status` and `recall_status` carry the warning in their output
  instead: mode `disabled` and `mode_warnings` (see
  [Connector deployment status](#connector-deployment-status)).
- **MCP tool results** carry no warning; `recall_status` shows the mode.

### Admin

Admin is the operator's caller. It is recognised only by the admin secret, a
value the operator keeps in recall's secrets file (see the
[operator setup guide](../operator/setup.md#3c-secrets-file-and-admin)); there
is no reserved admin ID or name. Admin is enabled only while
[status](#connector-deployment-status) reports the admin secret `present`.
The declaration is compared with the secret in constant time. On the CLI the
admin secret is declared with `--principal-env` only, never `--principal`
(see [Caller declaration](#caller-declaration)). The CLI compares with the
secrets file as it reads it at that invocation; MCP compares with what
`recall serve` read at start.

### Caller refusals

`visibility config missing` (step 3), `caller identity missing` (step 4) and
`caller not recognized` (step 5) are the caller refusals. These rules hold
for them and for the step 1 config-problem refusal, except where a rule says
otherwise:

- **One text, two renderings.** MCP returns the text as a tool error (an
  `isError` result), bare, with no tool-name prefix. The CLI prints
  `recall: <text>` on stderr and exits 1. The two are byte-identical apart
  from the `recall: ` prefix:

  ```
  recall: visibility config missing
  recall: caller identity missing
  recall: caller not recognized
  ```

- **Fixed text only.** A refusal carries no results, no counts and no
  `request_id` line on either surface (contrast the availability refusals in
  [Query-refusal request id](#query-refusal-request-id)). It never echoes
  the declaration, and the config-problem text never carries a value from
  the file.
- **A wrong secret is an unknown caller.** A declaration that does not match
  the admin secret is refused exactly as it would be with admin disabled:
  the same text, bytes and exit code as any unrecognized declaration. No
  refusal mentions admin.
- **First.** The gate runs before cursor decode, before the availability
  check and before any embedder call, so it refuses even when the query
  path is down.
- **The query log.** While the [query log](#cli-recall) is on, a fresh query
  refused by a caller refusal writes one refused `query_log` row with the
  refusal text as its reason and no `query_results` rows; the declaration is
  not stored. A refused continuation, a refused annotate, a refused
  membership read, a config-problem refusal, and any refusal with the query
  log off write no row.
- **Not an invocation-log rejection.** A refusal writes no `invocation_log`
  row; the five rejection classes are unchanged.
- **Open and disabled mode.** Without connectors there is no gate, and in
  disabled mode only the config-problem step applies: the gate accepts and
  ignores the flags and the header (annotate still needs admin, below).

Elsewhere in a connector deployment:

- **Status keeps working**: `recall status` and `recall_status` answer every
  caller and add the mode, any mode warning, any config problem
  (`visibility config missing` included), the admin secret's state and the
  connector health
  ([Connector deployment status](#connector-deployment-status)), then show
  each caller only what it may see
  ([Caller-scoped status](#caller-scoped-status)).
- **`recall serve` does not start** under a config problem (see
  [`recall serve`](#recall-serve)), so `recall_query`, `recall_annotate`
  and the membership tools never return the config-problem text: they
  proceed for admin or an accepted caller, or return a caller refusal
  (`recall_annotate`: proceeds for admin, `admin caller required` for
  everyone else).
- **Poster reads keep working**: `recall poster list|get|lookup` and
  `recall_poster_list|get|lookup` are never refused
  ([Availability and logging](#poster-availability-and-logging)).
- **Annotate needs admin**: `recall annotate` and `recall_annotate` refuse
  every caller but admin with `admin caller required`, in either
  mode and under a config problem ([`recall annotate`](#recall-annotate)).
- **Topic calls have their own refusals**: the `recall topic` commands and the
  `recall_topic_*` tools never return the texts above. Their refusals are in
  [Topics](#topics).

---

## Privacy and limits

What recall protects, and what it can and cannot know. These statements hold
on every surface.

### Poster records are not private

Poster existence, poster IDs, names, name history and the bot and gone flags
are not private: visibility protects only message content and conversation
membership, and Topics are private to their owner ([Topics](#topics)).
Topics are readable, modifiable and deletable by admin: admin deletes a bot's
Topics one at a time with [`recall topic delete`](#recall-topic-delete) and
`--owner`, including those a mistyped target created. The membership reads
answer only within the caller's visible conversations
([Membership filtering](#membership-filtering)). The poster
operations (`recall poster list`, `recall poster get`,
`recall poster lookup`, `recall_poster_list`, `recall_poster_get`,
`recall_poster_lookup`) ignore any caller declaration, so every caller gets
identical poster results, in open mode and in a
[connector deployment](#connector-deployments) alike: a caller that declares
nothing, one whose declaration is refused for message reads, and admin all
read the same records. Anyone who can reach recall can enumerate every poster
and its name history, and find posters by any name they have been seen under.

### Visibility is not a defence against a hostile bot

[Read scoping](#read-scoping) prevents inadvertent cross-bot visibility: a
bot that declares its own poster ID gets only the conversations it is a
member of. It is not a defence against a hostile bot. recall trusts the
declaration it is given (the flag on the CLI, the `X-Recall-Principal`
header on MCP) and does not authenticate it, so a process that can choose
its own declaration, or read the operator's config, can claim another
poster's identity, read what that poster sees, and read, write and delete
that poster's Topics.

### Name lookup chains can skip or repeat a poster

A name lookup ranks the posters' names as they are when each page is served.
If a poster gains or changes a name while a lookup chain is being paged, its
score can move across the page boundary, so the rest of the chain may miss
that poster or list it a second time. A chain over unchanged names delivers
every candidate exactly once. This differs from the poster list, which never
skips or repeats a poster. When names may have changed, start a fresh lookup
rather than resuming the old cursor.

### Name history limits

- **recall knows a past name only if it observed that name while it was in
  use.** A name a poster adopted and dropped between two observations never
  appears in `names`.
- **Name times are recall's observation times, not the source's.** A name's
  `first_seen` is when recall first saw it, not when the poster adopted it.

### Hits show the name recorded at ingest

A hit's [`posters`](#posters-on-result-envelopes) show, in
`names_at_ingest`, the author name recorded when each message was ingested.
For a message ingested as it was posted, that is the name in use then. For a
backfilled message it is the author's name at backfill time, not the name in
use when the message was posted: an old message backfilled after its author
was renamed shows the new name. `current_name` shows the poster's name now.

### Replies to old threads are not tracked

For a `kind: slack` connector instance, replies to threads older than the
thread-reply horizon (`thread_horizon`, 30 days by default) are not tracked.
The backfill fetches every thread's replies once, whatever the thread's age;
after that a new reply to a thread older than the horizon is found only if it
was also sent to the channel. Status shows the horizon per instance
([`connectors[].thread_horizon`](#connector-deployment-status)).

### Edits and deletes older than the rescan window

For a `kind: slack` connector instance, edits and deletes of messages older
than the rescan window are never picked up. A trailing rescan re-reads each
conversation's last `rescan_window` (7 days by default), messages and thread
replies, once per `rescan_period` (15 minutes by default): an edit replaces
the searchable text, and a message deleted at the source is deleted from
recall, within the rescan period plus one `cycle_interval`, about 17 minutes
at the defaults. Status shows both settings per instance
([`connectors[].rescan_window`](#connector-deployment-status)).

### Replies to threads older than D

D (`thread_reread_window`) is the per-cycle thread re-read window: each cycle
picks up new replies in threads whose parent lies inside the newest D. D is
never longer than the horizon and equals it by default. Under the Q32
fallback, D is shorter than the horizon, and a reply to a thread older than D
is findable within the rescan period plus one cycle, about 17 minutes at the
defaults: the part of the horizon older than D is re-read once per
`rescan_period`, so every thread inside the horizon is still followed. Status
shows D per instance
([`connectors[].thread_reread_window`](#connector-deployment-status)).

---

## Poster records

The poster operations read the posters recall has recorded from connector
instances: [`recall poster list`](#recall-poster-list) /
[`recall_poster_list`](#recall_poster_list) and
[`recall poster get`](#recall-poster-get) /
[`recall_poster_get`](#recall_poster_get) and
[`recall poster lookup`](#recall-poster-lookup) /
[`recall_poster_lookup`](#recall_poster_lookup). Each pair runs one core
implementation and returns the same struct on both surfaces. Poster records
are not private ([Privacy and limits](#privacy-and-limits)).

### Poster record

| Field | Type | Notes |
|-------|------|-------|
| `id` | string | The poster ID, `<instance>:<native-id>`. |
| `current_name` | string or `null` | The poster's current name; `null` when unknown. |
| `names` | array | Every name recall has observed for the poster, in first-seen order. Never `null`; `[]` when none. |
| `names[].name` | string | The name. |
| `names[].first_seen` | string (RFC 3339, UTC) | When recall first observed the name in use. |
| `names[].last_seen` | string (RFC 3339, UTC) | When recall last observed the name in use. |
| `names[].current` | boolean | `true` on the current name only; `false` on every entry when `current_name` is `null`. |
| `is_bot` | boolean or `null` | The bot flag; `null` when unknown. The key is always present. |
| `gone` | boolean or `null` | Whether the poster is known to be gone; `null` when unknown. The key is always present. |
| `source_identities` | array of string | The poster's linked source identities: exactly one entry, its own `id`. |

The name times are observation times, and a name appears only if recall
observed it in use (see [Name history limits](#name-history-limits)). The
record carries no message-derived data: no conversation IDs, no message IDs,
no message counts and no text.

```json
{
  "id": "work:U0EXAMPLE01",
  "current_name": "Example Poster",
  "names": [
    {
      "name": "Example Name",
      "first_seen": "2026-10-01T09:00:00Z",
      "last_seen": "2026-10-03T09:00:00Z",
      "current": false
    },
    {
      "name": "Example Poster",
      "first_seen": "2026-10-03T09:30:00Z",
      "last_seen": "2026-10-05T12:00:00Z",
      "current": true
    }
  ],
  "is_bot": false,
  "gone": false,
  "source_identities": [
    "work:U0EXAMPLE01"
  ]
}
```

For a `kind: slack` instance, a native ID is a Slack user ID or, for a
message posted by a bot with no user behind it, the bot's `B…` ID (with
`is_bot` `true`). A message with neither a user nor a bot ID is attributed
to the native ID `unattributed`, so `recall poster list` can show a poster
such as `work:unattributed`. It is not a Slack user: it collects those
messages, has no name, and its `is_bot` and `gone` are `null`.

### Poster list semantics

The poster list pages under the
[Shared pagination contract](#shared-pagination-contract); one poster is one
result.

- **Order.** The only sort order is poster ID ascending, bytewise.
- **Filters** combine with AND, and the cursor carries them, with `k` and
  `max_total`, for the rest of the chain:
  - `bot` / `--bot` keeps posters whose bot flag equals the value. A poster
    whose flag is unknown matches neither value.
  - `source` / `--source` keeps posters of one connector instance, named by
    its instance name (`work`), never by its kind (`jsonl`). A name that
    matches no instance gives an empty page, not an error. An empty value is
    a validation error.
  - `include_gone` / `--include-gone` defaults to `true`. `false` excludes
    only posters whose `gone` is `true`; a poster whose gone flag is unknown
    stays.
- **Changes during a chain.** A chain never repeats or skips a poster, even
  when names, flags or gone-ness change between pages: each page resumes
  strictly after the last poster ID delivered. A poster created during a
  chain appears in that chain if and only if its ID sorts after the cursor
  position.

### Poster lookup results

A lookup returns one candidate per matching poster, ranked as described in
[Name matching](#name-matching). Each element of `results`:

| Field | Type | Notes |
|-------|------|-------|
| `poster_id` | string | The poster ID, `<instance>:<native-id>`. |
| `matched_name` | string | The poster's best-matching name, as recorded. It can be a past name. |
| `matched_name_is_current` | boolean | `true` when `matched_name` is the poster's current name. |
| `current_name` | string or `null` | The poster's current name; `null` when unknown. Shows who a matched past name belongs to now. |
| `score` | number | The matched name's score, from `0.30` to `1`. The JSON carries the exact value (for example `0.8166666666666667`). |
| `match_kind` | string | `exact`, `prefix`, `substring`, `typo`, `phonetic` or `ngram`. |

```json
{
  "results": [
    {
      "poster_id": "work:U0EXAMPLE01",
      "matched_name": "Mike",
      "matched_name_is_current": true,
      "current_name": "Mike",
      "score": 0.6,
      "match_kind": "phonetic"
    },
    {
      "poster_id": "work:U0EXAMPLE02",
      "matched_name": "Mick",
      "matched_name_is_current": true,
      "current_name": "Mick",
      "score": 0.6,
      "match_kind": "phonetic"
    }
  ],
  "has_more": false,
  "more_beyond_budget": false
}
```

- **Page shape.** `{results, has_more, more_beyond_budget, cursor?}`, with the
  fields of the [Shared pagination contract](#shared-pagination-contract).
  `results` is `[]` when nothing matches. The page carries no
  `total_matching` and no `request_id`.
- **No auto-pick.** Ambiguity is returned as a ranked list. Posters tied on
  score are all returned, in poster-ID order; no field marks a chosen poster.
- **Exact mode** returns only posters with a name equal to the query after
  normalization (see [Exact mode](#exact-mode)).
- **Paging** is keyed on score, then poster ID: each page resumes strictly
  after the score and poster ID of the last candidate delivered. The cursor
  carries the name as given, the exact flag, `k` and `max_total`.
- **Changes during a chain.** Each page re-ranks the current names. A chain
  over unchanged names delivers every candidate once, in order, including
  across a page boundary inside a group of equal scores. A poster whose names
  change while the chain is being paged may be skipped or repeated, unlike in
  the poster list; re-issue a fresh lookup when names may have changed (see
  [Name lookup chains can skip or repeat a poster](#name-lookup-chains-can-skip-or-repeat-a-poster)).
- **Open records.** Lookup takes no caller identity and applies no visibility
  filter: every caller gets identical candidates, in every mode and caller
  state, and a lookup is never refused for who is asking. A
  [caller declaration](#caller-declaration) (`--principal`, `--principal-env`
  or the `X-Recall-Principal` header) is accepted and ignored, as for the
  poster list and get.

### Name matching

How `recall poster lookup` and `recall_poster_lookup` turn a name into ranked
candidates. Matching uses only the names recall has recorded: there are no
name embeddings and no nickname table, so the embedder is never called, and a
nickname that shares no spelling or sound with a name is not found.

**Normalization.** The query and every recorded name are compared in one
lookup form, produced in this order:

1. Unicode compatibility normalization (NFKC);
2. case folding;
3. removal of combining accents (`é` becomes `e`);
4. trimming, and collapsing every run of internal whitespace to one space;
5. removal of one leading `@`, then trimming again, so `@mike`, `@ mike` and
   ` Mike ` all become `mike`.

A query that is empty after normalization (whitespace only, a lone `@`) is
rejected, never answered with an empty page. Every length below is counted in
code points, not bytes. The tokens of a lookup form are its space-separated
parts.

**Scoring table.** Each name gets the score of the best kind it reaches. The
kinds, best first (for a one-token query):

| Kind | Matches when | Score | Range |
|------|--------------|-------|-------|
| `exact` | The query equals the whole name. | `1.00` | `1` |
| `prefix` | The name, or one of its tokens, starts with the query. | `0.90 + 0.05 × (query length ÷ length of the name or token it starts)`, the highest over the name and its tokens | above `0.90`, up to `0.95` |
| `substring` | The name contains the query somewhere other than the start of the name or a token. | `0.80 + 0.05 × (query length ÷ name length)` | above `0.80`, below `0.85` |
| `typo` | The Damerau–Levenshtein distance `d` (an adjacent transposition is one edit) between the query and the name, or a token of it, is at least 1 and within the allowance; the smallest `d` counts. | `0.75 − 0.05 × d` | `0.70` (1 edit) or `0.65` (2 edits) |
| `phonetic` | A Double Metaphone code of the query equals a code of the name or of a token of it. | `0.60` when primary code equals primary code; `0.55` for any other pair of codes | `0.60` or `0.55` |
| `ngram` | The character-trigram sets of the query and the whole name share at least one trigram (each string padded with two leading spaces and one trailing space). | `0.50 × ` the Dice coefficient of the two sets | above `0`, up to `0.50` |

- **Typo allowance**, from the code-point length of the shorter of the two
  strings compared: `0` edits below 3, `1` edit from 3 to 5, `2` edits from 6.
- **Double Metaphone** codes are the algorithm's primary and alternate codes,
  four characters long, over the letters A–Z only. A name in another script
  never matches phonetically; the other kinds still apply.
- **The bands do not overlap** for a one-token query: every score of a kind is
  above every score of each lower kind, so `match_kind` states the match
  quality. **Only a whole-name exact match scores `1`**; a prefix tops out at
  `0.95` even when the query is a whole token of the name.

**Multi-token queries.** A query with more than one token is scored as a whole
by the table, and also token by token: each query token takes its own best
score against the name. When every token scores above zero, the combined score
is the exact mean of the token scores, capped at `0.95`. Its kind is the
lowest of the token kinds, and never higher than `prefix`, since only the
whole query equalling the whole name is `exact`. The combined score replaces
the whole-query score only when it is strictly higher. Bands can overlap for
multi-token scores; the kind still reports the weakest token.

**Poster score.** A poster's score is the score of its best-matching name,
among every name recall has recorded for it, past names included. Among names
with equal scores, the reported `matched_name` is chosen by: the current name
first, then the more recently observed name, then the bytewise-smaller name.

**Threshold and order.** A poster is returned only when its score is at least
`0.30`. Results are ordered by score as reported, descending, then poster ID
ascending, bytewise; two scores that report as the same number are ordered by
poster ID. The threshold is applied to the exact score, so a score equal to
`0.30` is returned. The order is identical on both surfaces, on every run and
for every caller, and is the order paging resumes by.

These table values and the threshold are the current defaults. They change
only together with a recorded name-eval run, under the
[tuning rule](../architecture/name-matching.md#8-tuning-rule).

#### Exact mode

With `--exact` / `exact: true`, only names whose lookup form equals the
query's lookup form match. Every candidate scores `1` with `match_kind`
`exact`. The name tie-breaks, the order and paging are those of a fuzzy
lookup, so several posters sharing a name come back as a ranked list here
too. A poster matched through a past name reports it with
`matched_name_is_current: false` and its `current_name`.

#### Worked example

Two posters are named `Mike` (`work:U0EXAMPLE01`) and `Mick`
(`work:U0EXAMPLE02`). The query `mycc` is three edits from `Mike`, past any
typo allowance, but both `mycc` and `Mike` have the primary Double Metaphone
code `MK`, so `Mike` scores `0.60` `phonetic`. `Mick` codes `MK` too and ties
at `0.60` `phonetic`. Both are returned, ordered by poster ID; neither is
picked (the page is shown under
[Poster lookup results](#poster-lookup-results)). With `--exact`, `mycc`
matches neither, and `Mike` returns only `work:U0EXAMPLE01` at `1` `exact`.

### Poster availability and logging

- **Served whenever the database is readable.** Embedder, chunker,
  connector and upgrade state do not affect the poster operations, and they
  never refuse on caller identity or on configuration state. The CLI commands
  answer even under a config problem: `connectors.yaml` invalid, or missing
  while the database holds instance data; `visibility.yaml` invalid; or the
  pair breaking the cross-file rule. `recall serve` does not start then (see
  [`recall serve`](#recall-serve)), so the MCP tools are unavailable until the
  problem is fixed.
- **No query log.** The poster operations write no `query_log` rows, and
  their results carry no `request_id`. Their rejections are recorded in
  `invocation_log` under the existing classes, as the table below shows.
- **The stdio bridge** lists and forwards the poster tools like every other
  tool.

### Poster errors

On the CLI the text follows `recall: ` on stderr and the exit code is 1; on
MCP it is a tool error (an `isError` result) after the tool-name prefix. The
`invocation_log` column gives the class a rejection is recorded under (see the
[evidence contract](../operator/setup.md#the-invocation-log--evidence-contract)).

| Case | CLI | MCP | `invocation_log` |
|------|-----|-----|------------------|
| Cursor with fresh parameters | `recall: --cursor is exclusive with fresh-query parameters; remove: --bot, --k` | `recall_poster_list: cursor is exclusive with fresh-query parameters; remove: bot, k` | `cli_validation` / `mcp_handler` |
| `k` below 1 | `recall: --k: must be >= 1 (got 0)` | `recall_poster_list: k must be >= 1 (got 0)` | `cli_validation` / `mcp_handler` |
| `k` above 1000 | `recall: --k: must be <= 1000 (got 1001)` | `recall_poster_list: k must be <= 1000 (got 1001)` | `cli_validation` / `mcp_handler` |
| `max_total` below 1 | `recall: --max-total: must be >= 1 (got 0)` | `recall_poster_list: max_total must be >= 1 (got 0)` | `cli_validation` / `mcp_handler` |
| Empty `source` | `recall: --source: must not be empty` | `recall_poster_list: source must not be empty` | `cli_validation` / `mcp_handler` |
| Malformed poster ID | `recall: <poster-id>: malformed poster ID "bad": missing ':' between instance and native ID` | `recall_poster_get: poster_id: malformed poster ID "bad": missing ':' between instance and native ID` | `cli_validation` / `mcp_handler` |
| Unknown poster ID | `recall: poster not found: work:U0EXAMPLE01` | `recall_poster_get: poster not found: work:U0EXAMPLE01` | Not a rejection; no row |
| Cursor that is not a poster-list cursor | `recall: --cursor: cursor: issued by a different operation; re-issue the query from page 1` | `recall_poster_list: cursor: cursor: issued by a different operation; re-issue the query from page 1` | Not a rejection; no row |
| Lookup without a name or cursor | `recall: <name>: required on a fresh lookup` | `recall_poster_lookup: name: required on a fresh lookup` | `cli_validation` / `mcp_handler` |
| Lookup name empty after normalization | `recall: <name>: must not be empty after normalization` | `recall_poster_lookup: name: must not be empty after normalization` | Not a rejection; no row |
| Lookup cursor with fresh parameters | `recall: --cursor is exclusive with fresh-query parameters; remove: <name>, --exact, --k, --max-total` | `recall_poster_lookup: cursor is exclusive with fresh-query parameters; remove: name, exact, k, max_total` | `cli_validation` / `mcp_handler` |
| Cursor that is not a poster-lookup cursor | `recall: --cursor: cursor: issued by a different operation; re-issue the query from page 1` | `recall_poster_lookup: cursor: cursor: issued by a different operation; re-issue the query from page 1` | Not a rejection; no row |
| Unknown flag or parameter, wrong value type, extra argument, missing `<poster-id>` | The flag parser's error | `<tool>: invalid arguments: …` | `cli_parse` / `mcp_schema` |

- The `k` and `max_total` rows apply to the lookup in the same words, with
  `recall_poster_lookup: ` before the MCP text.
- The continuation rejection names every offender present, in the order
  `bot`, `source`, `include_gone`, `k`, `max_total` for the list and `name`,
  `exact`, `k`, `max_total` for the lookup (CLI spelling on the CLI).
  `--json`, `--state-dir`, `--principal` and `--principal-env` are never
  offenders.
- An empty `name` (`""`) counts as given: it is an offender alongside a cursor,
  and without one it gets the empty-after-normalization error.
- A lookup has at most one positional; a second is the flag parser's error.
- The malformed-ID reason after the quoted value names what is wrong with the
  ID.
- A cursor that cannot be decoded at all gets the other
  [malformed-cursor](#malformed-or-version-mismatched-cursor) texts in the same
  `--cursor: cursor: …` / `<tool>: cursor: cursor: …` form.

---

## Conversation membership

The membership reads answer who is in which conversation:
[`recall poster conversations`](#recall-poster-conversations) /
[`recall_poster_conversations`](#recall_poster_conversations) and
[`recall conversation members`](#recall-conversation-members) /
[`recall_conversation_members`](#recall_conversation_members). Each pair runs
one core implementation and returns the same page on both surfaces. Unlike
[poster records](#poster-records), conversation membership is protected.

### Membership filtering

- **The caller's visible conversations.** A membership read answers only
  within the conversations the caller can see for messages
  ([Read scoping](#read-scoping)). Admin, and every caller in disabled or
  open mode, sees every conversation.
- **A poster's conversations** are its current memberships in conversations
  the caller can see. Asked about another poster, an accepted caller gets
  only the conversations within its own visible set. An unknown poster ID
  gives an empty page, the same page as a poster whose conversations are all
  invisible.
- **A conversation's members** are listed in full when the caller can see
  the conversation. A conversation the caller cannot see and a conversation
  that does not exist give byte-identical empty pages.
- **Current membership only.** Entries come from the latest membership
  report recall applied: a poster that has left is not listed, and a join
  appears on the next read. Names, kinds and flags are as recall has them
  now.
- **Caller refusals apply.** In a connector deployment the membership reads
  pass [the access gate](#the-access-gate) and get the same
  [caller refusals](#caller-refusals): `visibility config missing`,
  `caller identity missing` and `caller not recognized` with enforcement
  on. Under a config problem every caller, admin included, gets the
  config-problem text. Otherwise, without connectors and in disabled mode,
  they are never refused for who is asking.
- **No identity argument.** The caller is declared with `--principal` or
  `--principal-env` on the CLI and the `X-Recall-Principal` header on MCP
  ([Caller declaration](#caller-declaration)).
- **Malformed input is rejected.** A poster ID or conversation reference that
  is not well formed is a validation error, never an empty page (see
  [Membership errors](#membership-errors)).
- **Cursors carry no visibility.** Each page is answered for the caller
  presenting the cursor ([Cursor binding](#cursor-binding)).

### Poster conversation entry

Each element of a poster-conversations page's `results`:

| Field | Type | Notes |
|-------|------|-------|
| `conversation` | string | The conversation reference, `<instance>:<native-conversation-id>`. |
| `current_name` | string or `null` | The conversation's current name; `null` when unknown. |
| `kind` | string | `public_channel`, `private_channel`, `dm` or `group_dm`. |
| `first_seen` | string (RFC 3339, UTC) | When recall first observed the membership. |
| `last_seen` | string (RFC 3339, UTC) | When recall last observed the membership. |

Entries are sorted by `conversation` ascending, bytewise.

```json
{
  "results": [
    {
      "conversation": "work:C0EXAMPLE01",
      "current_name": "example-channel",
      "kind": "public_channel",
      "first_seen": "2026-10-01T09:00:00Z",
      "last_seen": "2026-10-05T11:58:00Z"
    },
    {
      "conversation": "work:C0EXAMPLE02",
      "current_name": "example-private",
      "kind": "private_channel",
      "first_seen": "2026-10-03T09:30:00Z",
      "last_seen": "2026-10-05T11:58:00Z"
    }
  ],
  "has_more": false,
  "more_beyond_budget": false
}
```

### Conversation member entry

Each element of a conversation-members page's `results`:

| Field | Type | Notes |
|-------|------|-------|
| `poster_id` | string | The member's poster ID, `<instance>:<native-id>`. |
| `current_name` | string or `null` | The poster's current name; `null` when unknown. |
| `is_bot` | boolean or `null` | The bot flag; `null` when unknown. The key is always present. |
| `gone` | boolean or `null` | Whether the poster is known to be gone; `null` when unknown. The key is always present. |

Entries are sorted by `poster_id` ascending, bytewise. A member's full
record is one [`recall poster get`](#recall-poster-get) away.

```json
{
  "results": [
    {
      "poster_id": "work:U0EXAMPLE01",
      "current_name": "Example Bot",
      "is_bot": true,
      "gone": false
    },
    {
      "poster_id": "work:U0EXAMPLE02",
      "current_name": "Example Poster",
      "is_bot": false,
      "gone": null
    }
  ],
  "has_more": false,
  "more_beyond_budget": false
}
```

Both pages follow the
[Shared pagination contract](#shared-pagination-contract); one entry is one
result. `results` is `[]` on an empty page. Neither page carries
`total_matching` or `request_id`.

### Membership availability and logging

- **Served whenever the database is readable.** Embedder, chunker,
  connector and upgrade state do not affect the membership reads; they keep
  answering throughout an upgrade. Only the access gate refuses them. Under
  a config problem the gate refuses every caller, and `recall serve` does
  not start (see [`recall serve`](#recall-serve)).
- **No query log.** The membership reads write no `query_log` rows, and
  their pages carry no `request_id`. Their rejections are recorded in
  `invocation_log` under the existing classes, as the table below shows; a
  caller refusal writes no row.
- **The stdio bridge** lists and forwards the membership tools like every
  other tool.

### Membership errors

On the CLI the text follows `recall: ` on stderr and the exit code is 1; on
MCP it is a tool error (an `isError` result). The rows show
`recall poster conversations` / `recall_poster_conversations`; for
`recall conversation members` / `recall_conversation_members` the texts are
the same with `<conversation-ref>` / `conversation` and that tool's name,
except where a row says otherwise.

| Case | CLI | MCP | `invocation_log` |
|------|-----|-----|------------------|
| No positional and no cursor | `recall: <poster-id>: required on a fresh request` | `recall_poster_conversations: poster_id: required on a fresh request` | `cli_validation` / `mcp_handler` |
| Malformed poster ID | `recall: <poster-id>: malformed poster ID "bad": missing ':' between instance and native ID` | `recall_poster_conversations: poster_id: malformed poster ID "bad": missing ':' between instance and native ID` | `cli_validation` / `mcp_handler` |
| Malformed conversation reference | `recall: <conversation-ref>: malformed conversation reference "bad": missing ':' between instance and native ID` | `recall_conversation_members: conversation: malformed conversation reference "bad": missing ':' between instance and native ID` | `cli_validation` / `mcp_handler` |
| Cursor with fresh parameters | `recall: --cursor is exclusive with fresh-query parameters; remove: <poster-id>, --k, --max-total` | `recall_poster_conversations: cursor is exclusive with fresh-query parameters; remove: poster_id, k, max_total` | `cli_validation` / `mcp_handler` |
| `k` below 1 or above 1000, `max_total` below 1 | The [poster list](#poster-errors) texts | The poster list texts after this tool's name | `cli_validation` / `mcp_handler` |
| Cursor another operation issued | `recall: --cursor: cursor: issued by a different operation; re-issue the query from page 1` | `recall_poster_conversations: cursor: cursor: issued by a different operation; re-issue the query from page 1` | Not a rejection; no row |
| Caller refusal | `recall: caller identity missing`, or another [caller refusal](#caller-refusals) | The same text, bare, with no tool-name prefix | Not a rejection; no row |
| Unknown flag or parameter, wrong value type, extra argument | The flag parser's error | `<tool>: invalid arguments: …` | `cli_parse` / `mcp_schema` |

- The continuation rejection names every offender present, in the order
  positional, `k`, `max_total` (CLI spelling on the CLI). `--json`,
  `--state-dir`, `--principal` and `--principal-env` are never offenders.
- An empty positional (`""`) is malformed, not missing.
- A malformed request is rejected before the caller is checked, so an
  undeclared caller sending a malformed ID gets the validation error.
- A cursor that cannot be decoded at all gets the other
  [malformed-cursor](#malformed-or-version-mismatched-cursor) texts in the
  same `--cursor: cursor: …` / `<tool>: cursor: cursor: …` form.

---

## Topics

A Topic is a named list of text values that one bot keeps in recall. Topics
are separate from messages: no message read, message write or message
worker touches them. They are unrelated to the `topic_summary` field of
message results, which is a chunk's summary. The commands are
[`recall topic add`](#recall-topic-add) and
[`recall_topic_add`](#recall_topic_add), which store values;
[`recall topic remove`](#recall-topic-remove) and
[`recall_topic_remove`](#recall_topic_remove), which remove values;
[`recall topic delete`](#recall-topic-delete) and
[`recall_topic_delete`](#recall_topic_delete), which delete a Topic;
[`recall topic get`](#recall-topic-get) and
[`recall_topic_get`](#recall_topic_get), which read a Topic's values back;
[`recall topic search`](#recall-topic-search) and
[`recall_topic_search`](#recall_topic_search), which search the values by text;
[`recall topic alias-add`](#recall-topic-alias-add) and
[`recall_topic_alias_add`](#recall_topic_alias_add), which give a Topic more keys;
[`recall topic alias-remove`](#recall-topic-alias-remove) and
[`recall_topic_alias_remove`](#recall_topic_alias_remove), which take keys away;
[`recall topic merge`](#recall-topic-merge) and
[`recall_topic_merge`](#recall_topic_merge), which combine two Topics;
[`recall topic list`](#recall-topic-list) and
[`recall_topic_list`](#recall_topic_list), which list Topics;
[`recall topic usage`](#recall-topic-usage) and
[`recall_topic_usage`](#recall_topic_usage), which read the usage; and
[`recall topic owners`](#recall-topic-owners) and
[`recall_topic_owners`](#recall_topic_owners), which list the owners that hold
Topics, for admin. What `recall status` and `recall_status` show of Topics is
in [Topic block](#topic-block).

### Topic write results and retries

All six writes report state at that attempt's atomic completion. CLI JSON and
both MCP transports expose exactly these successful fields:

| Write | Result |
|-------|--------|
| Add | Only `outcomes`; each entry is `stored`, meaning the exact value is live in the addressed Topic. |
| Remove | Only `outcomes`; each entry is `not_stored`, including an already-absent value or missing Topic. |
| Delete | Only `state`, equal to `absent`, including an already-missing Topic. |
| Alias add | Only `outcomes`; each entry is `set` when its folded key belongs to the addressed Topic. A missing addressing Topic gives `not_set` for every input: the addition was not achieved. |
| Alias remove | Only `outcomes`; each entry is `not_set`, including a missing addressing Topic. Keys of another Topic are untouched. |
| Merge | Only `outcome`, equal to `merged` when both keys currently identify the same live Topic; otherwise `not_found` with `missing` equal to `into_key`, `from_key` or `both`. Omit `missing` for `merged`. |

List results contain one entry per supplied item in input order, including
duplicates with the same state as their first occurrence. CLI text prints only
`POSITION`/`OUTCOME` rows for list writes, `state: absent` for delete, and
`outcome` plus the applicable `missing` line for merge. MCP text is byte-identical
to CLI JSON without its final newline; structured content decodes to the same
object. Successful missing results exit 0 and are not tool errors.

Results contain no historical fields (`created`, `found`, `deleted`,
`values_removed`, `values_moved`, `values_collapsed`, `keys_moved`), historical
added/removed or duplicate distinctions, or `same_topic` outcome. No request
ID, receipt, retention period or replay cap is needed or exposed. Internal
query-log IDs do not identify a replayable write or recover a lost outcome.

Each attempt rechecks authorization and resolves supplied keys within the
owner's current state. Concurrent complete writes have a valid serial order;
later writes can immediately change a reported state. With unchanged relevant
state, an unchanged repeat returns identical results without extra values,
key changes, usage charges or embedding work. An intervening writer can require
the retry to reassert its requested state under ordinary conflicts, caps and
last-key checks. A reused key addresses its current Topic. Add can recreate a
missing Topic with the supplied values; remove, delete and aliases never create
one. Last-value removal still deletes the Topic. Removing an addressing alias
still leaves the surviving Topic, and repeating through that now-missing key
reports `not_set` without touching a key assigned elsewhere.

After a connection-level failure, the stdio bridge reconnects and retries each
of the six writes once with unchanged arguments and caller declaration. It
never retries an ordinary tool refusal or caller cancellation; a second
connection failure returns the existing unavailable tool error, with no third
attempt. Direct CLI and HTTP MCP callers can repeat unchanged arguments under
the same contract. Death before commit leaves no visible write; death after
commit permits confirmation or reassertion. Exhausting retries does not prove
that neither attempt committed and cannot recover what either attempt changed.

Serve ties all six writes to their HTTP request: request end cancels unfinished
work, and abandoned staged add/remove/alias-add/merge work publishes nothing.
Lease release, expiry and recovery still govern waiting writes; a retry uses
the same lease checks. See [Large adds](#large-adds) and
[Staged merges](#staged-merges) for lifecycle rules.

### Owners

Every Topic belongs to exactly one owner: the caller's poster ID, as
declared (see [Caller declaration](#caller-declaration)). Owners never
interact. Two callers that declare the same identity share one owner, and a
bot that runs on two connector instances is two owners, one per poster ID.
Admin owns no Topics.

Topics are private to their owner: a bot reads only its own. Admin reads
and acts on one owner's Topics at a time, and must name that owner with
`owner` (`--owner` on the CLI). The parameter is admin only, and every
other caller that supplies it is refused, whatever the value. Admin can
read, modify and delete any owner's Topics (see
[Privacy and limits](#privacy-and-limits)). The durable record of these
calls follows [Topic query logging](#topic-query-logging).

An admin read of a target (`get` and `list`) reads that owner's Topics as the
owner would, and `list`'s `usage` describes the target, not admin. A target
that is well formed but unknown reads like a bot with no Topics: `get` finds
nothing, `list` returns no rows with zero usage, and no refusal tells the two
apart. `recall topic owners` is admin's way to see which owners hold Topics:
it lists every owner with at least one live Topic and takes no target (it
refuses `owner`). Only admin may call it.

### Who the caller is

The same classification applies on both surfaces:

| Deployment state | Admin secret | Accepted bot | Anyone else, or no declaration |
|------------------|--------------|--------------|--------------------------------|
| Open mode (no connectors) | refused | refused | refused |
| Connector deployment, enforced | admin | owner | refused |
| Connector deployment, disabled (`enforce: false`) | admin | owner | refused |
| Connector deployment, `visibility.yaml` missing | admin | owner | refused |
| Config problem (one-shot CLI only; serve does not start) | admin | refused | refused |

An accepted bot is a well-formed poster ID of a configured instance that is
a known poster, not gone, and a bot or listed in `human_callers`. Topics are
scoped by owner, not by message visibility, so grants, denies, memberships,
`membership_max_age` and `enforce` change no outcome, and a missing
`visibility.yaml` does not refuse an accepted bot, unlike a message read.
Open mode refuses every caller because it does not tell callers apart. A
wrong admin secret is an unknown caller, refused like any other.

### Topic query logging

With the query log on, each Topic call that passes the caller-identity check
writes one `query_log` row and one `topic_query_log` companion row on the CLI
and MCP. Each page, including a cursor continuation, is a separate logged
call. The companion identifies the operation (the tool name without
`recall_`) and holds submitted keys and aliases; a fresh search also records
its submitted text in `query_log`. Topic rows are exactly the rows with a
companion. Message rows are unchanged and have no companion.

Successes and refusals at tiers 4 to 9 are recorded, with the actual error
text as `refusal_reason`. The [error catalogue](#errors) keeps submitted
keys, aliases, values, owners, search text, cursors and declarations out of
errors; an invalid search mode is the documented exception. Values, `owner`
text, cursor text and the caller's declaration never enter a Topic log row.
Topic calls write no `query_results` rows. Optional `intent` is trimmed and
recorded only in the query log, with no effect on results; whitespace-only
intent is SQL NULL.

No query-log row is written when capture is off (`RECALL_QUERY_LOG=off`), at
tiers 1 to 3, for a database failure (including one after classification),
for admin under a deployment config error, or when invalid `topics.yaml` or
an invalid query-log switch stops the CLI call. A CLI call never creates a
database solely for logging. A successful add may log into the database it
created for its own work; a refused call cannot log into a database that
same call created. Tier-1 rejections instead follow the names-only
[`invocation_log` evidence contract](../operator/setup.md#the-invocation-log--evidence-contract).
A failed log write never changes the response.

A refusal for either per-call limit records `{}` for its key and alias parameters.
There is an approved deviation from the submitted-alias logging rule: if
alias input exceeds either the byte or supplied-item bound,
**any otherwise-loggable refusal** records `{}`, including an earlier tier-4 or tier-5 refusal. Input counting
and validation continue while retained input is discarded beyond either
bound. Bounded memory
takes precedence over retaining pathological input for logging; the real
error text, tier and every limit stay intact. Within-bound aliases retain
the usual logging rules, and this exception creates no additional rows.
Embedding-bound refusals otherwise retain their parameters.

See [setup §8](../operator/setup.md#8-query-log-recall_query_log) for columns,
parameter presence and encoding, privacy implications and inspection.

### Errors

A refused call reports one error, the earliest that applies. The tier 1 texts
differ by surface; every text from tier 2 down is the same bytes on both
surfaces. The CLI prints them after `recall: ` and exits 1, and MCP returns
them bare as a tool error. No text repeats what was submitted: the same text
answers every owner, and the declaration is never echoed.

| Order | Text | When |
|-------|------|------|
| 1 | The CLI parse texts and MCP [schema texts](#argument-validation) | Arguments or flags are invalid |
| After 1 (CLI only) | The `topics.yaml` and `RECALL_QUERY_LOG` errors; they write no `invocation_log` row | The configuration is invalid |
| 2 | `database unavailable` | An existing database cannot be opened or read |
| 3 | `accepted caller identity required` | The caller is neither an accepted owner nor admin, for every cause: nothing declared, an unknown poster, a wrong secret, open mode, a config problem |
| 4 | `admin caller required` | A non-admin supplied `owner`; a non-admin called `owners`; a bot presented an [admin's cursor](#cursor-binding) |
| 4 | `owner required: name the bot whose Topics this admin call acts on` | Admin supplied no `owner` to a write or `usage`, or neither `owner` nor a cursor to `get`, `list` or `search` |
| 5 | `into_key: required` | Merge supplied no `into_key` |
| 5 | `into_key: empty after trimming whitespace`; `into_key: not valid UTF-8`; `into_key: contains a control or format character` | Merge's `into_key`, in check order |
| 5 | `from_key: required` | Merge supplied no `from_key` |
| 5 | `from_key: empty after trimming whitespace`; `from_key: not valid UTF-8`; `from_key: contains a control or format character` | Merge's `from_key`, in check order, after every `into_key` check |
| 5 | `cursor is exclusive with fresh-query parameters; remove: <names>` | A Topic read supplied a cursor beside a fresh parameter; the first tier 5 check, [by MCP name](#cursor-exclusivity) |
| 5 | `cursor: not valid for this call; re-issue the call without a cursor` | Every [unusable Topic cursor](#malformed-or-version-mismatched-cursor) |
| 5 | `text: required; use recall topic get or recall_topic_get to retrieve a Topic in full` | A fresh `search` supplied no `text`, or one that is empty or only whitespace |
| 5 | `text: not valid UTF-8` | A fresh `search` `text` is not valid UTF-8 |
| 5 | `text: <n> bytes exceeds the 8000-byte limit for semantic and hybrid search` | A fresh `search` `text` is over 8,000 bytes and the effective mode, given or else the default, is `semantic` or `hybrid`; a `lexical` search, and one whose `mode` is invalid, never gets it |
| 5 | `mode "<m>": not a Topic search mode (want one of: lexical, semantic, hybrid)` | A fresh `search` `mode` is none of the three, the empty string included; `<m>` is the submitted mode, Go-quoted, the one submitted token any Topic text holds |
| 5 | `k: must be >= 1 (got <n>)`; `k: must be <= 1000 (got <n>)` | A fresh `k` out of range |
| 5 | `max_total: must be >= 1 (got <n>)` | A fresh `max_total` below 1 |
| 5 | `owner: not a well-formed caller identity` | Admin's `owner` is not a poster ID, the empty value and the admin secret included |
| 5 | `owner: not accepted by this operation` | Admin supplied `owner` to `owners` |
| 6 | `embedding backend unavailable` | A semantic or hybrid `search` after every tier 5 check: embedder probe down, an embed call ending as unavailable, no recorded current Topic model, serve with no resolved embedder, or a CLI that cannot resolve one. No probe-timeout suffix; lexical never gets it |
| 7 | `from_key: <size> bytes with the merged keys exceeds the 8000-byte embedding bound` | Two different existing Topics fail [the merge bound](#the-merge-bound), after every tier 5 check |
| After every other check (no tier) | `text: too long for the embedding backend; shorten the query` | A semantic or hybrid query is refused whole by a single-input embed call with status 400, 413 or 422; never truncated. Every other embed failure, including status 0 or a malformed answer, means tier 6 unavailable |

The tier 5 key and value texts, the tier 7 limit and bound texts and the tier 9
cap texts of an add are in the
[`recall topic add` refusals](#recall-topic-add); those of a remove and a delete
are in [`recall topic remove`](#recall-topic-remove) and
[`recall topic delete`](#recall-topic-delete), and hold no cap or bound text. The alias texts (`aliases: none given`, the `aliases[<i>]` and `aliases:` limit, bound and last-key texts, and the tier 8 key conflict) are in the [`recall topic alias-add`](#recall-topic-alias-add) and [`recall topic alias-remove`](#recall-topic-alias-remove) refusals. A fresh read checks, in
documented order, `text` (`search`), `key` (`get` and `search`, whose key texts
are the three after `key: required`), `mode` (`search`), `k`, `max_total` and
`owner`. A `k` or
`max_total` beyond the signed 64-bit range is a tier 1 error with each
surface's own text (see [Defaults and limits](#defaults-and-limits)).
Merge checks `into_key`, `from_key` and admin's `owner` in that order, then
only its tier-7 bound; it has no tier 6, 8 or 9 refusal.

`accepted caller identity required` mentions neither admin nor any owner and
is byte-identical for every cause. Topic calls never use the message
gate's `caller identity missing`, `caller not recognized` or
`visibility config missing`. A Topic call is never refused for a model
upgrade, a down chunker, a missing ingest source or connector health.

### Who reads what, and when

`recall serve` classifies MCP callers against the deployment, admin secret
and `topics.yaml` it read at start, so a change to `connectors.yaml`,
`visibility.yaml`, the secrets file or `topics.yaml` reaches
the Topic tools at serve's next start. A one-shot `recall topic` call
resolves all of them on every invocation. Both give the same outcome for the
same state; they differ in when a change is seen.

### Data model

An owner holds Topics. A Topic has one or more keys (an add creates a Topic with its
display key as its only key; [alias add](#recall-topic-alias-add) gives it more) and an ordered list of values, in the order they were added. Within a Topic,
byte-identical values are one value; the same bytes in two Topics are two
values. Values are kept until removed and are never expired or evicted. Two
callers that share one identity share its Topics and its caps, and one bot on
two connector instances is two owners (see [Owners](#owners)).

### Keys and aliases

A key names a Topic. recall trims Unicode whitespace from both ends of a key
and matches keys by their NFC form with full case folding, so `Example Person`,
`EXAMPLE PERSON` and `  example person ` are one key, and `Straße` and `STRASSE`
are one key. Nothing else is normalized: accents (`Example Persón` is another
key), internal whitespace and punctuation are kept as written. There is no
fuzzy, phonetic or prefix matching, and a key is never resolved to a person.

A key is refused when, after trimming, it is empty (`key: empty after trimming
whitespace`), is not valid UTF-8 (`key: not valid UTF-8`) or holds a control or
format character (`key: contains a control or format character`), checked in
that order. The last covers U+0000, a tab or newline inside a key, U+200B and
U+202E, among others.

The display key is the written form from the add that created the Topic: the
trimmed key, byte for byte. An add through the same key in other casing
appends to the Topic and never changes its display key. A key's bytes are those
of its written form. A Topic's key size is its keys' bytes plus one for each key
after the first, which counts toward [the embedding bound](#the-embedding-bound);
storage usage counts each key's bytes once, with the value bytes.

**Aliases.** A Topic can have several keys, and they are equal: any key
addresses the Topic in `add`, `remove`, `delete`, `get`, `search` within a Topic,
alias add and alias remove, matched by the folding above, so aliases are
case-insensitive. [`recall topic alias-add`](#recall-topic-alias-add) gives a
Topic more keys and [`recall topic alias-remove`](#recall-topic-alias-remove)
takes them away. The rules:

- **Order and display key.** Keys are in the order they joined: the key of the
  creating add, then each alias in call order, kept as written. An alias in other
  casing of a key the Topic has is not added again, and never changes a written
  form. Removing the display key makes the oldest remaining key the display key.
  `get` and `list` show the display key and the other keys as aliases.
- **Another Topic's key.** An alias that is already a key of another of the
  owner's Topics, in any casing, is refused with
  `aliases[<i>]: already a key of another Topic; merge the two Topics instead`.
  Two bots can hold the same key on unrelated Topics, because another owner's
  keys never conflict.
- **The last key.** A Topic's last key cannot be removed: the call is refused
  with `aliases: removing every key of the Topic is not allowed; delete the Topic
  instead`.
- **Removed keys** stop addressing the Topic at once and are free for any Topic
  of the owner, and lexical search stops matching them (see
  [Search modes](#search-modes)).
- **Caps.** Alias bytes count toward storage usage, each key once with no
  separator, and leave it at once on removal. A new alias is subject to
  `max_key_bytes` and `max_storage_bytes` and to
  [the alias-add bound](#the-alias-add-bound); alias remove is subject to
  neither cap nor the bound.

Key changes also trigger [background semantic catch-up](#search-modes).

### Values

A value is exact text: kept byte for byte, never trimmed, normalized or
repaired. A whitespace-only value is valid. A value is refused when it is empty
(`values[<i>]: empty`), is not valid UTF-8 (`values[<i>]: not valid UTF-8`) or
contains U+0000 (`values[<i>]: contains U+0000`), checked in that order at the
lowest position first. How values reach an add from files and standard input is
in [Topic input](#topic-input).

### Topic input

Values for `recall topic add` and `recall topic remove` come from their
arguments after the key, then from
`--values-file <path>`, where `-` means standard input. The aliases of
`recall topic alias-add` and `recall topic alias-remove` come the same way, from
`--aliases-file <path>`, and every rule below holds for them with `aliases` in
the place of `values`. The two are combined in
that order and numbered from 0. Pass a few values as arguments; pass large
input through a file or standard input. The same rules serve every Topic
command that takes values from a file; the unreadable-file text of
`recall topic remove` names `topic remove:` instead of `topic add:`, and those of the alias commands name `topic alias-add:` or `topic alias-remove:` and `--aliases-file`.

Items in a file or on standard input are separated by U+0000, and bytes are
taken exactly:

- One trailing U+0000 is dropped as a terminator.
- Content with no U+0000 is one item.
- A single U+0000 is one empty item, which is refused (`values[<i>]: empty`).
- Empty content adds nothing, so with no argument values the call is refused
  with `values: none given`.

`printf '%s\0' ...` writes items exactly. `echo` and a here-string add a
trailing newline, which becomes part of the last value (`likes tea` and
`likes tea` plus a newline are two different values), so use `printf`:

```
printf '%s\0' "likes tea" "likes cats" | recall --principal work:U0EXAMPLE01 topic add "Example Person" --values-file -
```

adds exactly `likes tea` and `likes cats` as positions 0 and 1, with no
trailing newline. A value that begins with `-` goes after `--`:

```
recall --principal work:U0EXAMPLE01 topic add "Example Person" -- "-5 degrees"
```

Each add or remove accepts at most 500 supplied values; each alias add or
alias remove accepts at most 500 supplied aliases. The combined positional
and file/standard-input list is counted before deduplication: duplicates,
already-present values or keys, missing values or keys and inputs addressing
a missing Topic all count. Independently, the raw value or alias text totals
at most 1,048,576 bytes (1 MiB), counting every item as received, duplicates
included. Separators and the transport envelope are separate from that text
bound; MCP applies the same limits over both transports.

Every item's argument validation runs, even beyond either bound, and the
lowest-position invalid item wins before limit checks. Tier 7 checks total
text bytes, then supplied-item count, then applicable per-item size and
embedding checks. A byte overflow reports its true total as
`values: <n> bytes in this call exceeds the 1048576-byte per-call limit`.
A count overflow reports
`values: <n> items in this call exceeds the 500-item per-call limit; split into separate calls`.
Alias errors use `aliases` in place of `values`. These two call limits also
apply to calls that write nothing; the existing conflict and owner-cap order
follows the limits.

Either overflow refuses the whole call without visible mutation. Split a
larger list into explicit calls satisfying both limits: each chunk is
independently atomic, with no automatic splitting or atomicity across calls.
500 values of 1 KiB fit both input limits; only 256 values of the default
maximum 4 KiB fit the text bound. Filling the default 25,000-value allowance
needs at least 50 calls, or 98 at that maximum value size, subject to storage,
key, embedding and other applicable caps.

Delete and merge are exempt from the supplied-item limit: they address Topics
rather than supplied lists. An alias change can still require re-embedding
more than 500 existing values in the background. Aliases are keys and count
toward key storage, never the value quota.

An unreadable `--values-file` (a missing path, a directory or a read error) is
reported with one fixed text naming only the flag, `topic add:
--values-file: cannot read the input`, after the configuration errors and
before `database unavailable`. When reading values back to remove them by
their exact text, use `--json`, which keeps each value exact.

### Caps

Five caps from [`topics.yaml`](../operator/setup.md#3g-topicsyaml) bound each
owner: `max_topics`, `max_values`, `max_storage_bytes`, `max_value_bytes` and
`max_key_bytes`. A call is checked only against what it newly writes: the key
cap against the key of a Topic it creates, the value cap against each new
value, the Topic cap against a Topic it creates, the value and storage caps
against the new values (and a created key's bytes). So an add made only of
values already in the Topic succeeds even over a cap that was lowered, and a
value stored under an earlier, larger cap reports `stored` rather than
being refused. Lowering a cap deletes nothing. At a cap no Topic data is added or
evicted: the add is refused, and works again once there is room. The Topic
cap's refusal suggests deleting or merging Topics.

### The embedding bound

Each Topic value is embedded together with its Topic's keys, and the text must
fit the embedder. The bound B is 8,000 bytes and the overhead is 64 bytes, the
same for every model and deployment. For each newly stored value,

```
value bytes + the Topic's key size + 64 <= 8000
```

must hold, whichever key the add used. The sum rule of `topics.yaml` keeps
`max_key_bytes + max_value_bytes + 64` within B, but caps can change and a
Topic's key size can exceed the current `max_key_bytes`, so an add can be
refused within every cap. For example, a Topic with a 4,000-byte key, under
`max_value_bytes: 7000`: a 4,500-byte value passes the value cap and is refused
as `values[<i>]: 8564 bytes with the Topic's keys exceeds the 8000-byte
embedding bound` (4,500 + 4,000 + 64), while a 3,000-byte value is accepted.
A refused call changes no Topic data. For a Topic the add creates, the key size
is the new key's bytes. The operator-side explanation is in
[the embedding bound](../operator/setup.md#the-embedding-bound).

### The alias-add bound

Keys count toward the bound, so an alias add can break it for values the Topic
already holds. An alias add is refused when

```
the Topic's largest live value + the key size it would have after the call + 64 > 8000
```

where the key size after the call is the Topic's keys' bytes plus the new
aliases' bytes plus one for each key after the first. It is checked once, only
when at least one alias is new, so every value stays storable together with every
key, and it can refuse within every cap. For example, with the default caps, a
Topic whose largest value is 4,096 bytes can hold 3,840 bytes of key size. Fifteen
keys of 255 bytes are 3,825 bytes plus 14 separators, 3,839; a sixteenth 255-byte
alias would make the key size 4,095 and is refused as
`aliases: 8255 bytes with the Topic's keys exceeds the 8000-byte embedding bound`
(4,096 + 4,095 + 64). A new alias over `max_key_bytes` is refused first, by its
position, and an alias that is already a key of another Topic is left out of both
checks, so the call reports the conflict. Alias remove never fails the bound. The
operator-side explanation, with the same arithmetic, is in
[the embedding bound](../operator/setup.md#the-embedding-bound).

### The merge bound

For two different existing Topics, the merge bound refuses the call when:

```
the largest live value of either Topic + the merged key size + 64 > 8000
```

The merged key size is both Topics' key bytes plus one per key after the first.
No cap or size cap is checked. For example, a 4,096-byte largest value and
3,900 bytes of keys across sixteen keys give 4,096 + 3,900 + 15 + 64 = 8,075,
so merge is refused; reducing the key bytes to 3,825 gives exactly 8,000 and
is accepted, including over lowered caps. The [catalogue](#errors) gives the
one bound text. Two keys identifying the same live Topic and `not_found` never
check the bound. Operator
context is in [setup.md](../operator/setup.md#the-embedding-bound).

### Admin writes

An admin add names the owner with `owner`. It counts against the target's caps,
and its result and its errors are identical to the owner's own add. A target
that is well formed but mistyped is not refused: the add creates its first Topic
under that identity, which a bot of that identity would own, so check the poster
ID before adding. Admin can delete the Topics a mistyped target created, one at
a time, with [`recall topic delete`](#recall-topic-delete) and `--owner`.
Admin's remove, delete, alias add, alias remove and merge name the target the same way
and have the owner's own results and errors; an admin alias add counts against
the target's caps.

### Merging Topics

[`recall topic merge`](#recall-topic-merge) and
[`recall_topic_merge`](#recall_topic_merge) fold the from-Topic into the
into-Topic; either may be named by any of its keys. The into-Topic's values
keep their positions, and the from-Topic's other values follow in their order.
A byte-identical value collapses into the into-Topic's copy, and its value
count and bytes leave usage at once. The from-Topic's keys follow the
into-Topic's keys in order as aliases; the display key stays. The from-Topic
no longer exists, so the Topic count drops by one and a new Topic can be
created at once. All its keys now address the survivor.

The [write result contract](#topic-write-results-and-retries) defines the state
result. Two keys already identifying the same live survivor confirm `merged`;
`not_found` changes nothing. A repeat works while deferred source placement
remains, after an inline source retirement, and after deferred cleanup. No
source record is retained as a receipt; missing or reassigned keys are resolved
in the current state and cannot receive historical success. Merge checks no cap or size cap,
so it works over lowered caps; only [the merge bound](#the-merge-bound) can
refuse two different existing Topics (operator context:
[setup.md](../operator/setup.md#the-embedding-bound)). A merge cannot be undone.
The merged keys also take part in [background semantic catch-up](#search-modes).
The result is the same whatever the Topics' sizes, and every read reflects it
when the call returns. Lexical search matches the merged keys at once, and
message search is unaffected. [Admin](#admin-writes) merges a named owner's
Topics with identical checks and results.

### Removing values and deleting Topics

A remove takes values out of a Topic, matched by exact bytes. Removing the last
value deletes the Topic, with its keys; the result still contains only per-input
`not_stored` states. A
delete takes a whole Topic out through any one of its keys. Both are
all-or-nothing, and neither is checked against a cap or the embedding bound;
only the two per-call limits of a remove apply.

The effect is immediate: removed values and deleted Topics vanish from every
`get`, `list` and `owners` result and from [usage](#recall-topic-usage) the
moment the call returns, and usage drops by the values, their bytes and, for a
delete, the Topic's key bytes. The rows are reclaimed afterwards by background
clean-up in `recall serve`, which changes nothing a caller sees (see
[setup.md](../operator/setup.md#how-topic-writes-are-bounded)). A key freed by
a delete can name a new Topic: its first add takes the written form it used as
the display key, whatever the deleted Topic's was.

A delete is one transaction, however large the Topic, and never makes a write
wait. A permitted remove whose checks exceed a transaction's read bounds is
staged like a [large add](#large-adds): it makes the bot's other Topic writes
wait until it finishes, with no time limit, while reads never wait and other bots' writes
never wait. A waiting write is not refused: it runs when the remove finishes
and answers as it would have without the wait. A staged remove changes nothing
visible until it finishes, and one that is interrupted leaves every value in
place, with the cancelling and holding rules of [large adds](#large-adds). A
remove whose checks fit the read bounds uses one transaction.
The results are the same either way.

Admin removes and deletes for one owner at a time, naming it with `owner`. To
reclaim a retired bot's space, admin lists the bot's Topics (`recall topic list`
with `--owner`) and deletes them one at a time; there is no bulk delete.

### Large adds

Each add obeys both [input limits](#topic-input). A permitted add is staged
when its checks would exceed a transaction's read bounds: it makes the bot's
other Topic writes wait until it finishes, with no time limit. A write behind
several such calls waits for all of them. Reads never wait, other bots' writes
never wait, and message search keeps answering. A waiting write is not refused:
it runs when the add finishes and answers as it would have without the wait. An add whose checks
fit the read bounds uses one transaction.

A staged add answers exactly as a smaller add does: the same result, the same
positions, and the same errors in the same order. Nothing it stores is visible
until it finishes. An add that is interrupted before it finishes leaves
nothing visible:

- A `recall topic add` process that is killed holds the bot's other writes for
  about 30 seconds after the add's last renewal of its claim, then they
  proceed.
- An MCP caller that cancels its call, closes its session or drops its HTTP
  connection before the result is written releases them at once. Serve
  cancels a Topic write the moment the call's HTTP request ends, and a client
  header cannot trigger or suppress that. A `recall mcp-stdio` bridge does the
  same when its client closes stdin, and a bridge that is killed drops its
  connection, which serve notices. Other tools, `recall_topic_usage`
  included, are unaffected.

Waiting is per bot. How the waiting is built and bounded is in
[setup.md](../operator/setup.md#how-topic-writes-are-bounded).

### Staged alias adds

A permitted alias add whose checks would exceed a transaction's read bounds
is staged like a [large add](#large-adds): it makes the bot's other Topic writes
wait for it, with no time limit, while reads never wait and other bots' writes
never wait.
A waiting write is not refused: it runs when the alias add finishes and answers
as it would have without the wait. An alias add whose checks fit the read
bounds uses one transaction. A staged alias add returns the results,
positions and errors, in the same order, that the same call would as a single
transaction. None of its new keys is visible until it finishes, and one that is
interrupted leaves every key as it was, with the cancelling and holding rules of
[large adds](#large-adds). Alias remove is never staged.

### Staged merges

A merge of a from-Topic holding more than 1,000 live values is staged like a
[large add](#large-adds): the bot's other Topic writes wait until it finishes,
with no time limit, while reads never wait and other bots' writes never wait.
A write behind several staged writes waits for all of them; the cancellation
and killed-process rules apply to merge too.
Merges at or below 1,000 source values can also stage when their
checks would exceed a transaction's read bounds. Staged and single-transaction
merges have the same results and refusals; neither Topic changes in any read
until the merge finishes.

### Search modes

[`recall topic search`](#recall-topic-search) and
[`recall_topic_search`](#recall_topic_search) take a `mode`: `lexical`,
`semantic` or `hybrid`, and the default is `semantic`, as in message search.
`browse`, and any other mode, is refused.

**Semantic.** Matches by meaning over each value together with all its Topic's
keys, aliases and merged-in keys included: a query naming only an alias can
find the Topic's values by meaning. Every live in-scope value with a recorded
vector from the current Topic model ranks, with no similarity cutoff. Values without one
are absent from semantic results and counted in `not_yet_searchable`. That
field appears on every semantic and hybrid page, including 0, and is absent
on lexical pages. It uses the page's own snapshot and the same current-model
definition as the owner's [status field](#topic-block), restricted to the
search's scope. Removed values and deleted Topics never appear after the
removal or deletion returns.

After an alias add, alias remove or merge, lexical matching reflects the
current keys as soon as the call returns. Semantic matching catches up in the
background under the [key-change freshness target](../operator/setup.md#key-change-freshness-target).
Meanwhile each value keeps its existing vector and stays searchable on its
previous keys, without a gap or duplicate result from vector replacement. It
never counts as `not_yet_searchable` while awaiting that replacement. Several
changes in quick succession settle on the final keys. A value removed, or a
Topic deleted, while awaiting re-embedding never reappears.

**Hybrid.** Combines an any-word lexical match with semantic search using
reciprocal-rank fusion, as message hybrid does, with constant 60. A value
without a current-model vector can appear through its lexical match. An
unavailable embedder refuses hybrid; there is no lexical fallback.

During a model upgrade, semantic and hybrid search on CLI and MCP use the
new model and report values without a recorded vector of it in
`not_yet_searchable`; see [Topics during a model upgrade](../operator/upgrade-and-availability.md#topics-during-a-model-upgrade).

Semantic and hybrid query text is at most 8,000 bytes (the [query limit](#recall-topic-search)).
Each page embeds the query once with truncation forbidden, outside the
background embedder gate. A backend that cannot accept the query whole gets
the [too-long refusal](#errors); configure its limits using the
[Topic query deployment rule](../operator/setup.md#topic-query-deployment-rule).
See [Topic availability](../operator/upgrade-and-availability.md#topic-availability)
for dependency requirements.

Serve embeds new and pending values in the background with its resolved
embedder, as described in
[How Topics share the embedder](../operator/setup.md#how-topics-share-the-embedder).
Until a current-model vector is recorded, semantic pages count a value without
returning it, and hybrid can return its lexical match. Failed values with a
current-model vector remain eligible for semantic and hybrid ranking.

**What a lexical query matches.** The query is split on whitespace into words.
A value matches when every word appears in the value or in the keys of the Topic
that holds it, so a query that names only a Topic's key, an alias included,
returns all of that Topic's values. A new alias is matched the moment its alias
add returns, and a removed key stops matching the moment its alias remove
returns. Message search is unchanged by alias changes. Matching ignores case and accents, with no full case folding, so
`person` finds `Persón`. Key matching is different: it folds case fully and keeps
accents, so `Example Persón` is another key (see
[Keys and aliases](#keys-and-aliases)). A word made only of
punctuation or emoji is ignored, and a query made only of such words matches
nothing: an empty page, not an error. A value is searchable as soon as its add
returns.

**Scope.** A search covers every Topic of the owner, each result carrying its
Topic's display key, or one Topic when `key` names any of its keys. It reads
only the owner's own Topics and never message data, and message search never
returns Topic data.

**Order.** Results come best first: by score descending, then by the Topic's
display key (in folded form), then by the order the values were added, with no
recency weighting. Semantic scores are negated vector distances, so higher is
closer; hybrid scores are fused ranks. Scores from different modes are not
comparable. Lexical scores are BM25 over the value and its Topic's keys,
comparable to message lexical search. On a small Topic store a lexical score can be
near zero (the CLI table prints `0.0000`), because FTS5 weights a word found in
more than half of a bot's rows at 1e-6; the JSON carries the exact score. A repeat of a search over unchanged data
returns the same results in the same order; scores may shift while a large write
or a background clean-up of the owner's is in progress. The design is in
[topics.md](../architecture/topics.md#21-lexical-matching-and-scoring).

Paging is the [Shared pagination contract](#shared-pagination-contract)'s.

### Topic pagination

`get`, `list`, `owners` and `search` page by the
[Shared pagination contract](#shared-pagination-contract): the units,
defaults, cursor, binding and exclusivity rules are there. What a chain
guarantees:

- **`list`:** every Topic present for the whole chain is returned exactly
  once, in folded display key order; a Topic whose display key changes
  during the chain (its display key removed, so the next key takes over), or
  that takes part in a merge mid-chain, may be skipped or repeated.
- **`get`:** the chain follows its Topic, and every value present for the
  whole chain is returned exactly once, in the order the values were added.
  The display key and aliases are read again on every page, and the chain
  follows its Topic after its starting key is removed or later names another
  Topic.
  A chain whose Topic receives a merge continues: values moved in during the
  chain may or may not appear, and every value present for the whole chain
  appears once.
- **`owners`:** owners come in identity order, bytewise.
- **`search`:** results come in the [order of a search](#search-modes). Every
  page re-runs the search with the chain's frozen parameters and resumes after
  the last result, so a chain over unchanged data returns each match once, but
  one over data that changes may skip or repeat results, including when values
  gain or lose vectors. A chain within one
  Topic follows that Topic and reports not found if it is gone.
- **Staged writes:** a [staged add](#large-adds)'s Topics and values appear in
  no read until it publishes, and a read never waits for it. A page read after
  the publish shows them, wherever the chain's position allows.
- **Staged removes:** a staged remove's values stay in every read until it
  publishes, then leave every read at once; a read never waits for it.
- **Staged merges:** both Topics stay as they were in every read until the
  merge finishes, then every read reflects the merge; a read never waits for it.

Each page is read from one snapshot of the database. A Topic or value added
during a chain appears if it sorts after the chain's position (a value's
position for `get`, the folded display key for `list`, the identity for
`owners`) and is otherwise not shown to that chain.

Removes, deletes and merges during a chain:

- A value [removed](#removing-values-and-deleting-topics) during a `get` chain
  is not shown on a page read after the remove.
- A `get` chain whose Topic is deleted reports not found on its next page.
- A `get` chain whose Topic is merged away as the from-Topic reports not found
  on its next page, even though its starting key now names the survivor.
- A `list` chain keeps its place when a Topic is deleted and re-created under
  the same folded display key: the new Topic is listed in the old one's place,
  with the display key of its first add.

---

## Shared pagination contract

This section applies identically to both surfaces and to every paginated
operation: queries ([`recall query`](#recall-query) /
[`recall_query`](#recall_query)), the poster list
([`recall poster list`](#recall-poster-list) /
[`recall_poster_list`](#recall_poster_list)), the poster lookup
([`recall poster lookup`](#recall-poster-lookup) /
[`recall_poster_lookup`](#recall_poster_lookup)) and the membership reads
([`recall poster conversations`](#recall-poster-conversations) /
[`recall_poster_conversations`](#recall_poster_conversations) and
[`recall conversation members`](#recall-conversation-members) /
[`recall_conversation_members`](#recall_conversation_members)) and the Topic
reads ([`recall topic get`](#recall-topic-get) /
[`recall_topic_get`](#recall_topic_get), [`recall topic list`](#recall-topic-list) /
[`recall_topic_list`](#recall_topic_list),
[`recall topic owners`](#recall-topic-owners) /
[`recall_topic_owners`](#recall_topic_owners) and
[`recall topic search`](#recall-topic-search) /
[`recall_topic_search`](#recall_topic_search)). "The operation" below is the
one that issued the page. [Browse total_matching](#browse-total_matching),
[half_life_days validation](#half_life_days-validation) and
[Chunk-vs-constituent deduplication](#chunk-vs-constituent-deduplication)
apply to queries only.

The effects of merging a Topic during a `get` or `list` chain are in
[Topic pagination](#topic-pagination).

### Pagination unit

One result of the operation counts as one result against `k` and
`max_total`: `k` controls the maximum number of results per page, and
`max_total` the total number of results across all pages of a cursor chain.

- **Queries:** one result envelope (a multi-item chunk or a singleton item)
  is one result. A chunk envelope containing three constituent items counts
  as **1**, not 3.
- **Poster list and poster lookup:** one poster is one result.
- **Membership reads:** one conversation entry or one member entry is one
  result.
- **Topic reads:** for `list`, one Topic; for `get`, one value of the Topic;
  for `owners`, one owner; for `search`, one value.

### Defaults and limits

| Parameter | Default | Maximum | Rejection rule |
|-----------|---------|---------|----------------|
| `k` | `25` | `1000` | Non-positive or > 1000 → validation error |
| `max_total` | `100` (`get`, `list` and `owners`: unbounded) | — (caller-controlled) | Non-positive → validation error |

`max_total` defaults to `100` across both surfaces and every paginated
operation except `get`, `list` and `owners`, whose default is unbounded: a
chain that sets none delivers every result, over a lowered cap and for admin
alike. Topic `search` keeps the default of `100`: a default chain ends at 100
results with `more_beyond_budget: true` when more matches exist. It is documented here in the shared section to avoid duplication;
every surface section above also states the default.

`max_total` has no service-imposed maximum. Both surfaces accept any value up
to 9223372036854775807, the largest signed 64-bit integer, fresh or carried in
a cursor. A chain delivers every matching result up to its budget, so a chain
at that value delivers the whole matching population and ends with
`more_beyond_budget: false`. A larger value cannot be represented and is
rejected: the CLI reports the `--max-total` flag value out of range, and MCP
returns a `<tool>: invalid arguments: …` tool error (for example
`recall_query: invalid arguments: …`).

For the Topic reads the same holds for `k` and `max_total` alike, and the
refusal is a tier 1 error with each surface's own text, which tier 1's
exemption from parity allows. The CLI's is the flag parse text
`recall: topic list: invalid value for flag --k` (or `--max-total`, and for
`get`, `owners` and `search` their own command name). MCP's is the schema text
`recall_topic_list: invalid arguments: k: not a signed 64-bit integer`
(`max_total` likewise), which names the property and quotes no value. The
range texts of a value that does parse are tier 5 and the same on both
surfaces: `k: must be >= 1 (got <n>)`, `k: must be <= 1000 (got <n>)` and
`max_total: must be >= 1 (got <n>)`.

No result is silently dropped: a chain ends either with every matching result
delivered or with `more_beyond_budget: true` (see
[more_beyond_budget](#more_beyond_budget)).

### Cursor

The cursor is a stateless, opaque, URL-safe base64 token. It encodes the
issuing operation's normalized parameters and its position in the chain:

- **Queries:** the full normalized query (mode, text, filters, k, max_total,
  half-life), the resolved poster set of a
  [poster filter](#poster-filter), the frozen reference time used for
  recency scoring, the keyset
  position of the last delivered result, and the running count of results
  delivered so far.
- **Poster list:** the filters (`bot`, `source`, `include_gone`), `k`,
  `max_total`, the last delivered poster ID and the running count of posters
  delivered so far.
- **Poster lookup:** the name as given, the exact flag, `k`, `max_total`, the
  score and poster ID of the last delivered candidate and the running count of
  candidates delivered so far.
- **Membership reads:** the poster ID or conversation reference, `k`,
  `max_total`, the last delivered conversation reference or poster ID and
  the running count of entries delivered so far.
- **Topic reads:** the operation's tag (`topic_get`, `topic_list`,
  `topic_owners` or `topic_search`), the caller it is bound to (see
  [Cursor binding](#cursor-binding)), `k`, `max_total`, the running count of
  results delivered so far and the position of the last one: for `get`, the
  Topic's owner-local number and the last value's position; for `list`, the
  last folded display key; for `owners`, the last owner identity; for
  `search`, the scope (every Topic, or the one Topic's owner-local number), the
  mode, the text, and the last result's score, folded display key and position.
  It holds only the caller's own data, never an internal row ID, a value number, a
  request id or the admin secret.

The cursor is cross-surface: a cursor obtained from a CLI response resumes
the same operation via its MCP tool, and vice versa (`recall query` and
`recall_query`; `recall poster list` and `recall_poster_list`;
`recall poster lookup` and `recall_poster_lookup`;
`recall poster conversations` and `recall_poster_conversations`;
`recall conversation members` and `recall_conversation_members`;
`recall topic get` and `recall_topic_get`, `recall topic list` and
`recall_topic_list`, `recall topic owners` and `recall_topic_owners`,
`recall topic search` and `recall_topic_search`). It
resumes only the operation that issued it (see
[Cursor binding](#cursor-binding)).

The cursor survives service restarts (no server-side session). A Topic cursor
is stateless too.

### Cursor exclusivity

A continuation carries only the cursor. A call that supplies a cursor
alongside any fresh parameter of the operation is rejected at the surface,
and the error names every offender:

```
--cursor is exclusive with fresh-query parameters; remove: --mode, --k
```

MCP uses the same wording with parameter names after the tool-name prefix:

```
recall_query: cursor is exclusive with fresh-query parameters; remove: mode, k
```

The fresh parameters are the operation's own: for queries, the positional
text and every query flag or parameter (`poster` and `intent` included); for
the poster list, `bot`, `source`, `include_gone`, `k` and `max_total`; for the
poster lookup, `name` (the CLI positional), `exact`, `k` and `max_total`; for
the membership reads, `poster_id` or `conversation` (the CLI positional), `k`
and `max_total`. The `--json` flag is presentation, and `--state-dir`,
`--principal` and `--principal-env` are environment — they are allowed
alongside `--cursor` and are never offenders.

The Topic reads follow the same rule with their own fresh parameters: `key`
(`get`, the CLI positional, and `search`), `k`, `max_total`, `owner` and
`intent`; `search` adds `text` (the CLI positional) first and `mode` after
`key`, so its fresh parameters are `text`, `key`, `mode`, `k`, `max_total`,
`owner` and `intent`. A
parameter counts as supplied whenever it is given, an empty value included.
Exclusivity is the first tier 5 check, made before the cursor is looked at,
and it names every offender by its MCP name, in documented order, on both
surfaces, `--cursor` or not:

```
cursor is exclusive with fresh-query parameters; remove: k, max_total
```

It is printed after `recall: ` on the CLI and bare on MCP. Only the cursor
and the environment flags are allowed together, and admin continuing its own
chain gives no `owner`: the cursor already names the target.

### Malformed or version-mismatched cursor

A cursor that cannot be decoded, that carries a version byte the current
binary does not support, or that another operation issued (see
[Cursor binding](#cursor-binding)) is rejected with an error instructing the
caller to re-issue the query from page 1. The cursor is never silently
ignored. The text is `cursor: <reason>; re-issue the query from page 1`,
after `--cursor: ` on the CLI and after `<tool>: cursor: ` on MCP:

```
recall: --cursor: cursor: malformed base64; re-issue the query from page 1
recall_query: cursor: cursor: malformed base64; re-issue the query from page 1
```

The reasons are `malformed base64`, `missing version byte`,
`unsupported wire version <n> (want 1)`, `empty payload`,
`unparseable payload` and `issued by a different operation`, plus, for the
poster list, the poster lookup and the membership reads only,
`invalid payload` (a payload no page of that operation could have issued). None of these rejections is recorded in `invocation_log`.

The Topic reads, `search` included, answer every cursor they cannot use with
the one text

```
cursor: not valid for this call; re-issue the call without a cursor
```

(after `recall: ` on the CLI, bare on MCP, and the same bytes on both). Its
causes are an empty cursor, a malformed one, one of another version, one that
another operation issued (a message cursor included), another bot's cursor,
and a bot's cursor presented by admin. A payload that is inconsistent, such as
a delivered count past its `max_total` or semantic/hybrid search text over
8,000 bytes, gets it too. It names none of them, so it says
nothing about another bot. Topic cursor refusals write no `invocation_log`
row.

### Cursor binding

A cursor is valid only for the operation that issued it. Any other operation,
`recall_query` included, rejects it with the re-issue guidance above, on
either surface, wherever the cursor was issued:

```
recall: --cursor: cursor: issued by a different operation; re-issue the query from page 1
recall_poster_list: cursor: cursor: issued by a different operation; re-issue the query from page 1
```

A Topic cursor presented to any operation but its own is refused the same
way: the existing operations answer with the text above, the Topic reads with
the Topic text. So `recall query` and `recall_query` refuse a Topic search
cursor with `issued by a different operation`, unchanged, and Topic search
refuses a message-search cursor with the Topic text.

Every query cursor, whenever it was issued, resumes on `recall query` and
`recall_query`. No message cursor carries visibility or caller identity.

A Topic cursor is bound to the caller it was issued to, and carries only that
caller's own data:

- A bot's cursor carries the bot's identity and resumes only for that
  identity. Another bot presenting it gets the Topic invalid-cursor text.
- Admin's cursor carries an admin marker (a flag, never the admin secret) and,
  on `get`, `list` and `search`, the target the admin named. `owners` cursors carry no
  target. Admin continuing its chain gives only the cursor and gets the next
  page of the carried target. Admin presenting a bot's cursor gets the Topic
  invalid-cursor text, never the missing-owner refusal.
- A bot presenting an admin's cursor gets `admin caller required`, even with
  fresh parameters beside it. `owners` gives a non-admin that text for every
  call.

A cursor whose delivered count equals its `max_total` is valid for a Topic
read: it answers an empty final page, with `more_beyond_budget` true exactly
when results remain after its position. (A message cursor in that state is
refused.) Every page of a chain is read from one snapshot of the database as
of that page; see [Topics](#topics) for what a chain guarantees.

### Cursors while the embedder is down

A query cursor resumes in the mode it was issued with. While a
[connector deployment](#connector-deployments)'s embedder is down
([Retrieval mode](#retrieval-mode)), a `browse` or `lexical` chain continues
normally, including one started before the outage. A `semantic` or `hybrid`
continuation is refused like a fresh query, with the
[refusal request id](#query-refusal-request-id) of its chain, and resumes
once the embedder is back. In open mode every continuation is refused while
the query path is down.

Every semantic or hybrid Topic search continuation embeds its frozen query
once, just as a fresh call does. It is refused at tier 6 during an embedder
outage, with the bare [Topic catalogue text](#errors), and can resume after
recovery. Lexical Topic search chains are unaffected. Each semantic or hybrid
page's `not_yet_searchable` counts that page's snapshot; gaining, losing or
replacing vectors after a key change mid-chain can skip or repeat results (see [Topic pagination](#topic-pagination)).

### has-more and final-page cursor

Every page response carries a boolean `has_more` field. When `has_more` is
`false`, the cursor field is absent from the response (not present with an
empty value). A caller should not attempt to resume after receiving
`has_more: false`.

`has_more` signals only that a next page exists under the current cursor chain;
it does not convey how much of the matching population remains uncovered. On
browse responses that magnitude is carried separately by
[`total_matching`](#browse-total_matching).

### more_beyond_budget

Every page response also carries a plain boolean `more_beyond_budget` field
(present on every page, not omitted). It is `false` on every page except the
terminal page of a chain that stopped because the delivery budget (`max_total`)
was exhausted while matching candidates remained, where it is `true`. It means:
**"you were delivered `max_total` results; more matching items exist; raise
`--max-total` / `max_total` to retrieve them."** No count is provided.

`more_beyond_budget` is mutually exclusive with `has_more`: `has_more: true`
implies the budget was not exhausted, so `more_beyond_budget` is `true` only on
a terminal, cursorless page. It resolves the ambiguity a caller paginating to the
end would otherwise face — a budget-exhausted terminal page is `has_more: false`
with no cursor, byte-shape-identical to genuine completion:

```json
{"results": [...], "has_more": false, "more_beyond_budget": true}
```

versus a genuinely complete chain (the caller has everything):

```json
{"results": [...], "has_more": false, "more_beyond_budget": false}
```

The field lands identically on both surfaces (CLI `--json` and MCP), because
both marshal the operation's one page struct verbatim (`*core.Page` for
queries, the poster page for the poster list, the lookup page for the poster
lookup, and the get, list, owners and search pages of the Topic reads). In the CLI
human table (`recall query`, `recall poster list`, `recall poster lookup`
and the four Topic reads) a budget-exhausted terminal page
prints a truthful trailer line —
`--- delivery budget (max-total) reached; more matching results exist — raise
--max-total to retrieve them` — where genuine completion prints
`--- (no more results)`.

`more_beyond_budget` carries only the boolean signal, not a magnitude, on
every paginated operation. The exact remaining/total count on ranked query modes (`semantic`/`lexical`/`hybrid`) is deferred
(idea bee b.wxp); today no such count is emitted. On browse the population
magnitude is available separately via [`total_matching`](#browse-total_matching).

### Browse total_matching

Browse responses (any query that resolves to browse mode — no text, or an
explicit `mode=browse`, in which case any text is ignored) carry an additional
`total_matching` field: the full count of items matching the filter, independent
of `k` and `max_total`. Because
browse returns only the newest `k` matches, `total_matching` lets a caller see
the magnitude of what the newest-`k` window omitted — reading, for example,
`"showing newest 30 of 412"` signals that adding query text (which ranks over
the entire filtered history) would surface evidence beyond the newest-`k`
window.

The field is present only on browse responses. Ranked modes
(`semantic`/`lexical`/`hybrid`) omit it entirely (nil pointer, `omitempty`):
their ranking already spans the full filtered population, so there is no
recency-truncation to signal. A browse response over an empty population carries
`total_matching: 0`. It lands identically on both surfaces (CLI `--json` and
MCP), because both marshal the same `*core.Page` struct verbatim; the
CLI human table additionally renders it as the `showing newest N of TOTAL`
trailer line.

**Concurrent-insert skew caveat:** the total count and the returned page are
computed as two separate statements. An insert that lands between them can skew
`total_matching` against the page by one row. This is acceptable for a browse
magnitude hint and is not corrected.

### half_life_days validation

The recency-bias parameter is rejected at the surface for any of the following:

- Zero
- Negative
- `NaN`
- `+Inf` or `-Inf`
- Non-numeric (caught by the flag parser before reaching the query path)

Fractional values are accepted (e.g. `0.5` = 12-hour half-life).

Silent no-ops: the parameter is silently ignored when an explicit time range
(`after`/`before`) is supplied, or when the query has no text payload (browse
mode). Per-source suggested half-lives are advisory-only and are never
auto-applied by the service.

### Chunk-vs-constituent deduplication

A chunk and any of its constituent items are never both present in the same
result set. Deduplication is applied before pagination slicing and holds across
page boundaries for a given cursor chain. Specifically:

- A chunk envelope returned on page 1 suppresses its constituent items from
  appearing as singletons on later pages.
- A singleton item returned on page 1 suppresses the chunk that contains it
  from appearing on later pages.

The pagination keyset uses the smallest constituent item ID as the stable key
for chunk envelopes, so cursor continuation correctly positions pages relative
to chunk results. Cursor semantics are otherwise unchanged from the singleton
case.
