# MCP tools

The MCP surface carries twenty tools, through the official
`modelcontextprotocol/go-sdk`, identically on both transports:
`recall_query`, `recall_annotate` ([Query and annotate](query.md)),
`recall_status` ([Status](status.md#recall_status)), `recall_poster_list`,
`recall_poster_get`, `recall_poster_lookup` ([Poster records](posters.md)),
`recall_poster_conversations`, `recall_conversation_members`
([Conversation membership](membership.md)), `recall_fetch` ([Fetch](fetch.md)),
and `recall_topic_usage`, `recall_topic_add`, `recall_topic_remove`, `recall_topic_delete`,
`recall_topic_get`, `recall_topic_list`, `recall_topic_owners`,
`recall_topic_search`, `recall_topic_alias_add`, `recall_topic_alias_remove`
and `recall_topic_merge` ([Topics](topic-overview.md)). Each tool's section there gives
its parameters and anything that differs from its CLI command.

## Transports

- **Streamable HTTP** on a dedicated loopback listener at
  `127.0.0.1:<--mcp-port>` (default `7318`) of
  [`recall serve`](operator-commands.md#recall-serve). The bind host is
  hard-coded to `127.0.0.1`; no flag, environment variable or config can expose
  it off-loopback. It speaks MCP protocol revisions 2025-11-25 and older, the
  ones its `server/discover` lists; a request made under 2026-07-28 gets the
  unsupported-protocol-version error (`-32022`) naming them, so the client
  falls back to `initialize`.
- **The [`recall mcp-stdio`](#recall-mcp-stdio) bridge**, which serves the same
  tools over stdin/stdout, revision 2026-07-28 included, and forwards tool calls
  to that listener.

**Request size limit.** The listener accepts request bodies of up to 16 MiB
(16777216 bytes), that size included. A larger body gets HTTP 413 with
`Content-Type: application/json` and a JSON-RPC error with code `-32600`
(Invalid Request). For a request whose `id` was `7`:

```json
{"jsonrpc":"2.0","id":7,"error":{"code":-32600,"message":"MCP request too large: the limit is 16777216 bytes"}}
```

The error echoes the request's `id` verbatim when serve can read it
unambiguously: the body is a single JSON object whose top-level `id` is a
string or number within the bytes serve reads (the first 64 KiB of a body
whose declared `Content-Length` is over the limit; up to the limit plus one
byte of any other body, chunked or of unknown length included). Otherwise the
`id` is `null`: a batch array, an absent or non-string, non-number `id`, an
`id` past the bytes read, and a request declaring a length over the limit with
`Expect: 100-continue`, refused before any body is read. With the `id` echoed,
a go-sdk client matches the error to its call and keeps the session; with
`null`, it reports a bare `Request Entity Too Large` and closes the session. A
refused body reaches no tool and writes no `query_log` or `invocation_log` row.
Requests without a body (the standalone stream `GET` and the closing `DELETE`)
are unaffected.

## What every tool shares

- **Caller declaration.** An MCP caller declares who it is with the
  `X-Recall-Principal` HTTP request header, never a tool argument: no schema has
  an identity parameter. The bridge sets it from its `--principal` or
  `--principal-env` flag; a client talking Streamable HTTP directly sets it
  itself. Serve reads the header of the HTTP request carrying each tool call,
  per request, never cached on the session, so two calls on one session can
  declare different callers. An absent or empty header declares nothing. The
  poster record tools accept and ignore it; every other tool reads it. Its
  meaning is the CLI's ([Caller declaration](surfaces.md#caller-declaration)),
  and serve never logs or records a request header.
- **Results.** A tool that mirrors a CLI command returns its result in
  `structuredContent` and as the text of one `TextContent`. For `recall_query`
  and `recall_fetch`, that text is byte-identical to CLI `--json`, including
  the trailing newline. The [query cap](pagination.md#query-page-size) and
  [fetch bound](fetch.md#response-bound) count this text once; the
  `structuredContent` duplicate is not counted separately. Other tools' text
  matches CLI `--json` without its final newline.
- **Refusals** are tool errors (`isError` results, not protocol errors). The
  caller, admin and Topic refusals are bare text, without a tool-name prefix;
  every other error carries `<tool>: `.
- **Descriptions.** Each tool description carries what its command's `--help`
  does.

## `recall mcp-stdio`

```
recall mcp-stdio [--mcp-port <port>] [--state-dir <path>]
                 [--principal <id> | --principal-env <VAR>]
```

Bridge a stdio MCP client to the `recall serve` MCP surface at
`127.0.0.1:<--mcp-port>`, so a standard stdio client drives the same twenty
tools against live resident state. The bridge carries no tool logic:

- **`initialize`, `server/discover` and `tools/list` are answered by the
  bridge**, from the tool set built into the binary, the descriptors serve
  registers, so its `tools/list` equals serve's for the same build and is
  answered whether or not serve is running.
- **`tools/call` is forwarded by name**, arguments unchanged, and serve's result
  or error comes back unchanged, except that under revision 2026-07-28 the bridge
  adds `resultType` and its own identity in `_meta` (see **Protocol revisions**).
  When the bridge and serve are different builds, the bridge lists its own
  build's tools and a tool serve lacks gets serve's unknown-tool error. Only two
  results come from the bridge itself: the unavailable error while serve cannot
  be reached, and the oversized-call refusal.

| Flag | Default | Notes |
|------|---------|-------|
| `--mcp-port` | `7318` | Port of the serve MCP surface. Must equal the port `recall serve` was given explicitly: there is no ephemeral-port discovery and no port file. A bridge whose port no serve listens on never attaches, and every forwarded call gets the unavailable error. |
| `--state-dir` | See operator setup guide | Global flag (or `RECALL_STATE_DIR`): the state directory the resident process serves; the bridge does not open it. |
| `--principal <id>` / `--principal-env <VAR>` | None | Global flags: the declaration, sent upstream as `X-Recall-Principal`. Mutually exclusive. |

**Caller declaration.** The bridge resolves the
[declaration](surfaces.md#caller-declaration) once, at start, and sends it as
the `X-Recall-Principal` header on every upstream request of every session it
opens, before and after a serve restart alike. The header goes only to
`127.0.0.1:<--mcp-port>`: the bridge never follows a redirect, so the
declaration (a poster ID or the admin secret) never reaches another host or
port. The model driving the bridge never sees the header and cannot set it. A
bridge with no declaration sends no header: the poster record tools and
`recall_status` work (status shows service-level health only in an enforced
connector deployment or under a config problem); in an enforced connector deployment
with valid config and `visibility.yaml`, `recall_query`, `recall_fetch` and
the membership tools return `caller identity missing`; and in any connector deployment
`recall_annotate` returns `admin caller required`. A declaration that cannot be
sent as a header value is refused at start, before anything is dialled, with
exit 1 (`cli_validation`):

```
recall: mcp-stdio: the declared caller cannot be sent in the X-Recall-Principal header: it must not contain control characters or begin or end with whitespace; nothing was started
```

**Availability.** The bridge never exits because serve is unreachable, at start,
mid-session or after any deadline. It can start before serve and live through
any number of serve restarts; its client never reconnects.

- **Start.** It serves stdin/stdout at once and contacts serve only from the
  first forwarded `tools/call` on.
- **Attaching.** That call starts a background loop that attaches to serve and
  keeps it attached until exit. A failed attempt is retried after 250 ms, the
  wait doubling up to 5 s, so a serve that comes up is attached within 5 s, or
  at once when a tool call asks. An attempt not attached within 10 s counts as
  failed, so a process that accepts TCP but never answers is reported like any
  failure; its connection is kept and the next attempt waits on it, so at most
  one is ever under way.
- **Serve down.** A call made while no session is attached waits at most about
  3 s for an attempt, then returns a tool error (not a JSON-RPC error, so the
  model can call again):

  ```
  recall serve unavailable, retrying: cannot reach the recall MCP surface at http://127.0.0.1:<port> (<cause>). The bridge reconnects by itself; call the tool again shortly. If this persists, start `recall serve` with the same --mcp-port as this bridge.
  ```

  `<cause>` is the latest error (with nothing listening, one ending in
  `connect: connection refused`; for an attempt with no answer after 10 s,
  `connection not established within 10s`), or `it has not answered yet` while
  an attempt is still waiting and none has failed since the bridge last
  attached. The call never reaches serve and writes no `query_log` or
  `invocation_log` row.
- **Serve restarts mid-session.** When the session is lost (serve stops, or a
  forwarded call fails at the connection level), the bridge attaches a fresh
  session, sending the declaration again. A session that stayed attached 5 s
  or more is redialled at once and the wait restarts at 250 ms; one lost sooner
  is redialled only after the doubling wait, so a serve that drops every session
  is not redialled in a tight loop, though a tool call cuts the wait short.
  Reads (the Topic reads included), the idempotent annotate and all six Topic
  writes retry once on a fresh session after a connection-level failure, with
  unchanged arguments and declaration. Tool refusals and caller cancellation
  are not retried; a second connection failure returns the unavailable error,
  with no third attempt. A retried `recall_query` can appear twice in
  `query_log`. Topic writes follow
  [Topic write results and retries](topic-overview.md#topic-write-results-and-retries):
  exhaustion does not prove that neither attempt committed.
- **Exit.** The bridge exits 0 when its client closes stdin, without waiting for
  an attempt under way. Any other exit is a refusal at start, exit 1, before
  anything is served: the unsendable declaration, both caller flags, or a bad
  flag or argument.

**Request size.** The bridge reads stdin frames of any size. Before forwarding a
`tools/call` it measures the request it would send and checks it against the
same 16 MiB limit serve enforces. The measure can exceed the bytes actually
sent by a few hundred, so a call within that margin is refused although serve
would accept it. Such a call gets a tool error and is not forwarded: it starts
no attach, writes no log row and no stderr line, and the session continues.

```
MCP request too large: the limit is 16777216 bytes
```

**Protocol revisions.** Over stdio the bridge speaks 2026-07-28, 2025-11-25,
2025-06-18, 2025-03-26 and 2024-11-05, the five its `server/discover` lists:

- **2026-07-28.** The client names the revision in each request's `_meta` and
  sends no `initialize`. Every result carries `resultType: "complete"`:
  `server/discover`, `tools/list`, serve's tool results and errors, and the
  bridge's own two errors. Each also names the bridge in `_meta`, under
  `io.modelcontextprotocol/serverInfo`, as
  `{"name":"recall-mcp-stdio","version":"1"}`. Beyond these two fields serve's
  results come back as returned. A tool serve lacks still gets serve's
  unknown-tool error, a JSON-RPC error with no result.
- **Older revisions.** A client that sends `initialize` gets the revision it
  asks for when it is one of the four older ones, and 2025-11-25 otherwise.
  Results carry no `resultType`, the bridge's own errors included.

**stderr.** stdout belongs to the transport. Diagnostics go to stderr: one line
at start, then one per state change, never one per retry, with the
cannot-reach line once per outage. None contains the declaration, and neither
does any tool error:

```
recall mcp-stdio: serving MCP over stdin/stdout; recall serve endpoint http://127.0.0.1:<port>
recall mcp-stdio: cannot reach the recall MCP surface at http://127.0.0.1:<port> (<cause>); recall serve unavailable, retrying in the background until it answers (start `recall serve` with the same --mcp-port as this bridge)
recall mcp-stdio: attached to recall serve at http://127.0.0.1:<port>
recall mcp-stdio: lost the recall serve session at http://127.0.0.1:<port> (<cause>); reconnecting
recall mcp-stdio: reattached to recall serve at http://127.0.0.1:<port>
```

**Attach example.** Configure the bridge as an MCP client `command` entry; the
client may launch it before serve is up:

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

To declare a caller, add `--principal-env` and the variable's name to `args`,
and set the variable in the environment the client launches the bridge from
(`--principal` with a value such as `work:U0EXAMPLE01` works for a declaration
that is not a secret):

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

## Argument validation

Every tool call's arguments are validated against the tool's input schema at
the MCP boundary, before the handler runs:

- **Unknown properties are rejected** (`additionalProperties: false`), never
  dropped. A misspelled `recall_query` argument such as `{"txet": "…"}` does not
  degrade to a browse:
  `recall_query: invalid arguments: validating root: unexpected additional properties ["txet"]`.
- **Declared `enum` constraints are enforced here.** An invalid `recall_query`
  `mode` is reported in the CLI's wording, each surface with its own prefix:

  ```
  recall_query: mode "not-a-mode": not a valid retrieval mode (want one of: browse, lexical, semantic, hybrid)
  ```

  The CLI reports `--mode "not-a-mode": not a valid retrieval mode (want one of: …)`
  from its core-level mode check; only the enforcement point differs.
- **Type and `required` constraints** give generic
  `<tool>: invalid arguments: …` tool errors.
- **Topic schema errors are fixed texts.** The Topic tools declare property
  types only (no `required`, enum, length or format), and their errors name the
  tool, `invalid arguments`, the property and a fixed violation class, never a
  value:

  ```
  recall_topic_usage: invalid arguments: owner: wrong type (want string)
  recall_topic_add: invalid arguments: values: wrong type (want array of string)
  recall_topic_add: invalid arguments: "bogus": unknown property
  recall_topic_add: invalid arguments: arguments must be a JSON object
  recall_topic_list: invalid arguments: k: not a signed 64-bit integer
  ```

  The last is the integer check of `k` and `max_total` on the four Topic reads:
  a fraction, an exponent or an out-of-range number is refused at the schema,
  where the CLI refuses it at parse
  ([Defaults and limits](pagination.md#defaults-and-limits)). One violation is
  reported: documented properties first, in documented order, each checked for
  a wrong type and then, for `k` and `max_total`, for a number that is not a
  signed 64-bit integer; then an unknown property, in object order, its name quoted as the caller spelled
  it and its value never included. Absent, empty and `null` arguments are the
  empty object.
- **Topic string arguments are decoded raw.** Strings, `values` and `aliases`
  elements included, reach validation as sent, without repairing invalid UTF-8
  or unpaired surrogate escapes, and absence stays distinct from an empty
  string. They get the CLI's error for the same bytes: a malformed `owner` from
  admin is `owner: not a well-formed caller identity` on both surfaces, and a
  value with an unpaired surrogate is `values[<i>]: not valid UTF-8`.

## Internal errors

An unexpected server fault (a panic) while serving one tool call fails only
that call. Its effects are unknown: a fault can land after a durable write
(`recall_annotate` commits before it renders the response). The caller gets a
tool error with fixed text after the tool-name prefix, the Topic tools
included (`recall_topic_get: internal error: …`), unlike their bare refusals:

```
recall_query: internal error: unexpected server fault; the request failed and its effects are unknown (details are in the server log)
```

The details never reach the caller; serve logs them, with a stack, to its
stderr (see the
[Starting `recall serve`](../operator/serve.md)) and keeps
serving every other call. An internal error is not a rejection and writes no
`invocation_log` row.

The CLI has no counterpart text: each invocation is its own process, so a fault
already fails only that invocation (Go's panic trace on stderr, non-zero exit).
The exception is the availability probes of one-shot `recall query`,
`recall annotate` and `recall status`: a probe panic is recovered and the
dependency reported down, with one initial stack per named probe per process
and later counted summaries on stderr (see
[Status is always responsive](../operator/availability.md#status-is-always-responsive)).
